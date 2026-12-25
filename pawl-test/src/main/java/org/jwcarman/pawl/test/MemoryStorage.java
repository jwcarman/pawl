/*
 * Copyright © 2026 James Carman
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.jwcarman.pawl.test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Stream;
import org.jwcarman.pawl.store.Change;
import org.jwcarman.pawl.store.SavedEvent;
import org.jwcarman.pawl.store.SavedInstance;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.Storage;
import org.jwcarman.pawl.store.Store;

/**
 * Keeps state machines in memory, for tests that need no database.
 *
 * <p>Not for production. Everything is lost when the process ends, no other server can see it, and
 * it takes no part in anybody's transaction.
 */
public final class MemoryStorage implements Storage {

  private final Map<String, Store> stores = new ConcurrentHashMap<>();

  @Override
  public Store open(String stateMachine) {
    return stores.computeIfAbsent(stateMachine, name -> new MemoryStore());
  }

  /** Compares and sets, so a change may run more than once. */
  private static final class MemoryStore implements Store {

    private record Kept(SavedInstance instance, List<SavedEvent> events) {
      static final Kept NOTHING = new Kept(SavedInstance.EMPTY, List.of());
    }

    private record Placed(String instanceId, SavedTask task) {
      Instant actionableAt() {
        return task.progress().actionableAt();
      }
    }

    private final Map<String, Kept> instances = new ConcurrentHashMap<>();

    private Kept kept(String instanceId) {
      return instances.getOrDefault(instanceId, Kept.NOTHING);
    }

    @Override
    public SavedInstance load(String instanceId) {
      return kept(instanceId).instance();
    }

    @Override
    public List<SavedEvent> events(String instanceId, int skip) {
      return kept(instanceId).events().stream().skip(skip).toList();
    }

    @Override
    public <R> R update(String instanceId, Function<SavedInstance, Change<R>> change) {
      while (true) {
        Kept latest = kept(instanceId);
        Change<R> made = change.apply(latest.instance());
        if (made.write().isEmpty()
            || replaced(instanceId, latest, written(latest, made.write().get()))) {
          return made.result();
        }
      }
    }

    @Override
    public <R> Optional<R> tryUpdate(String instanceId, Function<SavedInstance, Change<R>> change) {
      return Optional.of(update(instanceId, change));
    }

    private boolean replaced(String instanceId, Kept latest, Kept next) {
      // The very object that was read, so any change in between is noticed.
      return instances.compute(
              instanceId,
              (id, now) -> {
                boolean unchanged = now == latest || (now == null && latest == Kept.NOTHING);
                return unchanged ? next : now;
              })
          == next;
    }

    private static Kept written(Kept before, Change.Write write) {
      List<SavedEvent> events = new ArrayList<>(before.events());
      events.addAll(write.happened());
      SavedInstance instance = before.instance();
      List<SavedTask> tasks =
          Stream.concat(
                  instance.tasks().stream()
                      .filter(task -> !write.over().contains(task.id()))
                      .map(task -> progressed(task, write)),
                  write.created().stream())
              .sorted(BY_AGE)
              .toList();
      return new Kept(
          new SavedInstance(events.size(), write.state().or(instance::state), tasks), events);
    }

    private static SavedTask progressed(SavedTask task, Change.Write write) {
      return new SavedTask(
          task.id(),
          task.position(),
          task.body(),
          task.limits(),
          task.createdAt(),
          task.firstDue(),
          task.deadline(),
          task.traceContext(),
          write.progressed().getOrDefault(task.id(), task.progress()));
    }

    private static final Comparator<SavedTask> BY_AGE =
        Comparator.comparing(SavedTask::createdAt).thenComparing(SavedTask::position);

    @Override
    public List<Due> due(Instant now, int skip, int limit) {
      return due(now, skip, limit, _ -> true);
    }

    @Override
    public List<Due> spent(Instant now, int skip, int limit) {
      return due(
          now,
          skip,
          limit,
          task ->
              !now.isBefore(task.deadline())
                  || task.progress().attemptsMade() >= task.limits().maxAttempts());
    }

    private List<Due> due(Instant now, int skip, int limit, Predicate<SavedTask> wanted) {
      return tasks()
          .filter(placed -> !placed.actionableAt().isAfter(now))
          .filter(placed -> wanted.test(placed.task()))
          .skip(skip)
          .limit(limit)
          .map(placed -> new Due(placed.instanceId(), placed.task().id()))
          .toList();
    }

    @Override
    public Optional<Instant> nextDue(Instant now) {
      return tasks().map(Placed::actionableAt).filter(at -> at.isAfter(now)).findFirst();
    }

    @Override
    public void afterCommit(Runnable action) {
      action.run();
    }

    private Stream<Placed> tasks() {
      return instances.entrySet().stream()
          .flatMap(entry ->
              entry.getValue().instance().tasks().stream()
                  .map(task -> new Placed(entry.getKey(), task)))
          .sorted(Comparator.comparing(Placed::actionableAt).thenComparing(Placed::task, BY_AGE));
    }
  }
}
