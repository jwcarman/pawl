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
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.stream.Stream;
import org.jwcarman.pawl.store.Change;
import org.jwcarman.pawl.store.Ending;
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

    private record Kept(
        SavedInstance instance, List<SavedEvent> events, List<SavedTask> tasks, List<Over> over) {
      static final Kept NOTHING = new Kept(SavedInstance.EMPTY, List.of(), List.of(), List.of());

      Optional<SavedTask> task(UUID id) {
        return tasks.stream().filter(task -> task.id().equals(id)).findFirst();
      }

      /** With the task in place of the one that has its id. */
      Kept with(SavedTask changed) {
        return new Kept(
            instance,
            events,
            tasks.stream().map(task -> task.id().equals(changed.id()) ? changed : task).toList(),
            over);
      }
    }

    /** A task that is over, and until when to remember it. */
    private record Over(UUID taskId, Ending ending, Instant until) {}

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
    public List<SavedTask> tasks(String instanceId) {
      return kept(instanceId).tasks();
    }

    @Override
    public List<SavedEvent> events(String instanceId, int skip) {
      return kept(instanceId).events().stream().skip(skip).toList();
    }

    @Override
    public <R> R update(String instanceId, Function<SavedInstance, Change<R>> change) {
      return changed(instanceId, Optional.empty(), latest -> change.apply(latest.instance()));
    }

    @Override
    public <R> R update(
        String instanceId,
        UUID taskId,
        BiFunction<SavedInstance, Optional<SavedTask>, Change<R>> change) {
      return changed(
          instanceId,
          Optional.of(taskId),
          latest -> change.apply(latest.instance(), latest.task(taskId)));
    }

    @Override
    public <R> Optional<R> tryUpdate(
        String instanceId,
        UUID taskId,
        BiFunction<SavedInstance, Optional<SavedTask>, Change<R>> change) {
      return Optional.of(update(instanceId, taskId, change));
    }

    private <R> R changed(
        String instanceId, Optional<UUID> taskId, Function<Kept, Change<R>> change) {
      while (true) {
        Kept latest = kept(instanceId);
        Change<R> made = change.apply(latest);
        if (made.write().isEmpty()
            || replaced(instanceId, latest, written(latest, taskId, made.write().get()))) {
          return made.result();
        }
      }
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

    private static Kept written(Kept before, Optional<UUID> taskId, Change.Write write) {
      Kept answered =
          write
              .answered()
              .map(fate -> settled(before, taskId.flatMap(before::task), fate))
              .orElse(before);
      List<SavedEvent> events =
          Stream.concat(before.events().stream(), write.happened().stream()).toList();
      return new Kept(
          new SavedInstance(events.size(), write.state().or(before.instance()::state)),
          events,
          Stream.concat(answered.tasks().stream(), write.created().stream())
              .sorted(BY_AGE)
              .toList(),
          answered.over());
    }

    private static Kept settled(Kept before, Optional<SavedTask> given, Change.Fate fate) {
      SavedTask task =
          given.orElseThrow(() -> new IllegalArgumentException("there is no task to settle"));
      return switch (fate) {
        case Change.Fate.Over() -> without(before, task, before.over());
        case Change.Fate.Remembered(Ending ending, Instant until) ->
            without(
                before,
                task,
                Stream.concat(before.over().stream(), Stream.of(new Over(task.id(), ending, until)))
                    .toList());
        case Change.Fate.Progressed(SavedTask.Progress progress) ->
            before.with(progressed(task, progress));
      };
    }

    private static Kept without(Kept before, SavedTask task, List<Over> over) {
      return new Kept(
          before.instance(),
          before.events(),
          before.tasks().stream().filter(other -> other != task).toList(),
          over);
    }

    private static SavedTask progressed(SavedTask task, SavedTask.Progress progress) {
      return new SavedTask(
          task.id(),
          task.position(),
          task.body(),
          task.limits(),
          task.createdAt(),
          task.firstDue(),
          task.deadline(),
          task.traceContext(),
          progress);
    }

    private static final Comparator<SavedTask> BY_AGE =
        Comparator.comparing(SavedTask::createdAt).thenComparing(SavedTask::position);

    @Override
    public List<Claimed> claim(Instant now, int limit) {
      List<Claimed> claimed = new ArrayList<>();
      for (Placed placed : due(now).filter(placed -> !isSpent(placed.task(), now)).toList()) {
        if (claimed.size() == limit) {
          break;
        }
        claim(placed, now).ifPresent(claimed::add);
      }
      return claimed;
    }

    /** Empty when somebody has changed it since it was found. */
    private Optional<Claimed> claim(Placed placed, Instant now) {
      SavedTask task = placed.task();
      Instant timeout = now.plus(task.limits().attemptTimeout());
      SavedTask running =
          progressed(
              task,
              new SavedTask.Progress(
                  SavedTask.Status.RUNNING,
                  task.progress().attemptsMade() + 1,
                  timeout.isBefore(task.deadline()) ? timeout : task.deadline()));
      Kept after =
          instances.computeIfPresent(
              placed.instanceId(),
              (id, kept) -> kept.tasks().contains(task) ? kept.with(running) : kept);
      return after != null && after.task(task.id()).filter(kept -> kept == running).isPresent()
          ? Optional.of(new Claimed(placed.instanceId(), running))
          : Optional.empty();
    }

    @Override
    public List<Spent> spent(Instant now, int skip, int limit) {
      return due(now)
          .filter(placed -> isSpent(placed.task(), now))
          .sorted(Comparator.comparing(placed -> spentSince(placed.task(), now)))
          .skip(skip)
          .limit(limit)
          .map(placed -> new Spent(placed.instanceId(), placed.task().id()))
          .toList();
    }

    private Stream<Placed> due(Instant now) {
      return tasks().filter(placed -> !placed.actionableAt().isAfter(now));
    }

    private static Instant spentSince(SavedTask task, Instant now) {
      return now.isBefore(task.deadline()) ? task.progress().actionableAt() : task.deadline();
    }

    private static boolean isSpent(SavedTask task, Instant now) {
      return !now.isBefore(task.deadline())
          || task.progress().attemptsMade() >= task.limits().maxAttempts();
    }

    @Override
    public Optional<Ending> ending(String instanceId, UUID taskId, Instant now) {
      return kept(instanceId).over().stream()
          .filter(over -> over.taskId().equals(taskId) && over.until().isAfter(now))
          .map(Over::ending)
          .findFirst();
    }

    @Override
    public int forget(Instant now, int limit) {
      var forgotten = new AtomicInteger();
      instances.replaceAll((id, kept) -> {
        List<Over> old =
            kept.over().stream()
                .filter(over -> !over.until().isAfter(now))
                .limit(limit - (long) forgotten.get())
                .toList();
        forgotten.addAndGet(old.size());
        return old.isEmpty()
            ? kept
            : new Kept(
                kept.instance(),
                kept.events(),
                kept.tasks(),
                kept.over().stream().filter(over -> !old.contains(over)).toList());
      });
      return forgotten.get();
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
              entry.getValue().tasks().stream().map(task -> new Placed(entry.getKey(), task)))
          .sorted(Comparator.comparing(Placed::actionableAt).thenComparing(Placed::task, BY_AGE));
    }
  }
}
