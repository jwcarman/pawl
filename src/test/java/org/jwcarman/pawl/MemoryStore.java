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
package org.jwcarman.pawl;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * Keeps live objects in a map. Outlives an engine, not a process, and knows nothing of anybody's
 * transaction. Compares and sets, so a change may run more than once.
 */
final class MemoryStore<S, E, T> implements Store<S, E, T> {

  private record Kept<S, E, T>(int revision, Snapshot<S, T> snapshot, List<Recorded<E>> history) {}

  private final Map<String, Kept<S, E, T>> instances = new ConcurrentHashMap<>();

  @Override
  public Snapshot<S, T> load(String instanceId, int revision) {
    return usable(kept(instanceId), revision);
  }

  @Override
  public List<Recorded<E>> history(String instanceId, int skip) {
    return kept(instanceId).history().stream().skip(skip).toList();
  }

  @Override
  public <R> R update(
      String instanceId, int revision, Function<Snapshot<S, T>, Change<S, E, T, R>> change) {
    while (true) {
      Kept<S, E, T> latest = kept(instanceId);
      Snapshot<S, T> before = usable(latest, revision);
      Change<S, E, T, R> made = change.apply(before);
      if (made.after() == before || replaced(latest, before, revision, made)) {
        return made.result();
      }
    }
  }

  @Override
  public <R> Optional<R> tryUpdate(
      String instanceId, int revision, Function<Snapshot<S, T>, Change<S, E, T, R>> change) {
    return Optional.of(update(instanceId, revision, change));
  }

  private Kept<S, E, T> kept(String instanceId) {
    return instances.getOrDefault(instanceId, new Kept<>(0, Snapshot.empty(instanceId), List.of()));
  }

  private Snapshot<S, T> usable(Kept<S, E, T> kept, int revision) {
    Snapshot<S, T> saved = kept.snapshot();
    return kept.revision() == revision || saved.saved().isEmpty()
        ? saved
        : new Snapshot<>(
            saved.instanceId(), saved.version(), saved.events(), Optional.empty(), saved.tasks());
  }

  private boolean replaced(
      Kept<S, E, T> latest, Snapshot<S, T> before, int revision, Change<S, E, T, ?> made) {
    List<Recorded<E>> history = new ArrayList<>(latest.history());
    history.addAll(made.happened());
    Snapshot<S, T> after = made.after();
    // A state left out because of its revision is kept, as a database would keep it.
    Kept<S, E, T> next =
        after.saved().equals(before.saved())
            ? new Kept<>(
                latest.revision(),
                new Snapshot<>(
                    after.instanceId(),
                    after.version(),
                    after.events(),
                    latest.snapshot().saved(),
                    after.tasks()),
                List.copyOf(history))
            : new Kept<>(revision, after, List.copyOf(history));
    Kept<S, E, T> stored =
        instances.compute(
            made.after().instanceId(),
            (id, now) ->
                (now == null ? 0 : now.snapshot().version()) == latest.snapshot().version()
                    ? next
                    : now);
    return stored == next;
  }

  @Override
  public List<Due> due(Instant now, int skip, int limit) {
    return tasks()
        .filter(task -> !task.actionableAt().isAfter(now))
        .skip(skip)
        .limit(limit)
        .map(task -> new Due(task.instanceId(), task.id()))
        .toList();
  }

  @Override
  public Optional<Instant> nextDue(Instant now) {
    return tasks().map(OpenTask::actionableAt).filter(at -> at.isAfter(now)).findFirst();
  }

  @Override
  public void afterCommit(Runnable action) {
    action.run();
  }

  private Stream<OpenTask<T>> tasks() {
    return instances.values().stream()
        .flatMap(kept -> kept.snapshot().tasks().values().stream())
        .sorted(Comparator.comparing(OpenTask::actionableAt));
  }
}
