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
public final class MemoryStore<S, E, F> implements Store<S, E, F> {

  private record Kept<S, E, F>(int revision, Snapshot<S, F> snapshot, List<Written<E>> history) {}

  private final Map<String, Kept<S, E, F>> machines = new ConcurrentHashMap<>();

  @Override
  public Snapshot<S, F> load(String machineId, int revision) {
    return usable(kept(machineId), revision);
  }

  @Override
  public List<Written<E>> history(String machineId, int skip) {
    return kept(machineId).history().stream().skip(skip).toList();
  }

  @Override
  public <T> T update(
      String machineId, int revision, Function<Snapshot<S, F>, Change<S, E, F, T>> change) {
    while (true) {
      Kept<S, E, F> latest = kept(machineId);
      Snapshot<S, F> before = usable(latest, revision);
      Change<S, E, F, T> made = change.apply(before);
      if (made.after() == before || replaced(latest, before, revision, made)) {
        return made.result();
      }
    }
  }

  @Override
  public <T> Optional<T> tryUpdate(
      String machineId, int revision, Function<Snapshot<S, F>, Change<S, E, F, T>> change) {
    return Optional.of(update(machineId, revision, change));
  }

  private Kept<S, E, F> kept(String machineId) {
    return machines.getOrDefault(machineId, new Kept<>(0, Snapshot.empty(machineId), List.of()));
  }

  private Snapshot<S, F> usable(Kept<S, E, F> kept, int revision) {
    Snapshot<S, F> saved = kept.snapshot();
    return kept.revision() == revision || saved.saved().isEmpty()
        ? saved
        : new Snapshot<>(
            saved.machineId(), saved.version(), saved.events(), Optional.empty(), saved.rows());
  }

  private boolean replaced(
      Kept<S, E, F> latest, Snapshot<S, F> before, int revision, Change<S, E, F, ?> made) {
    List<Written<E>> history = new ArrayList<>(latest.history());
    history.addAll(made.happened());
    Snapshot<S, F> after = made.after();
    // A state left out because of its revision is kept, as a database would keep it.
    Kept<S, E, F> next =
        after.saved().equals(before.saved())
            ? new Kept<>(
                latest.revision(),
                new Snapshot<>(
                    after.machineId(),
                    after.version(),
                    after.events(),
                    latest.snapshot().saved(),
                    after.rows()),
                List.copyOf(history))
            : new Kept<>(revision, after, List.copyOf(history));
    Kept<S, E, F> stored =
        machines.compute(
            made.after().machineId(),
            (id, now) ->
                (now == null ? 0 : now.snapshot().version()) == latest.snapshot().version()
                    ? next
                    : now);
    return stored == next;
  }

  @Override
  public List<Due> due(Instant now, int skip, int limit) {
    return rows()
        .filter(row -> !row.actionableAt().isAfter(now))
        .skip(skip)
        .limit(limit)
        .map(row -> new Due(row.machineId(), row.key()))
        .toList();
  }

  @Override
  public Optional<Instant> nextDue(Instant now) {
    return rows().map(Row::actionableAt).filter(at -> at.isAfter(now)).findFirst();
  }

  @Override
  public void afterCommit(Runnable action) {
    action.run();
  }

  private Stream<Row<F>> rows() {
    return machines.values().stream()
        .flatMap(kept -> kept.snapshot().rows().values().stream())
        .sorted(Comparator.comparing(Row::actionableAt));
  }
}
