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
import java.util.List;
import java.util.Optional;
import java.util.function.Function;

/**
 * Where machines of one type live.
 *
 * <p>The contract is one operation: work out a change against the latest machine and write all of
 * it or none. How rivals are kept apart is the store's business. One that can lock makes them wait;
 * one that can only compare and set runs the change again. So a change must be safe to run twice.
 */
public interface Store<S, E, F> {

  /**
   * The machine as last committed, or an empty one.
   *
   * @param revision the {@link Machine#revision} in use. A state saved by any other is left out.
   */
  Snapshot<S, F> load(String machineId, int revision);

  /**
   * What has happened to a machine, oldest first. Sees an update in progress.
   *
   * @param skip how many of the oldest events to leave out
   */
  List<Written<E>> history(String machineId, int skip);

  /**
   * Changes a machine, waiting for anybody else who is changing it.
   *
   * <p>Joins the caller's transaction if there is one: the change then commits with the caller's
   * own writes or not at all, and rivals wait until it does.
   */
  <T> T update(String machineId, int revision, Function<Snapshot<S, F>, Change<S, E, F, T>> change);

  /** As {@link #update}, but empty at once if somebody else is changing the machine. */
  <T> Optional<T> tryUpdate(
      String machineId, int revision, Function<Snapshot<S, F>, Change<S, E, F, T>> change);

  /**
   * Committed work due at {@code now}, oldest first. Fails inside a caller's transaction, because
   * claiming work and performing it must not wait on somebody else's commit.
   */
  List<Due> due(Instant now, int skip, int limit);

  /** The first moment after {@code now} that something comes due. For tests and operators. */
  Optional<Instant> nextDue(Instant now);

  /**
   * Runs {@code action} once the caller's transaction commits, or now if there is none. Never runs
   * it if the caller rolls back.
   */
  void afterCommit(Runnable action);

  /** Says where to look. The machine itself decides whether the work is still there. */
  record Due(String machineId, String key) {}

  /**
   * What a change came to. Nothing is written when {@code after} is the snapshot it was given.
   *
   * @param happened the events to add. The saved state is only written when {@code after} has a new
   *     one.
   */
  record Change<S, E, F, T>(T result, Snapshot<S, F> after, List<Written<E>> happened) {}
}
