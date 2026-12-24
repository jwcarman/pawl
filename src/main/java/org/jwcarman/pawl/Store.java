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
import java.util.UUID;
import java.util.function.Function;

/**
 * Where the instances of one state machine live.
 *
 * <p>The contract is one operation: work out a change against the latest instance and write all of
 * it or none. How rivals are kept apart is the store's business. One that can lock makes them wait;
 * one that can only compare and set runs the change again. So a change must be safe to run twice.
 */
interface Store<S, E, T> {

  /**
   * The instance as last committed, or an empty one.
   *
   * @param revision the {@link Snapshots#revision} in use. A state saved by any other is left out.
   */
  Snapshot<S, T> load(String instanceId, int revision);

  /**
   * What has happened to an instance, oldest first. Sees an update in progress.
   *
   * @param skip how many of the oldest events to leave out
   */
  List<Recorded<E>> history(String instanceId, int skip);

  /**
   * Changes an instance, waiting for anybody else who is changing it.
   *
   * <p>Joins the caller's transaction if there is one: the change then commits with the caller's
   * own writes or not at all, and rivals wait until it does.
   */
  <R> R update(
      String instanceId, int revision, Function<Snapshot<S, T>, Change<S, E, T, R>> change);

  /** As {@link #update}, but empty at once if somebody else is changing the instance. */
  <R> Optional<R> tryUpdate(
      String instanceId, int revision, Function<Snapshot<S, T>, Change<S, E, T, R>> change);

  /**
   * Committed tasks due at {@code now}, oldest first. Fails inside a caller's transaction, because
   * claiming a task and performing it must not wait on somebody else's commit.
   */
  List<Due> due(Instant now, int skip, int limit);

  /** The first moment after {@code now} that something comes due. For tests and operators. */
  Optional<Instant> nextDue(Instant now);

  /**
   * Runs {@code action} once the caller's transaction commits, or now if there is none. Never runs
   * it if the caller rolls back.
   */
  void afterCommit(Runnable action);

  /** Says where to look. The instance itself decides whether the work is still there. */
  record Due(String instanceId, UUID taskId) {}

  /**
   * What a change came to. Nothing is written when {@code after} is the snapshot it was given.
   *
   * @param happened the events to add. The saved state is only written when {@code after} has a new
   *     one.
   */
  record Change<S, E, T, R>(R result, Snapshot<S, T> after, List<Recorded<E>> happened) {}
}
