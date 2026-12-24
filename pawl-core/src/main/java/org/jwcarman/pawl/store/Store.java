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
package org.jwcarman.pawl.store;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;

/**
 * Where the instances of one state machine are kept. Used from many threads at once.
 *
 * <p>The contract is one operation: work out a change against the latest instance and write all of
 * it or none. How rivals are kept apart is the store's business. One that can lock makes them wait;
 * one that can only compare and set runs the change again. So a change must be safe to run twice.
 *
 * <p>A store keeps bodies as the bytes it is given and knows nothing of what is in them. Moments
 * come in whole milliseconds.
 *
 * <p>{@code StoreContract} in {@code pawl-test} holds the tests every store must pass.
 */
public interface Store {

  /** The instance as last committed, or {@link SavedInstance#EMPTY} if there is none. */
  SavedInstance load(String instanceId);

  /**
   * What has happened to an instance, oldest first. May be called while working out a change.
   *
   * @param skip how many of the oldest events to leave out
   */
  List<SavedEvent> events(String instanceId, int skip);

  /**
   * Changes an instance, waiting for anybody else who is changing it. If {@code change} throws,
   * nothing is written and the caller sees what it threw.
   *
   * <p>A store that shares a database with the application joins the caller's transaction if there
   * is one: the change then commits with the caller's own writes or not at all, and rivals wait
   * until it does.
   */
  <R> R update(String instanceId, Function<SavedInstance, Change<R>> change);

  /**
   * As {@link #update}, but never waits long for a rival. Empty if one is changing the instance
   * now, and then nothing is written.
   */
  <R> Optional<R> tryUpdate(String instanceId, Function<SavedInstance, Change<R>> change);

  /**
   * Committed tasks actionable at {@code now} or before, in that order. Fails inside a caller's
   * transaction, because claiming a task and performing it must not wait on somebody else's commit.
   */
  List<Due> due(Instant now, int skip, int limit);

  /**
   * As {@link #due}, but only tasks with no attempt left to make: the deadline has passed, or every
   * attempt has been made. Dealing with these takes no work, so they need not wait behind the rest.
   */
  List<Due> spent(Instant now, int skip, int limit);

  /** The first moment after {@code now} that a task becomes actionable. */
  Optional<Instant> nextDue(Instant now);

  /**
   * Runs {@code action} once the caller's transaction commits, or now if there is none. Never runs
   * it if the caller rolls back.
   */
  void afterCommit(Runnable action);

  /** Says where to look. The instance itself decides whether the work is still there. */
  record Due(String instanceId, UUID taskId) {}
}
