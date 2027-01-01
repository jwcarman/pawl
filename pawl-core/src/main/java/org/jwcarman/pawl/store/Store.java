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
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Where the instances of one state machine are kept. Used from many threads at once.
 *
 * <p>There are two ways to write. An update works out a change against the latest instance, and
 * perhaps one of its tasks, and writes all of it or none. How rivals are kept apart is the store's
 * business. One that can lock makes them wait; one that can only compare and set runs the change
 * again. So a change must be safe to run twice.
 *
 * <p>The other is {@link #claim}, which marks due tasks as running and touches nothing else. It
 * takes no notice of anybody changing their instances. But an update that was given a task must not
 * write if the task has been claimed since: either the claim passes over it until the update is
 * over, or the update is worked out again.
 *
 * <p>A store keeps bodies as the bytes it is given and knows nothing of what is in them. Moments
 * come in whole milliseconds.
 *
 * <p>{@code StoreContract} in {@code pawl-test} holds the tests every store must pass. Until 1.0
 * this interface may change in any release, so a store of your own may need changing with it.
 */
public interface Store {

  /** The instance as last committed, or {@link SavedInstance#EMPTY} if there is none. */
  SavedInstance load(String instanceId);

  /** An instance's tasks that are not over, by when they were created and then by position. */
  List<SavedTask> tasks(String instanceId);

  /**
   * How one of an instance's tasks ended, if that is {@link Change.Fate.Remembered} until after
   * {@code now}. May be called while working out a change.
   *
   * <p>This is the only place such a task is seen. Everywhere else it is over like any other.
   */
  Optional<Ending> ending(String instanceId, UUID taskId, Instant now);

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
   * As {@link #update(String, Function)}, for a change that is about one of the instance's tasks.
   *
   * @param change is given the task as it now is, or nothing if it is over or is not this
   *     instance's
   */
  <R> R update(
      String instanceId,
      UUID taskId,
      BiFunction<SavedInstance, Optional<SavedTask>, Change<R>> change);

  /**
   * As {@link #update(String, UUID, BiFunction)}, but never waits long for a rival. Empty if one is
   * changing the instance now, and then nothing is written.
   */
  <R> Optional<R> tryUpdate(
      String instanceId,
      UUID taskId,
      BiFunction<SavedInstance, Optional<SavedTask>, Change<R>> change);

  /**
   * Takes committed tasks to be performed, soonest first: those actionable at {@code now} or before
   * that have an attempt left to make and time to make it. Each is running when this returns, with
   * one more attempt made, and is actionable again when that attempt is out of time. Nobody else is
   * given the same attempt.
   *
   * <p>Fails inside a caller's transaction, because performing a task must not wait on somebody
   * else's commit.
   */
  List<Claimed> claim(Instant now, int limit);

  /**
   * Committed tasks actionable at {@code now} or before with no attempt left to make: the deadline
   * has passed, or every attempt has been made. Ordered by that deadline, or if it has not passed,
   * by when the last attempt ran out of time. Fails inside a caller's transaction, as {@link
   * #claim} does.
   */
  List<Spent> spent(Instant now, int skip, int limit);

  /**
   * Forgets the endings that were to be remembered until {@code now} or before, and says how many.
   * Does not wait for anybody else who is forgetting them. Fails inside a caller's transaction, as
   * {@link #claim} does.
   *
   * @param limit the most to forget, so that one call is never long
   */
  int forget(Instant now, int limit);

  /** The first moment after {@code now} that a task becomes actionable. */
  Optional<Instant> nextDue(Instant now);

  /**
   * Runs {@code action} once the caller's transaction commits, or now if there is none. Never runs
   * it if the caller rolls back.
   */
  void afterCommit(Runnable action);

  /** A task to perform, as it is now that it is running. */
  record Claimed(String instanceId, SavedTask task) {}

  /** Says where to look. The task itself decides whether there is still anything to do. */
  record Spent(String instanceId, UUID taskId) {}
}
