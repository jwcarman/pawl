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

/**
 * The tasks of one state machine. It keeps them and finds them, and decides nothing about them.
 * Used from many threads at once.
 *
 * <p>Moments come in whole milliseconds.
 */
public interface TaskStore {

  void add(List<SavedTask> tasks);

  /** A task as last committed, unless this is the transaction that changed it. */
  Optional<SavedTask> find(String instanceId, UUID taskId);

  /**
   * As {@link #find}, and nobody can claim it or change it until the transaction ends. Empty if the
   * instance has no such task.
   */
  Optional<SavedTask> lock(String instanceId, UUID taskId);

  /**
   * Saves what has become of a locked task: its progress, which is all that changes while it is
   * open. If it is now over, also its deadline, its body and its trace, as {@link SavedTask#over}
   * left them.
   */
  void save(SavedTask task);

  /** Removes a locked task. */
  void remove(SavedTask task);

  /**
   * An instance's tasks that are not over, by when they were created and then by position. For test
   * tools.
   */
  List<SavedTask> open(String instanceId);

  /**
   * Takes committed tasks to be performed, soonest first: those that are not over, are actionable
   * at {@code now} or before, and have an attempt left to make and time to make it. Each is running
   * when this returns, with one more attempt made, and is actionable again when that attempt is out
   * of time. Nobody else is given the same attempt.
   *
   * <p>It takes no notice of who has an instance locked, and passes over a locked task. Fails
   * inside a caller's transaction, because performing a task must not wait on somebody else's
   * commit.
   */
  List<SavedTask> claim(Instant now, int limit);

  /**
   * Committed tasks that are not over and are actionable at {@code now} or before, with no attempt
   * left to make: the deadline has passed, or every attempt has been made. Ordered by that
   * deadline, or if it has not passed, by when the last attempt ran out of time. Fails inside a
   * caller's transaction, as {@link #claim} does.
   */
  List<SavedTask> spent(Instant now, int skip, int limit);

  /**
   * Removes tasks that are over and whose deadline is {@code now} or before, and says how many.
   * Does not wait for anybody else who is doing so. Fails inside a caller's transaction, as {@link
   * #claim} does.
   *
   * @param limit the most to remove, so that one call is never long
   */
  int forget(Instant now, int limit);

  /**
   * The first moment after {@code now} that a task that is not over becomes actionable. For test
   * tools.
   */
  Optional<Instant> nextDue(Instant now);
}
