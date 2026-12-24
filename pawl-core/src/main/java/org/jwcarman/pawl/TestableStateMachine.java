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
import java.util.Map;
import java.util.Optional;

/**
 * What {@link Pawl#testable} makes state machines into: they perform nothing until told to, and
 * fail if anything they save cannot be read back. For building test tools. Tests themselves are
 * easier to write with {@code PawlFixture} from {@code pawl-test}.
 *
 * @param <T> tasks
 */
public interface TestableStateMachine<S, C, E, T> extends StateMachine<S, C, E> {

  /**
   * @param machine started by a {@link Pawl#testable} one
   */
  static <S, C, E> TestableStateMachine<S, C, E, ?> of(StateMachine<S, C, E> machine) {
    if (machine instanceof TestableStateMachine<S, C, E, ?> testable) {
      return testable;
    }
    throw new IllegalArgumentException("only a testable Pawl starts one that can be tested");
  }

  /**
   * Performs everything due now, and whatever that leads to, on this thread.
   *
   * <p>An instance somebody else is changing is passed over. One that fails does not hold up the
   * rest: the first failure is thrown when there is nothing left to do.
   */
  void runDue();

  /** The first moment still to come at which something is due. */
  Optional<Instant> nextDue();

  /** The tasks that are not over: queued, running or waiting for a reply. */
  List<T> openTasks(String instanceId);

  /** Those of them that are waiting for a reply, by the id to reply to. */
  Map<String, T> awaitingReply(String instanceId);

  /** Has events happen that no command led to, so a test can start in the middle. */
  void record(String instanceId, List<? extends E> events);

  /**
   * Checks that applying every event again leads to {@link #state}, and that every state on the way
   * there can be saved and read back, whenever it is that {@link Snapshots} are taken.
   *
   * @throws AssertionError if not
   */
  void verify(String instanceId);
}
