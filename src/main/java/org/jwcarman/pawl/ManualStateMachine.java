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

/**
 * A state machine that performs nothing until told to, so a test decides when. With a clock of the
 * test's own, a ten-day wait takes no time.
 *
 * @param <T> tasks
 */
public interface ManualStateMachine<S, C, E, T> extends StateMachine<S, C, E> {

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
}
