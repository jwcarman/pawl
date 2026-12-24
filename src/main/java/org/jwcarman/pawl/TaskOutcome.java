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

import java.util.Objects;
import java.util.Optional;

/**
 * What one attempt at a task came to: at most one command, and what becomes of the task. Both are
 * saved together.
 *
 * <p>Use the static methods. An attempt that learned nothing should throw instead.
 */
public sealed interface TaskOutcome<C> {

  /** The task is over. */
  record Finished<C>(Optional<C> command) implements TaskOutcome<C> {}

  /** The answer comes later, through {@link StateMachine#reply}, or the task expires. */
  record AwaitingReply<C>(Optional<C> command) implements TaskOutcome<C> {}

  /** This attempt failed. The policy decides whether there is another. */
  record Failed<C>(C command, Exception cause) implements TaskOutcome<C> {
    public Failed {
      Objects.requireNonNull(command, "to fail with nothing to say, throw");
      Objects.requireNonNull(cause, "cause must not be null");
    }
  }

  /** Finished, and the state machine should hear about it. */
  static <C> TaskOutcome<C> tell(C command) {
    return new Finished<>(Optional.of(command));
  }

  /** Finished, and the state machine does not need to know. */
  static <C> TaskOutcome<C> done() {
    return new Finished<>(Optional.empty());
  }

  /**
   * Somebody has been asked, and the answer comes later. The task's own deadline limits the wait,
   * so give its policy a {@link TaskPolicy#within} long enough for them.
   */
  static <C> TaskOutcome<C> awaitReply() {
    return new AwaitingReply<>(Optional.empty());
  }

  /** As {@link #awaitReply}, telling the state machine something now, before any answer. */
  static <C> TaskOutcome<C> tellAndAwaitReply(C command) {
    return new AwaitingReply<>(Optional.of(command));
  }

  /**
   * This attempt failed, and the state machine should hear so now, even if a later one works. After
   * the last attempt it hears from {@link TaskHandler#onAbandoned} as well.
   *
   * @param cause what {@link AbandonedTask.Failed} carries if this was the last attempt
   */
  static <C> TaskOutcome<C> failed(C command, Exception cause) {
    return new Failed<>(command, cause);
  }
}
