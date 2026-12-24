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
 * What one attempt came to: at most one command for the machine, and what becomes of the effect.
 * Both are committed together.
 */
public sealed interface Outcome<C> {

  /** The effect is over. */
  record Finished<C>(Optional<C> command) implements Outcome<C> {}

  /** The answer comes later, through {@link Engine#reply}. */
  record Parked<C>(Optional<C> command) implements Outcome<C> {}

  /** Worth another try, if the policy has one left. */
  record Retry<C>(C command, Exception cause) implements Outcome<C> {
    public Retry {
      Objects.requireNonNull(command, "to retry with nothing to say, throw");
      Objects.requireNonNull(cause, "cause must not be null");
    }
  }

  /** Finished, and the machine should hear about it. */
  static <C> Outcome<C> tell(C command) {
    return new Finished<>(Optional.of(command));
  }

  /** Finished, and the machine does not need to know. */
  static <C> Outcome<C> done() {
    return new Finished<>(Optional.empty());
  }

  /** The answer comes later. */
  static <C> Outcome<C> parked() {
    return new Parked<>(Optional.empty());
  }

  /** The answer comes later, and the machine should hear something meanwhile. */
  static <C> Outcome<C> parked(C command) {
    return new Parked<>(Optional.of(command));
  }

  /**
   * This attempt failed, and the machine should hear about it even if a later one works. When there
   * is nothing to say, throw instead.
   *
   * @param cause what {@link GaveUp.Failed} carries if this was the last attempt
   */
  static <C> Outcome<C> retry(C command, Exception cause) {
    return new Retry<>(command, cause);
  }
}
