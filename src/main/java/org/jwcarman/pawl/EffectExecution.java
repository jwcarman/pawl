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
import java.util.Objects;

/**
 * How to perform one effect: how hard to try, and what to do.
 *
 * @param <C> the machine's commands
 */
public record EffectExecution<C>(EffectPolicy policy, Work<C> work) {

  public EffectExecution {
    Objects.requireNonNull(policy, "policy must not be null");
    Objects.requireNonNull(work, "work must not be null");
  }

  /** One attempt. Throwing means there was no answer, and asks for another try. */
  @FunctionalInterface
  public interface Work<C> {
    Outcome<C> attempt(Context context) throws Exception;
  }

  /**
   * @param machineId which machine owes this
   * @param key the same on every attempt: an idempotency key, and the address for a later reply
   * @param attempt counts from one
   * @param now when this attempt started
   * @param deadline when the machine stops waiting
   */
  public record Context(String machineId, String key, int attempt, Instant now, Instant deadline) {}
}
