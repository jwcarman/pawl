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

/**
 * Knows how to perform every effect a machine can owe.
 *
 * <p>Seal the effects and write {@link #prepare} as a switch, and the compiler checks that none is
 * missing.
 *
 * @param <F> effects
 * @param <C> commands
 */
public interface EffectExecutor<F, C> {

  /**
   * Says how to perform an effect, without performing it. Called whenever the policy is needed, not
   * once per attempt, so only the work it returns may touch the outside world.
   */
  EffectExecution<C> prepare(F effect);

  /**
   * What to tell the machine when trying is over. Not that the work did not happen: it may have,
   * and only the answer been lost. A machine nobody answers waits forever, so this is required.
   */
  Outcome<C> gaveUp(F effect, GaveUp why);

  /** Shorthand for use in {@link #prepare}. */
  default EffectExecution<C> execution(EffectPolicy policy, EffectExecution.Work<C> work) {
    return new EffectExecution<>(policy, work);
  }
}
