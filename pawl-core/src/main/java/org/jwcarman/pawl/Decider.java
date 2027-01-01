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

/**
 * What a command means: what happens because of it, and what needs doing. It never says what the
 * next state is, which is for a {@link Projection} to work out from the events.
 *
 * <p>It must be pure: no I/O, no clocks and no randomness. To keep the rules with the states they
 * are about, use {@link SmartState} instead.
 *
 * @param <S> states
 * @param <C> commands: requests, named as instructions
 * @param <E> events: the facts that are recorded, named in the past tense
 * @param <T> tasks: work to do in the outside world, named as instructions
 */
@FunctionalInterface
public interface Decider<S, C, E, T> {

  /**
   * What a command means in a state.
   *
   * @param now the moment this step happens. The only clock there is: compare it, or keep it in an
   *     event.
   */
  Decision<E, T> decide(S state, C command, Instant now);

  /** Something happened. Chain the tasks it calls for. */
  default Decision<E, T> happened(E event) {
    return Decision.happened(event);
  }

  /** Nothing happened: a late answer, a repeat, or a command that makes no sense here. */
  default Decision<E, T> ignore() {
    return Decision.ignore();
  }
}
