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

/**
 * A state that knows what each command means in it. Extend this with a sealed interface, and make
 * each state a record that implements that. A state that does not override {@link #decide} ignores
 * everything, which is what a finished one should do.
 *
 * <p>The rules are those of {@link Machine}: no I/O, no clocks and no randomness.
 *
 * @param <S> the sealed interface itself
 * @param <C> commands: requests from outside, and news of finished effects
 * @param <F> effects: work owed to the outside world
 */
public interface FlowState<S extends FlowState<S, C, F>, C, F> {

  /**
   * What a command means in this state.
   *
   * @param now the moment this step happens, and the only clock there is
   */
  default Decision<S, F> decide(C command, Instant now) {
    return ignore();
  }

  /** The machine is now in this state. Chain the work that leaves owing. */
  default Decision<S, F> become(S next) {
    return new Decision<>(List.of(next), List.of(), List.of());
  }

  /** Nothing happened: a late answer, a repeat, or a command that makes no sense here. */
  default Decision<S, F> ignore() {
    return new Decision<>(List.of(), List.of(), List.of());
  }
}
