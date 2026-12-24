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
 * A durable state machine: what a command means in a state, and what a fact does to it.
 *
 * <p>Nothing here may do I/O, read a clock or be random. The events are the record. The state is
 * saved beside them so a step need not replay them, and is rebuilt whenever it cannot be used.
 *
 * @param <S> state
 * @param <C> commands: requests from outside, and news of finished effects
 * @param <E> events: the facts that are stored
 * @param <F> effects: work owed to the outside world
 */
public interface Machine<S, C, E, F> {

  S initial();

  S apply(S state, E event);

  /**
   * What a command means in a state.
   *
   * @param now the moment this step happens. The only clock there is: compare it, or keep it in an
   *     event. The events and the work of one decision all share it.
   */
  Decision<E, F> decide(S state, C command, Instant now);

  /** Something happened. Chain the work it leaves owing. */
  default Decision<E, F> happened(E event) {
    return new Decision<>(List.of(event), List.of(), List.of());
  }

  /** Nothing happened: a late answer, a repeat, or a command that makes no sense here. */
  default Decision<E, F> ignore() {
    return new Decision<>(List.of(), List.of(), List.of());
  }

  /**
   * Raise this when {@link #apply} or the shape of the state changes, so states saved by the old
   * code are rebuilt from their events rather than believed.
   */
  default int revision() {
    return 1;
  }

  default S replay(List<E> events) {
    S state = initial();
    for (E event : events) {
      state = apply(state, event);
    }
    return state;
  }
}
