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
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Where what has happened to an instance leaves it: the state it starts in, and the state each
 * event leads to.
 *
 * <p>Both must be pure: no I/O, no clocks and no randomness. They are called again for old events,
 * each time a state is rebuilt, and must give the same answer.
 *
 * @param <S> states
 * @param <E> events: the facts that are recorded, named in the past tense
 */
public interface Projection<S, E> {

  /**
   * The state of an instance to which nothing has happened.
   *
   * @param instanceId whose it is, for a state that wants to know
   */
  S initial(String instanceId);

  /** The state an event leads to. */
  S apply(S state, E event);

  /** One made of two functions, such as a constructor and a method of the state itself. */
  static <S, E> Projection<S, E> of(
      Function<String, ? extends S> initial, BiFunction<? super S, ? super E, ? extends S> apply) {
    Objects.requireNonNull(initial, "initial must not be null");
    Objects.requireNonNull(apply, "apply must not be null");
    return new Projection<>() {
      @Override
      public S initial(String instanceId) {
        return initial.apply(instanceId);
      }

      @Override
      public S apply(S state, E event) {
        return apply.apply(state, event);
      }
    };
  }
}
