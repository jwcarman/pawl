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
 * A machine written as "when this happens, become that and do this". The simplest kind to write,
 * and the one to start with.
 *
 * <p>There are no events to define: what is recorded is each state the machine has been in. So the
 * states are the record, and stored ones must stay readable as the code changes. Implement {@link
 * Machine} directly when the state is large, or when what happened matters apart from where it led.
 *
 * <p>The suggested way to write one is to let each state decide for itself: have the states
 * implement {@link FlowState} and use {@link #startingAt}. Implementing this interface instead,
 * with one {@code decide} for every state, suits a small machine or one whose decisions need
 * something from outside.
 *
 * @param <S> states
 * @param <C> commands: requests from outside, and news of finished effects
 * @param <F> effects: work owed to the outside world
 */
public interface Flow<S, C, F> extends Machine<S, C, S, F> {

  @Override
  default S apply(S from, S to) {
    return to;
  }

  /** The machine is now in this state. Chain the work that leaves owing. */
  default Decision<S, F> become(S next) {
    return happened(next);
  }

  /** A flow whose states decide for themselves. */
  static <S extends FlowState<S, C, F>, C, F> Flow<S, C, F> startingAt(S initial) {
    return new Flow<>() {
      @Override
      public S initial() {
        return initial;
      }

      @Override
      public Decision<S, F> decide(S state, C command, Instant now) {
        return state.decide(command, now);
      }
    };
  }
}
