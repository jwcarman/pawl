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

/** Leaves every question to the state itself. */
record SmartStateDecider<S extends SmartState<S, C, E, T>, C, E, T>(S initial)
    implements Decider<S, C, E, T> {

  @Override
  public Decision<E, T> decide(S state, C command, Instant now) {
    return state.decide(command, now);
  }

  @Override
  public S apply(S state, E event) {
    return state.apply(event);
  }
}
