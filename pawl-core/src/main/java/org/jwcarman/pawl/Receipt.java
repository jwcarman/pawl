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

import java.util.List;

/**
 * What became of a command.
 *
 * <p>Inside the caller's transaction none of it is committed yet, and if the caller does not commit
 * it never happened.
 *
 * @param <S> states
 * @param <E> events
 */
public sealed interface Receipt<S, E> {

  /** Where the command left the instance, or found it if it was ignored. */
  S state();

  /** What the command made happen, oldest first. None if it was ignored. */
  List<Recorded<E>> events();

  /**
   * Something happened.
   *
   * @param events all that came of the command, which can be more than it asked for
   */
  record Accepted<S, E>(S state, List<Recorded<E>> events) implements Receipt<S, E> {
    public Accepted {
      events = List.copyOf(events);
    }
  }

  /**
   * Nothing changed. The state machine had no use for the command, or it was a reply to a task that
   * is over, was never attempted, or does not belong to that instance.
   */
  record Ignored<S, E>(S state) implements Receipt<S, E> {
    @Override
    public List<Recorded<E>> events() {
      return List.of();
    }
  }
}
