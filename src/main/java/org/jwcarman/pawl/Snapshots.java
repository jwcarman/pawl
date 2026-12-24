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

import java.util.function.Predicate;

/**
 * When to save the state, so that later steps need not replay the events before it. This changes
 * how fast a machine is and never what it does.
 */
@FunctionalInterface
public interface Snapshots<S> {

  /**
   * @param state the state a step has just led to
   * @param unsaved how many events there have been since the last snapshot
   */
  boolean save(S state, int unsaved);

  /** The default: a step never replays anything. */
  static <S> Snapshots<S> everyStep() {
    return (state, unsaved) -> true;
  }

  /** For a state that is large beside its events. A step replays fewer than this many. */
  static <S> Snapshots<S> every(int events) {
    if (events < 1) {
      throw new IllegalArgumentException("a snapshot needs at least one event");
    }
    return (state, unsaved) -> unsaved >= events;
  }

  /** For a machine that keeps coming back to rest. One that does not will slow down as it ages. */
  static <S> Snapshots<S> when(Predicate<? super S> state) {
    return (reached, unsaved) -> state.test(reached);
  }
}
