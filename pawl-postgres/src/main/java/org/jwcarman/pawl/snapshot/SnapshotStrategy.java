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
package org.jwcarman.pawl.snapshot;

import java.util.function.Predicate;

/**
 * When to save the state, so that later steps need not apply the events before it again. This
 * changes how fast a state machine is and never what it does.
 */
@FunctionalInterface
public interface SnapshotStrategy<S> {

  /**
   * @param state the state a step has just led to
   * @param eventsSinceLast how many events there have been since a state was last saved
   */
  boolean shouldSnapshot(S state, int eventsSinceLast);

  /** The default: a step never applies anything again. */
  static <S> SnapshotStrategy<S> everyStep() {
    return (state, eventsSinceLast) -> true;
  }

  /** For a state that is large beside its events. A step applies fewer than this many again. */
  static <S> SnapshotStrategy<S> every(int events) {
    if (events < 1) {
      throw new IllegalArgumentException("a snapshot needs at least one event");
    }
    return (state, eventsSinceLast) -> eventsSinceLast >= events;
  }

  /** For instances that keep coming back to rest. One that does not will slow down as it ages. */
  static <S> SnapshotStrategy<S> when(Predicate<? super S> state) {
    return (reached, eventsSinceLast) -> state.test(reached);
  }
}
