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
package org.jwcarman.pawl.store;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * What working out a change came to.
 *
 * @param result handed back to whoever asked for the change
 * @param write what to write, all of it or none. Empty when there is nothing to.
 */
public record Change<R>(R result, Optional<Write> write) {

  /**
   * @param happened events to add after those already there
   * @param state replaces the last one saved. When empty, that one stays. There is only a new one
   *     when something has happened.
   * @param created tasks to add
   * @param answered what becomes of the task the change was given. When empty, it stays as it is. A
   *     store refuses one if there was no task, with {@link IllegalArgumentException}.
   */
  public record Write(
      List<SavedEvent> happened,
      Optional<SavedState> state,
      List<SavedTask> created,
      Optional<Fate> answered) {

    public Write {
      happened = List.copyOf(happened);
      created = List.copyOf(created);
      if (happened.isEmpty() && state.isPresent()) {
        throw new IllegalArgumentException("a new state must be explained by an event");
      }
    }
  }

  /** What becomes of a task. */
  public sealed interface Fate {

    /** It is not over, and this is how far it has got. */
    record Progressed(SavedTask.Progress progress) implements Fate {}

    /** Nothing more is wanted of it, so it is removed. */
    record Over() implements Fate {}

    /**
     * Over too, but how it ended is kept for {@link Store#ending} until a moment that is still to
     * come. Nothing else of it need be.
     */
    record Remembered(Ending ending, Instant until) implements Fate {}
  }
}
