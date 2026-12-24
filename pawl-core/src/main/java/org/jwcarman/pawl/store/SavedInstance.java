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

import java.util.List;
import java.util.Optional;

/**
 * An instance as it is kept, without its events.
 *
 * @param events how many events it has
 * @param state the last state saved, if one has been
 * @param tasks those that are not over, by when they were created and then by position
 */
public record SavedInstance(int events, Optional<SavedState> state, List<SavedTask> tasks) {

  /** One that nothing has happened to. */
  public static final SavedInstance EMPTY = new SavedInstance(0, Optional.empty(), List.of());

  public SavedInstance {
    tasks = List.copyOf(tasks);
  }
}
