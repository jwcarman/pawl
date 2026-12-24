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
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * What working out a change came to.
 *
 * @param result handed back to whoever asked for the change
 * @param write what to write, all of it or none. Empty when there is nothing to.
 */
public record Change<R>(R result, Optional<Write> write) {

  /**
   * @param happened events to add after those already there
   * @param state replaces the last one saved. When empty, that one stays.
   * @param created tasks to add
   * @param progressed tasks to update, by id
   * @param over ids of the tasks to remove
   */
  public record Write(
      List<SavedEvent> happened,
      Optional<SavedState> state,
      List<SavedTask> created,
      Map<UUID, SavedTask.Progress> progressed,
      List<UUID> over) {

    public Write {
      happened = List.copyOf(happened);
      created = List.copyOf(created);
      progressed = Map.copyOf(progressed);
      over = List.copyOf(over);
    }
  }
}
