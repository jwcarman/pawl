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

import java.util.Optional;

/**
 * An instance as it stands. Its events are read separately, because a step only needs those since
 * the state was saved.
 *
 * @param events how many events it has
 * @param saved the last state saved. Empty when there is none that this revision can use.
 */
record Snapshot<S>(String instanceId, int events, Optional<Saved<S>> saved) {

  /**
   * @param events how many events led to this state
   */
  record Saved<S>(S state, int events) {}
}
