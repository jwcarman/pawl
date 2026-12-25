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

/** Somewhere that state machines can be kept. Each has a {@link Store} of its own. */
@FunctionalInterface
public interface Storage {

  /**
   * What is kept for one state machine. Every store opened with the same name, on any server, sees
   * the same instances, and none sees another name's.
   *
   * @param stateMachine 1 to 200 characters, with no control characters
   */
  Store open(String stateMachine);
}
