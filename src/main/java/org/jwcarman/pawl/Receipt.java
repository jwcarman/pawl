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

/** What became of a command. */
public enum Receipt {
  /** The state machine recorded something. */
  ACCEPTED,

  /**
   * Nothing changed. The state machine had no use for the command, or it was a reply to a task that
   * is over, was never attempted, or does not belong to that instance.
   */
  IGNORED
}
