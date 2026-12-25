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

/** What may name an instance or a state machine. */
final class Ids {

  private static final int LONGEST = 200;

  private Ids() {}

  static void requireValid(String what, String id) {
    if (!isValid(id)) {
      throw new IllegalArgumentException(
          what
              + " must be 1 to "
              + LONGEST
              + " characters, not blank, and with no control characters");
    }
  }

  static boolean isValid(String id) {
    // They end up in logs, where a line break could forge a line, and Postgres cannot store a null.
    return id != null
        && !id.isBlank()
        && id.length() <= LONGEST
        && id.chars().noneMatch(Character::isISOControl);
  }
}
