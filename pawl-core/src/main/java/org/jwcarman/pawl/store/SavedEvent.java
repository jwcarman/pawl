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
import java.util.Arrays;
import java.util.Objects;

/** An event and when it happened. */
public record SavedEvent(Instant at, byte[] body) {

  @Override
  public boolean equals(Object other) {
    return other instanceof SavedEvent(var itsAt, var itsBody)
        && at.equals(itsAt)
        && Arrays.equals(body, itsBody);
  }

  @Override
  public int hashCode() {
    return Objects.hash(at, Arrays.hashCode(body));
  }

  /** Says how long the body is and not what is in it, which may be private. */
  @Override
  public String toString() {
    return "SavedEvent[" + "at=" + at + ", " + "body=" + body.length + " bytes" + "]";
  }
}
