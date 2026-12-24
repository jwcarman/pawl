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

import java.util.Arrays;
import java.util.Objects;

/**
 * A state, kept so that the events before it need not be replayed.
 *
 * @param revision of the application's rules that led to it. Kept as given: what it means is not
 *     the store's business.
 * @param events how many events led to it
 */
public record SavedState(int revision, int events, byte[] body) {

  @Override
  public boolean equals(Object other) {
    return other instanceof SavedState(var itsRevision, var itsEvents, var itsBody)
        && revision == itsRevision
        && events == itsEvents
        && Arrays.equals(body, itsBody);
  }

  @Override
  public int hashCode() {
    return Objects.hash(revision, events, Arrays.hashCode(body));
  }

  /** Says how long the body is and not what is in it, which may be private. */
  @Override
  public String toString() {
    return "SavedState["
        + "revision="
        + revision
        + ", "
        + "events="
        + events
        + ", "
        + "body="
        + body.length
        + " bytes"
        + "]";
  }
}
