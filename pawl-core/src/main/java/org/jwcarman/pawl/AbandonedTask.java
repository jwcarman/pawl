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

import java.util.Arrays;
import java.util.Objects;

/** A task that will not be tried again, and why. The work may have been done all the same. */
public sealed interface AbandonedTask<T> {

  /** It is known which task it was, which is often all that matters. */
  sealed interface Known<T> extends AbandonedTask<T> {
    T task();
  }

  /** The last attempt failed. */
  record Failed<T>(T task, Exception cause) implements Known<T> {}

  /** The last attempt never reported back. */
  record Lost<T>(T task) implements Known<T> {}

  /** The deadline passed first: queued, running, between attempts or waiting for a reply. */
  record Expired<T>(T task) implements Known<T> {}

  /**
   * The deadline passed and the saved task still could not be read, so nobody knows what it was. It
   * waits that long because a newer version of the application may be able to read it.
   *
   * @param body the task as it was saved
   */
  record Unreadable<T>(String instanceId, byte[] body, Exception cause)
      implements AbandonedTask<T> {

    @Override
    public boolean equals(Object other) {
      return other instanceof Unreadable<?>(var itsInstanceId, var itsBody, var itsCause)
          && instanceId.equals(itsInstanceId)
          && Arrays.equals(body, itsBody)
          && cause.equals(itsCause);
    }

    @Override
    public int hashCode() {
      return Objects.hash(instanceId, Arrays.hashCode(body), cause);
    }

    /** Says how long the body is and not what is in it, which may be private. */
    @Override
    public String toString() {
      return "Unreadable["
          + "instanceId="
          + instanceId
          + ", "
          + "body="
          + body.length
          + " bytes"
          + ", "
          + "cause="
          + cause
          + "]";
    }
  }
}
