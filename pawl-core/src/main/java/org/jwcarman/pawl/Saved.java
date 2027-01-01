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

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * One thing that Pawl saves: where it belongs, and not what is in it. {@link Pawl#encryption} is
 * given one each time, so that what was encrypted for one place is refused in any other.
 */
public sealed interface Saved {

  /** The name of its state machine. */
  String stateMachine();

  /** The id of the instance it belongs to. */
  String instanceId();

  /** What took the instance to this version. The first takes it to version one. */
  record Event(String stateMachine, String instanceId, int version) implements Saved {}

  /**
   * Where the instance was at this version: what everything up to and including that event led to.
   */
  record Snapshot(String stateMachine, String instanceId, int version) implements Saved {}

  /** What the instance asked to have done. */
  record Task(String stateMachine, String instanceId, String taskId) implements Saved {}

  /**
   * All of this in bytes, for encryption to check. No two things that Pawl saves have the same
   * bytes. They will never change, because what was encrypted with them is only read with them.
   */
  default byte[] toBytes() {
    return switch (this) {
      case Event(var machine, var id, var version) ->
          joined(bytes("pawl.event"), bytes(machine), bytes(id), bytes(version));
      case Snapshot(var machine, var id, var version) ->
          joined(bytes("pawl.snapshot"), bytes(machine), bytes(id), bytes(version));
      case Task(var machine, var id, var task) ->
          joined(bytes("pawl.task"), bytes(machine), bytes(id), bytes(task));
    };
  }

  private static byte[] bytes(String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }

  private static byte[] bytes(long version) {
    return ByteBuffer.allocate(Long.BYTES).putLong(version).array();
  }

  /** Each after its length, or "a" and "bc" would be the same as "ab" and "c". */
  private static byte[] joined(byte[]... parts) {
    var joined = new ByteArrayOutputStream();
    for (byte[] part : parts) {
      joined.writeBytes(ByteBuffer.allocate(Integer.BYTES).putInt(part.length).array());
      joined.writeBytes(part);
    }
    return joined.toByteArray();
  }
}
