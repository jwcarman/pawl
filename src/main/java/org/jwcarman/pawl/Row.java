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

import java.time.Instant;

/**
 * One effect owed.
 *
 * @param version the machine version that created it, which with {@code n} makes its key
 * @param actionableAt when it is next due: to start, to be presumed dead, or to be given up on
 */
public record Row<F>(
    String machineId,
    long version,
    int n,
    F effect,
    Status status,
    int attempts,
    Instant actionableAt,
    Instant deadline) {

  public enum Status {
    PENDING,
    RUNNING,
    PARKED
  }

  /** The same on every attempt: an idempotency key, and the address for a reply. */
  public String key() {
    return key(machineId, version, n);
  }

  static String key(String machineId, long version, int n) {
    return machineId + "#" + version + "." + n;
  }

  static String machineIdOf(String key) {
    int at = key.lastIndexOf('#');
    if (at < 0) {
      throw new IllegalArgumentException("not a key: " + key);
    }
    return key.substring(0, at);
  }

  Row<F> now(Status status, int attempts, Instant actionableAt) {
    return new Row<>(machineId, version, n, effect, status, attempts, actionableAt, deadline);
  }
}
