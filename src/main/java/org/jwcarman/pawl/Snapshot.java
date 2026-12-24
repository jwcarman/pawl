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

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * A machine as it stands: the last state saved, and what it still owes. Its events are read
 * separately, because a step only needs those since that state was saved.
 *
 * @param version goes up by one with every change
 * @param events how many events it has
 * @param saved empty when there is none that this revision of the machine can use
 */
public record Snapshot<S, F>(
    String machineId,
    long version,
    int events,
    Optional<Saved<S>> saved,
    Map<String, Row<F>> rows) {

  /**
   * @param events how many events led to this state
   */
  public record Saved<S>(S state, int events) {}

  public Snapshot {
    rows = Collections.unmodifiableMap(new LinkedHashMap<>(rows));
  }

  public static <S, F> Snapshot<S, F> empty(String machineId) {
    return new Snapshot<>(machineId, 0, 0, Optional.empty(), Map.of());
  }
}
