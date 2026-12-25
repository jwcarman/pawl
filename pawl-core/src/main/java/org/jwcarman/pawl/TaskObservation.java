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

import io.micrometer.observation.transport.Kind;
import io.micrometer.observation.transport.ReceiverContext;
import java.util.Map;

/**
 * An attempt at a task, or its being abandoned.
 *
 * <p>It belongs to the trace that asked for it, unless it was put off. Then it has a trace of its
 * own, because one that waits for what is done tomorrow, and for whatever that asks for the day
 * after, may never end.
 */
final class TaskObservation extends ReceiverContext<Map<String, String>> {

  private final Map<String, String> origin;
  private final boolean putOff;

  TaskObservation(Map<String, String> origin, boolean putOff) {
    super(Map::get, Kind.CONSUMER);
    this.origin = origin;
    this.putOff = putOff;
    // All that a tracer goes by, if it is not told of links by PawlTracing.
    setCarrier(putOff ? Map.of() : origin);
  }

  /** The headers of the trace that asked for it, even if it does not belong to that. */
  Map<String, String> origin() {
    return origin;
  }

  boolean isPutOff() {
    return putOff;
  }
}
