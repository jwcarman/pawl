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
import io.micrometer.observation.transport.SenderContext;
import java.util.Map;
import java.util.function.Supplier;

/** A reply, which belongs to the trace of whoever brings it and not to that of the question. */
final class ReplyObservation extends SenderContext<Map<String, String>> {

  private final Supplier<Map<String, String>> question;

  ReplyObservation(Supplier<Map<String, String>> question) {
    super(Map::put, Kind.PRODUCER);
    this.question = question;
  }

  /**
   * The headers of the trace that asked. Looks them up, so only for a tracer that will use them.
   */
  Map<String, String> question() {
    return question.get();
  }
}
