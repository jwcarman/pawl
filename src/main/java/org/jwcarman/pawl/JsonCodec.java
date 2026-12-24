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

import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.json.JsonMapper;

/** JSON for a type that is only known once the application is running. */
record JsonCodec<X>(JsonMapper mapper, JavaType type) implements Codec<X> {

  @Override
  public byte[] encode(X value) {
    // Written as the declared type, or a sealed one would not say which of its kinds this is.
    return mapper.writerFor(type).writeValueAsBytes(value);
  }

  @Override
  public X decode(byte[] json) {
    try {
      return mapper.readValue(json, type);
    } catch (JacksonException e) {
      throw new InvalidPayloadException("not a readable " + type.toCanonical(), e);
    }
  }
}
