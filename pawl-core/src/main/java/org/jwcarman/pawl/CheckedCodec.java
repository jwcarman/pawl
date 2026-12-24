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
import org.jwcarman.codec.CodecException;

/**
 * Reads back whatever it writes, to find out in a test what would otherwise come to light later.
 */
record CheckedCodec<X>(String what, Codec<X> codec) implements Codec<X> {

  @Override
  public byte[] encode(X value) {
    byte[] written = codec.encode(value);
    X again;
    try {
      again = codec.decode(written);
    } catch (CodecException e) {
      throw new AssertionError(what + " cannot be read back once saved: " + value, e);
    }
    if (!value.equals(again)) {
      throw new AssertionError(what + " are saved as " + value + " but read back as " + again);
    }
    return written;
  }

  @Override
  public X decode(byte[] written) {
    return codec.decode(written);
  }
}
