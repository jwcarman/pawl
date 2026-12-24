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
package org.jwcarman.pawl.test;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.CodecException;

/**
 * Checks that whatever a state machine saves can be read back, for one that is given codecs of its
 * own. Nothing can tell that from a codec alone, so it takes examples, and says when a kind has
 * none.
 */
public final class RoundTrip {

  private RoundTrip() {}

  /**
   * Writes and reads each example, which must come back equal to what it was.
   *
   * @param type what the codec is for. If it is sealed there must be an example of each of its
   *     kinds, so a kind that is added later cannot be forgotten.
   * @throws AssertionError if anything does not come back, or has no example
   */
  public static <X> void check(Class<X> type, Codec<X> codec, List<? extends X> examples) {
    if (examples.isEmpty()) {
      throw new AssertionError("no examples of " + type.getName());
    }
    List<String> missing =
        kinds(type)
            .filter(kind -> type.isSealed() && examples.stream().noneMatch(kind::isInstance))
            .map(Class::getName)
            .toList();
    if (!missing.isEmpty()) {
      throw new AssertionError("no example of " + String.join(", ", missing));
    }
    for (X example : examples) {
      X again = tried(codec, example);
      if (!example.equals(again)) {
        throw new AssertionError(example + " came back as " + again);
      }
    }
  }

  private static <X> X tried(Codec<X> codec, X example) {
    try {
      return codec.decode(codec.encode(example));
    } catch (CodecException e) {
      throw new AssertionError(example + " cannot be saved and read back", e);
    }
  }

  private static Stream<Class<?>> kinds(Class<?> type) {
    return type.isSealed()
        ? Arrays.stream(type.getPermittedSubclasses()).flatMap(RoundTrip::kinds)
        : Stream.of(type);
  }
}
