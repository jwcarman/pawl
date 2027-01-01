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

import java.util.Objects;
import org.jwcarman.codec.BoundCodecFactory;
import org.jwcarman.codec.CodecFactory;
import org.jwcarman.pawl.store.Backend;
import org.jwcarman.specular.TypeRef;

/**
 * What is settled about a state machine before anything in it is: its name, and where it is kept.
 */
record Basis(
    String name,
    Backend backend,
    CodecFactory codecs,
    BoundCodecFactory<? super Saved, byte[]> encryption,
    Surroundings surroundings) {

  /**
   * What a class is, if that says all there is to know. What is in a {@code List} it does not, and
   * then nobody could read one back.
   *
   * @param what its values are, for a message
   */
  static <X> TypeRef<X> whole(String what, Class<X> type) {
    Objects.requireNonNull(type, () -> "the type of the " + what + " must not be null");
    if (type.getTypeParameters().length > 0) {
      throw new IllegalArgumentException(
          type.getName()
              + " does not say what is in it, so the "
              + what
              + " could not be read back: give a TypeRef, as in new TypeRef<"
              + type.getSimpleName()
              + "<...>>() {}");
    }
    return TypeRef.of(type);
  }

  /**
   * @param what its values are, for a message
   */
  <R extends Saved, X> BoundCodecFactory<R, X> codec(String what, TypeRef<X> type) {
    Objects.requireNonNull(type, () -> "the type of the " + what + " must not be null");
    BoundCodecFactory<R, X> bound = codecs.create(type).andThenBound(encryption);
    return surroundings.testable() ? saved -> new CheckedCodec<>(what, bound.create(saved)) : bound;
  }
}
