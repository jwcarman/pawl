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
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Stream;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.codec.InvalidValueException;
import org.jwcarman.specular.TypeRef;
import tools.jackson.core.JacksonException;
import tools.jackson.core.TokenStreamLocation;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.SerializationContext;
import tools.jackson.databind.deser.AbstractDeserializer;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.jsontype.TypeSerializer;

/**
 * JSON for a type that is only known once the application is running.
 *
 * <p>Jackson's messages quote the data, which may be private. So the message of what this throws
 * says only what went wrong and where, and Jackson's own exception is the cause.
 */
record JsonCodec<X>(JsonMapper mapper, JavaType type) implements Codec<X> {

  /**
   * A codec for something an application will want back, so a type that Jackson would write but
   * could not read again is refused now.
   *
   * @param what its values are, for the message
   * @param declared what the application says they are, if it says
   */
  static <X> JsonCodec<X> saving(String what, JsonMapper mapper, Optional<TypeRef<?>> declared) {
    TypeRef<?> known =
        declared
            .filter(type -> !isVague(type))
            .orElseThrow(() ->
                new IllegalArgumentException(
                    "cannot tell the type of the "
                        + what
                        + ": name it where the class is declared, or fill it in with a subclass, as in"
                        + " new Rules<Order>() {}"));
    JavaType type = mapper.constructType(known.type());
    requireEachKindToSayWhichItIs(what, mapper, type);
    return new JsonCodec<>(mapper, type);
  }

  /** Whether any part of it could be anything at all, so nobody could say how to read it back. */
  private static boolean isVague(TypeRef<?> type) {
    return type.type() == Object.class
        || type.isRaw()
        || type.isTypeVariable()
        || Stream.of(
                type.componentType().stream(),
                type.typeArguments().stream(),
                type.upperBounds().stream())
            .flatMap(Function.identity())
            .anyMatch(JsonCodec::isVague);
  }

  private static void requireEachKindToSayWhichItIs(String what, JsonMapper mapper, JavaType type) {
    SerializationContext context = mapper._serializationContext();
    TypeSerializer kinds = context.findTypeSerializer(type);
    if (kinds == null) {
      if (type.getRawClass().isSealed() || cannotBeCreated(mapper, type)) {
        throw new IllegalArgumentException(
            "nothing would say which kind of "
                + type.getRawClass().getName()
                + " each of the "
                + what
                + " is: it must be sealed, and annotated with"
                + " @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)");
      }
      return;
    }
    // Jackson can also tell kinds apart by their properties, and then there are no names to clash.
    if (kinds.getTypeIdResolver() != null) {
      Map<String, Class<?>> names = new HashMap<>();
      members(type.getRawClass())
          .forEach(member -> {
            String name = kinds.getTypeIdResolver().idFromValueAndType(context, null, member);
            Class<?> other = names.putIfAbsent(name, member);
            if (other != null && other != member) {
              throw new IllegalArgumentException(
                  "%s and %s would both be saved as %s: rename one, or give it a @JsonTypeName"
                      .formatted(other.getName(), member.getName(), name));
            }
          });
    }
  }

  /** An interface or an abstract class, unless Jackson has been told or knows what to make. */
  private static boolean cannotBeCreated(JsonMapper mapper, JavaType type) {
    return mapper._deserializationContext().findRootValueDeserializer(type)
        instanceof AbstractDeserializer;
  }

  private static Stream<Class<?>> members(Class<?> type) {
    return type.isSealed()
        ? Arrays.stream(type.getPermittedSubclasses()).flatMap(JsonCodec::members)
        : Stream.of(type);
  }

  @Override
  public byte[] encode(X value) {
    try {
      // Written as the declared type, or a sealed one would not say which of its kinds this is.
      return mapper.writerFor(type).writeValueAsBytes(value);
    } catch (JacksonException e) {
      throw new InvalidValueException("could not write a " + problem(e), e);
    }
  }

  @Override
  public X decode(byte[] json) {
    try {
      return mapper.readValue(json, type);
    } catch (JacksonException e) {
      throw new InvalidPayloadException("could not read a " + problem(e), e);
    }
  }

  private String problem(JacksonException e) {
    String what = type.toCanonical() + ": " + e.getClass().getSimpleName();
    TokenStreamLocation where = e.getLocation();
    return where == null
        ? what
        : what + " at line " + where.getLineNr() + ", column " + where.getColumnNr();
  }
}
