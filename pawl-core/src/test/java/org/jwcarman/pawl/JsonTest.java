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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class JsonTest {

  sealed interface Shape {
    record Circle(double radius) implements Shape {}

    record Group(List<Shape> shapes, Map<String, Shape> named, Optional<Shape> maybe)
        implements Shape {}

    sealed interface Polygon extends Shape {
      record Square(double side) implements Polygon {}
    }

    enum Nothing implements Shape {
      NOTHING
    }
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "kind")
  @JsonSubTypes(@JsonSubTypes.Type(value = Animal.Cat.class, name = "cat"))
  sealed interface Animal {
    record Cat(String name) implements Animal {}
  }

  sealed interface Clash {
    sealed interface One extends Clash {
      record Same() implements One {}
    }

    sealed interface Two extends Clash {
      record Same() implements Two {}
    }
  }

  private static final JsonMapper MAPPER = SealedTypes.taughtTo(JsonMapper.builder().build());

  private static <X> JsonCodec<X> codec(Class<? super X> type) {
    return new JsonCodec<>(MAPPER, MAPPER.constructType(type));
  }

  @Test
  void sealed_types_need_no_annotations() {
    JsonCodec<Shape> shapes = codec(Shape.class);
    Shape circle = new Shape.Circle(1.5);
    Shape square = new Shape.Polygon.Square(2);
    Shape group =
        new Shape.Group(
            List.of(circle, square, Shape.Nothing.NOTHING),
            Map.of("best", square),
            Optional.of(circle));
    assertThat(shapes.decode(shapes.encode(group))).isEqualTo(group);
    assertThat(new String(shapes.encode(circle), StandardCharsets.UTF_8))
        .isEqualTo("{\"@type\":\"Circle\",\"radius\":1.5}");
  }

  @Test
  void annotated_types_are_written_as_annotated() {
    JsonCodec<Animal> animals = codec(Animal.class);
    Animal cat = new Animal.Cat("tom");
    assertThat(new String(animals.encode(cat), StandardCharsets.UTF_8))
        .isEqualTo("{\"kind\":\"cat\",\"name\":\"tom\"}");
    assertThat(animals.decode(animals.encode(cat))).isEqualTo(cat);
  }

  @Test
  void ordinary_types_are_untouched() {
    JsonCodec<String> strings = codec(String.class);
    assertThat(new String(strings.encode("a"), StandardCharsets.UTF_8)).isEqualTo("\"a\"");
  }

  @Test
  void two_kinds_saved_under_one_name_are_refused() {
    assertThatIllegalArgumentException()
        .isThrownBy(() -> SealedTypes.requireDistinctNames(Clash.class))
        .withMessageContaining("Same");
  }

  @Test
  void a_decider_must_say_what_its_types_are() {
    Pawl pawl =
        Pawl.on(name -> {
          throw new AssertionError("refused before anything is opened");
        });
    Decider<String, String, String, String> vague = new Vague<>("");
    assertThatIllegalArgumentException()
        .isThrownBy(() -> pawl.stateMachine("vague", vague))
        .withMessageContaining("cannot tell the type of the states");
  }

  private record Vague<X>(X initial) implements Decider<X, X, X, X> {
    @Override
    public Decision<X, X> decide(X state, X command, Instant now) {
      return happened(command);
    }

    @Override
    public X apply(X state, X event) {
      return event;
    }
  }
}
