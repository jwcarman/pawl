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

import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatNoException;

import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RoundTripTest {

  sealed interface Shape {
    record Circle(int radius) implements Shape {}

    sealed interface Polygon extends Shape {
      record Square(int side) implements Polygon {}
    }
  }

  private static final Shape CIRCLE = new Shape.Circle(1);
  private static final Shape SQUARE = new Shape.Polygon.Square(2);

  /** Remembers a circle's radius, and forgets a square's side. */
  private static final Codec<Shape> SHAPES =
      new Codec<>() {
        @Override
        public byte[] encode(Shape shape) {
          return switch (shape) {
            case Shape.Circle(int radius) -> new byte[] {'c', (byte) radius};
            case Shape.Polygon.Square(int _) -> new byte[] {'s', 0};
          };
        }

        @Override
        public Shape decode(byte[] bytes) {
          return bytes[0] == 'c' ? new Shape.Circle(bytes[1]) : new Shape.Polygon.Square(bytes[1]);
        }
      };

  private static final Codec<String> TEXT =
      new Codec<>() {
        @Override
        public byte[] encode(String text) {
          return text.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String decode(byte[] bytes) {
          if (bytes.length == 0) {
            throw new InvalidPayloadException("nothing there");
          }
          return new String(bytes, StandardCharsets.UTF_8);
        }
      };

  @Test
  void passes_when_everything_comes_back() {
    List<Shape> examples = List.of(CIRCLE, new Shape.Polygon.Square(0));
    assertThatNoException().isThrownBy(() -> RoundTrip.check(Shape.class, SHAPES, examples));
    List<String> words = List.of("a", "b");
    assertThatNoException().isThrownBy(() -> RoundTrip.check(String.class, TEXT, words));
  }

  @Test
  void says_what_came_back_different() {
    List<Shape> examples = List.of(CIRCLE, SQUARE);
    assertThatExceptionOfType(AssertionError.class)
        .isThrownBy(() -> RoundTrip.check(Shape.class, SHAPES, examples))
        .withMessage("Square[side=2] came back as Square[side=0]");
  }

  @Test
  void says_what_could_not_be_read() {
    List<String> words = List.of("a", "");
    assertThatExceptionOfType(AssertionError.class)
        .isThrownBy(() -> RoundTrip.check(String.class, TEXT, words))
        .withMessageContaining("cannot be saved and read back")
        .withCauseInstanceOf(InvalidPayloadException.class);
  }

  @Test
  void says_which_kind_has_no_example() {
    List<Shape> examples = List.of(CIRCLE);
    assertThatExceptionOfType(AssertionError.class)
        .isThrownBy(() -> RoundTrip.check(Shape.class, SHAPES, examples))
        .withMessage("no example of " + Shape.Polygon.Square.class.getName());
  }

  @Test
  void needs_something_to_try() {
    List<String> none = List.of();
    assertThatExceptionOfType(AssertionError.class)
        .isThrownBy(() -> RoundTrip.check(String.class, TEXT, none))
        .withMessage("no examples of java.lang.String");
  }
}
