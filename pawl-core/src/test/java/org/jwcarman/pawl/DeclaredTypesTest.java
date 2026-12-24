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

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class DeclaredTypesTest {

  interface Pair<A, B> {}

  interface Swapped<X, Y> extends Pair<Y, X> {}

  static class Settled implements Pair<String, Map<String, List<Integer>>> {}

  static class Half<X> implements Swapped<X, String> {}

  static class Whole extends Half<Integer> {}

  static class Arrays<X> implements Pair<X[], String[]> {}

  static class Wildcards<X> implements Pair<List<? super X>, List<? extends Number>> {}

  static class Outer<X> {
    class Inner {}

    class Nested implements Pair<X, String> {}
  }

  static class Owned<X> implements Pair<Outer<X>.Inner, String> {}

  @Test
  void types_written_out_in_full_are_known() {
    assertThat(DeclaredTypes.unknown(Settled.class, Pair.class)).isEmpty();
  }

  @Test
  void a_variable_is_followed_to_where_it_ends_up() {
    assertThat(DeclaredTypes.unknown(Half.class, Pair.class)).containsExactly(1);
  }

  @Test
  void a_subclass_can_fill_one_in() {
    assertThat(DeclaredTypes.unknown(Whole.class, Pair.class)).isEmpty();
  }

  @Test
  void a_variable_is_found_wherever_it_hides() {
    assertThat(DeclaredTypes.unknown(Arrays.class, Pair.class)).containsExactly(0);
    assertThat(DeclaredTypes.unknown(Wildcards.class, Pair.class)).containsExactly(0);
    assertThat(DeclaredTypes.unknown(Owned.class, Pair.class)).containsExactly(0);
    assertThat(DeclaredTypes.unknown(Outer.Nested.class, Pair.class)).containsExactly(0);
  }

  @Test
  void a_type_that_is_something_else_is_refused() {
    assertThatIllegalArgumentException()
        .isThrownBy(() -> DeclaredTypes.unknown(String.class, Pair.class))
        .withMessageContaining("is not a");
  }
}
