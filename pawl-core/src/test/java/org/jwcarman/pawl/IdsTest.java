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

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class IdsTest {

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = {"", " ", "a\0b", "a\nb"})
  void what_a_database_could_not_keep_is_not_an_id(String id) {
    assertThat(Ids.isValid(id)).isFalse();
  }

  @ParameterizedTest
  @ValueSource(strings = {"a", "order 7/β"})
  void almost_anything_else_is(String id) {
    assertThat(Ids.isValid(id)).isTrue();
  }

  @Test
  void there_is_a_longest() {
    assertThat(Ids.isValid("a".repeat(200))).isTrue();
    assertThat(Ids.isValid("a".repeat(201))).isFalse();
  }
}
