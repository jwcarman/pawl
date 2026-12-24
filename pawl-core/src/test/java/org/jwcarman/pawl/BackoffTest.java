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

import java.time.Duration;
import java.util.Random;
import java.util.random.RandomGenerator;
import java.util.stream.IntStream;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class BackoffTest {

  private static final Duration SECOND = Duration.ofSeconds(1);

  /** Shortens nothing. */
  private static final RandomGenerator NONE = () -> 0;

  @Test
  void doubles_up_to_a_minute() {
    Backoff backoff = Backoff.doubling(SECOND);
    assertThat(IntStream.rangeClosed(1, 8).mapToObj(n -> backoff.pauseAfter(n, NONE).toSeconds()))
        .containsExactly(1L, 2L, 4L, 8L, 16L, 32L, 60L, 60L);
  }

  @Test
  void a_fixed_pause_stays_the_same() {
    Backoff backoff = Backoff.fixed(SECOND);
    assertThat(backoff.pauseAfter(1, NONE)).isEqualTo(SECOND);
    assertThat(backoff.pauseAfter(50, NONE)).isEqualTo(SECOND);
  }

  @Test
  void the_maximum_holds_however_many_attempts_there_have_been() {
    assertThat(Backoff.doubling(SECOND).upTo(Duration.ofHours(1)).pauseAfter(100_000, NONE))
        .isEqualTo(Duration.ofHours(1));
  }

  @Test
  void a_first_pause_over_a_minute_is_its_own_maximum() {
    assertThat(Backoff.doubling(Duration.ofMinutes(5)).max()).isEqualTo(Duration.ofMinutes(5));
  }

  @Test
  void jitter_shortens_a_pause_by_up_to_a_fifth_and_never_lengthens_it() {
    Random random = new Random(7);
    Backoff backoff = Backoff.fixed(Duration.ofSeconds(10));
    var pauses = IntStream.range(0, 1_000).mapToObj(i -> backoff.pauseAfter(1, random)).toList();
    assertThat(pauses)
        .allSatisfy(
            pause -> assertThat(pause).isBetween(Duration.ofSeconds(8), Duration.ofSeconds(10)));
    assertThat(pauses.stream().distinct().count()).isGreaterThan(100);
  }

  @Test
  void nonsense_is_refused() {
    assertThatIllegalArgumentException().isThrownBy(() -> Backoff.fixed(Duration.ZERO));
    // It would be saved as no milliseconds at all.
    assertThatIllegalArgumentException().isThrownBy(() -> Backoff.fixed(Duration.ofNanos(1)));
    assertThatIllegalArgumentException().isThrownBy(() -> new Backoff(SECOND, 0.5, SECOND));
    assertThatIllegalArgumentException().isThrownBy(() -> new Backoff(SECOND, Double.NaN, SECOND));
    Backoff backoff = Backoff.fixed(SECOND);
    assertThatIllegalArgumentException().isThrownBy(() -> backoff.upTo(Duration.ofMillis(1)));
  }

  @Test
  void a_millisecond_is_long_enough() {
    assertThat(Backoff.fixed(Duration.ofMillis(1)).first()).isEqualTo(Duration.ofMillis(1));
  }
}
