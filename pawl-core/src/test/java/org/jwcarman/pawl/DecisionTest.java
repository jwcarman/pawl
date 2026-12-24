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
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.jwcarman.pawl.Decision.Planned;
import org.jwcarman.pawl.Decision.When;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class DecisionTest {

  private final Decision<String, String> happened = Decision.of("placed");

  @Test
  void nothing_happened_when_there_are_no_events() {
    assertThat(Decision.nothing().ignored()).isTrue();
    assertThat(happened.ignored()).isFalse();
  }

  @Test
  void events_and_tasks_keep_their_order() {
    var decision = happened.and("paid").perform("pack").performAll(List.of("ship", "thank"));
    assertThat(decision.events()).containsExactly("placed", "paid");
    assertThat(decision.tasks()).extracting(Planned::task).containsExactly("pack", "ship", "thank");
    assertThat(happened.tasks()).as("the first decision is unchanged").isEmpty();
  }

  @Test
  void a_task_can_wait() {
    assertThat(happened.performAfter(Duration.ofDays(1), "chase").tasks())
        .containsExactly(new Planned<>("chase", new When.After(Duration.ofDays(1))));
    assertThat(happened.performAt(Instant.EPOCH, "chase").tasks())
        .containsExactly(new Planned<>("chase", new When.At(Instant.EPOCH)));
  }

  @Test
  void no_delay_or_less_means_straight_away() {
    var now = new Planned<>("chase", new When.Immediate());
    assertThat(happened.performAfter(Duration.ZERO, "chase").tasks()).containsExactly(now);
    assertThat(happened.performAfter(Duration.ofDays(-1), "chase").tasks()).containsExactly(now);
  }

  @Test
  void a_task_with_no_event_is_refused() {
    Decision<String, String> nothing = Decision.nothing();
    assertThatIllegalArgumentException().isThrownBy(() -> nothing.perform("ship"));
    assertThatIllegalArgumentException().isThrownBy(() -> nothing.cancel("ship"));
  }
}
