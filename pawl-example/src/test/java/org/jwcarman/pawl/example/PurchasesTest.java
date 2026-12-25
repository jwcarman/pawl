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
package org.jwcarman.pawl.example;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import java.time.Instant;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.example.Purchases.Command;
import org.jwcarman.pawl.example.Purchases.Event;
import org.jwcarman.pawl.example.Purchases.Item;
import org.jwcarman.pawl.example.Purchases.State;

/** The rules alone: no database, no clock and no threads. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PurchasesTest {

  private static final Item CHAIR = new Item("chair", "mo@example.com", 24000);

  /** As when nobody could read the task that was to ask the manager. */
  @Test
  void a_problem_while_waiting_is_left_for_a_person_and_not_forever() {
    var waiting = new State.Waiting(CHAIR);
    var problem = new Event.ProblemReported();
    assertThat(waiting.decide(new Command.ReportProblem(), Instant.EPOCH))
        .isEqualTo(Decision.happened(problem));
    assertThat(waiting.apply(problem)).isEqualTo(new State.NeedsAttention(CHAIR));
  }

  @Test
  void what_cannot_happen_is_reported_without_quoting_the_purchase() {
    var waiting = new State.Waiting(CHAIR);
    var ordered = new Event.ItemOrdered("PO-1");
    assertThatIllegalStateException()
        .isThrownBy(() -> waiting.apply(ordered))
        .withMessage("ItemOrdered cannot happen in Waiting");
  }
}
