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

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ReceiptTest {

  private static final Instant NINE = Instant.parse("2026-01-05T09:00:00Z");

  private final VirtualTime time = new VirtualTime(NINE);
  private final Notebook.Jobs jobs = Notebook.Jobs.awaitingReplies();
  private final TestableStateMachine<Notebook, String, String> notebooks =
      Notebook.servers(time).get().taskHandler(jobs).engine();

  private static Notebook noting(String... notes) {
    return new Notebook(List.of(notes));
  }

  private String asked() {
    notebooks.tell("a", "do ask");
    notebooks.runDue();
    return jobs.attempts.getLast().taskId();
  }

  @Nested
  class For_a_command {

    @Test
    void that_was_accepted_has_the_new_state_and_only_what_it_added() {
      notebooks.tell("a", "one");
      time.advance(Duration.ofMinutes(1));
      assertThat(notebooks.tell("a", "two"))
          .isEqualTo(
              new Receipt.Accepted<>(
                  noting("one", "two"),
                  List.of(new Recorded<>(NINE.plus(Duration.ofMinutes(1)), "two"))));
    }

    @Test
    void that_was_ignored_has_the_state_it_found_and_no_events() {
      notebooks.tell("a", "one");
      Receipt<Notebook, String> receipt = notebooks.tell("a", "nonsense");
      assertThat(receipt).isEqualTo(new Receipt.Ignored<>(noting("one")));
      assertThat(receipt.events()).isEmpty();
    }

    @Test
    void that_was_ignored_by_a_new_instance_has_the_initial_state() {
      assertThat(notebooks.tell("a", "nonsense")).isEqualTo(new Receipt.Ignored<>(noting()));
    }

    @Test
    void has_the_whole_state_when_little_of_it_is_saved() {
      var sparing =
          Notebook.servers(time).get().taskHandler(jobs).snapshots(Snapshots.every(100)).engine();
      sparing.tell("a", "one");
      sparing.tell("a", "two");
      assertThat(sparing.tell("a", "three").state()).isEqualTo(noting("one", "two", "three"));
      assertThat(sparing.tell("a", "nonsense").state()).isEqualTo(noting("one", "two", "three"));
    }
  }

  @Nested
  class For_a_reply {

    @Test
    void that_was_accepted_has_the_new_state_and_only_what_it_added() {
      String taskId = asked();
      assertThat(notebooks.reply("a", taskId, "yes"))
          .isEqualTo(
              new Receipt.Accepted<>(
                  noting("do ask", "yes"), List.of(new Recorded<>(NINE, "yes"))));
    }

    @Test
    void that_was_ignored_by_the_rules_has_the_state_it_found() {
      String taskId = asked();
      assertThat(notebooks.reply("a", taskId, "nonsense"))
          .isEqualTo(new Receipt.Ignored<>(noting("do ask")));
    }

    @Test
    void that_came_too_late_has_the_state_it_found() {
      String taskId = asked();
      notebooks.reply("a", taskId, "yes");
      assertThat(notebooks.reply("a", taskId, "yes again"))
          .isEqualTo(new Receipt.Ignored<>(noting("do ask", "yes")));
    }

    @Test
    void to_no_task_at_all_has_the_state_it_found() {
      notebooks.tell("a", "one");
      assertThat(notebooks.reply("a", UUID.randomUUID().toString(), "yes"))
          .isEqualTo(new Receipt.Ignored<>(noting("one")));
      assertThat(notebooks.reply("a", "not an id", "yes"))
          .isEqualTo(new Receipt.Ignored<>(noting("one")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"nobody", "", "a\0b"})
    void for_an_instance_nothing_happened_to_has_the_initial_state(String instanceId) {
      String taskId = asked();
      assertThat(notebooks.reply(instanceId, taskId, "yes"))
          .isEqualTo(new Receipt.Ignored<>(noting()));
    }
  }

  @Test
  void keeps_its_events_whatever_becomes_of_the_list_it_was_given() {
    List<Recorded<String>> events = new ArrayList<>(List.of(new Recorded<>(NINE, "one")));
    var receipt = new Receipt.Accepted<>(noting("one"), events);
    events.clear();
    assertThat(receipt.events()).hasSize(1);
  }
}
