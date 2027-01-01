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
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.jwcarman.codec.InvalidPayloadException;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class OutcomeTest {

  private static final Instant NINE = Instant.parse("2026-01-05T09:00:00Z");

  private final VirtualTime time = new VirtualTime(NINE);
  private final Notebook.Jobs jobs = Notebook.Jobs.awaitingReplies();
  private final TestableStateMachine<Notebook, String, String> notebooks =
      Notebook.servers(time).get().tasks(jobs).testable();

  private static Notebook noting(String... notes) {
    return new Notebook(List.of(notes));
  }

  private String asked() {
    notebooks.tell("a", "do ask");
    notebooks.runDue();
    return jobs.attempts.getLast().taskId();
  }

  @Nested
  class Of_a_command {

    @Test
    void that_was_accepted_has_the_new_state_and_only_what_it_added() {
      notebooks.tell("a", "one");
      time.advance(Duration.ofMinutes(1));
      assertThat(notebooks.tell("a", "two"))
          .isEqualTo(
              new TellOutcome.Accepted<>(
                  noting("one", "two"),
                  List.of(new Recorded<>(2, NINE.plus(Duration.ofMinutes(1)), "two"))));
    }

    @Test
    void that_was_ignored_has_the_state_it_found_and_no_events() {
      notebooks.tell("a", "one");
      TellOutcome<Notebook, String> outcome = notebooks.tell("a", "nonsense");
      assertThat(outcome).isEqualTo(new TellOutcome.Ignored<>(noting("one")));
      assertThat(outcome.events()).isEmpty();
    }

    @Test
    void that_was_ignored_by_a_new_instance_has_the_initial_state() {
      assertThat(notebooks.tell("a", "nonsense")).isEqualTo(new TellOutcome.Ignored<>(noting()));
    }
  }

  @Nested
  class Of_a_reply {

    @Test
    void that_was_accepted_has_the_new_state_and_only_what_it_added() {
      String taskId = asked();
      assertThat(notebooks.reply("a", taskId, "yes"))
          .isEqualTo(
              new ReplyOutcome.Accepted<>(
                  noting("do ask", "yes"), List.of(new Recorded<>(2, NINE, "yes"))));
    }

    @Test
    void that_was_ignored_has_the_state_it_found() {
      String taskId = asked();
      assertThat(notebooks.reply("a", taskId, "nonsense"))
          .isEqualTo(new ReplyOutcome.Ignored<>(noting("do ask")));
    }

    @Test
    void that_nothing_waits_for_is_known_without_reading_the_instance() {
      Shelf shelf = new Shelf();
      var server = Notebook.servers(shelf, time).get().tasks(jobs).testable();
      server.tell("a", "do ask");
      server.runDue();
      String taskId = jobs.attempts.getLast().taskId();
      server.reply("a", taskId, "yes");
      shelf.spoilEvents(1);
      assertThatExceptionOfType(InvalidPayloadException.class).isThrownBy(() -> server.state("a"));
      assertThat(server.reply("a", taskId, "yes again")).isEqualTo(new ReplyOutcome.NotWaiting<>());
      assertThat(server.reply("a", "not an id", "yes")).isEqualTo(new ReplyOutcome.NotWaiting<>());
    }
  }

  @Test
  void keeps_its_events_whatever_becomes_of_the_list_it_was_given() {
    List<Recorded<String>> events = new ArrayList<>(List.of(new Recorded<>(1, NINE, "one")));
    var told = new TellOutcome.Accepted<>(noting("one"), events);
    var replied = new ReplyOutcome.Accepted<>(noting("one"), events);
    events.clear();
    assertThat(told.events()).hasSize(1);
    assertThat(replied.events()).hasSize(1);
  }
}
