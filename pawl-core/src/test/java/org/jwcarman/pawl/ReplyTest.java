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

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ReplyTest {

  private final VirtualTime time = new VirtualTime(Instant.parse("2026-01-05T09:00:00Z"));
  private final Notebook.Jobs jobs = Notebook.Jobs.awaitingReplies();

  private TestableStateMachine<Notebook, String, String> notebooks() {
    return Notebook.servers(time).get().taskHandler(jobs).engine();
  }

  private TaskContext asked(TestableStateMachine<Notebook, String, String> notebooks) {
    notebooks.tell("a", "do ask");
    notebooks.runDue();
    return jobs.attempts.getLast();
  }

  @Test
  void an_ignored_reply_leaves_the_task_waiting_for_one_that_is_not() {
    var notebooks = notebooks();
    TaskContext asked = asked(notebooks);
    assertThat(notebooks.reply(asked.instanceId(), asked.taskId(), "nonsense"))
        .isInstanceOf(Receipt.Ignored.class);
    assertThat(notebooks.openTasks("a")).hasSize(1);
    assertThat(notebooks.reply(asked.instanceId(), asked.taskId(), "yes"))
        .isInstanceOf(Receipt.Accepted.class);
    assertThat(notebooks.reply(asked.instanceId(), asked.taskId(), "yes again"))
        .isInstanceOf(Receipt.Ignored.class);
    assertThat(notebooks.state("a").notes()).containsExactly("do ask", "yes");
  }

  @Test
  void a_reply_at_the_deadline_is_too_late() {
    var notebooks = notebooks();
    TaskContext asked = asked(notebooks);
    time.advance(Duration.ofDays(1));
    assertThat(notebooks.reply(asked.instanceId(), asked.taskId(), "yes"))
        .isInstanceOf(Receipt.Ignored.class);
    notebooks.runDue();
    assertThat(jobs.abandoned)
        .containsExactly(new AbandonedTask.Expired<>(new Notebook.Job("ask")));
  }

  @Test
  void a_task_waiting_for_a_reply_is_not_attempted_again() {
    var notebooks = notebooks();
    asked(notebooks);
    time.elapse(Duration.ofHours(23), notebooks);
    assertThat(jobs.attempts).hasSize(1);
    assertThat(jobs.abandoned).isEmpty();
    assertThat(notebooks.openTasks("a")).hasSize(1);
  }

  @Test
  void a_reply_can_beat_the_attempt_that_asked_for_it() {
    var servers = Notebook.servers(time);
    var other = servers.get().taskHandler(jobs).engine();
    var eager =
        servers
            .get()
            .taskHandler(
                new Notebook.Jobs(
                    TaskPolicy.once(),
                    (job, context) -> {
                      assertThat(other.reply("a", context.taskId(), "yes"))
                          .isInstanceOf(Receipt.Accepted.class);
                      return TaskOutcome.awaitReply();
                    }))
            .engine();
    eager.tell("a", "do ask");
    eager.runDue();
    assertThat(eager.state("a").notes()).containsExactly("do ask", "yes");
    assertThat(eager.openTasks("a")).isEmpty();
  }

  @Test
  void an_attempt_that_asked_and_then_failed_can_still_be_answered() {
    TaskPolicy policy = TaskPolicy.retrying(3).backoff(Backoff.fixed(Duration.ofSeconds(30)));
    Notebook.Jobs failing =
        new Notebook.Jobs(
            policy,
            (job, context) -> {
              throw new IOException("sent the question, then lost the connection");
            });
    var notebooks = Notebook.servers(time).get().taskHandler(failing).engine();
    notebooks.tell("a", "do ask");
    notebooks.runDue();
    String taskId = failing.attempts.getLast().taskId();
    assertThat(notebooks.reply("a", taskId, "yes")).isInstanceOf(Receipt.Accepted.class);
    time.elapse(Duration.ofMinutes(5), notebooks);
    assertThat(failing.attempts).as("answered, so not asked again").hasSize(1);
    assertThat(notebooks.state("a").notes()).containsExactly("do ask", "yes");
  }

  @Test
  void a_task_never_attempted_has_asked_nothing() {
    Shelf shelf = new Shelf();
    var engine = Notebook.servers(shelf, time).get().taskHandler(jobs).engine();
    engine.tell("a", "do ask");
    String taskId = shelf.open("test").tasks("a").getFirst().id().toString();
    assertThat(engine.reply("a", taskId, "yes")).isInstanceOf(Receipt.Ignored.class);
    assertThat(engine.openTasks("a")).hasSize(1);
  }

  @Test
  void a_task_can_only_be_answered_for_its_own_instance() {
    var notebooks = notebooks();
    TaskContext asked = asked(notebooks);
    notebooks.tell("b", "hello");
    assertThat(notebooks.reply("b", asked.taskId(), "yes"))
        .isEqualTo(new Receipt.Ignored<>(new Notebook(List.of("hello"))));
    assertThat(notebooks.reply("nobody", asked.taskId(), "yes"))
        .isEqualTo(new Receipt.Ignored<>(new Notebook()));
    assertThat(notebooks.reply(asked.taskId(), "a", "yes"))
        .as("the wrong way round")
        .isInstanceOf(Receipt.Ignored.class);
    assertThat(notebooks.openTasks("a")).hasSize(1);
    assertThat(notebooks.state("b").notes()).containsExactly("hello");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "not an id", "a\0b", "a\nb"})
  void anything_else_is_ignored(String rubbish) {
    var notebooks = notebooks();
    String taskId = asked(notebooks).taskId();
    assertThat(notebooks.reply("a", rubbish, "yes"))
        .isEqualTo(new Receipt.Ignored<>(new Notebook(List.of("do ask"))));
    assertThat(notebooks.reply(rubbish, taskId, "yes"))
        .isEqualTo(new Receipt.Ignored<>(new Notebook()));
  }

  @Test
  void state_machines_may_share_instance_ids_and_still_not_take_each_others_replies() {
    Pawl pawl = Pawl.on(new Shelf(), Shelf.JSON).clock(time);
    var leave = pawl.stateMachine("leave", new Notebook()).taskHandler(jobs).engine();
    var travel = pawl.stateMachine("travel", new Notebook()).taskHandler(jobs).engine();
    TaskContext aboutLeave = asked(leave);
    TaskContext aboutTravel = asked(travel);
    assertThat(aboutLeave.instanceId()).isEqualTo(aboutTravel.instanceId());
    assertThat(travel.reply("a", aboutLeave.taskId(), "yes")).isInstanceOf(Receipt.Ignored.class);
    assertThat(leave.reply("a", aboutLeave.taskId(), "yes")).isInstanceOf(Receipt.Accepted.class);
    assertThat(leave.openTasks("a")).isEmpty();
    assertThat(travel.openTasks("a")).hasSize(1);
    assertThat(jobs.attempts).extracting(TaskContext::taskId).doesNotHaveDuplicates();
  }
}
