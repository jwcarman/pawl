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
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ReplyTest {

  private final VirtualTime time = new VirtualTime(Instant.parse("2026-01-05T09:00:00Z"));
  private final Notebook.Jobs jobs = Notebook.Jobs.awaitingReplies();

  private ManualStateMachine<Notebook, String, String, Notebook.Job> notebooks(Backing backing) {
    return Notebook.servers(backing, time).get().performing(jobs).manual();
  }

  private TaskContext asked(ManualStateMachine<Notebook, String, String, Notebook.Job> notebooks) {
    notebooks.tell("a", "do ask");
    notebooks.runDue();
    return jobs.attempts.getLast();
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void an_ignored_reply_leaves_the_task_waiting_for_one_that_is_not(Backing backing) {
    var notebooks = notebooks(backing);
    TaskContext asked = asked(notebooks);
    assertThat(notebooks.reply(asked.instanceId(), asked.taskId(), "nonsense"))
        .isEqualTo(Receipt.IGNORED);
    assertThat(notebooks.openTasks("a")).hasSize(1);
    assertThat(notebooks.reply(asked.instanceId(), asked.taskId(), "yes"))
        .isEqualTo(Receipt.ACCEPTED);
    assertThat(notebooks.reply(asked.instanceId(), asked.taskId(), "yes again"))
        .isEqualTo(Receipt.IGNORED);
    assertThat(notebooks.state("a").notes()).containsExactly("do ask", "yes");
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_reply_at_the_deadline_is_too_late(Backing backing) {
    var notebooks = notebooks(backing);
    TaskContext asked = asked(notebooks);
    time.advance(Duration.ofDays(1));
    assertThat(notebooks.reply(asked.instanceId(), asked.taskId(), "yes"))
        .isEqualTo(Receipt.IGNORED);
    notebooks.runDue();
    assertThat(jobs.abandoned)
        .containsExactly(new AbandonedTask.Expired<>(new Notebook.Job("ask")));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_reply_can_beat_the_attempt_that_asked_for_it(Backing backing) {
    var servers = Notebook.servers(backing, time);
    var other = servers.get().performing(jobs).manual();
    var eager =
        servers
            .get()
            .performing(
                new Notebook.Jobs(
                    TaskPolicy.ONCE,
                    (job, context) -> {
                      assertThat(other.reply("a", context.taskId(), "yes"))
                          .isEqualTo(Receipt.ACCEPTED);
                      return TaskOutcome.awaitReply();
                    }))
            .manual();
    eager.tell("a", "do ask");
    eager.runDue();
    assertThat(eager.state("a").notes()).containsExactly("do ask", "yes");
    assertThat(eager.openTasks("a")).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void an_attempt_that_asked_and_then_failed_can_still_be_answered(Backing backing) {
    TaskPolicy policy = TaskPolicy.retrying(3).backoff(Backoff.fixed(Duration.ofSeconds(30)));
    Notebook.Jobs failing =
        new Notebook.Jobs(
            policy,
            (job, context) -> {
              throw new IOException("sent the question, then lost the connection");
            });
    var notebooks = Notebook.servers(backing, time).get().performing(failing).manual();
    notebooks.tell("a", "do ask");
    notebooks.runDue();
    String taskId = failing.attempts.getLast().taskId();
    assertThat(notebooks.reply("a", taskId, "yes")).isEqualTo(Receipt.ACCEPTED);
    time.elapse(Duration.ofMinutes(5), notebooks);
    assertThat(failing.attempts).as("answered, so not asked again").hasSize(1);
    assertThat(notebooks.state("a").notes()).containsExactly("do ask", "yes");
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_task_never_attempted_has_asked_nothing(Backing backing) {
    var engine = Notebook.servers(backing, time).get().performing(jobs).engine();
    engine.tell("a", "do ask");
    String taskId = engine.due(0).getFirst().taskId().toString();
    assertThat(engine.reply("a", taskId, "yes")).isEqualTo(Receipt.IGNORED);
    assertThat(engine.openTasks("a")).hasSize(1);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_task_can_only_be_answered_for_its_own_instance(Backing backing) {
    var notebooks = notebooks(backing);
    TaskContext asked = asked(notebooks);
    notebooks.tell("b", "hello");
    assertThat(notebooks.reply("b", asked.taskId(), "yes")).isEqualTo(Receipt.IGNORED);
    assertThat(notebooks.reply("nobody", asked.taskId(), "yes")).isEqualTo(Receipt.IGNORED);
    assertThat(notebooks.reply(asked.taskId(), "a", "yes"))
        .as("the wrong way round")
        .isEqualTo(Receipt.IGNORED);
    assertThat(notebooks.openTasks("a")).hasSize(1);
    assertThat(notebooks.state("b").notes()).containsExactly("hello");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "not an id", "a\0b"})
  void anything_else_is_ignored(String rubbish) {
    var notebooks = notebooks(Backing.POSTGRES);
    String taskId = asked(notebooks).taskId();
    assertThat(notebooks.reply("a", rubbish, "yes")).isEqualTo(Receipt.IGNORED);
    assertThat(notebooks.reply(rubbish, taskId, "yes")).isEqualTo(Receipt.IGNORED);
  }

  @Test
  void state_machines_may_share_instance_ids_and_still_not_take_each_others_replies() {
    var leave = named("leave");
    var travel = named("travel");
    TaskContext aboutLeave = asked(leave);
    TaskContext aboutTravel = asked(travel);
    assertThat(aboutLeave.instanceId()).isEqualTo(aboutTravel.instanceId());
    assertThat(travel.reply("a", aboutLeave.taskId(), "yes")).isEqualTo(Receipt.IGNORED);
    assertThat(leave.reply("a", aboutLeave.taskId(), "yes")).isEqualTo(Receipt.ACCEPTED);
    assertThat(leave.openTasks("a")).isEmpty();
    assertThat(travel.openTasks("a")).hasSize(1);
    assertThat(jobs.attempts).extracting(TaskContext::taskId).doesNotHaveDuplicates();
  }

  private ManualStateMachine<Notebook, String, String, Notebook.Job> named(String name) {
    return Backing.pawl()
        .clock(Clock.systemUTC())
        .stateMachine(name + "-" + UUID.randomUUID(), new Notebook())
        .performing(jobs)
        .manual();
  }
}
