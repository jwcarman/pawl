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
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ReplyTest {

  private final VirtualTime time = new VirtualTime(Instant.parse("2026-01-05T09:00:00Z"));
  private final Notebook.Jobs jobs = Notebook.Jobs.awaitingReplies();

  private TestableStateMachine<Notebook, String, String> notebooks() {
    return Notebook.servers(time).get().tasks(jobs).testable();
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
        .isInstanceOf(ReplyOutcome.Ignored.class);
    assertThat(notebooks.openTasks("a")).hasSize(1);
    assertThat(notebooks.reply(asked.instanceId(), asked.taskId(), "yes"))
        .isInstanceOf(ReplyOutcome.Accepted.class);
    assertThat(notebooks.reply(asked.instanceId(), asked.taskId(), "yes again"))
        .isInstanceOf(ReplyOutcome.NotWaiting.class);
    assertThat(notebooks.state("a").notes()).containsExactly("do ask", "yes");
  }

  @Test
  void a_reply_at_the_deadline_is_too_late() {
    var notebooks = notebooks();
    TaskContext asked = asked(notebooks);
    time.advance(Duration.ofDays(1));
    assertThat(notebooks.reply(asked.instanceId(), asked.taskId(), "yes"))
        .isInstanceOf(ReplyOutcome.NotWaiting.class);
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
    var other = servers.get().tasks(jobs).testable();
    var eager =
        servers
            .get()
            .tasks(
                new Notebook.Jobs(
                    TaskPolicy.once(),
                    (job, context) -> {
                      assertThat(other.reply("a", context.taskId(), "yes"))
                          .isInstanceOf(ReplyOutcome.Accepted.class);
                      return TaskOutcome.awaitReply();
                    }))
            .testable();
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
    var notebooks = Notebook.servers(time).get().tasks(failing).testable();
    notebooks.tell("a", "do ask");
    notebooks.runDue();
    String taskId = failing.attempts.getLast().taskId();
    assertThat(notebooks.reply("a", taskId, "yes")).isInstanceOf(ReplyOutcome.Accepted.class);
    time.elapse(Duration.ofMinutes(5), notebooks);
    assertThat(failing.attempts).as("answered, so not asked again").hasSize(1);
    assertThat(notebooks.state("a").notes()).containsExactly("do ask", "yes");
  }

  @Test
  void a_task_never_attempted_has_asked_nothing() {
    Shelf shelf = new Shelf();
    var engine = Notebook.servers(shelf, time).get().tasks(jobs).testable();
    engine.tell("a", "do ask");
    String taskId = shelf.task("a").id().toString();
    assertThat(engine.reply("a", taskId, "yes")).isInstanceOf(ReplyOutcome.NotWaiting.class);
    assertThat(engine.openTasks("a")).hasSize(1);
  }

  @Test
  void a_task_can_only_be_answered_for_its_own_instance() {
    var notebooks = notebooks();
    TaskContext asked = asked(notebooks);
    notebooks.tell("b", "hello");
    assertThat(notebooks.reply("b", asked.taskId(), "yes"))
        .isInstanceOf(ReplyOutcome.NotWaiting.class);
    assertThat(notebooks.reply("nobody", asked.taskId(), "yes"))
        .isInstanceOf(ReplyOutcome.NotWaiting.class);
    assertThat(notebooks.reply(asked.taskId(), "a", "yes"))
        .as("the wrong way round")
        .isInstanceOf(ReplyOutcome.NotWaiting.class);
    assertThat(notebooks.openTasks("a")).hasSize(1);
    assertThat(notebooks.state("b").notes()).containsExactly("hello");
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "not an id", "a\0b", "a\nb"})
  void anything_else_is_harmless(String rubbish) {
    var notebooks = notebooks();
    String taskId = asked(notebooks).taskId();
    assertThat(notebooks.reply("a", rubbish, "yes")).isInstanceOf(ReplyOutcome.NotWaiting.class);
    assertThat(notebooks.reply(rubbish, taskId, "yes")).isInstanceOf(ReplyOutcome.NotWaiting.class);
  }

  @Test
  void state_machines_may_share_instance_ids_and_still_not_take_each_others_replies() {
    Pawl pawl = Pawl.on(new Shelf(), Shelf.JSON).clock(time);
    var leave =
        pawl.stateMachine("leave")
            .smartStates(Notebook.class, _ -> new Notebook())
            .tasks(jobs)
            .testable();
    var travel =
        pawl.stateMachine("travel")
            .smartStates(Notebook.class, _ -> new Notebook())
            .tasks(jobs)
            .testable();
    TaskContext aboutLeave = asked(leave);
    TaskContext aboutTravel = asked(travel);
    assertThat(aboutLeave.instanceId()).isEqualTo(aboutTravel.instanceId());
    assertThat(travel.reply("a", aboutLeave.taskId(), "yes"))
        .isInstanceOf(ReplyOutcome.NotWaiting.class);
    assertThat(leave.reply("a", aboutLeave.taskId(), "yes"))
        .isInstanceOf(ReplyOutcome.Accepted.class);
    assertThat(leave.openTasks("a")).isEmpty();
    assertThat(travel.openTasks("a")).hasSize(1);
    assertThat(jobs.attempts).extracting(TaskContext::taskId).doesNotHaveDuplicates();
  }

  @Nested
  class When_replies_are_remembered_for_an_hour {

    private final Shelf shelf = new Shelf();
    private final TestableStateMachine<Notebook, String, String> notebooks = remembering(jobs);

    private TestableStateMachine<Notebook, String, String> remembering(Notebook.Jobs jobs) {
      return Notebook.servers(shelf, time)
          .get()
          .tasks(jobs)
          .rememberReplies(Duration.ofHours(1))
          .testable();
    }

    private ReplyOutcome<Notebook, String> reply(String taskId) {
      return notebooks.reply("a", taskId, "me too");
    }

    private static Notebook noting(String... notes) {
      return new Notebook(List.of(notes));
    }

    @Test
    void a_second_reply_is_told_there_was_a_first() {
      String taskId = asked(notebooks).taskId();
      notebooks.reply("a", taskId, "yes");
      notebooks.tell("a", "later");
      assertThat(reply(taskId))
          .as("with the state as it is now")
          .isEqualTo(new ReplyOutcome.AlreadyAnswered<>(noting("do ask", "yes", "later")));
      assertThat(notebooks.history("a")).as("and changes nothing").hasSize(3);
    }

    @Test
    void one_after_the_deadline_is_told_it_is_too_late() {
      String taskId = asked(notebooks).taskId();
      time.elapse(Duration.ofDays(1), notebooks);
      assertThat(reply(taskId))
          .isEqualTo(new ReplyOutcome.Expired<>(noting("do ask", "abandoned")));
    }

    @Test
    void so_is_one_that_comes_before_the_state_machine_knows_it() {
      String taskId = asked(notebooks).taskId();
      time.advance(Duration.ofDays(1));
      assertThat(reply(taskId)).isEqualTo(new ReplyOutcome.Expired<>(noting("do ask")));
    }

    @Test
    void the_hour_is_from_when_the_wait_ended() {
      String taskId = asked(notebooks).taskId();
      time.elapse(Duration.ofHours(5), notebooks);
      notebooks.reply("a", taskId, "yes");
      time.elapse(Duration.ofMinutes(59), notebooks);
      assertThat(reply(taskId)).isInstanceOf(ReplyOutcome.AlreadyAnswered.class);
      time.elapse(Duration.ofMinutes(1), notebooks);
      assertThat(reply(taskId)).isInstanceOf(ReplyOutcome.NotWaiting.class);
    }

    @Test
    void a_reply_for_another_instance_learns_nothing() {
      String taskId = asked(notebooks).taskId();
      notebooks.reply("a", taskId, "yes");
      assertThat(notebooks.reply("b", taskId, "yes")).isInstanceOf(ReplyOutcome.NotWaiting.class);
    }

    @Test
    void the_task_is_still_over() {
      String taskId = asked(notebooks).taskId();
      notebooks.reply("a", taskId, "yes");
      assertThat(notebooks.openTasks("a")).isEmpty();
      assertThat(notebooks.awaitingReply("a")).isEmpty();
      assertThat(notebooks.nextDue()).isEmpty();
      time.elapse(Duration.ofDays(30), notebooks);
      assertThat(jobs.attempts).hasSize(1);
      assertThat(jobs.abandoned).isEmpty();
    }

    @Test
    void an_ignored_reply_is_not_an_answer() {
      String taskId = asked(notebooks).taskId();
      notebooks.reply("a", taskId, "nonsense");
      assertThat(reply(taskId)).isInstanceOf(ReplyOutcome.Accepted.class);
    }

    @Test
    void a_task_that_never_waited_is_not_remembered() {
      var finishing = new Notebook.Jobs(TaskPolicy.once(), (job, context) -> TaskOutcome.done());
      var failing =
          new Notebook.Jobs(
              TaskPolicy.once(),
              (job, context) -> {
                throw new IOException("no luck");
              });
      for (Notebook.Jobs work : List.of(finishing, failing)) {
        var server = remembering(work);
        server.tell("a", "do it");
        server.runDue();
        String taskId = work.attempts.getLast().taskId();
        assertThat(server.reply("a", taskId, "yes")).isInstanceOf(ReplyOutcome.NotWaiting.class);
      }
    }

    @Test
    void a_server_that_no_longer_remembers_any_still_forgets_the_old_ones() {
      String taskId = asked(notebooks).taskId();
      notebooks.reply("a", taskId, "yes");
      var forgetful = Notebook.servers(shelf, time).get().tasks(jobs).testable();
      assertThat(forgetful.reply("a", taskId, "me too"))
          .isInstanceOf(ReplyOutcome.AlreadyAnswered.class);
      time.advance(Duration.ofHours(1));
      forgetful.runDue();
      assertThat(forgetful.reply("a", taskId, "me too"))
          .isInstanceOf(ReplyOutcome.NotWaiting.class);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"PT-0.001S", "PT0.000999999S", "P36525DT0.001S", "P146000000D"})
  void replies_cannot_be_remembered_for_just_any_time(Duration howLong) {
    var builder = Notebook.servers(time).get().tasks(jobs);
    assertThatIllegalArgumentException().isThrownBy(() -> builder.rememberReplies(howLong));
  }

  @ParameterizedTest
  @ValueSource(strings = {"PT0.001S", "P36525D"})
  void they_can_be_for_a_moment_or_a_lifetime(Duration howLong) {
    var builder = Notebook.servers(time).get().tasks(jobs).rememberReplies(howLong);
    var notebooks = builder.testable();
    String taskId = asked(notebooks).taskId();
    notebooks.reply("a", taskId, "yes");
    assertThat(notebooks.reply("a", taskId, "yes again"))
        .isInstanceOf(ReplyOutcome.AlreadyAnswered.class);
  }

  @Test
  void tasks_are_performed_even_if_old_replies_cannot_be_forgotten() {
    Shelf shelf = new Shelf();
    var notebooks = Notebook.servers(shelf, time).get().tasks(jobs).testable();
    notebooks.tell("a", "do ask");
    shelf.failNextForgets(1);
    assertThatIllegalStateException().isThrownBy(notebooks::runDue);
    assertThat(jobs.attempts).hasSize(1);
  }
}
