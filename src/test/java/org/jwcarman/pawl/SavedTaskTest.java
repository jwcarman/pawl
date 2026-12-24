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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.jwcarman.pawl.Notebook.Job;
import org.jwcarman.pawl.Notebook.Jobs;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;

/** What is fixed when a task is saved, and what becomes of it however long that is ago. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class SavedTaskTest {

  private static final Instant START = Instant.parse("2026-01-05T09:00:00Z");

  private final VirtualTime time = new VirtualTime(START);

  private static Jobs working(TaskPolicy policy) {
    return new Jobs(policy, (job, context) -> TaskOutcome.tell("done"));
  }

  private static Jobs failing(TaskPolicy policy) {
    return new Jobs(
        policy,
        (job, context) -> {
          throw new IOException("down");
        });
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void work_that_must_not_be_repeated_survives_a_restart(Backing backing) {
    var servers = Notebook.servers(backing, time);
    servers.get().performing(working(TaskPolicy.ONCE)).manual().tell("a", "do ship");
    time.advance(Duration.ofMinutes(30));
    Jobs jobs = working(TaskPolicy.ONCE);
    var restarted = servers.get().performing(jobs).manual();
    restarted.runDue();
    assertThat(jobs.attempts).hasSize(1);
    assertThat(restarted.state("a").notes()).containsExactly("do ship", "done");
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void nothing_is_performed_at_or_after_its_deadline(Backing backing) {
    Jobs jobs = working(TaskPolicy.ONCE);
    var notebooks = Notebook.servers(backing, time).get().performing(jobs).manual();
    notebooks.tell("a", "do ship");
    time.advance(Duration.ofHours(1));
    notebooks.runDue();
    assertThat(jobs.attempts).isEmpty();
    assertThat(jobs.abandoned).containsExactly(new AbandonedTask.Expired<>(new Job("ship")));
    assertThat(notebooks.state("a").notes()).containsExactly("do ship", "abandoned");
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_changed_policy_does_not_reach_a_task_already_saved(Backing backing) {
    TaskPolicy before =
        TaskPolicy.retrying(4)
            .attemptTimeout(Duration.ofSeconds(7))
            .backoff(new Backoff(Duration.ofSeconds(10), 3, Duration.ofSeconds(40)))
            .within(Duration.ofMinutes(20));
    var servers = Notebook.servers(backing, time);
    servers.get().performing(failing(before)).manual().tell("a", "do charge");
    Jobs jobs = failing(TaskPolicy.ONCE);
    var changed = servers.get().performing(jobs).manual();
    time.elapse(Duration.ofMinutes(20), changed);
    assertThat(jobs.attempts).extracting(TaskContext::attempt).containsExactly(1, 2, 3, 4);
    assertThat(jobs.attempts)
        .extracting(TaskContext::deadline)
        .containsOnly(START.plus(Duration.ofMinutes(20)));
    assertThat(jobs.attempts)
        .extracting(TaskContext::taskId)
        .hasSameElementsAs(List.of(jobs.attempts.getFirst().taskId()));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void retries_wait_longer_each_time_and_a_little_less_than_they_might(Backing backing) {
    TaskPolicy policy = TaskPolicy.retrying(4).backoff(Backoff.doubling(Duration.ofSeconds(10)));
    var notebooks = Notebook.servers(backing, time).get().performing(failing(policy)).manual();
    notebooks.tell("a", "do charge");
    notebooks.runDue();
    for (int longest : new int[] {10, 20, 40}) {
      Instant next = notebooks.nextDue().orElseThrow();
      Duration pause = Duration.between(time.instant(), next);
      assertThat(pause)
          .isGreaterThanOrEqualTo(Duration.ofSeconds(longest * 8L / 10))
          .isLessThanOrEqualTo(Duration.ofSeconds(longest));
      time.advance(pause);
      notebooks.runDue();
    }
    assertThat(notebooks.openTasks("a")).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_retry_that_would_come_after_the_deadline_is_not_waited_for(Backing backing) {
    Jobs jobs =
        failing(
            TaskPolicy.retrying(9)
                .backoff(Backoff.fixed(Duration.ofMinutes(10)))
                .within(Duration.ofMinutes(5)));
    var notebooks = Notebook.servers(backing, time).get().performing(jobs).manual();
    notebooks.tell("a", "do charge");
    notebooks.runDue();
    assertThat(jobs.attempts).hasSize(1);
    assertThat(jobs.abandoned).singleElement().isInstanceOf(AbandonedTask.Failed.class);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void an_answer_that_comes_after_the_task_is_over_is_ignored(Backing backing) {
    var servers = Notebook.servers(backing, time);
    Jobs quick = working(TaskPolicy.retrying(2));
    var other = servers.get().performing(quick).manual();
    Jobs slow =
        new Jobs(
            TaskPolicy.retrying(2),
            (job, context) -> {
              time.advance(Duration.ofMinutes(1));
              other.runDue();
              return TaskOutcome.tell("too late");
            });
    var notebooks = servers.get().performing(slow).manual();
    notebooks.tell("a", "do charge");
    notebooks.runDue();
    assertThat(quick.attempts).extracting(TaskContext::attempt).containsExactly(2);
    assertThat(notebooks.state("a").notes()).containsExactly("do charge", "done");
  }

  /** The first attempt outlives its timeout, so a second is running before it comes back. */
  @Nested
  class With_two_attempts_running {

    private OpenTask<Job> first;
    private OpenTask<Job> second;

    private Engine<Notebook, String, String, Job> engine(Backing backing, Notebook.Work work) {
      Jobs jobs = new Jobs(TaskPolicy.retrying(3), work);
      var engine = Notebook.servers(backing, time).get().performing(jobs).engine();
      engine.tell("a", "do charge");
      first = engine.claim(engine.due(0).getFirst()).task().orElseThrow();
      time.advance(Duration.ofMinutes(1));
      second = engine.claim(engine.due(0).getFirst()).task().orElseThrow();
      return engine;
    }

    private static TaskOutcome<String> answer(Job job, TaskContext context) {
      return TaskOutcome.tell("attempt " + context.attempt());
    }

    @ParameterizedTest
    @EnumSource(Backing.class)
    void the_first_to_answer_is_believed(Backing backing) {
      var engine = engine(backing, With_two_attempts_running::answer);
      engine.perform(first);
      assertThat(engine.openTasks("a")).isEmpty();
      engine.perform(second);
      assertThat(engine.state("a").notes()).containsExactly("do charge", "attempt 1");
    }

    @ParameterizedTest
    @EnumSource(Backing.class)
    void an_answer_that_is_not_used_is_logged(Backing backing) {
      Logger logger = (Logger) LoggerFactory.getLogger(Engine.class);
      ListAppender<ILoggingEvent> logged = new ListAppender<>();
      logged.start();
      logger.addAppender(logged);
      try {
        var engine = engine(backing, With_two_attempts_running::answer);
        engine.perform(second);
        assertThat(logged.list).isEmpty();
        engine.perform(first);
      } finally {
        logger.detachAppender(logged);
      }
      assertThat(logged.list)
          .singleElement()
          .satisfies(event -> {
            assertThat(event.getLevel()).isEqualTo(Level.WARN);
            assertThat(event.getFormattedMessage()).contains("attempt 1", first.id().toString());
          });
    }

    @ParameterizedTest
    @EnumSource(Backing.class)
    void a_late_answer_calls_off_the_next_attempt(Backing backing) {
      var engine =
          engine(
              backing,
              (job, context) -> {
                if (context.attempt() == 2) {
                  throw new IOException("down");
                }
                return answer(job, context);
              });
      engine.perform(second);
      engine.perform(first);
      time.elapse(Duration.ofMinutes(5), engine);
      assertThat(engine.state("a").notes()).containsExactly("do charge", "attempt 1");
    }

    @ParameterizedTest
    @EnumSource(Backing.class)
    void a_late_failure_does_not_speak_for_the_attempt_that_replaced_it(Backing backing) {
      var engine =
          engine(
              backing,
              (job, context) ->
                  context.attempt() == 1
                      ? TaskOutcome.failed("attempt 1 failed", new IOException("down"))
                      : answer(job, context));
      engine.perform(first);
      assertThat(engine.state("a").notes()).containsExactly("do charge");
      engine.perform(second);
      assertThat(engine.state("a").notes()).containsExactly("do charge", "attempt 2");
    }

    @ParameterizedTest
    @EnumSource(Backing.class)
    void waiting_for_a_reply_is_not_an_answer(Backing backing) {
      var engine =
          engine(
              backing,
              (job, context) ->
                  context.attempt() == 1 ? TaskOutcome.awaitReply() : answer(job, context));
      engine.perform(first);
      engine.perform(second);
      assertThat(engine.state("a").notes()).containsExactly("do charge", "attempt 2");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "  ", "a\0b"})
  void an_instance_needs_a_usable_id(String id) {
    var notebooks =
        Notebook.servers(Backing.MEMORY, time).get().performing(working(TaskPolicy.ONCE)).manual();
    assertThatIllegalArgumentException().isThrownBy(() -> notebooks.tell(id, "hello"));
  }

  @Test
  void an_instances_id_has_a_longest_length() {
    var notebooks =
        Notebook.servers(Backing.POSTGRES, time)
            .get()
            .performing(working(TaskPolicy.ONCE))
            .manual();
    String longest = "x".repeat(200);
    assertThat(notebooks.tell(longest, "hello")).isEqualTo(Receipt.ACCEPTED);
    String longer = longest + "x";
    assertThatIllegalArgumentException().isThrownBy(() -> notebooks.tell(longer, "hello"));
  }

  @Nested
  class That_cannot_be_read {

    private final Jobs jobs = working(TaskPolicy.ONCE);
    private final ManualStateMachine<Notebook, String, String, Job> notebooks =
        Notebook.servers(Backing.POSTGRES, time).get().performing(jobs).manual();
    private final JdbcClient jdbc = JdbcClient.create(Backing.dataSource());
    private String readable;

    private void spoil(String instanceId) {
      readable =
          jdbc.sql("SELECT convert_from(body, 'UTF8') FROM pawl_task WHERE instance_id = ?")
              .param(instanceId)
              .query(String.class)
              .single();
      save(instanceId, "rubbish");
    }

    private void save(String instanceId, String body) {
      jdbc.sql("UPDATE pawl_task SET body = ? WHERE instance_id = ?")
          .params(body.getBytes(StandardCharsets.UTF_8), instanceId)
          .update();
    }

    @Test
    void does_not_hold_up_its_instance() {
      notebooks.tell("stuck-1", "do ship");
      spoil("stuck-1");
      assertThat(notebooks.tell("stuck-1", "hello")).isEqualTo(Receipt.ACCEPTED);
      notebooks.tell("stuck-1", "do charge");
      notebooks.runDue();
      assertThat(notebooks.state("stuck-1").notes())
          .containsExactly("do ship", "hello", "do charge", "done");
      assertThat(jobs.abandoned).isEmpty();
    }

    @Test
    void is_performed_once_something_can_read_it() {
      notebooks.tell("stuck-2", "do ship");
      spoil("stuck-2");
      time.elapse(Duration.ofMinutes(10), notebooks);
      assertThat(jobs.attempts).isEmpty();
      save("stuck-2", readable);
      time.elapse(Duration.ofMinutes(1), notebooks);
      assertThat(jobs.attempts).singleElement().extracting(TaskContext::attempt).isEqualTo(1);
      assertThat(notebooks.state("stuck-2").notes()).containsExactly("do ship", "done");
    }

    @Test
    void is_abandoned_at_its_deadline() {
      notebooks.tell("stuck-3", "do ship");
      spoil("stuck-3");
      time.elapse(Duration.ofMinutes(59), notebooks);
      assertThat(jobs.abandoned).isEmpty();
      time.elapse(Duration.ofMinutes(1), notebooks);
      assertThat(jobs.abandoned)
          .singleElement()
          .isInstanceOfSatisfying(
              AbandonedTask.Unreadable.class,
              unreadable -> {
                assertThat(unreadable.instanceId()).isEqualTo("stuck-3");
                assertThat(unreadable.body()).asString().isEqualTo("rubbish");
                assertThat(unreadable.cause()).isNotNull();
              });
      assertThat(notebooks.state("stuck-3").notes()).containsExactly("do ship", "abandoned");
    }
  }
}
