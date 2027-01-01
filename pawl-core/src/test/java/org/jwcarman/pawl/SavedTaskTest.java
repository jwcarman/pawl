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
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.jwcarman.pawl.Notebook.Job;
import org.jwcarman.pawl.Notebook.Jobs;
import org.jwcarman.pawl.store.SavedTask;
import org.slf4j.LoggerFactory;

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

  @Test
  void work_that_must_not_be_repeated_survives_a_restart() {
    var servers = Notebook.servers(time);
    servers.get().tasks(working(TaskPolicy.once())).testable().tell("a", "do ship");
    time.advance(Duration.ofMinutes(30));
    Jobs jobs = working(TaskPolicy.once());
    var restarted = servers.get().tasks(jobs).testable();
    restarted.runDue();
    assertThat(jobs.attempts).hasSize(1);
    assertThat(restarted.state("a").notes()).containsExactly("do ship", "done");
  }

  @Test
  void nothing_is_performed_at_or_after_its_deadline() {
    Jobs jobs = working(TaskPolicy.once());
    var notebooks = Notebook.servers(time).get().tasks(jobs).testable();
    notebooks.tell("a", "do ship");
    time.advance(Duration.ofDays(7));
    notebooks.runDue();
    assertThat(jobs.attempts).isEmpty();
    assertThat(jobs.abandoned).containsExactly(new AbandonedTask.Expired<>(new Job("ship")));
    assertThat(notebooks.state("a").notes()).containsExactly("do ship", "abandoned");
  }

  /** As when a newer version has written an event that this one does not know. */
  @Test
  void a_task_is_not_performed_while_its_answer_could_not_be_taken() {
    Shelf shelf = new Shelf();
    Jobs jobs = working(TaskPolicy.once());
    var notebooks = Notebook.servers(shelf, time).get().tasks(jobs).testable();
    notebooks.tell("a", "do ship");
    shelf.spoilEvents(1);
    notebooks.runDue();
    assertThat(jobs.attempts).isEmpty();
    shelf.restore();
    time.elapse(Duration.ofMinutes(1), notebooks);
    assertThat(jobs.attempts).extracting(TaskContext::attempt).containsExactly(1);
    assertThat(jobs.abandoned).isEmpty();
    assertThat(notebooks.state("a").notes()).containsExactly("do ship", "done");
  }

  @Test
  void a_task_that_came_due_while_every_server_was_down_is_still_performed() {
    Jobs jobs = working(TaskPolicy.retrying(3));
    var notebooks = Notebook.servers(time).get().tasks(jobs).testable();
    notebooks.tell("a", "do ship");
    time.advance(Duration.ofDays(3));
    notebooks.runDue();
    assertThat(jobs.abandoned).isEmpty();
    assertThat(notebooks.openTasks("a")).isEmpty();
  }

  @Test
  void whoever_hears_of_an_abandoned_task_hears_which_it_was() {
    Jobs jobs = failing(TaskPolicy.retrying(2));
    var notebooks = Notebook.servers(time).get().tasks(jobs).testable();
    notebooks.tell("a", "do ship");
    time.elapse(Duration.ofMinutes(1), notebooks);
    assertThat(jobs.abandonedIn).containsExactly(jobs.attempts.getLast());
  }

  @Test
  void a_task_abandoned_untried_was_attempted_no_times() {
    Jobs jobs = working(TaskPolicy.once());
    var notebooks = Notebook.servers(time).get().tasks(jobs).testable();
    notebooks.tell("a", "do ship");
    time.advance(Duration.ofDays(7));
    notebooks.runDue();
    assertThat(jobs.abandonedIn)
        .singleElement()
        .satisfies(context -> {
          assertThat(context.instanceId()).isEqualTo("a");
          assertThat(context.attempt()).isZero();
        });
  }

  @Test
  void what_finally_failed_a_task_is_logged() {
    Logger logger = (Logger) LoggerFactory.getLogger(TaskRunner.class);
    ListAppender<ILoggingEvent> logged = new ListAppender<>();
    logged.start();
    logger.addAppender(logged);
    try {
      var notebooks = Notebook.servers(time).get().tasks(failing(TaskPolicy.once())).testable();
      notebooks.tell("a", "do charge");
      notebooks.runDue();
    } finally {
      logger.detachAppender(logged);
    }
    assertThat(logged.list)
        .singleElement()
        .satisfies(event -> {
          assertThat(event.getLevel()).isEqualTo(Level.WARN);
          assertThat(event.getFormattedMessage()).contains("abandoned", "test/a");
          assertThat(event.getThrowableProxy().getMessage()).isEqualTo("down");
        });
  }

  @Test
  void an_expired_task_waits_for_somebody_who_can_read_its_instance() {
    Shelf shelf = new Shelf();
    Jobs jobs = working(TaskPolicy.once());
    var notebooks = Notebook.servers(shelf, time).get().tasks(jobs).testable();
    notebooks.tell("a", "do ship");
    shelf.spoilEvents(1);
    time.advance(Duration.ofDays(7));
    notebooks.runDue();
    assertThat(jobs.abandoned).as("nobody could be told").isEmpty();
    assertThat(notebooks.nextDue()).contains(time.instant().plus(Duration.ofMinutes(1)));
    shelf.restore();
    time.elapse(Duration.ofMinutes(1), notebooks);
    assertThat(jobs.abandoned).containsExactly(new AbandonedTask.Expired<>(new Job("ship")));
    assertThat(notebooks.state("a").notes()).containsExactly("do ship", "abandoned");
  }

  /** Or a store would have to work out a moment that is further off than it can say. */
  @Test
  void an_attempt_is_given_no_longer_than_its_task() {
    Shelf shelf = new Shelf();
    var policy =
        TaskPolicy.retrying(3)
            .attemptTimeout(Duration.ofMillis(Long.MAX_VALUE))
            .totalTimeout(Duration.ofDays(1));
    Notebook.servers(shelf, time).get().tasks(working(policy)).testable().tell("a", "do ship");
    assertThat(shelf.task("a").limits().attemptTimeout()).isEqualTo(Duration.ofDays(1));
  }

  @Test
  void a_changed_policy_does_not_reach_a_task_already_saved() {
    TaskPolicy before =
        TaskPolicy.retrying(4)
            .attemptTimeout(Duration.ofSeconds(7))
            .backoff(new Backoff(Duration.ofSeconds(10), 3, Duration.ofSeconds(40)))
            .totalTimeout(Duration.ofMinutes(20));
    var servers = Notebook.servers(time);
    servers.get().tasks(failing(before)).testable().tell("a", "do charge");
    Jobs jobs = failing(TaskPolicy.once());
    var changed = servers.get().tasks(jobs).testable();
    time.elapse(Duration.ofMinutes(20), changed);
    assertThat(jobs.attempts).extracting(TaskContext::attempt).containsExactly(1, 2, 3, 4);
    assertThat(jobs.attempts)
        .extracting(TaskContext::deadline)
        .containsOnly(START.plus(Duration.ofMinutes(20)));
    assertThat(jobs.attempts)
        .extracting(TaskContext::taskId)
        .hasSameElementsAs(List.of(jobs.attempts.getFirst().taskId()));
  }

  @Test
  void retries_wait_longer_each_time_and_a_little_less_than_they_might() {
    TaskPolicy policy = TaskPolicy.retrying(4).backoff(Backoff.doubling(Duration.ofSeconds(10)));
    var notebooks = Notebook.servers(time).get().tasks(failing(policy)).testable();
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

  @Test
  void a_retry_that_would_come_after_the_deadline_is_not_waited_for() {
    Jobs jobs =
        failing(
            TaskPolicy.retrying(9)
                .backoff(Backoff.fixed(Duration.ofMinutes(10)))
                .totalTimeout(Duration.ofMinutes(5)));
    var notebooks = Notebook.servers(time).get().tasks(jobs).testable();
    notebooks.tell("a", "do charge");
    notebooks.runDue();
    assertThat(jobs.attempts).hasSize(1);
    assertThat(jobs.abandoned).singleElement().isInstanceOf(AbandonedTask.Failed.class);
  }

  @Test
  void an_answer_that_comes_after_the_task_is_over_is_ignored() {
    var servers = Notebook.servers(time);
    Jobs quick = working(TaskPolicy.retrying(2));
    var other = servers.get().tasks(quick).testable();
    Jobs slow =
        new Jobs(
            TaskPolicy.retrying(2),
            (job, context) -> {
              time.advance(Duration.ofMinutes(1));
              other.runDue();
              return TaskOutcome.tell("too late");
            });
    var notebooks = servers.get().tasks(slow).testable();
    notebooks.tell("a", "do charge");
    notebooks.runDue();
    assertThat(quick.attempts).extracting(TaskContext::attempt).containsExactly(2);
    assertThat(notebooks.state("a").notes()).containsExactly("do charge", "done");
  }

  /** Its timeout has gone by, so somebody else has the task by the time this one looks at it. */
  @Test
  void a_task_is_not_handed_back_by_somebody_who_no_longer_has_it() {
    Shelf shelf = new Shelf();
    var engine =
        Notebook.servers(shelf, time).get().tasks(working(TaskPolicy.retrying(3))).testable();
    engine.tell("a", "do ship");
    var first = engine.runner().claim(1).getFirst();
    time.advance(Duration.ofMinutes(1));
    var second = engine.runner().claim(1).getFirst();
    engine.runner().handBack(first, new IllegalStateException("cannot"));
    assertThat(shelf.task("a").progress()).isEqualTo(second.saved().progress());
    engine.runner().handBack(second, new IllegalStateException("cannot"));
    assertThat(shelf.task("a").progress().attemptsMade()).isEqualTo(1);
  }

  /** A last attempt was lost, and now this version cannot read what it was. */
  @Test
  void a_lost_task_that_cannot_be_read_waits_for_somebody_who_can() {
    Shelf shelf = new Shelf();
    Jobs jobs = working(TaskPolicy.once());
    var engine = Notebook.servers(shelf, time).get().tasks(jobs).testable();
    engine.tell("a", "do ship");
    engine.runner().claim(1);
    shelf.spoilTasks();
    time.advance(Duration.ofMinutes(1));
    engine.runDue();
    assertThat(jobs.abandoned).isEmpty();
    shelf.restore();
    time.elapse(Duration.ofMinutes(1), engine);
    assertThat(jobs.abandoned).containsExactly(new AbandonedTask.Lost<>(new Job("ship")));
  }

  /** What a worker does about tasks that need no handler's time, however busy the handlers are. */
  @Nested
  class Settling {

    private final Shelf shelf = new Shelf();
    private final Jobs jobs = working(TaskPolicy.once());
    private final TestableMachine<Notebook, String, String, Job> engine =
        Notebook.servers(shelf, time).get().tasks(jobs).testable();
    private SavedTask spent;

    @BeforeEach
    void save_a_task() {
      engine.tell("a", "do ship");
      spent = shelf.task("a");
    }

    @Test
    void leaves_a_task_that_can_still_be_performed() {
      assertThat(engine.runner().spent(0)).isEmpty();
      assertThat(engine.runner().giveUpOrPutOff(spent)).isFalse();
      assertThat(engine.runner().claim(1)).extracting(Task::attemptsMade).containsExactly(1);
    }

    @Test
    void abandons_a_last_attempt_that_never_reported_back() {
      engine.runner().claim(1);
      assertThat(engine.runner().giveUpOrPutOff(spent)).as("while it is running").isFalse();
      time.advance(Duration.ofMinutes(1));
      assertThat(engine.runner().spent(0)).extracting(SavedTask::id).containsExactly(spent.id());
      assertThat(engine.runner().giveUpOrPutOff(spent)).isTrue();
      assertThat(jobs.abandoned).containsExactly(new AbandonedTask.Lost<>(new Job("ship")));
      assertThat(engine.state("a").notes()).containsExactly("do ship", "abandoned");
      assertThat(engine.runner().giveUpOrPutOff(spent)).as("once it is over").isFalse();
    }

    @Test
    void does_not_let_a_last_attempt_outlive_the_deadline() {
      time.advance(Duration.ofDays(7).minusSeconds(30));
      engine.runner().claim(1);
      time.advance(Duration.ofSeconds(30));
      assertThat(engine.runner().giveUpOrPutOff(spent)).isTrue();
      assertThat(jobs.abandoned).containsExactly(new AbandonedTask.Expired<>(new Job("ship")));
    }

    @Test
    void does_not_put_off_a_task_that_is_no_longer_spent() {
      var now = new AtomicReference<>(Instant.parse("2026-01-05T09:00:00Z"));
      InstantSource source = now::get;
      TaskHandler<Job, String> handler =
          new TaskHandler<>() {
            @Override
            public TaskPolicy policyFor(Job task) {
              return TaskPolicy.once();
            }

            @Override
            public TaskOutcome<String> perform(Job task, TaskContext context) {
              return TaskOutcome.done();
            }

            @Override
            public Optional<String> onAbandoned(AbandonedTask<Job> task, TaskContext context) {
              now.set(now.get().minus(Duration.ofDays(1)));
              throw new IllegalStateException("not today");
            }
          };
      var other =
          Notebook.servers(shelf, source.withZone(ZoneOffset.UTC)).get().tasks(handler).testable();
      SavedTask before = shelf.task("a");
      now.set(before.deadline());
      assertThat(other.runner().giveUpOrPutOff(before)).isFalse();
      assertThat(shelf.task("a")).isEqualTo(before);
    }

    @Test
    void leaves_an_instance_somebody_else_is_changing() {
      time.advance(Duration.ofDays(7));
      shelf.keepBusy(List.of("a"));
      assertThat(engine.runner().giveUpOrPutOff(spent)).isFalse();
      assertThat(jobs.abandoned).isEmpty();
    }

    @Test
    void looks_again_later_when_the_instance_cannot_be_read() {
      engine.runner().claim(1);
      time.advance(Duration.ofMinutes(1));
      shelf.spoilEvents(1);
      assertThat(engine.runner().giveUpOrPutOff(spent)).isTrue();
      assertThat(jobs.abandoned).isEmpty();
      assertThat(engine.runner().spent(0)).as("until a minute has gone by").isEmpty();
      time.advance(Duration.ofMinutes(1));
      assertThat(engine.runner().spent(0)).extracting(SavedTask::id).containsExactly(spent.id());
    }
  }

  /** The first attempt outlives its timeout, so a second is running before it comes back. */
  @Nested
  class With_two_attempts_running {

    private Task<Job> first;
    private Task<Job> second;

    private TestableMachine<Notebook, String, String, Job> engine(Notebook.Work work) {
      Jobs jobs = new Jobs(TaskPolicy.retrying(3), work);
      var engine = Notebook.servers(time).get().tasks(jobs).testable();
      engine.tell("a", "do charge");
      first = engine.runner().claim(1).getFirst();
      time.advance(Duration.ofMinutes(1));
      second = engine.runner().claim(1).getFirst();
      return engine;
    }

    private static TaskOutcome<String> answer(Job job, TaskContext context) {
      return TaskOutcome.tell("attempt " + context.attempt());
    }

    @Test
    void the_first_to_answer_is_believed() {
      var engine = engine(With_two_attempts_running::answer);
      engine.runner().perform(first);
      assertThat(engine.openTasks("a")).isEmpty();
      engine.runner().perform(second);
      assertThat(engine.state("a").notes()).containsExactly("do charge", "attempt 1");
    }

    @Test
    void an_answer_that_is_not_used_is_logged() {
      Logger logger = (Logger) LoggerFactory.getLogger(TaskRunner.class);
      ListAppender<ILoggingEvent> logged = new ListAppender<>();
      logged.start();
      logger.addAppender(logged);
      try {
        var engine = engine(With_two_attempts_running::answer);
        engine.runner().perform(second);
        assertThat(logged.list).isEmpty();
        engine.runner().perform(first);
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

    @Test
    void a_late_answer_calls_off_the_next_attempt() {
      var engine =
          engine((job, context) -> {
            if (context.attempt() == 2) {
              throw new IOException("down");
            }
            return answer(job, context);
          });
      engine.runner().perform(second);
      engine.runner().perform(first);
      time.elapse(Duration.ofMinutes(5), engine);
      assertThat(engine.state("a").notes()).containsExactly("do charge", "attempt 1");
    }

    @Test
    void a_late_exception_does_not_queue_another_attempt() {
      var engine =
          engine((job, context) -> {
            throw new IOException("down");
          });
      var presumedLostAt = engine.nextDue();
      engine.runner().perform(first);
      assertThat(engine.nextDue()).isEqualTo(presumedLostAt);
      engine.runner().perform(second);
      assertThat(engine.nextDue()).isNotEqualTo(presumedLostAt);
    }

    @Test
    void waiting_for_a_reply_is_not_an_answer() {
      var engine =
          engine((job, context) ->
              context.attempt() == 1 ? TaskOutcome.awaitReply() : answer(job, context));
      engine.runner().perform(first);
      engine.runner().perform(second);
      assertThat(engine.state("a").notes()).containsExactly("do charge", "attempt 2");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"", "  ", "a\0b", "a\nb"})
  void an_instance_needs_a_usable_id(String id) {
    var notebooks = Notebook.servers(time).get().tasks(working(TaskPolicy.once())).testable();
    assertThatIllegalArgumentException().isThrownBy(() -> notebooks.tell(id, "hello"));
  }

  @Test
  void an_instances_id_has_a_longest_length() {
    var notebooks = Notebook.servers(time).get().tasks(working(TaskPolicy.once())).testable();
    String longest = "x".repeat(200);
    assertThat(notebooks.tell(longest, "hello")).isInstanceOf(TellOutcome.Accepted.class);
    String longer = longest + "x";
    assertThatIllegalArgumentException().isThrownBy(() -> notebooks.tell(longer, "hello"));
  }

  @Nested
  class That_cannot_be_read {

    private final Shelf shelf = new Shelf();
    private final Jobs jobs = working(TaskPolicy.once());
    private final TestableMachine<Notebook, String, String, Job> notebooks =
        Notebook.servers(shelf, time).get().tasks(jobs).testable();

    @Test
    void does_not_hold_up_its_instance() {
      notebooks.tell("stuck-1", "do ship");
      shelf.spoilTasks();
      assertThat(notebooks.tell("stuck-1", "hello")).isInstanceOf(TellOutcome.Accepted.class);
      notebooks.tell("stuck-1", "do charge");
      notebooks.runDue();
      assertThat(notebooks.state("stuck-1").notes())
          .containsExactly("do ship", "hello", "do charge", "done");
      assertThat(jobs.abandoned).isEmpty();
    }

    @Test
    void does_not_hold_up_others_claimed_with_it() {
      notebooks.tell("stuck", "do ship");
      shelf.spoilTasks();
      notebooks.tell("fine", "do ship");
      try (var _ = Worker.start(notebooks.runner(), Duration.ofHours(1), 2)) {
        await().until(() -> notebooks.state("fine").notes().contains("done"));
        await().until(() -> shelf.task("stuck").progress().attemptsMade() == 0);
      }
      assertThat(notebooks.openTasks("fine")).isEmpty();
    }

    @Test
    void is_performed_once_something_can_read_it() {
      notebooks.tell("stuck-2", "do ship");
      shelf.spoilTasks();
      time.elapse(Duration.ofMinutes(10), notebooks);
      assertThat(jobs.attempts).isEmpty();
      shelf.restore();
      time.elapse(Duration.ofMinutes(1), notebooks);
      assertThat(jobs.attempts).singleElement().extracting(TaskContext::attempt).isEqualTo(1);
      assertThat(notebooks.state("stuck-2").notes()).containsExactly("do ship", "done");
    }

    @Test
    void is_abandoned_at_its_deadline() {
      var brief = working(TaskPolicy.once().totalTimeout(Duration.ofMinutes(5)));
      var notebooks = Notebook.servers(shelf, time).get().tasks(brief).testable();
      notebooks.tell("stuck-3", "do ship");
      shelf.spoilTasks();
      time.elapse(Duration.ofMinutes(4), notebooks);
      assertThat(brief.abandoned).isEmpty();
      time.elapse(Duration.ofMinutes(1), notebooks);
      assertThat(brief.abandoned)
          .singleElement()
          .isInstanceOfSatisfying(
              AbandonedTask.Unreadable.class,
              unreadable -> {
                assertThat(unreadable.body()).asString().isEqualTo(Shelf.RUBBISH);
                assertThat(unreadable.cause()).isNotNull();
              });
      assertThat(notebooks.state("stuck-3").notes()).containsExactly("do ship", "abandoned");
    }
  }
}
