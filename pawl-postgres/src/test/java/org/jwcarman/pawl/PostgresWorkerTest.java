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
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.Counter.Command;
import org.jwcarman.pawl.Counter.Event;
import org.jwcarman.pawl.Counter.Task;
import org.jwcarman.pawl.postgres.PostgresBackend;
import org.jwcarman.pawl.test.VirtualTime;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PostgresWorkerTest {

  /** So long that anything performed was started by a wake-up, not a poll. */
  private static final Duration NEVER = Duration.ofHours(1);

  private final List<String> reported = Collections.synchronizedList(new ArrayList<>());
  private final Consumer<TaskContext> report = context -> reported.add(context.instanceId());

  /** Counters on several servers that share what is saved. */
  private static Supplier<Backing.Ruled<Integer, Command, Event, Task>> servers() {
    return Backing.POSTGRES.servers(
        Clock.systemUTC(),
        Integer.class,
        Event.class,
        Counter.Task.class,
        new Counter(),
        new Counter());
  }

  private static TestableMachine<Integer, Command, Event, Task> counters(
      Supplier<Backing.Ruled<Integer, Command, Event, Task>> servers,
      Consumer<TaskContext> reporter) {
    return servers.get().tasks(new Counter.Reporter(reporter)).testable();
  }

  @Test
  void a_caller_who_has_not_committed_does_not_wake_it() {
    var counters = counters(servers(), report);
    TransactionTemplate caller =
        new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
    try (var _ = Worker.start(counters.runner(), NEVER, 1)) {
      caller.executeWithoutResult(status -> {
        counters.tell("undone", new Command.Add(1));
        status.setRollbackOnly();
      });
      caller.executeWithoutResult(status -> {
        counters.tell("done", new Command.Add(1));
        // Long enough that a wake-up sent now would find nothing, and then never look again.
        await().during(Duration.ofMillis(200)).until(reported::isEmpty);
      });
      await().until(() -> !reported.isEmpty());
    }
    assertThat(reported).containsExactly("done");
  }

  @Test
  void two_workers_share_the_work_without_repeating_it() {
    var servers = servers();
    var here = counters(servers, report);
    var there = counters(servers, report);
    try (var _ = Worker.start(here.runner(), Duration.ofMillis(20), 4);
        var _ = Worker.start(there.runner(), Duration.ofMillis(20), 4)) {
      for (int i = 0; i < 100; i++) {
        here.tell("m" + i % 10, new Command.Add(1));
      }
      await().until(() -> reported.size() >= 100);
    }
    assertThat(reported).hasSize(100);
  }

  @Test
  void a_task_that_comes_due_before_its_caller_commits_wakes_it() {
    var time = new VirtualTime(Instant.parse("2026-01-01T12:00:00Z"));
    var reminders = reminders(time, Ending.DONE);
    var woken = new AtomicInteger();
    reminders.stepper().onWork(woken::incrementAndGet);
    TransactionTemplate caller =
        new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
    caller.executeWithoutResult(status -> {
      reminders.tell("a", "remind me");
      time.advance(Reminders.LATER);
      assertThat(woken).as("before the commit").hasValue(0);
    });
    assertThat(woken).hasValue(1);
  }

  /** How an attempt can end with nothing to tell the state machine. */
  private enum Ending {
    DONE,
    AWAITING_REPLY,
    TO_BE_TRIED_AGAIN
  }

  private static TestableMachine<String, String, String, String> reminders(
      VirtualTime time, Ending ending) {
    return Backing.POSTGRES
        .servers(time, String.class, String.class, String.class, new Reminders(), new Reminders())
        .get()
        .tasks(new Reminders.Handler(ending))
        .testable();
  }

  @ParameterizedTest
  @EnumSource
  void an_attempt_with_nothing_to_tell_does_not_wait_for_its_instance(Ending ending) {
    var time = new VirtualTime(Instant.parse("2026-01-01T12:00:00Z"));
    var reminders = reminders(time, ending);
    reminders.tell("a", "remind me");
    time.advance(Reminders.LATER);
    var claimed = reminders.runner().claim(1).getFirst();
    TransactionTemplate rival =
        new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
    rival.executeWithoutResult(_ -> {
      reminders.tell("a", "and again");
      assertThat(CompletableFuture.runAsync(() -> reminders.runner().perform(claimed)))
          .succeedsWithin(Duration.ofSeconds(10));
    });
    assertThat(reminders.state("a")).isEqualTo("and again");
    assertThat(reminders.openTasks("a")).hasSize(ending == Ending.DONE ? 1 : 2);
    assertThat(reminders.awaitingReply("a")).hasSize(ending == Ending.AWAITING_REPLY ? 1 : 0);
  }

  private static void waits(CompletableFuture<?> work) {
    await().during(Duration.ofMillis(200)).until(() -> !work.isDone());
  }

  @ParameterizedTest
  @EnumSource
  void an_attempt_that_ends_while_its_reply_is_being_saved_leaves_the_reply_alone(Ending ending) {
    var time = new VirtualTime(Instant.parse("2026-01-01T12:00:00Z"));
    var reminders = reminders(time, ending);
    reminders.tell("a", "remind me");
    time.advance(Reminders.LATER);
    var claimed = reminders.runner().claim(1).getFirst();
    TransactionTemplate rival =
        new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
    var attempt =
        rival.execute(_ -> {
          assertThat(reminders.reply("a", claimed.id().toString(), "answered"))
              .isInstanceOf(ReplyOutcome.Accepted.class);
          var ends = CompletableFuture.runAsync(() -> reminders.runner().perform(claimed));
          waits(ends);
          return ends;
        });
    assertThat(attempt).succeedsWithin(Duration.ofSeconds(10));
    assertThat(reminders.history("a"))
        .extracting(Recorded::event)
        .containsExactly("remind me", "answered");
    assertThat(reminders.openTasks("a"))
        .as("only what the answer asked for")
        .containsExactly("answered");
    assertThat(reminders.awaitingReply("a")).isEmpty();
  }

  @Test
  void a_last_attempt_that_fails_waits_for_its_instance_and_then_is_abandoned() {
    var time = new VirtualTime(Instant.parse("2026-01-01T12:00:00Z"));
    var reminders = reminders(time, Ending.TO_BE_TRIED_AGAIN);
    reminders.tell("a", "remind me");
    time.advance(Reminders.LATER);
    reminders.runner().perform(reminders.runner().claim(1).getFirst());
    time.advance(Duration.ofHours(1));
    var last = reminders.runner().claim(1).getFirst();
    TransactionTemplate rival =
        new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
    var attempt =
        rival.execute(_ -> {
          reminders.tell("a", "and again");
          var ends = CompletableFuture.runAsync(() -> reminders.runner().perform(last));
          waits(ends);
          return ends;
        });
    assertThat(attempt).succeedsWithin(Duration.ofSeconds(10));
    assertThat(reminders.history("a"))
        .extracting(Recorded::event)
        .containsExactly("remind me", "and again", "gave up");
    assertThat(reminders.openTasks("a")).containsExactlyInAnyOrder("and again", "gave up");
  }

  @Test
  void a_task_whose_instance_cannot_be_read_is_put_off_and_not_lost() {
    var time = new VirtualTime(Instant.parse("2026-01-01T12:00:00Z"));
    var reminders = reminders(time, Ending.DONE);
    String id = "unreadable-" + UUID.randomUUID();
    reminders.tell(id, "remind me");
    var database = JdbcClient.create(Backing.dataSource());
    database
        .sql(
            "UPDATE pawl_instance SET state = NULL, state_events = NULL, revision = NULL WHERE instance_id = ?")
        .param(id)
        .update();
    database
        .sql("UPDATE pawl_event SET body = ? WHERE instance_id = ?")
        .params(new byte[] {'x'}, id)
        .update();
    time.advance(Duration.ofDays(30));
    var spent = reminders.runner().spent(0);
    assertThat(spent).hasSize(1);
    assertThat(reminders.runner().giveUp(spent.getFirst())).isTrue();
    assertThat(reminders.runner().spent(0)).as("until a minute has gone by").isEmpty();
    assertThat(reminders.openTasks(id)).containsExactly("remind me");
    time.advance(Duration.ofMinutes(1));
    assertThat(reminders.runner().spent(0)).hasSize(1);
  }

  @Test
  void it_works_where_repeatable_read_is_what_connections_start_with() {
    var settings = new HikariConfig();
    settings.setDataSource(Backing.dataSource());
    settings.setTransactionIsolation("TRANSACTION_REPEATABLE_READ");
    settings.setMaximumPoolSize(4);
    try (var database = new HikariDataSource(settings)) {
      var counters =
          Pawl.on(
                  new PostgresBackend(database, new JdbcTransactionManager(database)),
                  new JacksonCodecFactory(new JsonMapper()))
              .stateMachine("stricter-" + UUID.randomUUID())
              .states(Integer.class, new Counter()::initial)
              .events(Event.class, new Counter()::apply)
              .tasks(Task.class, new Counter.Reporter(report))
              .decider(new Counter())
              .testable();
      for (int i = 0; i < 5; i++) {
        counters.tell("a", new Command.Add(1));
      }
      try (var _ = Worker.start(counters.runner(), Duration.ofMillis(20), 1)) {
        await().until(() -> counters.openTasks("a").isEmpty());
      }
      assertThat(counters.state("a")).isEqualTo(5);
    }
    assertThat(reported).hasSize(5);
  }

  /** Performs a task later than it is asked for. */
  private static final class Reminders
      implements Projection<String, String>, Decider<String, String, String, String> {
    private static final Duration LATER = Duration.ofMinutes(1);

    @Override
    public String initial(String instanceId) {
      return "";
    }

    @Override
    public String apply(String state, String event) {
      return event;
    }

    @Override
    public Decision<String, String> decide(String state, String command, Instant now) {
      return happened(command).performAfter(LATER, command);
    }

    private record Handler(Ending ending) implements TaskHandler<String, String> {
      @Override
      public TaskPolicy policyFor(String task) {
        return TaskPolicy.retrying(2);
      }

      @Override
      public TaskOutcome<String> perform(String task, TaskContext context) throws IOException {
        return switch (ending) {
          case DONE -> TaskOutcome.done();
          case AWAITING_REPLY -> TaskOutcome.awaitReply();
          case TO_BE_TRIED_AGAIN -> throw new IOException("not this time");
        };
      }

      @Override
      public Optional<String> onAbandoned(AbandonedTask<String> abandoned, TaskContext context) {
        return Optional.of("gave up");
      }
    }
  }
}
