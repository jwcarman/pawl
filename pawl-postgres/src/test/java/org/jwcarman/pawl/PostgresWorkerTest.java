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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.jwcarman.pawl.Counter.Command;
import org.jwcarman.pawl.Counter.Event;
import org.jwcarman.pawl.Counter.Task;
import org.jwcarman.pawl.test.VirtualTime;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PostgresWorkerTest {

  /** So long that anything performed was started by a wake-up, not a poll. */
  private static final Duration NEVER = Duration.ofHours(1);

  private final List<String> reported = Collections.synchronizedList(new ArrayList<>());
  private final Consumer<TaskContext> report = context -> reported.add(context.instanceId());

  /** Counters on several servers that share what is saved. */
  private static Supplier<StateMachineBuilder<Integer, Command, Event, Task>> servers() {
    return Backing.POSTGRES.servers(Clock.systemUTC(), new Counter());
  }

  private static Engine<Integer, Command, Event, Task> counters(
      Supplier<StateMachineBuilder<Integer, Command, Event, Task>> servers,
      Consumer<TaskContext> reporter) {
    return servers.get().taskHandler(new Counter.Reporter(reporter)).engine();
  }

  @Test
  void a_caller_who_has_not_committed_does_not_wake_it() {
    var counters = counters(servers(), report);
    TransactionTemplate caller =
        new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
    try (var _ = Worker.start(counters, NEVER, 1)) {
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
    try (var _ = Worker.start(here, Duration.ofMillis(20), 4);
        var _ = Worker.start(there, Duration.ofMillis(20), 4)) {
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
    var reminders =
        Backing.POSTGRES
            .servers(time, new Reminders())
            .get()
            .taskHandler(new Reminders.Handler())
            .engine();
    var woken = new AtomicInteger();
    reminders.onWork(woken::incrementAndGet);
    TransactionTemplate caller =
        new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
    caller.executeWithoutResult(status -> {
      reminders.tell("a", "remind me");
      time.advance(Reminders.LATER);
      assertThat(woken).as("before the commit").hasValue(0);
    });
    assertThat(woken).hasValue(1);
  }

  /** Performs a task later than it is asked for. */
  private static final class Reminders implements Decider<String, String, String, String> {
    private static final Duration LATER = Duration.ofMinutes(1);

    @Override
    public String initial() {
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

    private static final class Handler implements TaskHandler<String, String> {
      @Override
      public TaskPolicy policyFor(String task) {
        return TaskPolicy.once();
      }

      @Override
      public TaskOutcome<String> perform(String task, TaskContext context) {
        return TaskOutcome.done();
      }

      @Override
      public Optional<String> onAbandoned(AbandonedTask<String> abandoned, TaskContext context) {
        return Optional.empty();
      }
    }
  }
}
