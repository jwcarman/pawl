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

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.jwcarman.pawl.Counter.Command;
import org.jwcarman.pawl.Counter.Event;
import org.jwcarman.pawl.Counter.Task;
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
    return servers.get().performing(new Counter.Reporter(reporter)).engine();
  }

  private static void until(BooleanSupplier condition) throws InterruptedException {
    while (!condition.getAsBoolean()) {
      TimeUnit.MILLISECONDS.sleep(5);
    }
  }

  @Test
  void a_caller_who_has_not_committed_does_not_wake_it() throws Exception {
    var counters = counters(servers(), report);
    TransactionTemplate caller =
        new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
    try (Worker _ = Worker.start(counters, NEVER, 1)) {
      caller.executeWithoutResult(status -> {
        counters.tell("undone", new Command.Add(1));
        status.setRollbackOnly();
      });
      caller.executeWithoutResult(status -> {
        counters.tell("done", new Command.Add(1));
        // Long enough that a wake-up sent now would find nothing, and then never look again.
        pause();
      });
      until(() -> !reported.isEmpty());
    }
    assertThat(reported).containsExactly("done");
  }

  @Test
  void two_workers_share_the_work_without_repeating_it() throws Exception {
    var servers = servers();
    var here = counters(servers, report);
    var there = counters(servers, report);
    try (Worker _ = Worker.start(here, Duration.ofMillis(20), 4);
        Worker _ = Worker.start(there, Duration.ofMillis(20), 4)) {
      for (int i = 0; i < 100; i++) {
        here.tell("m" + i % 10, new Command.Add(1));
      }
      until(() -> reported.size() >= 100);
    }
    assertThat(reported).hasSize(100);
  }

  private static void pause() {
    try {
      TimeUnit.MILLISECONDS.sleep(200);
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }
}
