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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.jwcarman.pawl.Counter.Command;
import org.jwcarman.pawl.Counter.Event;
import org.jwcarman.pawl.Counter.Task;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class WorkerTest {

  /** So long that anything performed was started by a wake-up, not a poll. */
  private static final Duration NEVER = Duration.ofHours(1);

  private final List<String> reported = Collections.synchronizedList(new ArrayList<>());
  private final Consumer<TaskContext> report = context -> reported.add(context.instanceId());

  /** Counters on several servers that share what is saved. */
  private static Supplier<StateMachineBuilder<Integer, Command, Event, Task>> servers(
      Backing backing) {
    return backing.servers(Clock.systemUTC(), new Counter());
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

  private static void await(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void performs_what_is_told_without_waiting_for_a_poll(Backing backing) throws Exception {
    var counters = counters(servers(backing), report);
    try (Worker _ = Worker.start(counters, NEVER, 4)) {
      for (int i = 0; i < 50; i++) {
        counters.tell("m" + i % 5, new Command.Add(1));
      }
      until(() -> IntStream.range(0, 5).allMatch(i -> counters.openTasks("m" + i).isEmpty()));
    }
    assertThat(reported).hasSize(50);
    for (int i = 0; i < 5; i++) {
      assertThat(counters.openTasks("m" + i)).isEmpty();
      assertThat(counters.state("m" + i)).isEqualTo(10);
    }
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void performs_several_at_once_but_no_more_than_asked(Backing backing) throws Exception {
    AtomicInteger running = new AtomicInteger();
    AtomicInteger most = new AtomicInteger();
    CountDownLatch full = new CountDownLatch(3);
    var counters =
        counters(
            servers(backing),
            context -> {
              most.accumulateAndGet(running.incrementAndGet(), Math::max);
              full.countDown();
              await(full);
              running.decrementAndGet();
            });
    for (int i = 0; i < 12; i++) {
      counters.tell("m" + i, new Command.Add(1));
    }
    try (Worker _ = Worker.start(counters, NEVER, 3)) {
      until(() -> IntStream.range(0, 12).allMatch(i -> counters.openTasks("m" + i).isEmpty()));
    }
    assertThat(most.get()).isEqualTo(3);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void polls_for_work_left_by_somebody_else(Backing backing) throws Exception {
    var servers = servers(backing);
    try (Worker _ = Worker.start(counters(servers, report), Duration.ofMillis(50), 1)) {
      counters(servers, report).tell("a", new Command.Add(1));
      until(() -> !reported.isEmpty());
    }
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void closing_waits_for_what_is_running_and_starts_nothing_else(Backing backing) throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch finish = new CountDownLatch(1);
    var counters =
        counters(
            servers(backing),
            context -> {
              started.countDown();
              await(finish);
              report.accept(context);
            });
    counters.tell("a", new Command.Add(1));
    counters.tell("b", new Command.Add(1));
    Worker worker = Worker.start(counters, NEVER, 1);
    started.await();
    Thread closer = Thread.startVirtualThread(worker::close);
    assertThat(closer.join(Duration.ofMillis(200))).isFalse();
    finish.countDown();
    closer.join();
    assertThat(reported).hasSize(1);
    assertThat(counters.openTasks(reported.getFirst())).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_broken_machine_does_not_stop_it(Backing backing) throws Exception {
    var counters = counters(servers(backing), report);
    try (Worker _ = Worker.start(counters, NEVER, 1)) {
      counters.tell("bad", new Command.Add(-1));
      until(() -> reported.contains("bad"));
      counters.tell("good", new Command.Add(1));
      until(() -> reported.contains("good"));
    }
    assertThat(counters.openTasks("good")).isEmpty();
  }

  @Test
  void a_caller_who_has_not_committed_does_not_wake_it() throws Exception {
    var counters = counters(servers(Backing.POSTGRES), report);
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
    var servers = servers(Backing.POSTGRES);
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

  @Test
  void needs_somewhere_to_put_work() {
    var counters = servers(Backing.MEMORY).get();
    assertThatThrownBy(() -> counters.tasksAtOnce(0)).isInstanceOf(IllegalArgumentException.class);
  }

  private static void pause() {
    try {
      TimeUnit.MILLISECONDS.sleep(200);
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }
}
