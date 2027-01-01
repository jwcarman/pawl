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
import static org.awaitility.Awaitility.await;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.jwcarman.pawl.Counter.Command;
import org.jwcarman.pawl.Counter.Event;
import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Timeout(60)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PostgresTransactionTest {

  private final String type = "counter-" + UUID.randomUUID();
  private final List<String> reported = Collections.synchronizedList(new ArrayList<>());
  private final TestableStateMachine<Integer, Command, Event> counters =
      Counter.builder(type, context -> reported.add(context.instanceId())).testable();
  private final JdbcClient app = JdbcClient.create(Backing.dataSource());
  private final TransactionTemplate caller =
      new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
  private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();

  private TestableMachine<Integer, Command, Event, Counter.Task> counters() {
    return counters(Clock.systemUTC());
  }

  private TestableMachine<Integer, Command, Event, Counter.Task> counters(Clock clock) {
    return Backing.pawl()
        .clock(clock)
        .stateMachine(type)
        .states(Integer.class, new Counter()::initial)
        .events(Event.class, new Counter()::apply)
        .tasks(
            Counter.Task.class, new Counter.Reporter(context -> reported.add(context.instanceId())))
        .decider(new Counter())
        .testable();
  }

  @BeforeEach
  void an_application_table() {
    app.sql("CREATE TABLE IF NOT EXISTS app_order (id text PRIMARY KEY)").update();
  }

  @AfterEach
  void stop() {
    threads.shutdownNow();
  }

  private void saveOrder(String id) {
    app.sql("INSERT INTO app_order (id) VALUES (?)").param(type + id).update();
  }

  private long orders() {
    return app.sql("SELECT count(*) FROM app_order WHERE id LIKE ?")
        .param(type + "%")
        .query(Long.class)
        .single();
  }

  @Nested
  class Inside_the_callers_transaction {

    @Test
    void both_commit_together() {
      caller.executeWithoutResult(status -> {
        saveOrder("a");
        counters.tell("a", new Command.Add(1));
      });
      counters.runDue();
      assertThat(orders()).isEqualTo(1);
      assertThat(counters.state("a")).isEqualTo(1);
      assertThat(reported).containsExactly("a");
    }

    @Test
    void the_outcome_has_the_state_before_anybody_else_can_see_it() {
      counters.tell("a", new Command.Add(1));
      caller.executeWithoutResult(status -> {
        assertThat(counters.tell("a", new Command.Add(10)).state()).isEqualTo(11);
        assertThat(threads.submit(() -> counters.state("a")))
            .succeedsWithin(5, TimeUnit.SECONDS)
            .isEqualTo(1);
        status.setRollbackOnly();
      });
      assertThat(counters.state("a")).isEqualTo(1);
    }

    @Test
    void neither_survives_a_rollback() {
      caller.executeWithoutResult(status -> {
        saveOrder("a");
        counters.tell("a", new Command.Add(1));
        status.setRollbackOnly();
      });
      counters.runDue();
      assertThat(orders()).isZero();
      assertThat(counters.history("a")).isEmpty();
      assertThat(reported).isEmpty();
    }

    @Test
    void a_machine_that_fails_takes_the_callers_writes_with_it() {
      assertThatThrownBy(() ->
              caller.executeWithoutResult(status -> {
                saveOrder("a");
                counters.tell("a", new Command.Break());
              }))
          .hasMessage("broken machine");
      assertThat(orders()).isZero();
    }

    @Test
    void nothing_is_performed_before_the_commit() throws Exception {
      CountDownLatch told = new CountDownLatch(1);
      CountDownLatch commit = new CountDownLatch(1);
      Future<?> slow = slowCaller(told, commit);
      told.await();
      counters.runDue();
      assertThat(reported).isEmpty();
      commit.countDown();
      slow.get();
      counters.runDue();
      assertThat(reported).containsExactly("a");
    }

    @Test
    void work_cannot_be_performed() {
      assertThatThrownBy(() -> caller.executeWithoutResult(status -> counters.runDue()))
          .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void a_rival_waits_and_then_sees_the_commit() throws Exception {
      CountDownLatch told = new CountDownLatch(1);
      CountDownLatch commit = new CountDownLatch(1);
      Future<?> slow = slowCaller(told, commit);
      told.await();
      Future<TellOutcome<Integer, Event>> rival =
          threads.submit(() -> counters.tell("a", new Command.Add(10)));
      assertThatThrownBy(() -> rival.get(200, TimeUnit.MILLISECONDS))
          .isInstanceOf(TimeoutException.class);
      commit.countDown();
      slow.get();
      assertThat(rival.get().state()).isEqualTo(11);
      assertThat(counters.state("a")).isEqualTo(11);
    }

    @Test
    void a_slow_caller_does_not_hold_up_other_instances() throws Exception {
      counters.tell("a", new Command.Add(1));
      counters.tell("b", new Command.Add(1));
      CountDownLatch told = new CountDownLatch(1);
      CountDownLatch commit = new CountDownLatch(1);
      Future<?> slow = slowCaller(told, commit);
      told.await();
      try (var _ = Worker.start(counters().runner(), Duration.ofMillis(20), 2)) {
        await().until(() -> counters.openTasks("b").isEmpty());
        assertThat(slow.isDone()).isFalse();
        // The other's answer waits for the caller, and is then saved after it.
        commit.countDown();
        slow.get();
        await().until(() -> counters.openTasks("a").isEmpty());
      }
      assertThat(counters.state("a")).isEqualTo(2);
      assertThat(reported).containsExactlyInAnyOrder("a", "a", "b");
    }

    @Test
    void under_repeatable_read_a_stale_caller_fails_rather_than_overwrites() {
      counters.tell("a", new Command.Add(1));
      failsUnderRepeatableRead(() -> {
        saveOrder("a"); // fixes the snapshot
        rivalAdds(10);
        counters.tell("a", new Command.Add(100));
      });
      assertThat(orders()).isZero();
      assertThat(counters.state("a")).isEqualTo(11);
    }

    @Test
    void under_repeatable_read_a_stale_caller_cannot_be_the_first() {
      failsUnderRepeatableRead(() -> {
        saveOrder("a"); // fixes the snapshot
        rivalAdds(10);
        counters.tell("a", new Command.Add(100));
      });
      assertThat(orders()).isZero();
      assertThat(counters.state("a")).isEqualTo(10);
    }

    @Test
    void under_repeatable_read_a_reply_to_a_task_answered_since_fails() {
      counters.tell("a", new Command.Add(1));
      String taskId = taskOf("a");
      rivalClaims();
      failsUnderRepeatableRead(() -> {
        saveOrder("a"); // fixes the snapshot
        rivalReplies(taskId);
        counters.reply("a", taskId, new Command.RecordReport());
      });
      assertThat(orders()).isZero();
      assertThat(counters.history("a")).as("one report, not two").hasSize(2);
    }

    private void rivalReplies(String taskId) {
      try {
        assertThat(
                threads.submit(() -> counters.reply("a", taskId, new Command.RecordReport())).get())
            .isInstanceOf(ReplyOutcome.Accepted.class);
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    }

    private void failsUnderRepeatableRead(Runnable work) {
      TransactionTemplate transaction = repeatable();
      assertThatThrownBy(() -> transaction.executeWithoutResult(status -> work.run()))
          .isInstanceOf(ConcurrencyFailureException.class);
    }

    private TransactionTemplate repeatable() {
      TransactionTemplate repeatable =
          new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
      repeatable.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
      return repeatable;
    }

    private String taskOf(String instanceId) {
      return Backing.postgres().taskStore(type).open(instanceId).getFirst().id().toString();
    }

    private void rivalClaims() {
      try {
        assertThat(threads.submit(() -> counters().runner().claim(1)).get()).hasSize(1);
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    }

    @Test
    void under_repeatable_read_a_claim_since_does_not_matter_to_a_command() {
      counters.tell("a", new Command.Add(1));
      repeatable()
          .executeWithoutResult(status -> {
            saveOrder("a"); // fixes the snapshot
            rivalClaims();
            counters.tell("a", new Command.Add(10));
          });
      assertThat(orders()).isEqualTo(1);
      assertThat(counters.state("a")).isEqualTo(11);
    }

    @Test
    void under_repeatable_read_a_reply_to_a_task_claimed_since_fails() {
      counters.tell("a", new Command.Add(1));
      String taskId = taskOf("a");
      failsUnderRepeatableRead(() -> {
        saveOrder("a"); // fixes the snapshot
        rivalClaims();
        counters.reply("a", taskId, new Command.RecordReport());
      });
      assertThat(orders()).isZero();
      assertThat(counters.openTasks("a")).hasSize(1);
    }

    @Test
    void a_reply_that_is_not_yet_committed_keeps_its_task_from_being_performed() throws Exception {
      counters.tell("a", new Command.Add(1));
      String taskId = taskOf("a");
      rivalClaims();
      // Its attempt is lost, so it would be due again.
      var later = counters(Clock.offset(Clock.systemUTC(), Duration.ofSeconds(3)));
      caller.executeWithoutResult(status -> {
        assertThat(counters.reply("a", taskId, new Command.RecordReport()))
            .isInstanceOf(ReplyOutcome.Accepted.class);
        try {
          assertThat(threads.submit(() -> later.runner().claim(1)).get(5, TimeUnit.SECONDS))
              .isEmpty();
        } catch (Exception e) {
          throw new IllegalStateException(e);
        }
      });
      assertThat(later.runner().claim(1)).isEmpty();
      assertThat(counters.openTasks("a")).isEmpty();
    }

    @Test
    void two_callers_crossing_over_two_instances_cannot_hang() throws Exception {
      CyclicBarrier bothHoldOne = new CyclicBarrier(2);
      Future<Boolean> one = threads.submit(() -> crossing("a", "b", bothHoldOne));
      Future<Boolean> two = threads.submit(() -> crossing("b", "a", bothHoldOne));
      assertThat(List.of(one.get(), two.get())).containsExactlyInAnyOrder(true, false);
      assertThat(counters.state("a")).isEqualTo(1);
      assertThat(counters.state("b")).isEqualTo(1);
    }

    private boolean crossing(String first, String second, CyclicBarrier bothHoldOne) {
      try {
        caller.executeWithoutResult(status -> {
          counters.tell(first, new Command.Add(1));
          meet(bothHoldOne);
          counters.tell(second, new Command.Add(1));
        });
        return true;
      } catch (DataAccessException _) {
        return false;
      }
    }

    private void meet(CyclicBarrier barrier) {
      try {
        barrier.await();
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    }

    private void rivalAdds(int n) {
      try {
        threads.submit(() -> counters.tell("a", new Command.Add(n))).get();
      } catch (Exception e) {
        throw new IllegalStateException(e);
      }
    }

    private Future<?> slowCaller(CountDownLatch told, CountDownLatch commit) {
      Callable<Void> work =
          () -> {
            caller.executeWithoutResult(status -> {
              counters.tell("a", new Command.Add(1));
              told.countDown();
              try {
                commit.await();
              } catch (InterruptedException e) {
                throw new IllegalStateException(e);
              }
            });
            return null;
          };
      return threads.submit(work);
    }
  }

  @Nested
  class When_many_compete {

    @Test
    void one_reply_is_accepted_and_the_others_are_told_so() throws Exception {
      var remembering =
          Backing.pawl()
              .stateMachine(type)
              .states(Integer.class, new Counter()::initial)
              .events(Event.class, new Counter()::apply)
              .tasks(Counter.Task.class, new Counter.Reporter(context -> {}))
              .decider(new Counter())
              .rememberReplies(Duration.ofHours(1))
              .testable();
      remembering.tell("a", new Command.Add(1));
      String taskId = remembering.runner().claim(1).getFirst().id().toString();
      Callable<ReplyOutcome<Integer, Event>> reply =
          () -> remembering.reply("a", taskId, new Command.RecordReport());
      int accepted = 0;
      int tooLate = 0;
      for (Future<ReplyOutcome<Integer, Event>> replied :
          threads.invokeAll(Collections.nCopies(20, reply))) {
        switch (replied.get()) {
          case ReplyOutcome.Accepted<Integer, Event> _ -> accepted++;
          case ReplyOutcome.AlreadyAnswered<Integer, Event> _ -> tooLate++;
          default -> throw new AssertionError("neither: " + replied.get());
        }
      }
      assertThat(accepted).isEqualTo(1);
      assertThat(tooLate).isEqualTo(19);
      assertThat(remembering.history("a")).hasSize(2);
    }

    @Test
    void no_step_is_lost_even_on_an_instances_first() throws Exception {
      Callable<TellOutcome<Integer, Event>> add = () -> counters.tell("a", new Command.Add(1));
      List<Integer> totals = new ArrayList<>();
      for (Future<TellOutcome<Integer, Event>> added :
          threads.invokeAll(Collections.nCopies(200, add))) {
        totals.add(added.get().state());
      }
      assertThat(totals)
          .as("each led to a state of its own")
          .containsExactlyInAnyOrderElementsOf(IntStream.rangeClosed(1, 200).boxed().toList());
      assertThat(counters.state("a")).isEqualTo(200);
      Callable<Void> work =
          () -> {
            counters.runDue();
            return null;
          };
      for (Future<Void> done : threads.invokeAll(Collections.nCopies(8, work))) {
        done.get();
      }
      counters.runDue();
      assertThat(reported).hasSize(200);
      assertThat(counters.openTasks("a")).isEmpty();
    }
  }

  @Nested
  class When_one_instance_is_broken {

    @Test
    void the_others_still_run_and_the_failure_is_heard() {
      counters.tell("bad", new Command.Add(-1));
      counters.tell("good", new Command.Add(1));
      assertThatThrownBy(counters::runDue).hasMessage("broken machine");
      assertThat(reported).contains("good");
      assertThat(counters.openTasks("good")).isEmpty();
      assertThat(counters.openTasks("bad")).hasSize(1);
    }
  }
}
