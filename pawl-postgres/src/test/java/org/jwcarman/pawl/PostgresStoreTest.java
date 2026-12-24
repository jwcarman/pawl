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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.jwcarman.pawl.Counter.Command;
import org.jwcarman.pawl.Counter.Event;
import org.jwcarman.pawl.Counter.Task;
import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

@Timeout(60)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PostgresStoreTest {

  private final String type = "counter-" + UUID.randomUUID();
  private final List<String> reported = Collections.synchronizedList(new ArrayList<>());
  private final TestableStateMachine<Integer, Command, Event, Task> counters =
      Counter.builder(type, context -> reported.add(context.instanceId())).engine();
  private final JdbcClient app = JdbcClient.create(Backing.dataSource());
  private final TransactionTemplate caller =
      new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
  private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();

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
      Future<Receipt> rival = threads.submit(() -> counters.tell("a", new Command.Add(10)));
      assertThatThrownBy(() -> rival.get(200, TimeUnit.MILLISECONDS))
          .isInstanceOf(TimeoutException.class);
      commit.countDown();
      slow.get();
      assertThat(rival.get()).isEqualTo(Receipt.ACCEPTED);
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
      threads.submit(counters::runDue).get(5, TimeUnit.SECONDS);
      assertThat(reported).containsExactly("b");
      commit.countDown();
      slow.get();
    }

    @Test
    void under_repeatable_read_a_stale_caller_fails_rather_than_overwrites() {
      TransactionTemplate repeatable =
          new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
      repeatable.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
      counters.tell("a", new Command.Add(1));
      assertThatThrownBy(() ->
              repeatable.executeWithoutResult(status -> {
                saveOrder("a"); // fixes the snapshot
                rivalAdds(10);
                counters.tell("a", new Command.Add(100));
              }))
          .isInstanceOf(ConcurrencyFailureException.class);
      assertThat(orders()).isZero();
      assertThat(counters.state("a")).isEqualTo(11);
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
          await(bothHoldOne);
          counters.tell(second, new Command.Add(1));
        });
        return true;
      } catch (DataAccessException _) {
        return false;
      }
    }

    private void await(CyclicBarrier barrier) {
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
    void no_step_is_lost_even_on_an_instances_first() throws Exception {
      Callable<Receipt> add = () -> counters.tell("a", new Command.Add(1));
      for (Future<Receipt> added : threads.invokeAll(Collections.nCopies(200, add))) {
        assertThat(added.get()).isEqualTo(Receipt.ACCEPTED);
      }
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
