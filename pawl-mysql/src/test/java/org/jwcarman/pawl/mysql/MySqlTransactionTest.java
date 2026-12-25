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
package org.jwcarman.pawl.mysql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Decider;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.Recorded;
import org.jwcarman.pawl.ReplyOutcome;
import org.jwcarman.pawl.Snapshots;
import org.jwcarman.pawl.StateMachine;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.jwcarman.pawl.TellOutcome;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/** What a caller sees who does its own work in MySQL and tells a state machine in one go. */
@Timeout(60)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class MySqlTransactionTest {

  private static final int ANSWER = 0;
  private static final int NOTHING = -1;

  /** Adds up what it is told, and asks for each to be reported. An answer adds nothing. */
  private static final class Totals implements Decider<Integer, Integer, Integer, Integer> {
    @Override
    public Integer initial() {
      return 0;
    }

    @Override
    public Integer apply(Integer total, Integer added) {
      return total + added;
    }

    @Override
    public Decision<Integer, Integer> decide(Integer total, Integer command, Instant now) {
      return switch (command) {
        case NOTHING -> ignore();
        case ANSWER -> happened(ANSWER);
        default -> happened(command).perform(command);
      };
    }
  }

  /** Is told of each, and then waits for an answer. */
  private final class Reporter implements TaskHandler<Integer, Integer> {
    @Override
    public TaskPolicy policyFor(Integer added) {
      return TaskPolicy.once();
    }

    @Override
    public TaskOutcome<Integer> perform(Integer added, TaskContext context) {
      asked.add(context);
      return TaskOutcome.awaitReply();
    }

    @Override
    public Optional<Integer> onAbandoned(AbandonedTask<Integer> abandoned, TaskContext context) {
      return Optional.empty();
    }
  }

  private final List<TaskContext> asked = Collections.synchronizedList(new ArrayList<>());
  private final String name = "totals-" + UUID.randomUUID();
  private final JdbcClient app = JdbcClient.create(Database.shared());
  private final TransactionTemplate caller =
      new TransactionTemplate(new JdbcTransactionManager(Database.shared()));
  private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
  private StateMachine<Integer, Integer, Integer> totals;

  @BeforeEach
  void start() {
    app.sql("CREATE TABLE IF NOT EXISTS app_order (id VARCHAR(200) PRIMARY KEY)").update();
    totals =
        Pawl.on(
                Database.storage(Database.shared()),
                new JacksonCodecFactory(JsonMapper.builder().build()))
            .stateMachine(name, new Totals())
            .taskHandler(new Reporter())
            // So that some of what is told is worked out from events, and not only the last state.
            .snapshots(Snapshots.every(3))
            .start();
  }

  @AfterEach
  void stop() {
    threads.shutdownNow();
    totals.close();
  }

  private void saveOrder(String id) {
    app.sql("INSERT INTO app_order (id) VALUES (?)").param(name + id).update();
  }

  private long orders() {
    return app.sql("SELECT count(*) FROM app_order WHERE id LIKE ?")
        .param(name + "%")
        .query(Long.class)
        .single();
  }

  private <R> R elsewhere(Callable<R> work) {
    try {
      return threads.submit(work).get();
    } catch (Exception e) {
      throw new IllegalStateException(e);
    }
  }

  private String askedOf(String instanceId) {
    await().until(() -> asked.stream().anyMatch(task -> task.instanceId().equals(instanceId)));
    return asked.stream()
        .filter(task -> task.instanceId().equals(instanceId))
        .findFirst()
        .orElseThrow()
        .taskId();
  }

  @Test
  void both_commit_together_and_then_the_task_is_performed() {
    caller.executeWithoutResult(status -> {
      saveOrder("a");
      totals.tell("a", 1);
      await().during(Duration.ofMillis(200)).until(asked::isEmpty);
    });
    assertThat(askedOf("a")).isNotNull();
    assertThat(orders()).isEqualTo(1);
    assertThat(totals.state("a")).isEqualTo(1);
  }

  @Test
  void neither_survives_a_rollback() {
    caller.executeWithoutResult(status -> {
      saveOrder("a");
      totals.tell("a", 1);
      status.setRollbackOnly();
    });
    assertThat(orders()).isZero();
    assertThat(totals.history("a")).isEmpty();
  }

  @Test
  void a_rival_waits_and_then_sees_the_commit() {
    Future<TellOutcome<Integer, Integer>> rival =
        caller.execute(status -> {
          totals.tell("a", 1);
          var waiting = threads.submit(() -> totals.tell("a", 10));
          assertThatThrownBy(() -> waiting.get(200, TimeUnit.MILLISECONDS))
              .isInstanceOf(TimeoutException.class);
          return waiting;
        });
    await().until(rival::isDone);
    assertThat(rival.resultNow().state()).isEqualTo(11);
    assertThat(totals.state("a")).isEqualTo(11);
  }

  @Test
  void an_answer_counts_once_however_many_give_it() {
    totals.tell("a", 1);
    String taskId = askedOf("a");
    caller.executeWithoutResult(status -> {
      orders(); // what is read from now on is as it was at this moment, unless it is locked
      assertThat(elsewhere(() -> totals.reply("a", taskId, ANSWER)))
          .isInstanceOf(ReplyOutcome.Accepted.class);
      assertThat(totals.reply("a", taskId, ANSWER)).isInstanceOf(ReplyOutcome.NotWaiting.class);
    });
    assertThat(totals.history("a")).hasSize(2);
  }

  @Nested
  class A_caller_who_read_something_before_the_instance_changed {

    @Test
    void still_changes_it_as_it_now_is() {
      IntStream.range(0, 5).forEach(n -> totals.tell("a", 1));
      caller.executeWithoutResult(status -> {
        orders();
        // One event past the last state that was saved, so it has to be read back too.
        elsewhere(() -> totals.tell("a", 10));
        elsewhere(() -> totals.tell("a", 100));
        assertThat(totals.tell("a", 1000).state()).isEqualTo(1115);
      });
      assertThat(totals.state("a")).isEqualTo(1115);
    }

    @Test
    void reads_what_the_others_did_once_the_instance_is_theirs_to_change() {
      IntStream.range(0, 5).forEach(n -> totals.tell("a", 1));
      caller.executeWithoutResult(status -> {
        orders();
        elsewhere(() -> totals.tell("a", 10));
        elsewhere(() -> totals.tell("a", 100));
        assertThat(totals.state("a")).as("as it was then").isEqualTo(5);
        totals.tell("a", 1000);
        assertThat(totals.state("a")).isEqualTo(1115);
        assertThat(totals.history("a"))
            .extracting(Recorded::event)
            .containsExactly(1, 1, 1, 1, 1, 10, 100, 1000);
      });
    }

    @Test
    void still_changes_one_that_did_not_exist_then() {
      caller.executeWithoutResult(status -> {
        orders();
        elsewhere(() -> totals.tell("a", 10));
        assertThat(totals.tell("a", 100).state()).isEqualTo(110);
      });
      assertThat(totals.state("a")).isEqualTo(110);
    }
  }

  @Nested
  class When_many_compete {

    @ParameterizedTest
    @ValueSource(
        ints = {
          TransactionDefinition.ISOLATION_REPEATABLE_READ,
          TransactionDefinition.ISOLATION_READ_COMMITTED
        })
    void callers_with_work_of_their_own_never_get_in_each_others_way(int isolation)
        throws Exception {
      caller.setIsolationLevel(isolation);
      List<Callable<TellOutcome<Integer, Integer>>> work =
          IntStream.range(0, 400)
              .<Callable<TellOutcome<Integer, Integer>>>mapToObj(n ->
                  () ->
                      caller.execute(status -> {
                        orders();
                        saveOrder("order-" + n);
                        // Instances beside each other, new and old, and some left as they are.
                        return totals.tell("i" + n % 40, n % 7 == 0 ? NOTHING : 1);
                      }))
              .toList();
      List<TellOutcome<Integer, Integer>> outcomes = new ArrayList<>();
      for (Future<TellOutcome<Integer, Integer>> done : threads.invokeAll(work)) {
        outcomes.add(done.get());
      }
      long accepted = outcomes.stream().filter(TellOutcome.Accepted.class::isInstance).count();
      assertThat(accepted).isEqualTo(342);
      assertThat(orders()).isEqualTo(400);
      assertThat(IntStream.range(0, 40).map(i -> totals.state("i" + i)).sum()).isEqualTo(342);
      await().until(() -> asked.size() >= 342);
      assertThat(asked).as("each performed once").hasSize(342);
    }

    @Test
    void two_callers_crossing_over_two_instances_cannot_hang() throws Exception {
      var bothHoldOne = new CyclicBarrier(2);
      Future<Boolean> one = threads.submit(() -> crossing("a", "b", bothHoldOne));
      Future<Boolean> two = threads.submit(() -> crossing("b", "a", bothHoldOne));
      assertThat(List.of(one.get(), two.get())).containsExactlyInAnyOrder(true, false);
      assertThat(totals.state("a")).isEqualTo(1);
      assertThat(totals.state("b")).isEqualTo(1);
    }

    private boolean crossing(String first, String second, CyclicBarrier bothHoldOne) {
      try {
        caller.executeWithoutResult(status -> {
          totals.tell(first, 1);
          try {
            bothHoldOne.await();
          } catch (Exception e) {
            throw new IllegalStateException(e);
          }
          totals.tell(second, 1);
        });
        return true;
      } catch (DataAccessException _) {
        return false;
      }
    }
  }
}
