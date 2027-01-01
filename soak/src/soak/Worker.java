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
package soak;

import tools.jackson.databind.json.JsonMapper;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.codec.CodecFactory;
import java.io.IOException;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import javax.sql.DataSource;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Backoff;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.StateMachineBuilder;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.jwcarman.pawl.postgres.PostgresBackend;
import org.jwcarman.pawl.snapshot.SnapshotStrategy;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import soak.Errands.Command;
import soak.Errands.Errand;
import soak.Errands.Event;
import soak.Errands.Task;

/** One server. {@code Worker url name revision}. Killed and started again by soak.sh. */
final class Worker implements TaskHandler<Task, Command> {

  static final CodecFactory JSON = new JacksonCodecFactory(new JsonMapper());

  private static final int AT_ONCE = 50;

  private final Ledger ledger;
  private final String name;

  Worker(Ledger ledger, String name) {
    this.ledger = ledger;
    this.name = name;
  }

  public static void main(String[] args) throws Exception {
    var ledger = new Ledger(args[0], 8);
    var pool = Ledger.pool(args[0], 20);
    var telemetry = Telemetry.of(args[1]);
    var pawl =
        Pawl.on(
                backend(pool, new JdbcTransactionManager(pool), Integer.parseInt(args[2])), JSON)
            .observations(telemetry.registry());
    builder(pawl, new Worker(ledger, args[1])).tasksAtOnce(AT_ONCE).build();
    pawl.start();
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  pawl.close();
                  pool.close();
                  ledger.close();
                  telemetry.close();
                  System.out.println("closed");
                }));
    System.out.println("started");
    Thread.sleep(Long.MAX_VALUE);
  }

  static PostgresBackend backend(
      DataSource database, PlatformTransactionManager transactions, int revision) {
    // Behind on purpose, so that loading is a snapshot and the events since.
    return new PostgresBackend(database, transactions)
        .snapshots(Ledger.MACHINE, SnapshotStrategy.every(3))
        .revision(Ledger.MACHINE, revision);
  }

  static StateMachineBuilder<Errand, Command, Event, Task> builder(Pawl pawl, Worker handler) {
    return pawl.stateMachine(Ledger.MACHINE).states(Errand.class, Errands.RULES::initial).events(Event.class, Errands.RULES::apply).tasks(Task.class, handler).decider(Errands.RULES);
  }

  @Override
  public TaskPolicy policyFor(Task task) {
    TaskPolicy patient =
        TaskPolicy.retrying(30)
            .attemptTimeout(Errands.ATTEMPT_TIMEOUT)
            .backoff(Backoff.doubling(Duration.ofMillis(200)).upTo(Duration.ofSeconds(5)))
            .totalTimeout(Duration.ofMinutes(2));
    return switch (task) {
      case Task.Step _, Task.Alarm _, Task.Nag _ -> patient;
      case Task.Ask _ -> patient.totalTimeout(Duration.ofSeconds(20));
      case Task.Doomed _, Task.Poison _ ->
          new TaskPolicy(
              3,
              Errands.ATTEMPT_TIMEOUT,
              Backoff.fixed(Duration.ofMillis(100)),
              Duration.ofMinutes(2));
    };
  }

  @Override
  public TaskOutcome<Command> perform(Task task, TaskContext context) throws Exception {
    String instance = context.instanceId();
    ledger.attempted(instance, context.taskId(), context.attempt(), name);
    int luck = ThreadLocalRandom.current().nextInt(100);
    return switch (task) {
      case Task.Step(int n) -> {
        if (luck < 8) {
          throw new IOException("bad luck");
        }
        if (luck < 9) {
          throw new AssertionError("worse luck");
        }
        // Some are too slow, and answer after another attempt has begun.
        Thread.sleep(luck < 11 ? 3_000 : 5 + luck / 2);
        yield TaskOutcome.tell(new Command.FinishStep(n, context.attempt()));
      }
      case Task.Alarm _ -> TaskOutcome.tell(new Command.Ring());
      case Task.Ask _ -> {
        ledger.asked(instance, context.taskId());
        yield TaskOutcome.awaitReply();
      }
      case Task.Nag _ -> {
        if (luck < 3) {
          Thread.sleep(1_000);
          yield TaskOutcome.tell(new Command.Answer("attempt"));
        }
        // Long enough that many are cancelled with an attempt under way.
        Thread.sleep(150);
        if (luck < 20) {
          throw new IOException("bad luck");
        }
        yield TaskOutcome.tell(new Command.NagAgain());
      }
      case Task.Doomed _, Task.Poison _ -> throw new IOException("never");
    };
  }

  @Override
  public Optional<Command> onAbandoned(AbandonedTask<Task> abandoned, TaskContext context) {
    if (abandoned instanceof AbandonedTask.Known<Task> known
        && known.task() instanceof Task.Poison
        && ledger.abandoned(context.instanceId()) < 2) {
      throw new AssertionError("cannot be told");
    }
    return Optional.of(new Command.GiveUp(abandoned.getClass().getSimpleName()));
  }
}
