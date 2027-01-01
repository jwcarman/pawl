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
package org.jwcarman.pawl.examples;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Backing;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.StateMachine;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.jwcarman.pawl.TellOutcome;
import org.jwcarman.pawl.examples.OrderMachine.Command;
import org.jwcarman.pawl.examples.OrderMachine.Event;
import org.jwcarman.pawl.examples.OrderMachine.Order;
import org.jwcarman.pawl.examples.OrderMachine.State;
import org.jwcarman.pawl.examples.OrderMachine.Task;
import org.jwcarman.pawl.postgres.PostgresBackend;
import org.springframework.jdbc.support.JdbcTransactionManager;
import tools.jackson.databind.json.JsonMapper;

/** Everything an application writes, and nothing a test would add. */
@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class GettingStartedTest {

  private static final class Obliging implements TaskHandler<Task, Command> {
    @Override
    public TaskPolicy policyFor(Task task) {
      return TaskPolicy.retrying(3);
    }

    @Override
    public TaskOutcome<Command> perform(Task task, TaskContext context) {
      return TaskOutcome.tell(
          switch (task) {
            case Task.ReserveStock _ -> new Command.RecordReservation();
            case Task.ChargeCard _ -> new Command.RecordCharge();
            case Task.ShipOrder _ -> new Command.RecordShipment("TRACK-1");
            case Task.RefundCard _, Task.ReleaseStock _ -> new Command.RecordUndo(task);
          });
    }

    @Override
    public Optional<Command> onAbandoned(AbandonedTask<Task> abandoned, TaskContext context) {
      return Optional.of(new Command.RecordUnknown());
    }
  }

  @Test
  void an_order_ships_in_the_background() throws Exception {
    var dataSource = Backing.dataSource();
    try (var pawl =
        Pawl.on(
            new PostgresBackend(dataSource, new JdbcTransactionManager(dataSource)),
            new JacksonCodecFactory(new JsonMapper()))) {
      StateMachine<State, Command, Event> orders =
          pawl.stateMachine("orders-" + UUID.randomUUID())
              .smartStates(State.class, id -> new State.Empty())
              .tasks(new Obliging())
              .build();
      pawl.start();
      Order order = new Order("o-1", "lamp", 4200);
      assertThat(orders.tell("o-1", new Command.PlaceOrder(order)))
          .isInstanceOf(TellOutcome.Accepted.class);
      while (!(orders.state("o-1") instanceof State.Shipped)) {
        TimeUnit.MILLISECONDS.sleep(5);
      }
      assertThat(orders.state("o-1")).isEqualTo(new State.Shipped(order, "TRACK-1"));
      assertThat(orders.history("o-1")).hasSize(4);
    }
  }
}
