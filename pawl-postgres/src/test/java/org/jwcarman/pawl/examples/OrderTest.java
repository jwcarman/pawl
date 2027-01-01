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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.jwcarman.pawl.TaskOutcome.tell;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Backing;
import org.jwcarman.pawl.Backoff;
import org.jwcarman.pawl.StateMachineBuilder;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.jwcarman.pawl.TellOutcome;
import org.jwcarman.pawl.TestableStateMachine;
import org.jwcarman.pawl.examples.OrderMachine.Command;
import org.jwcarman.pawl.examples.OrderMachine.Event;
import org.jwcarman.pawl.examples.OrderMachine.Order;
import org.jwcarman.pawl.examples.OrderMachine.State;
import org.jwcarman.pawl.examples.OrderMachine.Task;
import org.jwcarman.pawl.test.VirtualTime;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class OrderTest {

  private static final Order ORDER = new Order("o-1", "lamp", 4200);

  static final class PowerCut extends Error {
    private static final long serialVersionUID = 1L;
  }

  /** The outside world: a payment gateway that honours idempotency keys, and a warehouse. */
  static final class World {
    final Set<String> charges = new HashSet<>();
    final List<String> did = new ArrayList<>();
    int chargeTimeouts;
    boolean cutPowerAfterCharging;
    boolean declines;
    boolean shippingDown;
    boolean refundsDown;
  }

  private final VirtualTime time = new VirtualTime(Instant.parse("2026-01-05T09:00:00Z"));
  private final World world = new World();

  private Supplier<StateMachineBuilder.NeedsTaskHandler<State, Command, Event, Task>> servers(
      Backing backing) {
    return backing.servers(time, State.class, id -> new State.Empty());
  }

  private TestableStateMachine<State, Command, Event> orders(Backing backing) {
    return restarted(servers(backing));
  }

  private TestableStateMachine<State, Command, Event> restarted(
      Supplier<StateMachineBuilder.NeedsTaskHandler<State, Command, Event, Task>> servers) {
    return Backing.testable(servers.get().tasks(new OrderTasks()));
  }

  private final class OrderTasks implements TaskHandler<Task, Command> {

    private static final TaskPolicy SAFE_TO_REPEAT =
        TaskPolicy.retrying(3)
            .attemptTimeout(Duration.ofSeconds(30))
            .backoff(Backoff.fixed(Duration.ofSeconds(5)))
            .totalTimeout(Duration.ofMinutes(10));

    @Override
    public TaskPolicy policyFor(Task task) {
      return switch (task) {
        case Task.ReserveStock _, Task.ChargeCard _, Task.RefundCard _, Task.ReleaseStock _ ->
            SAFE_TO_REPEAT;
        // The carrier cannot tell a repeat, and would send two.
        case Task.ShipOrder _ -> TaskPolicy.once();
      };
    }

    @Override
    public TaskOutcome<Command> perform(Task task, TaskContext context) throws IOException {
      return switch (task) {
        case Task.ReserveStock _ -> did("reserve", new Command.RecordReservation());
        case Task.ChargeCard _ -> charge(context.taskId());
        case Task.ShipOrder _ -> ship();
        case Task.RefundCard refund -> refund(refund);
        case Task.ReleaseStock release -> did("release", new Command.RecordUndo(release));
      };
    }

    @Override
    public Optional<Command> onAbandoned(AbandonedTask<Task> abandoned, TaskContext context) {
      return Optional.of(
          switch (abandoned) {
            case AbandonedTask.Known<Task> known ->
                switch (known.task()) {
                  case Task.RefundCard _, Task.ReleaseStock _ ->
                      new Command.RecordFailedUndo(known.task());
                  case Task.ReserveStock _, Task.ChargeCard _, Task.ShipOrder _ ->
                      new Command.RecordUnknown();
                };
            case AbandonedTask.Unreadable<Task> _ -> new Command.RecordUnknown();
          });
    }
  }

  private TaskOutcome<Command> charge(String key) throws IOException {
    if (world.declines) {
      return tell(new Command.RecordDecline("card expired"));
    }
    if (world.charges.add(key)) {
      world.did.add("charge");
    }
    if (world.cutPowerAfterCharging) {
      world.cutPowerAfterCharging = false;
      throw new PowerCut();
    }
    if (world.chargeTimeouts-- > 0) {
      throw new IOException("gateway timed out");
    }
    return tell(new Command.RecordCharge());
  }

  private TaskOutcome<Command> ship() throws IOException {
    if (world.shippingDown) {
      throw new IOException("carrier hung up");
    }
    return did("ship", new Command.RecordShipment("TRACK-1"));
  }

  private TaskOutcome<Command> refund(Task task) throws IOException {
    if (world.refundsDown) {
      throw new IOException("gateway down");
    }
    return did("refund", new Command.RecordUndo(task));
  }

  private TaskOutcome<Command> did(String what, Command news) {
    world.did.add(what);
    return tell(news);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void ships(Backing backing) {
    var orders = orders(backing);
    orders.tell("o-1", new Command.PlaceOrder(ORDER));
    orders.runDue();
    assertEquals(new State.Shipped(ORDER, "TRACK-1"), orders.state("o-1"));
    orders.verify("o-1");
    assertEquals(List.of("reserve", "charge", "ship"), world.did);
    assertEquals(List.of(), orders.openTasks("o-1"));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_finished_order_ignores_everything(Backing backing) {
    var orders = orders(backing);
    orders.tell("o-1", new Command.PlaceOrder(ORDER));
    orders.runDue();
    var ignored = new TellOutcome.Ignored<>(new State.Shipped(ORDER, "TRACK-1"));
    assertEquals(ignored, orders.tell("o-1", new Command.CancelOrder()));
    assertEquals(ignored, orders.tell("o-1", new Command.PlaceOrder(ORDER)));
    orders.verify("o-1");
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_declined_card_releases_the_stock_and_refunds_nothing(Backing backing) {
    world.declines = true;
    var orders = orders(backing);
    orders.tell("o-1", new Command.PlaceOrder(ORDER));
    orders.runDue();
    assertEquals(new State.Cancelled(ORDER, "declined: card expired"), orders.state("o-1"));
    orders.verify("o-1");
    assertEquals(List.of("reserve", "release"), world.did);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_power_cut_mid_charge_does_not_charge_twice(Backing backing) {
    var servers = servers(backing);
    var orders = restarted(servers);
    world.cutPowerAfterCharging = true;
    orders.tell("o-1", new Command.PlaceOrder(ORDER));
    assertThrows(PowerCut.class, orders::runDue);

    var restarted = restarted(servers);
    restarted.runDue();
    assertInstanceOf(State.Charging.class, restarted.state("o-1"), "not presumed dead yet");
    time.elapse(Duration.ofSeconds(30), restarted);
    assertInstanceOf(State.Shipped.class, restarted.state("o-1"));
    assertEquals(List.of("reserve", "charge", "ship"), world.did);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_charge_nobody_can_confirm_is_refunded(Backing backing) {
    world.chargeTimeouts = 3;
    var orders = orders(backing);
    orders.tell("o-1", new Command.PlaceOrder(ORDER));
    time.elapse(Duration.ofMinutes(1), orders);
    assertEquals(new State.Cancelled(ORDER, "payment unconfirmed"), orders.state("o-1"));
    orders.verify("o-1");
    assertEquals(List.of("reserve", "charge", "refund", "release"), world.did);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void cancelling_waits_for_whatever_is_in_flight(Backing backing) {
    world.chargeTimeouts = 1;
    var orders = orders(backing);
    orders.tell("o-1", new Command.PlaceOrder(ORDER));
    orders.runDue(); // charged, but the answer was lost; a retry is pending
    var cancelled = orders.tell("o-1", new Command.CancelOrder());
    assertInstanceOf(TellOutcome.Accepted.class, cancelled);
    assertEquals(
        new TellOutcome.Ignored<>(cancelled.state()),
        orders.tell("o-1", new Command.CancelOrder()),
        "asking twice changes nothing");
    time.elapse(Duration.ofMinutes(1), orders);
    assertEquals(new State.Cancelled(ORDER, "cancelled"), orders.state("o-1"));
    orders.verify("o-1");
    assertEquals(List.of("reserve", "charge", "refund", "release"), world.did);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_shipment_nobody_can_confirm_is_left_to_a_person(Backing backing) {
    world.shippingDown = true;
    var orders = orders(backing);
    orders.tell("o-1", new Command.PlaceOrder(ORDER));
    orders.runDue();
    assertEquals(new State.NeedsAttention(ORDER, "shipment unconfirmed"), orders.state("o-1"));
    orders.verify("o-1");
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_refund_that_never_works_is_left_to_a_person(Backing backing) {
    world.chargeTimeouts = 3;
    world.refundsDown = true;
    var orders = orders(backing);
    orders.tell("o-1", new Command.PlaceOrder(ORDER));
    time.elapse(Duration.ofMinutes(5), orders);
    assertEquals(
        new State.NeedsAttention(ORDER, "could not undo: RefundCard"), orders.state("o-1"));
    orders.verify("o-1");
  }
}
