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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.jwcarman.pawl.Outcome.tell;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.jwcarman.pawl.Backing;
import org.jwcarman.pawl.EffectExecution;
import org.jwcarman.pawl.EffectExecutor;
import org.jwcarman.pawl.EffectPolicy;
import org.jwcarman.pawl.Engine;
import org.jwcarman.pawl.GaveUp;
import org.jwcarman.pawl.Outcome;
import org.jwcarman.pawl.Store;
import org.jwcarman.pawl.VirtualTime;
import org.jwcarman.pawl.examples.OrderMachine.Command;
import org.jwcarman.pawl.examples.OrderMachine.Effect;
import org.jwcarman.pawl.examples.OrderMachine.Order;
import org.jwcarman.pawl.examples.OrderMachine.State;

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

  static Store<State, State, Effect> store(Backing backing) {
    return backing.store(State.class, State.class, Effect.class);
  }

  private Engine<State, Command, State, Effect> engine(Store<State, State, Effect> store) {
    return Engine.of(OrderMachine.create(), new Effects(), store, time).build();
  }

  private final class Effects implements EffectExecutor<Effect, Command> {

    private static final EffectPolicy SAFE_TO_REPEAT =
        EffectPolicy.retrying(
            3, Duration.ofSeconds(30), Duration.ofSeconds(5), Duration.ofMinutes(10));

    @Override
    public EffectExecution<Command> prepare(Effect effect) {
      return switch (effect) {
        case Effect.ReserveStock _ ->
            execution(SAFE_TO_REPEAT, context -> did("reserve", new Command.StockReserved()));
        case Effect.ChargeCard _ -> execution(SAFE_TO_REPEAT, context -> charge(context.key()));
        case Effect.Ship _ ->
            execution(EffectPolicy.once(Duration.ofMinutes(1)), context -> ship());
        case Effect.RefundCard refund -> execution(SAFE_TO_REPEAT, context -> refund(refund));
        case Effect.ReleaseStock release ->
            execution(SAFE_TO_REPEAT, context -> did("release", new Command.Undone(release)));
      };
    }

    @Override
    public Outcome<Command> gaveUp(Effect effect, GaveUp why) {
      return switch (effect) {
        case Effect.RefundCard _, Effect.ReleaseStock _ -> tell(new Command.UndoFailed(effect));
        case Effect.ReserveStock _, Effect.ChargeCard _, Effect.Ship _ ->
            tell(new Command.Unknown(effect));
      };
    }
  }

  private Outcome<Command> charge(String key) throws IOException {
    if (world.declines) {
      return tell(new Command.Declined("card expired"));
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
    return tell(new Command.Charged());
  }

  private Outcome<Command> ship() throws IOException {
    if (world.shippingDown) {
      throw new IOException("carrier hung up");
    }
    return did("ship", new Command.Dispatched("TRACK-1"));
  }

  private Outcome<Command> refund(Effect effect) throws IOException {
    if (world.refundsDown) {
      throw new IOException("gateway down");
    }
    return did("refund", new Command.Undone(effect));
  }

  private Outcome<Command> did(String what, Command news) {
    world.did.add(what);
    return tell(news);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void ships(Backing backing) {
    var orders = engine(store(backing));
    orders.tell("o-1", new Command.Place(ORDER));
    orders.runDue();
    assertEquals(new State.Shipped(ORDER, "TRACK-1"), orders.state("o-1"));
    assertEquals(List.of("reserve", "charge", "ship"), world.did);
    assertEquals(List.of(), orders.owed("o-1"));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_finished_order_ignores_everything(Backing backing) {
    var orders = engine(store(backing));
    orders.tell("o-1", new Command.Place(ORDER));
    orders.runDue();
    assertFalse(orders.tell("o-1", new Command.Cancel()));
    assertFalse(orders.tell("o-1", new Command.Place(ORDER)));
    assertEquals(new State.Shipped(ORDER, "TRACK-1"), orders.state("o-1"));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_declined_card_releases_the_stock_and_refunds_nothing(Backing backing) {
    world.declines = true;
    var orders = engine(store(backing));
    orders.tell("o-1", new Command.Place(ORDER));
    orders.runDue();
    assertEquals(new State.Cancelled(ORDER, "declined: card expired"), orders.state("o-1"));
    assertEquals(List.of("reserve", "release"), world.did);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_power_cut_mid_charge_does_not_charge_twice(Backing backing) {
    var store = store(backing);
    var orders = engine(store);
    world.cutPowerAfterCharging = true;
    orders.tell("o-1", new Command.Place(ORDER));
    assertThrows(PowerCut.class, orders::runDue);

    var restarted = engine(store);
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
    var orders = engine(store(backing));
    orders.tell("o-1", new Command.Place(ORDER));
    time.elapse(Duration.ofMinutes(1), orders);
    assertEquals(new State.Cancelled(ORDER, "payment unconfirmed"), orders.state("o-1"));
    assertEquals(List.of("reserve", "charge", "refund", "release"), world.did);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void cancelling_waits_for_whatever_is_in_flight(Backing backing) {
    world.chargeTimeouts = 1;
    var orders = engine(store(backing));
    orders.tell("o-1", new Command.Place(ORDER));
    orders.runDue(); // charged, but the answer was lost; a retry is pending
    assertTrue(orders.tell("o-1", new Command.Cancel()));
    assertFalse(orders.tell("o-1", new Command.Cancel()), "asking twice changes nothing");
    time.elapse(Duration.ofMinutes(1), orders);
    assertEquals(new State.Cancelled(ORDER, "cancelled"), orders.state("o-1"));
    assertEquals(List.of("reserve", "charge", "refund", "release"), world.did);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_shipment_nobody_can_confirm_is_left_to_a_person(Backing backing) {
    world.shippingDown = true;
    var orders = engine(store(backing));
    orders.tell("o-1", new Command.Place(ORDER));
    orders.runDue();
    assertEquals(new State.NeedsAttention(ORDER, "shipment unconfirmed"), orders.state("o-1"));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_refund_that_never_works_is_left_to_a_person(Backing backing) {
    world.chargeTimeouts = 3;
    world.refundsDown = true;
    var orders = engine(store(backing));
    orders.tell("o-1", new Command.Place(ORDER));
    time.elapse(Duration.ofMinutes(5), orders);
    assertEquals(
        new State.NeedsAttention(ORDER, "could not undo: RefundCard"), orders.state("o-1"));
  }
}
