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

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.random.RandomGenerator;
import java.util.random.RandomGeneratorFactory;
import java.util.stream.LongStream;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.examples.OrderMachine.Command;
import org.jwcarman.pawl.examples.OrderMachine.Event;
import org.jwcarman.pawl.examples.OrderMachine.Order;
import org.jwcarman.pawl.examples.OrderMachine.State;
import org.jwcarman.pawl.examples.OrderMachine.Task;

/** The rules alone: no engine, store, clock or mocks. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class OrderMachineTest {

  private static final Order ORDER = new Order("o-1", "lamp", 4200);
  private static final Instant NOW = Instant.parse("2026-01-05T09:00:00Z");
  private static final Task REFUND = new Task.RefundCard(ORDER);
  private static final Task RELEASE = new Task.ReleaseStock(ORDER);

  @Test
  void a_charged_order_ships() {
    State charging = new State.Charging(ORDER, false);
    assertThat(charging.decide(new Command.RecordCharge(), NOW))
        .isEqualTo(charging.happened(new Event.CardCharged()).perform(new Task.ShipOrder(ORDER)));
    assertThat(charging.apply(new Event.CardCharged())).isEqualTo(new State.Shipping(ORDER));
  }

  @Test
  void a_charge_that_lands_after_cancelling_is_undone() {
    State charging = new State.Charging(ORDER, true);
    assertThat(charging.decide(new Command.RecordCharge(), NOW))
        .isEqualTo(charging.happened(new Event.CardCharged()).perform(REFUND).perform(RELEASE));
  }

  @Test
  void it_is_too_late_to_cancel_once_shipping() {
    assertThat(new State.Shipping(ORDER).decide(new Command.CancelOrder(), NOW).ignored()).isTrue();
  }

  static LongStream seeds() {
    return LongStream.range(0, 20);
  }

  /** A thousand orders a seed, each given random answers, and cancelled at random moments. */
  @ParameterizedTest
  @MethodSource("seeds")
  void whatever_happens_an_order_ends_well(long seed) {
    RandomGenerator random = RandomGeneratorFactory.of("L64X128MixRandom").create(seed);
    for (int i = 0; i < 1000; i++) {
      Life life = live(random);
      assertThat(life.end)
          .as("nothing is left to do, so nothing will ever move it: %s", life.commands)
          .isInstanceOfAny(State.Shipped.class, State.Cancelled.class, State.NeedsAttention.class);
      if (life.cancelled) {
        assertThat(life.end).as("%s", life.commands).isNotInstanceOf(State.Shipped.class);
      }
      if (life.end instanceof State.Cancelled && life.mayHaveBeenCharged) {
        assertThat(life.commands).contains(new Command.RecordUndo(REFUND));
      }
    }
  }

  private static final class Life {
    private final List<Command> commands = new ArrayList<>();
    private State end = new State.Empty();
    private boolean cancelled;
    private boolean mayHaveBeenCharged;
  }

  private static Life live(RandomGenerator random) {
    Life life = new Life();
    List<Task> open = new ArrayList<>();
    tell(life, open, new Command.PlaceOrder(ORDER));
    while (!open.isEmpty()) {
      if (random.nextInt(5) == 0) {
        life.cancelled |= tell(life, open, new Command.CancelOrder());
      }
      Task task = open.remove(random.nextInt(open.size()));
      Command answer = answer(task, random);
      life.mayHaveBeenCharged |=
          task instanceof Task.ChargeCard && !(answer instanceof Command.RecordDecline);
      tell(life, open, answer);
    }
    return life;
  }

  private static boolean tell(Life life, List<Task> open, Command command) {
    Decision<Event, Task> decision = life.end.decide(command, NOW);
    life.commands.add(command);
    decision.events().forEach(event -> life.end = life.end.apply(event));
    decision.tasks().forEach(work -> open.add(work.task()));
    return !decision.ignored();
  }

  private static Command answer(Task task, RandomGenerator random) {
    List<Command> possible =
        switch (task) {
          case Task.ReserveStock _ ->
              List.of(
                  new Command.RecordReservation(),
                  new Command.RecordNoStock(),
                  new Command.RecordUnknown());
          case Task.ChargeCard _ ->
              List.of(
                  new Command.RecordCharge(),
                  new Command.RecordDecline("no"),
                  new Command.RecordUnknown());
          case Task.ShipOrder _ ->
              List.of(new Command.RecordShipment("T"), new Command.RecordUnknown());
          case Task.RefundCard _, Task.ReleaseStock _ ->
              List.of(new Command.RecordUndo(task), new Command.RecordFailedUndo(task));
        };
    return possible.get(random.nextInt(possible.size()));
  }
}
