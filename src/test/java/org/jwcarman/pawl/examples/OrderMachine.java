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

import java.time.Instant;
import java.util.List;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.Flow;
import org.jwcarman.pawl.FlowState;
import org.jwcarman.pawl.examples.OrderMachine.Command.Cancel;
import org.jwcarman.pawl.examples.OrderMachine.Command.Charged;
import org.jwcarman.pawl.examples.OrderMachine.Command.Declined;
import org.jwcarman.pawl.examples.OrderMachine.Command.Dispatched;
import org.jwcarman.pawl.examples.OrderMachine.Command.OutOfStock;
import org.jwcarman.pawl.examples.OrderMachine.Command.Place;
import org.jwcarman.pawl.examples.OrderMachine.Command.StockReserved;
import org.jwcarman.pawl.examples.OrderMachine.Command.UndoFailed;
import org.jwcarman.pawl.examples.OrderMachine.Command.Undone;
import org.jwcarman.pawl.examples.OrderMachine.Command.Unknown;
import org.jwcarman.pawl.examples.OrderMachine.Effect.ChargeCard;
import org.jwcarman.pawl.examples.OrderMachine.Effect.RefundCard;
import org.jwcarman.pawl.examples.OrderMachine.Effect.ReleaseStock;
import org.jwcarman.pawl.examples.OrderMachine.Effect.ReserveStock;
import org.jwcarman.pawl.examples.OrderMachine.Effect.Ship;

/**
 * A saga: reserve, charge, ship, and undo what was done when a later step fails.
 *
 * <p>The interesting cases are the ones where nobody knows what happened. A charge that timed out
 * may have gone through, so it is undone as though it had. A shipment that timed out cannot be
 * undone safely, so a person is asked.
 */
public final class OrderMachine {

  private OrderMachine() {}

  public static Flow<State, Command, Effect> create() {
    return Flow.startingAt(new State.Empty());
  }

  public record Order(String id, String sku, int cents) {}

  public sealed interface State extends FlowState<State, Command, Effect> {

    record Empty() implements State {
      @Override
      public Decision<State, Effect> decide(Command command, Instant now) {
        return command instanceof Place(Order order)
            ? become(new Reserving(order, false)).perform(new ReserveStock(order))
            : ignore();
      }
    }

    /** A reservation is in flight. Its answer decides what there is to undo. */
    record Reserving(Order order, boolean cancelling) implements State {
      @Override
      public Decision<State, Effect> decide(Command command, Instant now) {
        return switch (command) {
          case Cancel() when !cancelling -> become(new Reserving(order, true));
          case StockReserved() when cancelling -> undo(order, "cancelled", new ReleaseStock(order));
          case StockReserved() -> become(new Charging(order, false)).perform(new ChargeCard(order));
          case OutOfStock() -> become(new Cancelled(order, "out of stock"));
          case Unknown _ -> undo(order, "stock system unavailable", new ReleaseStock(order));
          default -> ignore();
        };
      }
    }

    record Charging(Order order, boolean cancelling) implements State {
      @Override
      public Decision<State, Effect> decide(Command command, Instant now) {
        return switch (command) {
          case Cancel() when !cancelling -> become(new Charging(order, true));
          case Charged() when cancelling ->
              undo(order, "cancelled", new RefundCard(order), new ReleaseStock(order));
          case Charged() -> become(new Shipping(order)).perform(new Ship(order));
          case Declined(String reason) ->
              undo(order, "declined: " + reason, new ReleaseStock(order));
          // It may have gone through, so undo it as though it had.
          case Unknown _ ->
              undo(order, "payment unconfirmed", new RefundCard(order), new ReleaseStock(order));
          default -> ignore();
        };
      }
    }

    record Shipping(Order order) implements State {
      @Override
      public Decision<State, Effect> decide(Command command, Instant now) {
        return switch (command) {
          case Dispatched(String tracking) -> become(new Shipped(order, tracking));
          // Refunding might give away a parcel; shipping again might send two.
          case Unknown _ -> become(new NeedsAttention(order, "shipment unconfirmed"));
          default -> ignore();
        };
      }
    }

    /** Undoing, with the steps still to come back. */
    record Undoing(Order order, String reason, List<Effect> remaining) implements State {
      @Override
      public Decision<State, Effect> decide(Command command, Instant now) {
        return switch (command) {
          case Undone(Effect step) when remaining.equals(List.of(step)) ->
              become(new Cancelled(order, reason));
          case Undone(Effect step) when remaining.contains(step) ->
              become(new Undoing(order, reason, without(step)));
          case UndoFailed(Effect step) when remaining.contains(step) ->
              become(
                  new NeedsAttention(order, "could not undo: " + step.getClass().getSimpleName()));
          default -> ignore();
        };
      }

      private List<Effect> without(Effect step) {
        return remaining.stream().filter(left -> !left.equals(step)).toList();
      }
    }

    record Shipped(Order order, String tracking) implements State {}

    record Cancelled(Order order, String reason) implements State {}

    record NeedsAttention(Order order, String problem) implements State {}

    default Decision<State, Effect> undo(Order order, String reason, Effect... steps) {
      return become(new Undoing(order, reason, List.of(steps))).performAll(List.of(steps));
    }
  }

  public sealed interface Command {
    record Place(Order order) implements Command {}

    record Cancel() implements Command {}

    record StockReserved() implements Command {}

    record OutOfStock() implements Command {}

    record Charged() implements Command {}

    record Declined(String reason) implements Command {}

    record Dispatched(String tracking) implements Command {}

    /** Nobody knows whether this happened. */
    record Unknown(Effect effect) implements Command {}

    record Undone(Effect effect) implements Command {}

    record UndoFailed(Effect effect) implements Command {}
  }

  public sealed interface Effect {
    record ReserveStock(Order order) implements Effect {}

    record ChargeCard(Order order) implements Effect {}

    record Ship(Order order) implements Effect {}

    /** Refunds the charge if there was one, and does nothing if there was not. */
    record RefundCard(Order order) implements Effect {}

    /** Releases the hold if there was one, and does nothing if there was not. */
    record ReleaseStock(Order order) implements Effect {}
  }
}
