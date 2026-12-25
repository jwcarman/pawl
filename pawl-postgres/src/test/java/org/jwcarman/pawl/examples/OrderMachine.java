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

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.time.Instant;
import java.util.List;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.SmartState;
import org.jwcarman.pawl.examples.OrderMachine.Command.CancelOrder;
import org.jwcarman.pawl.examples.OrderMachine.Command.PlaceOrder;
import org.jwcarman.pawl.examples.OrderMachine.Command.RecordCharge;
import org.jwcarman.pawl.examples.OrderMachine.Command.RecordDecline;
import org.jwcarman.pawl.examples.OrderMachine.Command.RecordFailedUndo;
import org.jwcarman.pawl.examples.OrderMachine.Command.RecordNoStock;
import org.jwcarman.pawl.examples.OrderMachine.Command.RecordReservation;
import org.jwcarman.pawl.examples.OrderMachine.Command.RecordShipment;
import org.jwcarman.pawl.examples.OrderMachine.Command.RecordUndo;
import org.jwcarman.pawl.examples.OrderMachine.Command.RecordUnknown;
import org.jwcarman.pawl.examples.OrderMachine.Event.CancellationRequested;
import org.jwcarman.pawl.examples.OrderMachine.Event.CardCharged;
import org.jwcarman.pawl.examples.OrderMachine.Event.CardDeclined;
import org.jwcarman.pawl.examples.OrderMachine.Event.OrderPlaced;
import org.jwcarman.pawl.examples.OrderMachine.Event.OrderShipped;
import org.jwcarman.pawl.examples.OrderMachine.Event.OutcomeUnknown;
import org.jwcarman.pawl.examples.OrderMachine.Event.StepUndone;
import org.jwcarman.pawl.examples.OrderMachine.Event.StockReserved;
import org.jwcarman.pawl.examples.OrderMachine.Event.StockUnavailable;
import org.jwcarman.pawl.examples.OrderMachine.Event.UndoFailed;
import org.jwcarman.pawl.examples.OrderMachine.Task.ChargeCard;
import org.jwcarman.pawl.examples.OrderMachine.Task.RefundCard;
import org.jwcarman.pawl.examples.OrderMachine.Task.ReleaseStock;
import org.jwcarman.pawl.examples.OrderMachine.Task.ReserveStock;
import org.jwcarman.pawl.examples.OrderMachine.Task.ShipOrder;

/**
 * A saga: reserve, charge, ship, and undo what was done when a later step fails.
 *
 * <p>The interesting cases are the ones where nobody knows what happened. A charge that timed out
 * may have gone through, so it is undone as though it had. A shipment that timed out cannot be
 * undone safely, so a person is asked.
 */
public final class OrderMachine {

  private OrderMachine() {}

  public record Order(String id, String sku, int cents) {}

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  public sealed interface State extends SmartState<State, Command, Event, Task> {

    record Empty() implements State {
      @Override
      public Decision<Event, Task> decide(Command command, Instant now) {
        return command instanceof PlaceOrder(Order order)
            ? happened(new OrderPlaced(order)).perform(new ReserveStock(order))
            : ignore();
      }

      @Override
      public State apply(Event event) {
        return event instanceof OrderPlaced(Order order)
            ? new Reserving(order, false)
            : unexpected(event);
      }
    }

    /** A reservation is in flight. Its answer decides what there is to undo. */
    record Reserving(Order order, boolean cancelling) implements State {
      @Override
      public Decision<Event, Task> decide(Command command, Instant now) {
        return switch (command) {
          case CancelOrder() when !cancelling -> happened(new CancellationRequested());
          case RecordReservation() when cancelling -> undoAfter(new StockReserved());
          case RecordReservation() -> happened(new StockReserved()).perform(new ChargeCard(order));
          case RecordNoStock() -> happened(new StockUnavailable());
          case RecordUnknown() -> undoAfter(new OutcomeUnknown());
          default -> ignore();
        };
      }

      @Override
      public State apply(Event event) {
        return switch (event) {
          case CancellationRequested() -> new Reserving(order, true);
          case StockReserved() when cancelling ->
              new Undoing(order, "cancelled", List.of(new ReleaseStock(order)));
          case StockReserved() -> new Charging(order, false);
          case StockUnavailable() -> new Cancelled(order, "out of stock");
          case OutcomeUnknown() ->
              new Undoing(order, "stock system unavailable", List.of(new ReleaseStock(order)));
          default -> unexpected(event);
        };
      }
    }

    record Charging(Order order, boolean cancelling) implements State {
      @Override
      public Decision<Event, Task> decide(Command command, Instant now) {
        return switch (command) {
          case CancelOrder() when !cancelling -> happened(new CancellationRequested());
          case RecordCharge() when cancelling -> undoAfter(new CardCharged());
          case RecordCharge() -> happened(new CardCharged()).perform(new ShipOrder(order));
          case RecordDecline(String reason) -> undoAfter(new CardDeclined(reason));
          case RecordUnknown() -> undoAfter(new OutcomeUnknown());
          default -> ignore();
        };
      }

      @Override
      public State apply(Event event) {
        return switch (event) {
          case CancellationRequested() -> new Charging(order, true);
          case CardCharged() when cancelling -> undoingEverything("cancelled");
          case CardCharged() -> new Shipping(order);
          case CardDeclined(String reason) ->
              new Undoing(order, "declined: " + reason, List.of(new ReleaseStock(order)));
          // It may have gone through, so undo it as though it had.
          case OutcomeUnknown() -> undoingEverything("payment unconfirmed");
          default -> unexpected(event);
        };
      }

      private State undoingEverything(String reason) {
        return new Undoing(order, reason, List.of(new RefundCard(order), new ReleaseStock(order)));
      }
    }

    record Shipping(Order order) implements State {
      @Override
      public Decision<Event, Task> decide(Command command, Instant now) {
        return switch (command) {
          case RecordShipment(String tracking) -> happened(new OrderShipped(tracking));
          case RecordUnknown() -> happened(new OutcomeUnknown());
          default -> ignore();
        };
      }

      @Override
      public State apply(Event event) {
        return switch (event) {
          case OrderShipped(String tracking) -> new Shipped(order, tracking);
          // Refunding might give away a parcel; shipping again might send two.
          case OutcomeUnknown() -> new NeedsAttention(order, "shipment unconfirmed");
          default -> unexpected(event);
        };
      }
    }

    /** Undoing, with the steps still to come back. */
    record Undoing(Order order, String reason, List<Task> remaining) implements State {
      @Override
      public Decision<Event, Task> decide(Command command, Instant now) {
        return switch (command) {
          case RecordUndo(Task step) when remaining.contains(step) ->
              happened(new StepUndone(step));
          case RecordFailedUndo(Task step) when remaining.contains(step) ->
              happened(new UndoFailed(step));
          default -> ignore();
        };
      }

      @Override
      public State apply(Event event) {
        return switch (event) {
          case StepUndone(Task step) when remaining.equals(List.of(step)) ->
              new Cancelled(order, reason);
          case StepUndone(Task step) ->
              new Undoing(
                  order, reason, remaining.stream().filter(left -> !left.equals(step)).toList());
          case UndoFailed(Task step) ->
              new NeedsAttention(order, "could not undo: " + step.getClass().getSimpleName());
          default -> unexpected(event);
        };
      }
    }

    record Shipped(Order order, String tracking) implements State {}

    record Cancelled(Order order, String reason) implements State {}

    record NeedsAttention(Order order, String problem) implements State {}

    /** What a finished order does. */
    @Override
    default Decision<Event, Task> decide(Command command, Instant now) {
      return ignore();
    }

    @Override
    default State apply(Event event) {
      return unexpected(event);
    }

    /** Records an event that leads to undoing, and performs the steps that state waits for. */
    default Decision<Event, Task> undoAfter(Event event) {
      return apply(event) instanceof Undoing undoing
          ? happened(event).performAll(undoing.remaining())
          : happened(event);
    }

    default State unexpected(Event event) {
      // Their names, not what is in them: this may be logged.
      throw new IllegalStateException(
          event.getClass().getSimpleName() + " cannot happen in " + getClass().getSimpleName());
    }
  }

  public sealed interface Command {
    record PlaceOrder(Order order) implements Command {}

    record CancelOrder() implements Command {}

    record RecordReservation() implements Command {}

    record RecordNoStock() implements Command {}

    record RecordCharge() implements Command {}

    record RecordDecline(String reason) implements Command {}

    record RecordShipment(String tracking) implements Command {}

    /** Nobody knows whether the step in hand worked. */
    record RecordUnknown() implements Command {}

    record RecordUndo(Task step) implements Command {}

    record RecordFailedUndo(Task step) implements Command {}
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  public sealed interface Event {
    record OrderPlaced(Order order) implements Event {}

    record CancellationRequested() implements Event {}

    record StockReserved() implements Event {}

    record StockUnavailable() implements Event {}

    record CardCharged() implements Event {}

    record CardDeclined(String reason) implements Event {}

    record OrderShipped(String tracking) implements Event {}

    record OutcomeUnknown() implements Event {}

    record StepUndone(Task step) implements Event {}

    record UndoFailed(Task step) implements Event {}
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  public sealed interface Task {
    record ReserveStock(Order order) implements Task {}

    record ChargeCard(Order order) implements Task {}

    record ShipOrder(Order order) implements Task {}

    /** Refunds the charge if there was one, and does nothing if there was not. */
    record RefundCard(Order order) implements Task {}

    /** Releases the hold if there was one, and does nothing if there was not. */
    record ReleaseStock(Order order) implements Task {}
  }
}
