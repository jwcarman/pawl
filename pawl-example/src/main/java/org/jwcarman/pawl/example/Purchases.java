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
package org.jwcarman.pawl.example;

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.time.Instant;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.SmartState;

/** The rules: what may happen to a purchase, and what needs doing about it. */
public final class Purchases {

  private Purchases() {}

  // tag::messages
  public record Item(String name, String manager, int cents) {}

  public sealed interface Command {
    record RequestPurchase(Item item) implements Command {}

    record Approve() implements Command {}

    record Deny(String reason) implements Command {}

    record RecordNoAnswer() implements Command {}

    record RecordOrder(String confirmation) implements Command {}

    record ReportProblem() implements Command {}
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  public sealed interface Event {
    record PurchaseRequested(Item item) implements Event {}

    record PurchaseApproved() implements Event {}

    record PurchaseDenied(String reason) implements Event {}

    record ItemOrdered(String confirmation) implements Event {}

    record ProblemReported() implements Event {}
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  public sealed interface Task {
    record AskManager(Item item) implements Task {}

    record OrderItem(Item item) implements Task {}
  }

  // end::messages

  // tag::state
  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  public sealed interface State extends SmartState<State, Command, Event, Task> {

    // tag::new
    record New() implements State {
      @Override
      public Decision<Event, Task> decide(Command command, Instant now) {
        return command instanceof Command.RequestPurchase(Item item)
            ? happened(new Event.PurchaseRequested(item)).perform(new Task.AskManager(item))
            : ignore();
      }

      @Override
      public State apply(Event event) {
        return event instanceof Event.PurchaseRequested(Item item)
            ? new Waiting(item)
            : unexpected(event);
      }
    }

    // end::new

    record Waiting(Item item) implements State {
      @Override
      public Decision<Event, Task> decide(Command command, Instant now) {
        return switch (command) {
          case Command.Approve() ->
              happened(new Event.PurchaseApproved()).perform(new Task.OrderItem(item));
          case Command.Deny(String reason) -> happened(new Event.PurchaseDenied(reason));
          case Command.RecordNoAnswer() -> happened(new Event.PurchaseDenied("nobody answered"));
          case Command.ReportProblem() -> happened(new Event.ProblemReported());
          default -> ignore();
        };
      }

      @Override
      public State apply(Event event) {
        return switch (event) {
          case Event.PurchaseApproved() -> new Ordering(item);
          case Event.PurchaseDenied(String reason) -> new Denied(item, reason);
          case Event.ProblemReported() -> new NeedsAttention(item);
          default -> unexpected(event);
        };
      }
    }

    record Ordering(Item item) implements State {
      @Override
      public Decision<Event, Task> decide(Command command, Instant now) {
        return switch (command) {
          case Command.RecordOrder(String confirmation) ->
              happened(new Event.ItemOrdered(confirmation));
          case Command.ReportProblem() -> happened(new Event.ProblemReported());
          default -> ignore();
        };
      }

      @Override
      public State apply(Event event) {
        return switch (event) {
          case Event.ItemOrdered(String confirmation) -> new Ordered(item, confirmation);
          case Event.ProblemReported() -> new NeedsAttention(item);
          default -> unexpected(event);
        };
      }
    }

    record Ordered(Item item, String confirmation) implements State {}

    record Denied(Item item, String reason) implements State {}

    record NeedsAttention(Item item) implements State {}

    /** What a finished purchase does. */
    @Override
    default Decision<Event, Task> decide(Command command, Instant now) {
      return ignore();
    }

    @Override
    default State apply(Event event) {
      return unexpected(event);
    }

    default State unexpected(Event event) {
      // Their names, not what is in them: this may be logged.
      throw new IllegalStateException(
          event.getClass().getSimpleName() + " cannot happen in " + getClass().getSimpleName());
    }
  }
  // end::state
}
