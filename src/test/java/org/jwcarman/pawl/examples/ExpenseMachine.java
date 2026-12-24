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

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.Machine;
import org.jwcarman.pawl.examples.ExpenseMachine.Command;
import org.jwcarman.pawl.examples.ExpenseMachine.Effect;
import org.jwcarman.pawl.examples.ExpenseMachine.Event;
import org.jwcarman.pawl.examples.ExpenseMachine.State;

/**
 * Waiting on people: ask, remind, escalate, and stop asking once somebody answers.
 *
 * <p>Uses durable timers for the reminders, and withdraws both the timer and the question when they
 * stop mattering, so nobody is chased about a claim that is already settled.
 */
public final class ExpenseMachine implements Machine<State, Command, Event, Effect> {

  static final int AUTO_APPROVE_BELOW_CENTS = 50_00;
  static final Duration REMIND_EVERY = Duration.ofDays(2);
  static final int REMINDERS_BEFORE_ESCALATING = 2;

  public record Claim(String employee, int cents, String what, List<String> approvers) {}

  public sealed interface State {
    record Empty() implements State {}

    /**
     * @param level which approver is being asked
     * @param reminders how many times they have been chased
     */
    record Waiting(Claim claim, int level, int reminders) implements State {
      String approver() {
        return claim.approvers().get(level);
      }

      boolean lastApprover() {
        return level == claim.approvers().size() - 1;
      }
    }

    record Paying(Claim claim) implements State {}

    record Paid(Claim claim) implements State {}

    record Rejected(Claim claim, String by, String reason) implements State {}

    record Unpaid(Claim claim, String problem) implements State {}
  }

  public sealed interface Command {
    record Submit(Claim claim) implements Command {}

    record Approve(String by) implements Command {}

    record Reject(String by, String reason) implements Command {}

    record ReminderDue(int level, int reminder) implements Command {}

    record PaymentSent() implements Command {}

    record PaymentFailed() implements Command {}
  }

  public sealed interface Event {
    record Submitted(Claim claim) implements Event {}

    record Asked(int level) implements Event {}

    record Reminded(int reminder) implements Event {}

    record Approved(String by) implements Event {}

    record Refused(String by, String reason) implements Event {}

    record Reimbursed() implements Event {}

    record PaymentStuck(String problem) implements Event {}
  }

  public sealed interface Effect {
    /** Parks until this person answers. */
    record AskApprover(String approver, Claim claim) implements Effect {}

    /** A timer: performing it means nothing more than saying the time has come. */
    record RemindLater(int level, int reminder) implements Effect {}

    record SendReminder(String approver, Claim claim) implements Effect {}

    record PayEmployee(Claim claim) implements Effect {}
  }

  @Override
  public State initial() {
    return new State.Empty();
  }

  @Override
  public Decision<Event, Effect> decide(State state, Command command, Instant now) {
    return switch (state) {
      case State.Empty() -> {
        if (!(command instanceof Command.Submit(Claim claim))) {
          yield ignore();
        }
        Decision<Event, Effect> submitted = happened(new Event.Submitted(claim));
        yield claim.cents() < AUTO_APPROVE_BELOW_CENTS
            ? submitted.and(new Event.Approved("policy")).perform(new Effect.PayEmployee(claim))
            : ask(submitted, claim, 0);
      }

      case State.Waiting waiting ->
          switch (command) {
            case Command.Approve(String by) when by.equals(waiting.approver()) ->
                stopAsking(happened(new Event.Approved(by)), waiting)
                    .perform(new Effect.PayEmployee(waiting.claim()));
            case Command.Reject(String by, String reason) when by.equals(waiting.approver()) ->
                stopAsking(happened(new Event.Refused(by, reason)), waiting);
            case Command.ReminderDue(int level, int reminder)
                when level == waiting.level() && reminder == waiting.reminders() + 1 ->
                chase(waiting, reminder);
            default -> ignore();
          };

      case State.Paying(Claim claim) ->
          switch (command) {
            case Command.PaymentSent() -> happened(new Event.Reimbursed());
            case Command.PaymentFailed() ->
                happened(new Event.PaymentStuck("payroll did not confirm the payment"));
            default -> ignore();
          };

      case State.Paid paid -> ignore();
      case State.Rejected rejected -> ignore();
      case State.Unpaid unpaid -> ignore();
    };
  }

  private Decision<Event, Effect> chase(State.Waiting waiting, int reminder) {
    boolean enough = reminder > REMINDERS_BEFORE_ESCALATING;
    if (enough && !waiting.lastApprover()) {
      return ask(
          stopAsking(happened(new Event.Asked(waiting.level() + 1)), waiting),
          waiting.claim(),
          waiting.level() + 1);
    }
    // There is nobody above the last approver, so they are reminded until they answer.
    return happened(new Event.Reminded(reminder))
        .perform(new Effect.SendReminder(waiting.approver(), waiting.claim()))
        .performAfter(REMIND_EVERY, new Effect.RemindLater(waiting.level(), reminder + 1));
  }

  private Decision<Event, Effect> ask(Decision<Event, Effect> so, Claim claim, int level) {
    return so.perform(new Effect.AskApprover(claim.approvers().get(level), claim))
        .performAfter(REMIND_EVERY, new Effect.RemindLater(level, 1));
  }

  private Decision<Event, Effect> stopAsking(Decision<Event, Effect> so, State.Waiting waiting) {
    return so.withdraw(new Effect.AskApprover(waiting.approver(), waiting.claim()))
        .withdraw(new Effect.RemindLater(waiting.level(), waiting.reminders() + 1));
  }

  @Override
  public State apply(State state, Event event) {
    return switch (event) {
      case Event.Submitted(Claim claim) -> new State.Waiting(claim, 0, 0);
      case Event.Asked(int level) -> new State.Waiting(waiting(state).claim(), level, 0);
      case Event.Reminded(int reminder) ->
          new State.Waiting(waiting(state).claim(), waiting(state).level(), reminder);
      case Event.Approved(String by) -> new State.Paying(waiting(state).claim());
      case Event.Refused(String by, String reason) ->
          new State.Rejected(waiting(state).claim(), by, reason);
      case Event.Reimbursed() -> new State.Paid(((State.Paying) state).claim());
      case Event.PaymentStuck(String problem) ->
          new State.Unpaid(((State.Paying) state).claim(), problem);
    };
  }

  private static State.Waiting waiting(State state) {
    return (State.Waiting) state;
  }
}
