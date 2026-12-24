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
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import org.jwcarman.pawl.Decider;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.examples.ExpenseMachine.Command;
import org.jwcarman.pawl.examples.ExpenseMachine.Event;
import org.jwcarman.pawl.examples.ExpenseMachine.State;
import org.jwcarman.pawl.examples.ExpenseMachine.Task;

/**
 * Waiting on people: ask, remind, escalate, and stop asking once somebody answers.
 *
 * <p>Uses durable timers for the reminders, and cancels both the timer and the question when they
 * stop mattering, so nobody is chased about a claim that is already settled.
 */
public final class ExpenseMachine implements Decider<State, Command, Event, Task> {

  static final int AUTO_APPROVE_BELOW_CENTS = 50_00;
  static final Duration REMIND_EVERY = Duration.ofDays(2);
  static final int REMINDERS_BEFORE_ESCALATING = 2;

  public record Claim(String employee, int cents, String what, List<String> approvers) {}

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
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

    record Unanswered(Claim claim) implements State {}

    record Unpaid(Claim claim, String problem) implements State {}
  }

  public sealed interface Command {
    record SubmitClaim(Claim claim) implements Command {}

    record Approve(String by) implements Command {}

    record Deny(String by, String reason) implements Command {}

    /** Nobody answered in time, which is not the same as saying no. */
    record ExpireApproval(String by) implements Command {}

    record Remind(int level, int reminder) implements Command {}

    record RecordPayment() implements Command {}

    record RecordNoPayment() implements Command {}
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  public sealed interface Event {
    record Submitted(Claim claim) implements Event {}

    record Asked(int level) implements Event {}

    record Reminded(int reminder) implements Event {}

    record Approved(String by) implements Event {}

    record Denied(String by, String reason) implements Event {}

    record ApprovalExpired(String by) implements Event {}

    record Reimbursed() implements Event {}

    record PaymentStuck(String problem) implements Event {}
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  public sealed interface Task {
    /** Waits until this person answers. */
    record AskApprover(String approver, Claim claim) implements Task {}

    /** A timer: performing it means nothing more than saying the time has come. */
    record RemindLater(int level, int reminder) implements Task {}

    record SendReminder(String approver, Claim claim) implements Task {}

    record PayEmployee(Claim claim) implements Task {}
  }

  @Override
  public State initial() {
    return new State.Empty();
  }

  @Override
  public Decision<Event, Task> decide(State state, Command command, Instant now) {
    return switch (state) {
      case State.Empty() -> {
        if (!(command instanceof Command.SubmitClaim(Claim claim))) {
          yield ignore();
        }
        Decision<Event, Task> submitted = happened(new Event.Submitted(claim));
        yield claim.cents() < AUTO_APPROVE_BELOW_CENTS
            ? submitted.and(new Event.Approved("policy")).perform(new Task.PayEmployee(claim))
            : ask(submitted, claim, 0);
      }

      case State.Waiting waiting ->
          switch (command) {
            case Command.Approve(String by) when by.equals(waiting.approver()) ->
                stopAsking(happened(new Event.Approved(by)), waiting)
                    .perform(new Task.PayEmployee(waiting.claim()));
            case Command.Deny(String by, String reason) when by.equals(waiting.approver()) ->
                stopAsking(happened(new Event.Denied(by, reason)), waiting);
            case Command.ExpireApproval(String by) when by.equals(waiting.approver()) ->
                stopAsking(happened(new Event.ApprovalExpired(by)), waiting);
            case Command.Remind(int level, int reminder)
                when level == waiting.level() && reminder == waiting.reminders() + 1 ->
                chase(waiting, reminder);
            default -> ignore();
          };

      case State.Paying _ ->
          switch (command) {
            case Command.RecordPayment() -> happened(new Event.Reimbursed());
            case Command.RecordNoPayment() ->
                happened(new Event.PaymentStuck("payroll did not confirm the payment"));
            default -> ignore();
          };

      case State.Paid _ -> ignore();
      case State.Rejected _ -> ignore();
      case State.Unanswered _ -> ignore();
      case State.Unpaid _ -> ignore();
    };
  }

  private Decision<Event, Task> chase(State.Waiting waiting, int reminder) {
    boolean enough = reminder > REMINDERS_BEFORE_ESCALATING;
    if (enough && !waiting.lastApprover()) {
      return ask(
          stopAsking(happened(new Event.Asked(waiting.level() + 1)), waiting),
          waiting.claim(),
          waiting.level() + 1);
    }
    // There is nobody above the last approver, so they are reminded until they answer.
    return happened(new Event.Reminded(reminder))
        .perform(new Task.SendReminder(waiting.approver(), waiting.claim()))
        .performAfter(REMIND_EVERY, new Task.RemindLater(waiting.level(), reminder + 1));
  }

  private Decision<Event, Task> ask(Decision<Event, Task> so, Claim claim, int level) {
    return so.perform(new Task.AskApprover(claim.approvers().get(level), claim))
        .performAfter(REMIND_EVERY, new Task.RemindLater(level, 1));
  }

  private Decision<Event, Task> stopAsking(Decision<Event, Task> so, State.Waiting waiting) {
    return so.cancel(new Task.AskApprover(waiting.approver(), waiting.claim()))
        .cancel(new Task.RemindLater(waiting.level(), waiting.reminders() + 1));
  }

  @Override
  public State apply(State state, Event event) {
    return switch (event) {
      case Event.Submitted(Claim claim) -> new State.Waiting(claim, 0, 0);
      case Event.Asked(int level) -> new State.Waiting(waiting(state).claim(), level, 0);
      case Event.Reminded(int reminder) ->
          new State.Waiting(waiting(state).claim(), waiting(state).level(), reminder);
      case Event.Approved(_) -> new State.Paying(waiting(state).claim());
      case Event.Denied(String by, String reason) ->
          new State.Rejected(waiting(state).claim(), by, reason);
      case Event.ApprovalExpired(_) -> new State.Unanswered(waiting(state).claim());
      case Event.Reimbursed() -> new State.Paid(((State.Paying) state).claim());
      case Event.PaymentStuck(String problem) ->
          new State.Unpaid(((State.Paying) state).claim(), problem);
    };
  }

  private static State.Waiting waiting(State state) {
    return (State.Waiting) state;
  }
}
