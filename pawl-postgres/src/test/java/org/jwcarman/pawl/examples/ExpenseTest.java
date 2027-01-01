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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.jwcarman.pawl.TaskOutcome.awaitReply;
import static org.jwcarman.pawl.TaskOutcome.done;
import static org.jwcarman.pawl.TaskOutcome.tell;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Backing;
import org.jwcarman.pawl.ReplyOutcome;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.jwcarman.pawl.TestableStateMachine;
import org.jwcarman.pawl.examples.ExpenseMachine.Claim;
import org.jwcarman.pawl.examples.ExpenseMachine.Command;
import org.jwcarman.pawl.examples.ExpenseMachine.Event;
import org.jwcarman.pawl.examples.ExpenseMachine.State;
import org.jwcarman.pawl.examples.ExpenseMachine.Task;
import org.jwcarman.pawl.test.VirtualTime;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ExpenseTest {

  private static final Claim FLIGHT = new Claim("ana", 640_00, "flight", List.of("mo", "di"));
  private static final Claim LUNCH = new Claim("ana", 18_00, "lunch", List.of("mo", "di"));

  private final VirtualTime time = new VirtualTime(Instant.parse("2026-01-05T09:00:00Z"));

  /** The link in each approver's email: who was asked, and the task that is waiting. */
  private final Map<String, String> links = new HashMap<>();

  private final List<String> reminded = new ArrayList<>();
  private final List<String> paid = new ArrayList<>();

  private Supplier<Backing.Ruled<State, Command, Event, Task>> servers(Backing backing) {
    return backing.servers(
        time, State.class, Event.class, Task.class, new ExpenseMachine(), new ExpenseMachine());
  }

  private TestableStateMachine<State, Command, Event> expenses(Backing backing) {
    return restarted(servers(backing));
  }

  private TestableStateMachine<State, Command, Event> restarted(
      Supplier<Backing.Ruled<State, Command, Event, Task>> servers) {
    return Backing.testable(
        servers.get().tasks(new ExpenseTasks()).rememberReplies(Duration.ofDays(30)));
  }

  private final class ExpenseTasks implements TaskHandler<Task, Command> {

    @Override
    public TaskPolicy policyFor(Task task) {
      return switch (task) {
        case Task.AskApprover _ -> TaskPolicy.once().totalTimeout(Duration.ofDays(90));
        // Harmless to repeat, and a lost one would mean nobody is ever reminded.
        case Task.RemindLater _ -> TaskPolicy.retrying(5);
        case Task.SendReminder _, Task.PayEmployee _ -> TaskPolicy.once();
      };
    }

    @Override
    public TaskOutcome<Command> perform(Task task, TaskContext context) {
      return switch (task) {
        case Task.AskApprover(String approver, _) -> {
          links.put(approver, context.taskId());
          yield awaitReply();
        }
        case Task.RemindLater(int level, int reminder) -> tell(new Command.Remind(level, reminder));
        case Task.SendReminder(String approver, _) -> {
          reminded.add(approver);
          yield done();
        }
        case Task.PayEmployee(var claim) -> {
          paid.add(claim.what());
          yield tell(new Command.RecordPayment());
        }
      };
    }

    @Override
    public Optional<Command> onAbandoned(AbandonedTask<Task> abandoned, TaskContext context) {
      return switch (abandoned) {
        case AbandonedTask.Known<Task> known ->
            switch (known.task()) {
              case Task.AskApprover(String approver, _) ->
                  Optional.of(new Command.ExpireApproval(approver));
              case Task.RemindLater(int level, int reminder) ->
                  Optional.of(new Command.Remind(level, reminder));
              // Nobody is waiting to hear that a reminder was sent.
              case Task.SendReminder _ -> Optional.empty();
              case Task.PayEmployee _ -> Optional.of(new Command.RecordNoPayment());
            };
        // Only means something to a claim being paid, and any other state ignores it.
        case AbandonedTask.Unreadable<Task> _ -> Optional.of(new Command.RecordNoPayment());
      };
    }
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void small_claims_need_nobody(Backing backing) {
    var expenses = expenses(backing);
    expenses.tell("e-1", new Command.SubmitClaim(LUNCH));
    expenses.runDue();
    assertEquals(new State.Paid(LUNCH), expenses.state("e-1"));
    expenses.verify("e-1");
    assertTrue(links.isEmpty());
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void an_approval_after_a_restart_pays_and_stops_the_reminders(Backing backing) {
    var servers = servers(backing);
    restarted(servers).tell("e-1", new Command.SubmitClaim(FLIGHT));
    restarted(servers).runDue();

    var restarted = restarted(servers);
    time.elapse(Duration.ofDays(3), restarted);
    assertEquals(List.of("mo"), reminded);
    assertInstanceOf(
        ReplyOutcome.Accepted.class,
        restarted.reply("e-1", links.get("mo"), new Command.Approve("mo")));
    assertInstanceOf(
        ReplyOutcome.AlreadyAnswered.class,
        restarted.reply("e-1", links.get("mo"), new Command.Approve("mo")),
        "clicked twice");
    // The next reminder still comes due, and is ignored.
    time.elapse(Duration.ofDays(30), restarted);
    assertEquals(new State.Paid(FLIGHT), restarted.state("e-1"));
    restarted.verify("e-1");
    assertEquals(List.of("flight"), paid);
    assertEquals(List.of("mo"), reminded, "nobody is chased about a settled claim");
    assertEquals(List.of(), restarted.openTasks("e-1"));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void silence_escalates_and_the_old_link_stops_working(Backing backing) {
    var expenses = expenses(backing);
    expenses.tell("e-1", new Command.SubmitClaim(FLIGHT));
    time.elapse(Duration.ofDays(6), expenses);
    assertEquals(List.of("mo", "mo"), reminded);
    assertEquals(new State.Waiting(FLIGHT, 1, 0), expenses.state("e-1"));
    expenses.verify("e-1");
    assertEquals(
        new ReplyOutcome.Ignored<>(new State.Waiting(FLIGHT, 1, 0)),
        expenses.reply("e-1", links.get("mo"), new Command.Approve("mo")));
    assertInstanceOf(
        ReplyOutcome.Accepted.class,
        expenses.reply("e-1", links.get("di"), new Command.Deny("di", "take the train")));
    // What is left are a reminder and a question nobody will answer, neither of which matters now.
    time.elapse(Duration.ofDays(90), expenses);
    assertEquals(List.of("mo", "mo"), reminded);
    assertEquals(new State.Rejected(FLIGHT, "di", "take the train"), expenses.state("e-1"));
    expenses.verify("e-1");
    assertEquals(List.of(), expenses.openTasks("e-1"));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_claim_nobody_ever_answers_ends(Backing backing) {
    var expenses = expenses(backing);
    expenses.tell("e-1", new Command.SubmitClaim(FLIGHT));
    time.elapse(Duration.ofDays(100), expenses);
    assertEquals(new State.Unanswered(FLIGHT), expenses.state("e-1"));
    expenses.verify("e-1");
    assertEquals(List.of(), expenses.openTasks("e-1"));
    assertEquals(
        new ReplyOutcome.Expired<>(new State.Unanswered(FLIGHT)),
        expenses.reply("e-1", links.get("mo"), new Command.Approve("mo")));
    time.elapse(Duration.ofDays(30), expenses);
    assertEquals(
        new ReplyOutcome.NotWaiting<>(),
        expenses.reply("e-1", links.get("mo"), new Command.Approve("mo")),
        "that was too long ago");
  }
}
