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
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.jwcarman.pawl.Outcome.done;
import static org.jwcarman.pawl.Outcome.parked;
import static org.jwcarman.pawl.Outcome.tell;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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
import org.jwcarman.pawl.examples.ExpenseMachine.Claim;
import org.jwcarman.pawl.examples.ExpenseMachine.Command;
import org.jwcarman.pawl.examples.ExpenseMachine.Effect;
import org.jwcarman.pawl.examples.ExpenseMachine.Event;
import org.jwcarman.pawl.examples.ExpenseMachine.State;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ExpenseTest {

  private static final Claim FLIGHT = new Claim("ana", 640_00, "flight", List.of("mo", "di"));
  private static final Claim LUNCH = new Claim("ana", 18_00, "lunch", List.of("mo", "di"));

  private final VirtualTime time = new VirtualTime(Instant.parse("2026-01-05T09:00:00Z"));

  /** The link in each approver's email: who was asked, and the key that answers. */
  private final Map<String, String> links = new HashMap<>();

  private final List<String> reminded = new ArrayList<>();
  private final List<String> paid = new ArrayList<>();

  private Engine<State, Command, Event, Effect> engine(Backing backing) {
    return engine(backing.store(State.class, Event.class, Effect.class));
  }

  private Engine<State, Command, Event, Effect> engine(Store<State, Event, Effect> store) {
    return Engine.of(new ExpenseMachine(), new Effects(), store, time).build();
  }

  private final class Effects implements EffectExecutor<Effect, Command> {

    private static final EffectPolicy QUICK = EffectPolicy.once(Duration.ofMinutes(1));

    // Harmless to repeat, and a lost timer would mean nobody is ever reminded.
    private static final EffectPolicy TIMER =
        EffectPolicy.retrying(5, Duration.ofMinutes(1), Duration.ofMinutes(1), Duration.ofDays(1));

    @Override
    public EffectExecution<Command> prepare(Effect effect) {
      return switch (effect) {
        case Effect.AskApprover(String approver, _) ->
            execution(
                EffectPolicy.waitingUpTo(Duration.ofDays(90)),
                context -> {
                  links.put(approver, context.key());
                  return parked();
                });
        case Effect.RemindLater(int level, int reminder) ->
            execution(TIMER, context -> tell(new Command.ReminderDue(level, reminder)));
        case Effect.SendReminder(String approver, _) ->
            execution(
                QUICK,
                context -> {
                  reminded.add(approver);
                  return done();
                });
        case Effect.PayEmployee(var claim) ->
            execution(
                QUICK,
                context -> {
                  paid.add(claim.what());
                  return tell(new Command.PaymentSent());
                });
      };
    }

    @Override
    public Outcome<Command> gaveUp(Effect effect, GaveUp why) {
      return switch (effect) {
        case Effect.AskApprover(String approver, _) ->
            tell(new Command.Reject(approver, "never answered"));
        case Effect.RemindLater(int level, int reminder) ->
            tell(new Command.ReminderDue(level, reminder));
        case Effect.SendReminder _ -> done();
        case Effect.PayEmployee _ -> tell(new Command.PaymentFailed());
      };
    }
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void small_claims_need_nobody(Backing backing) {
    var expenses = engine(backing);
    expenses.tell("e-1", new Command.Submit(LUNCH));
    expenses.runDue();
    assertEquals(new State.Paid(LUNCH), expenses.state("e-1"));
    assertTrue(links.isEmpty());
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void an_approval_after_a_restart_pays_and_stops_the_reminders(Backing backing) {
    Store<State, Event, Effect> store = backing.store(State.class, Event.class, Effect.class);
    engine(store).tell("e-1", new Command.Submit(FLIGHT));
    engine(store).runDue();

    var restarted = engine(store);
    time.elapse(Duration.ofDays(3), restarted);
    assertEquals(List.of("mo"), reminded);
    assertTrue(restarted.reply(links.get("mo"), new Command.Approve("mo")));
    assertFalse(restarted.reply(links.get("mo"), new Command.Approve("mo")), "clicked twice");
    time.elapse(Duration.ofDays(30), restarted);
    assertEquals(new State.Paid(FLIGHT), restarted.state("e-1"));
    assertEquals(List.of("flight"), paid);
    assertEquals(List.of("mo"), reminded, "nobody is chased about a settled claim");
    assertEquals(List.of(), restarted.owed("e-1"));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void silence_escalates_and_the_old_link_stops_working(Backing backing) {
    var expenses = engine(backing);
    expenses.tell("e-1", new Command.Submit(FLIGHT));
    time.elapse(Duration.ofDays(6), expenses);
    assertEquals(List.of("mo", "mo"), reminded);
    assertEquals(new State.Waiting(FLIGHT, 1, 0), expenses.state("e-1"));
    assertFalse(expenses.reply(links.get("mo"), new Command.Approve("mo")));
    assertTrue(expenses.reply(links.get("di"), new Command.Reject("di", "take the train")));
    assertEquals(new State.Rejected(FLIGHT, "di", "take the train"), expenses.state("e-1"));
    assertEquals(List.of(), expenses.owed("e-1"));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_claim_nobody_ever_answers_ends(Backing backing) {
    var expenses = engine(backing);
    expenses.tell("e-1", new Command.Submit(FLIGHT));
    time.elapse(Duration.ofDays(100), expenses);
    assertEquals(new State.Rejected(FLIGHT, "di", "never answered"), expenses.state("e-1"));
    assertEquals(List.of(), expenses.owed("e-1"));
  }
}
