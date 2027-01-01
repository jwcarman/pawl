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
package soak;

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.jwcarman.pawl.Decider;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.Projection;

/**
 * One state machine with a kind of instance for each thing that could go wrong. It writes down
 * every answer it is given, wanted or not, so an answer Pawl delivers twice shows in the history.
 */
final class Errands
    implements Projection<Errands.Errand, Errands.Event>,
        Decider<Errands.Errand, Errands.Command, Errands.Event, Errands.Task> {

  static final int STEPS = 3;

  enum Kind {
    /** Three tasks in a row, whose handler throws, breaks or is too slow now and then. */
    CHAIN,
    /** A task that is due later. */
    TIMER,
    /** A question somebody answers later, or never. */
    QUESTION,
    /** A task that asks to be done again each time, until the errand is cancelled. */
    NAG,
    /** A task that always fails. */
    DOOMED,
    /** The same, and being told so fails too, twice. */
    POISON,
    /** Told many things at once, some of them in transactions that roll back. */
    NOTES
  }

  record Errand(Kind kind, int steps, List<Integer> notes, boolean over) {}

  sealed interface Command {
    record Start(Kind kind, Instant due) implements Command {}

    record FinishStep(int step, int attempt) implements Command {}

    record Ring() implements Command {}

    record Answer(String by) implements Command {}

    record Note(int n) implements Command {}

    record Cancel() implements Command {}

    record NagAgain() implements Command {}

    record GiveUp(String why) implements Command {}
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  sealed interface Event {
    record Started(Kind kind) implements Event {}

    record StepFinished(int step, int attempt) implements Event {}

    record Rang() implements Event {}

    record Answered(String by) implements Event {}

    record Noted(int n) implements Event {}

    record Cancelled() implements Event {}

    record Nagged() implements Event {}

    record GivenUp(String why) implements Event {}
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  sealed interface Task {
    record Step(int n) implements Task {}

    record Alarm(Instant due) implements Task {}

    record Ask() implements Task {}

    record Nag() implements Task {}

    record Doomed() implements Task {}

    record Poison() implements Task {}
  }

  @Override
  public Errand initial(String instanceId) {
    return new Errand(null, 0, List.of(), false);
  }

  @Override
  public Errand apply(Errand was, Event event) {
    return switch (event) {
      case Event.Started(var kind) -> new Errand(kind, 0, List.of(), false);
      case Event.StepFinished(int step, _) ->
          new Errand(was.kind, was.steps + 1, was.notes, step == STEPS);
      case Event.Noted(int n) -> {
        List<Integer> notes = new ArrayList<>(was.notes);
        notes.add(n);
        yield new Errand(was.kind, was.steps, notes, was.over);
      }
      case Event.Nagged _ -> was;
      case Event.Rang _, Event.Answered _, Event.Cancelled _, Event.GivenUp _ ->
          new Errand(was.kind, was.steps, was.notes, true);
    };
  }

  @Override
  public Decision<Event, Task> decide(Errand errand, Command command, Instant now) {
    return switch (command) {
      case Command.Start(var kind, var due) ->
          errand.kind == null ? start(kind, due) : ignore();
      case Command.FinishStep(int step, int attempt) -> {
        var finished = happened(new Event.StepFinished(step, attempt));
        yield step < STEPS && errand.steps == step - 1
            ? finished.perform(new Task.Step(step + 1))
            : finished;
      }
      case Command.Ring _ -> happened(new Event.Rang());
      case Command.Answer(var by) -> happened(new Event.Answered(by));
      case Command.Note(int n) -> happened(new Event.Noted(n));
      case Command.Cancel _ ->
          errand.kind == null || errand.over ? ignore() : happened(new Event.Cancelled());
      // How work that is due later is called off: it comes due, and finds that nobody wants it.
      case Command.NagAgain _ ->
          errand.over
              ? ignore()
              : happened(new Event.Nagged()).performAfter(NAG_EVERY, new Task.Nag());
      case Command.GiveUp(var why) -> happened(new Event.GivenUp(why));
    };
  }

  private Decision<Event, Task> start(Kind kind, Instant due) {
    var started = happened(new Event.Started(kind));
    return switch (kind) {
      case CHAIN -> started.perform(new Task.Step(1));
      case TIMER -> started.performAt(due, new Task.Alarm(due));
      case QUESTION -> started.perform(new Task.Ask());
      case NAG -> started.perform(new Task.Nag());
      case DOOMED -> started.perform(new Task.Doomed());
      case POISON -> started.perform(new Task.Poison());
      case NOTES -> started;
    };
  }

  private Errands() {}

  static final Errands RULES = new Errands();

  static final Duration NAG_EVERY = Duration.ofMillis(200);

  static final Duration ATTEMPT_TIMEOUT = Duration.ofSeconds(2);
}
