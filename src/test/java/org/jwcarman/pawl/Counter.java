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
package org.jwcarman.pawl;

import static org.jwcarman.pawl.Outcome.tell;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.function.Consumer;
import org.jwcarman.pawl.Counter.Command;
import org.jwcarman.pawl.Counter.Effect;
import org.jwcarman.pawl.Counter.Event;

/** The least machine there is: each Add owes one Report, and a negative one breaks it. */
class Counter implements Machine<Integer, Command, Event, Effect> {

  sealed interface Command {
    record Add(int n) implements Command {}

    record Reported() implements Command {}

    record Break() implements Command {}
  }

  sealed interface Event {
    record Added(int n) implements Event {}

    record WasReported() implements Event {}
  }

  sealed interface Effect {
    record Report(int total) implements Effect {}
  }

  @Override
  public Integer initial() {
    return 0;
  }

  @Override
  public Integer apply(Integer total, Event event) {
    return switch (event) {
      case Event.Added(int n) -> total + n;
      case Event.WasReported() -> total;
    };
  }

  @Override
  public Decision<Event, Effect> decide(Integer total, Command command, Instant now) {
    return switch (command) {
      case Command.Add(int n) -> happened(new Event.Added(n)).perform(new Effect.Report(total + n));
      case Command.Reported() -> happened(new Event.WasReported());
      case Command.Break() -> throw new IllegalStateException("broken machine");
    };
  }

  static Store<Integer, Event, Effect> store(String type) {
    return Backing.postgres(type, Integer.class, Event.class, Effect.class);
  }

  static Engine<Integer, Command, Event, Effect> engine(
      Store<Integer, Event, Effect> store,
      Clock clock,
      Consumer<EffectExecution.Context> reporter) {
    return engine(new Counter(), store, clock, reporter);
  }

  static Engine<Integer, Command, Event, Effect> engine(
      Counter machine,
      Store<Integer, Event, Effect> store,
      Clock clock,
      Consumer<EffectExecution.Context> reporter) {
    return builder(machine, store, clock, reporter).build();
  }

  static Engine.Builder<Integer, Command, Event, Effect> builder(
      Counter machine,
      Store<Integer, Event, Effect> store,
      Clock clock,
      Consumer<EffectExecution.Context> reporter) {
    return Engine.of(machine, new Reporter(reporter), store, clock);
  }

  private record Reporter(Consumer<EffectExecution.Context> reporter)
      implements EffectExecutor<Effect, Command> {

    private static final EffectPolicy POLICY =
        EffectPolicy.retrying(
            3, Duration.ofSeconds(2), Duration.ofMillis(10), Duration.ofMinutes(1));

    @Override
    public EffectExecution<Command> prepare(Effect effect) {
      return switch (effect) {
        case Effect.Report(int total) ->
            execution(
                POLICY,
                context -> {
                  reporter.accept(context);
                  return tell(total < 0 ? new Command.Break() : new Command.Reported());
                });
      };
    }

    @Override
    public Outcome<Command> gaveUp(Effect effect, GaveUp why) {
      return Outcome.done();
    }
  }
}
