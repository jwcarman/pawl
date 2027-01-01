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

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.function.Consumer;
import org.jwcarman.pawl.Counter.Command;
import org.jwcarman.pawl.Counter.Event;
import org.jwcarman.pawl.Counter.Task;

/** The least state machine there is: each Add asks for one Report, and a negative one breaks it. */
class Counter
    implements Projection<Integer, Counter.Event>, Decider<Integer, Command, Event, Task> {

  sealed interface Command {
    record Add(int n) implements Command {}

    record RecordReport() implements Command {}

    record Break() implements Command {}
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  sealed interface Event {
    record Added(int n) implements Event {}

    record Reported() implements Event {}
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  sealed interface Task {
    record Report(int total) implements Task {}
  }

  @Override
  public Integer initial(String instanceId) {
    return 0;
  }

  @Override
  public Integer apply(Integer total, Event event) {
    return switch (event) {
      case Event.Added(int n) -> total + n;
      case Event.Reported() -> total;
    };
  }

  @Override
  public Decision<Event, Task> decide(Integer total, Command command, Instant now) {
    return switch (command) {
      case Command.Add(int n) -> happened(new Event.Added(n)).perform(new Task.Report(total + n));
      case Command.RecordReport() -> happened(new Event.Reported());
      case Command.Break() -> throw new IllegalStateException("broken machine");
    };
  }

  /** Counters in Postgres. */
  static StateMachineBuilder<Integer, Command, Event, Task> builder(
      String name, Consumer<TaskContext> reporter) {
    return Backing.pawl()
        .clock(Clock.systemUTC())
        .stateMachine(name)
        .states(Integer.class, new Counter()::initial)
        .events(Event.class, new Counter()::apply)
        .tasks(Task.class, new Reporter(reporter))
        .decider(new Counter());
  }

  record Reporter(Consumer<TaskContext> reporter) implements TaskHandler<Task, Command> {

    @Override
    public TaskPolicy policyFor(Task task) {
      return TaskPolicy.retrying(3)
          .attemptTimeout(Duration.ofSeconds(2))
          .backoff(Backoff.fixed(Duration.ofMillis(10)))
          .totalTimeout(Duration.ofMinutes(1));
    }

    @Override
    public TaskOutcome<Command> perform(Task task, TaskContext context) {
      reporter.accept(context);
      return switch (task) {
        case Task.Report(int total) ->
            TaskOutcome.tell(total < 0 ? new Command.Break() : new Command.RecordReport());
      };
    }

    @Override
    public Optional<Command> onAbandoned(AbandonedTask<Task> abandoned, TaskContext context) {
      return Optional.empty();
    }
  }
}
