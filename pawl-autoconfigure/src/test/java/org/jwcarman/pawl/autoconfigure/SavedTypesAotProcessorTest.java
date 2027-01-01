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
package org.jwcarman.pawl.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.function.Predicate;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Decider;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.Projection;
import org.jwcarman.pawl.SmartState;
import org.jwcarman.pawl.StateMachine;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.springframework.aot.generate.DefaultGenerationContext;
import org.springframework.aot.generate.InMemoryGeneratedFiles;
import org.springframework.aot.generate.NameGenerator;
import org.springframework.aot.hint.MemberCategory;
import org.springframework.aot.hint.RuntimeHints;
import org.springframework.aot.hint.predicate.RuntimeHintsPredicates;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.aot.ApplicationContextAotGenerator;
import org.springframework.javapoet.ClassName;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class SavedTypesAotProcessorTest {

  sealed interface Command {
    record Pay(Method method) implements Command {}
  }

  sealed interface Method {
    record Card(String last4) implements Method {}

    record Cash() implements Method {}
  }

  record Line(Method method, Line instead) {}

  sealed interface Event {
    record Paid(List<Line> lines, Refund[] refunds) implements Event {}
  }

  record Refund(int cents) {}

  sealed interface Task {
    record Ship(Address address) implements Task {}
  }

  record Address(String street) {}

  sealed interface State extends SmartState<State, Command, Event, Task> {
    record Open() implements State {
      @Override
      public Decision<Event, Task> decide(Command command, Instant now) {
        return ignore();
      }

      @Override
      public State apply(Event event) {
        return this;
      }
    }
  }

  static class Rules implements Projection<String, Event>, Decider<String, Command, Event, Task> {
    @Override
    public String initial(String instanceId) {
      return "";
    }

    @Override
    public Decision<Event, Task> decide(String state, Command command, Instant now) {
      return ignore();
    }

    @Override
    public String apply(String state, Event event) {
      return state;
    }
  }

  static class Shipping implements TaskHandler<Task, Command> {
    @Override
    public TaskPolicy policyFor(Task task) {
      return TaskPolicy.once();
    }

    @Override
    public TaskOutcome<Command> perform(Task task, TaskContext context) {
      return TaskOutcome.done();
    }

    @Override
    public Optional<Command> onAbandoned(AbandonedTask<Task> abandoned, TaskContext context) {
      return Optional.empty();
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class Machine {
    @Bean
    StateMachine<State, Command, Event> payments() {
      throw new IllegalStateException("beans are not made at build time");
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class Parts {
    @Bean
    Rules rules() {
      return new Rules();
    }

    @Bean
    Shipping shipping() {
      return new Shipping();
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class Unrelated {
    @Bean
    Address address() {
      return new Address("Main Street");
    }

    @Bean
    StateMachine<?, ?, ?> unknown() {
      throw new IllegalStateException("beans are not made at build time");
    }
  }

  private static RuntimeHints hintsFor(Class<?> configuration) {
    try (var application = new AnnotationConfigApplicationContext()) {
      application.register(configuration);
      var generation =
          new DefaultGenerationContext(
              new NameGenerator(ClassName.get(configuration)), new InMemoryGeneratedFiles());
      new ApplicationContextAotGenerator().processAheadOfTime(application, generation);
      return generation.getRuntimeHints();
    }
  }

  private static Predicate<Class<?>> readableWith(RuntimeHints hints) {
    return type ->
        RuntimeHintsPredicates.reflection()
            .onType(type)
            .withMemberCategory(MemberCategory.INVOKE_DECLARED_CONSTRUCTORS)
            .test(hints);
  }

  @Test
  void finds_everything_a_state_machine_with_smart_states_saves() {
    assertThat(Stream.of(State.Open.class, Event.Paid.class, Task.Ship.class))
        .allMatch(readableWith(hintsFor(Machine.class)));
  }

  @Test
  void finds_everything_from_the_rules() {
    assertThat(Stream.of(Event.Paid.class, Task.Ship.class))
        .allMatch(readableWith(hintsFor(Parts.class)));
  }

  @Test
  void follows_what_is_saved_to_what_is_in_it() {
    assertThat(
            Stream.of(
                Line.class, Method.Card.class, Method.Cash.class, Refund.class, Address.class))
        .allMatch(readableWith(hintsFor(Machine.class)));
  }

  @Test
  void leaves_commands_out_because_they_are_not_saved() {
    assertThat(readableWith(hintsFor(Machine.class))).rejects(Command.Pay.class);
  }

  @Test
  void leaves_other_beans_alone() {
    assertThat(readableWith(hintsFor(Unrelated.class))).rejects(Address.class);
  }
}
