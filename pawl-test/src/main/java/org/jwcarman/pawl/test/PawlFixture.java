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
package org.jwcarman.pawl.test;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import org.jwcarman.codec.CodecFactory;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Decider;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.Projection;
import org.jwcarman.pawl.Recorded;
import org.jwcarman.pawl.ReplyOutcome;
import org.jwcarman.pawl.SmartState;
import org.jwcarman.pawl.StateMachine;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.jwcarman.pawl.TellOutcome;
import org.jwcarman.pawl.TestableStateMachine;
import org.jwcarman.specular.TypeRef;

/**
 * Tests a state machine: given what has happened, when something else does, then this should come
 * of it.
 *
 * <pre>{@code
 * PawlFixture.with(codecs)
 *     .of(State.class, id -> new State.New())
 *     .given().event(new Event.PurchaseRequested(chair))
 *     .when().command(new Command.Approve())
 *     .then()
 *         .expectEvents(new Event.PurchaseApproved())
 *         .expectTasks(new Task.OrderItem(chair));
 * }</pre>
 *
 * <p>Needs no database, and no waiting. Along the way it checks what nobody thinks to: that every
 * event, state and task can be read back once saved, and that applying the events again leads to
 * the same state. Values are compared with {@code equals}.
 */
public final class PawlFixture<S, C, E> {

  private static final Instant START = Instant.parse("2026-01-05T09:00:00Z");

  private final CodecFactory codecs;
  private final Function<Pawl, StateMachine<S, C, E>> building;

  private PawlFixture(CodecFactory codecs, Function<Pawl, StateMachine<S, C, E>> building) {
    this.codecs = codecs;
    this.building = Objects.requireNonNull(building, "building must not be null");
  }

  /**
   * @param codecs how the application saves everything, so that what is checked is what it does
   */
  public static With with(CodecFactory codecs) {
    return new With(codecs);
  }

  /** A fixture that is still to be told what to test. */
  public static final class With {
    private final CodecFactory codecs;

    private With(CodecFactory codecs) {
      this.codecs = Objects.requireNonNull(codecs, "codecs must not be null");
    }

    /**
     * Tests rules that the states carry themselves. Nothing performs their tasks.
     *
     * @param initial makes the state an instance starts in, from the instance's id
     */
    public <S extends SmartState<S, C, E, T>, C, E, T> PawlFixture<S, C, E> of(
        Class<S> states, Function<String, ? extends S> initial) {
      return running(pawl ->
          pawl.stateMachine("rules")
              .smartStates(states, initial)
              .tasks(new Unperformed<T, C>())
              .build());
    }

    /** Tests rules that are kept apart from the states. Nothing performs their tasks. */
    public <S, C, E, T> PawlFixture<S, C, E> of(
        Class<S> states,
        Class<E> events,
        Class<T> tasks,
        Projection<S, E> projection,
        Decider<S, C, E, T> decider) {
      return running(pawl ->
          pawl.stateMachine("rules")
              .states(states, projection::initial)
              .events(events, projection::apply)
              .tasks(tasks, new Unperformed<T, C>())
              .decider(decider)
              .build());
    }

    /** As {@link #of(Class, Class, Class, Projection, Decider)}, for when a type is generic. */
    public <S, C, E, T> PawlFixture<S, C, E> of(
        TypeRef<S> states,
        TypeRef<E> events,
        TypeRef<T> tasks,
        Projection<S, E> projection,
        Decider<S, C, E, T> decider) {
      return running(pawl ->
          pawl.stateMachine("rules")
              .states(states, projection::initial)
              .events(events, projection::apply)
              .tasks(tasks, new Unperformed<T, C>())
              .decider(decider)
              .build());
    }

    /**
     * Tests a whole state machine, and what performs its tasks.
     *
     * @param building what the application does with its {@link Pawl} to build the state machine
     */
    public <S, C, E> PawlFixture<S, C, E> running(Function<Pawl, StateMachine<S, C, E>> building) {
      return new PawlFixture<>(codecs, building);
    }
  }

  /** Starts again from nothing, on 5 January 2026 at 9:00 UTC. */
  public Given<S, C, E> given() {
    return given(START);
  }

  /** Starts again from nothing, at a time that matters to the test. */
  public Given<S, C, E> given(Instant now) {
    VirtualTime time = new VirtualTime(now);
    Pawl pawl = Pawl.on(new MemoryBackend(), codecs).clock(time).testable();
    return new Given<>(new Scenario<>(time, TestableStateMachine.of(building.apply(pawl))));
  }

  /** One instance, and the time it lives in. */
  private record Scenario<S, C, E>(VirtualTime time, TestableStateMachine<S, C, E> machine) {

    static final String INSTANCE = "test";

    TellOutcome<S, E> tell(C command) {
      return machine.tell(INSTANCE, command);
    }

    ReplyOutcome<S, E> reply(C command) {
      Map<String, Object> waiting = machine.awaitingReply(INSTANCE);
      if (waiting.size() != 1) {
        throw new AssertionError(
            "expected one task to be waiting for a reply, but these are: " + waiting.values());
      }
      return replyTo(waiting.keySet().iterator().next(), command);
    }

    ReplyOutcome<S, E> reply(Object task, C command) {
      Map<String, Object> waiting = machine.awaitingReply(INSTANCE);
      return waiting.entrySet().stream()
          .filter(entry -> entry.getValue().equals(task))
          .findFirst()
          .map(entry -> replyTo(entry.getKey(), command))
          .orElseThrow(() ->
              new AssertionError(
                  task + " is not waiting for a reply, but these are: " + waiting.values()));
    }

    private ReplyOutcome<S, E> replyTo(String taskId, C command) {
      return machine.reply(INSTANCE, taskId, command);
    }

    void pass(Duration duration) {
      time.elapse(duration, machine);
    }

    List<E> events() {
      return machine.history(INSTANCE).stream().map(Recorded::event).toList();
    }
  }

  /** What has already happened. */
  public static final class Given<S, C, E> {
    private final Scenario<S, C, E> scenario;

    private Given(Scenario<S, C, E> scenario) {
      this.scenario = scenario;
    }

    /** This event has. Its tasks have not been asked for, because that takes a command. */
    public Given<S, C, E> event(E event) {
      scenario.machine().recordEvents(Scenario.INSTANCE, List.of(event));
      return this;
    }

    /** It was told this. The tasks it asked for are not performed until some time passes. */
    public Given<S, C, E> command(C command) {
      return accepted(command, scenario.tell(command) instanceof TellOutcome.Accepted);
    }

    /** The only task waiting for a reply was given this one. */
    public Given<S, C, E> reply(C command) {
      return accepted(command, scenario.reply(command) instanceof ReplyOutcome.Accepted);
    }

    /** This time has passed, and every task due by then was performed. */
    public Given<S, C, E> timePasses(Duration duration) {
      scenario.pass(duration);
      return this;
    }

    /** What the test is about comes next. */
    public When<S, C, E> when() {
      return new When<>(scenario);
    }

    private Given<S, C, E> accepted(C command, boolean accepted) {
      if (!accepted) {
        throw new AssertionError("this was ignored, so nothing was given by it: " + command);
      }
      return this;
    }
  }

  /** What the test is about. */
  public static final class When<S, C, E> {
    private final Scenario<S, C, E> scenario;
    private final int before;

    private When(Scenario<S, C, E> scenario) {
      this.scenario = scenario;
      this.before = scenario.events().size();
    }

    /** It is told this. The tasks it asks for are not performed. */
    public Then<S, C, E> command(C command) {
      scenario.tell(command);
      return then();
    }

    /** The only task waiting for a reply is given this one. */
    public Then<S, C, E> reply(C command) {
      scenario.reply(command);
      return then();
    }

    /** This task, of several waiting for a reply, is given this one. */
    public Then<S, C, E> reply(Object task, C command) {
      scenario.reply(task, command);
      return then();
    }

    /** This much time passes, and every task due by then is performed. */
    public Then<S, C, E> timePasses(Duration duration) {
      scenario.pass(duration);
      return then();
    }

    private Then<S, C, E> then() {
      scenario.machine().verify(Scenario.INSTANCE);
      return new Then<>(scenario, before);
    }
  }

  /** What should have come of it. */
  public static final class Then<S, C, E> {
    private final Scenario<S, C, E> scenario;
    private final int before;

    private Then(Scenario<S, C, E> scenario, int before) {
      this.scenario = scenario;
      this.before = before;
    }

    /** Only makes the test read better. */
    public Then<S, C, E> then() {
      return this;
    }

    /** Exactly these events happened, in this order. */
    public Then<S, C, E> expectEvents(Object... expected) {
      List<E> events = scenario.events();
      assertThat(events.subList(before, events.size())).as("events").isEqualTo(List.of(expected));
      return this;
    }

    /** Nothing happened. */
    public Then<S, C, E> expectIgnored() {
      return expectEvents();
    }

    /** Exactly these tasks are not over: they are due, running later, or waiting for a reply. */
    public Then<S, C, E> expectTasks(Object... expected) {
      assertThat(scenario.machine().openTasks(Scenario.INSTANCE))
          .as("tasks")
          .isEqualTo(List.of(expected));
      return this;
    }

    /** It ended up in this state. */
    public Then<S, C, E> expectState(S expected) {
      assertThat(scenario.machine().state(Scenario.INSTANCE)).as("state").isEqualTo(expected);
      return this;
    }

    /** Carries on from here. */
    public Given<S, C, E> and() {
      return new Given<>(scenario);
    }
  }

  /** Stands in for what performs the tasks, in a test that is only about the rules. */
  private static final class Unperformed<T, C> implements TaskHandler<T, C> {
    @Override
    public TaskPolicy policyFor(T task) {
      return TaskPolicy.once();
    }

    @Override
    public TaskOutcome<C> perform(T task, TaskContext context) {
      throw new AssertionError(
          "nothing here performs "
              + task
              + ": test it with running(…), not of(…), to include that");
    }

    @Override
    public Optional<C> onAbandoned(AbandonedTask<T> abandoned, TaskContext context) {
      return Optional.empty();
    }
  }
}
