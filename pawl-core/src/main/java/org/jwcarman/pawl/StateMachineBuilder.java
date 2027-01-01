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

import java.time.Clock;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Function;
import org.jwcarman.codec.BoundCodecFactory;
import org.jwcarman.pawl.store.EventStore;
import org.jwcarman.pawl.store.TaskStore;
import org.jwcarman.specular.TypeRef;

/**
 * Makes a state machine, a step at a time. {@link Pawl#stateMachine} begins one. Each step gives
 * what the next needs, so nothing can be left out, and Java knows by then what the types are. This
 * is the last of them: what it still offers is optional, and then there is {@link #build}.
 */
public final class StateMachineBuilder<S, C, E, T> {

  private static final int USUALLY_AT_ONCE = 10;

  /** Later than any database or clock minds. */
  private static final Duration LONGEST_MEMORY = Duration.ofDays(36_525);

  private final Basis basis;
  private final History<S, E> history;
  private final BoundCodecFactory<Saved.Task, T> tasks;
  private final TaskHandler<T, C> handler;
  private final Decider<S, C, E, T> decider;
  private int atOnce = USUALLY_AT_ONCE;
  private Duration remembering = Duration.ZERO;

  private StateMachineBuilder(NeedsDecider<S, C, E, T> settled, Decider<S, C, E, T> decider) {
    this.basis = settled.basis;
    this.history = settled.history;
    this.tasks = settled.tasks;
    this.handler = settled.handler;
    this.decider = Objects.requireNonNull(decider, "decider must not be null");
  }

  /** What becomes of an instance, and how it is written down. */
  private record History<S, E>(
      BoundCodecFactory<Saved.Snapshot, S> states,
      BoundCodecFactory<Saved.Event, E> events,
      Projection<S, E> projection) {}

  /** The first step: what an instance can be. */
  public static final class NeedsState {
    private final Basis basis;

    NeedsState(Basis basis) {
      this.basis = basis;
    }

    /**
     * @param states what all the states are, usually a sealed interface
     * @param initial makes the state every instance starts in from the instance's id, as in {@code
     *     id -> new State.New()}. Called each time, so it must give the same answer for the same
     *     id.
     */
    public <S> NeedsEvent<S> states(Class<S> states, Function<String, ? extends S> initial) {
      return states(Basis.whole("states", states), initial);
    }

    /**
     * As {@link #states(Class, Function)}, for a generic type: {@code new TypeRef<Pair<A, B>>()
     * {}}.
     */
    public <S> NeedsEvent<S> states(TypeRef<S> states, Function<String, ? extends S> initial) {
      return new NeedsEvent<>(
          basis,
          basis.codec("states", states),
          Objects.requireNonNull(initial, "initial must not be null"));
    }

    /**
     * For states that carry their own rules, which leaves only the tasks to be performed. What the
     * events and tasks are is in how the states say that they are a {@link SmartState}.
     *
     * @param states what all the states are, usually a sealed interface
     * @param initial makes the state every instance starts in from the instance's id, as in {@code
     *     id -> new State.New()}. Called each time, so it must give the same answer for the same
     *     id.
     * @throws IllegalArgumentException if the states do not say what the events and tasks are
     */
    public <S extends SmartState<S, C, E, T>, C, E, T> NeedsTaskHandler<S, C, E, T> smartStates(
        Class<S> states, Function<String, ? extends S> initial) {
      Objects.requireNonNull(states, "the type of the states must not be null");
      TypeRef<S> type = TypeRef.of(states);
      BoundCodecFactory<Saved.Snapshot, S> codec = basis.codec("states", type);
      BoundCodecFactory<Saved.Event, E> events = basis.codec("events", named(type, "events", 2));
      BoundCodecFactory<Saved.Task, T> tasks = basis.codec("tasks", named(type, "tasks", 3));
      return new NeedsTaskHandler<>(
          new NeedsTask<>(
              basis, new History<>(codec, events, Projection.of(initial, SmartState::apply))),
          tasks);
    }

    /**
     * @param <X> what the type is, which the compiler has checked but cannot hand over
     */
    private static <X> TypeRef<X> named(TypeRef<?> states, String what, int position) {
      return states
          .typeArgument(SmartState.class, position)
          .filter(type -> type.unresolvedVariables().isEmpty())
          .orElseThrow(() ->
              new IllegalArgumentException(
                  states.erasure().getName()
                      + " does not say what its "
                      + what
                      + " are: give SmartState all four types"))
          .coerced();
    }
  }

  /** The second step: what can happen to an instance. */
  public static final class NeedsEvent<S> {
    private final Basis basis;
    private final BoundCodecFactory<Saved.Snapshot, S> states;
    private final Function<String, ? extends S> initial;

    private NeedsEvent(
        Basis basis,
        BoundCodecFactory<Saved.Snapshot, S> states,
        Function<String, ? extends S> initial) {
      this.basis = basis;
      this.states = states;
      this.initial = initial;
    }

    /**
     * @param events what all the events are, usually a sealed interface
     * @param apply gives the state an event leads to from another. Called again for old events, so
     *     it must not change what they mean.
     */
    public <E> NeedsTask<S, E> events(
        Class<E> events, BiFunction<? super S, ? super E, ? extends S> apply) {
      return events(Basis.whole("events", events), apply);
    }

    /**
     * As {@link #events(Class, BiFunction)}, for a generic type: {@code new TypeRef<List<A>>() {}}.
     */
    public <E> NeedsTask<S, E> events(
        TypeRef<E> events, BiFunction<? super S, ? super E, ? extends S> apply) {
      return new NeedsTask<>(
          basis,
          new History<>(states, basis.codec("events", events), Projection.of(initial, apply)));
    }
  }

  /** The third step: what is to be done, and what does it. */
  public static final class NeedsTask<S, E> {
    private final Basis basis;
    private final History<S, E> history;

    private NeedsTask(Basis basis, History<S, E> history) {
      this.basis = basis;
      this.history = history;
    }

    /**
     * @param tasks what all the tasks are, usually a sealed interface
     * @param handler performs them, and so says what the commands are
     */
    public <C, T> NeedsDecider<S, C, E, T> tasks(Class<T> tasks, TaskHandler<T, C> handler) {
      return tasks(Basis.whole("tasks", tasks), handler);
    }

    /**
     * As {@link #tasks(Class, TaskHandler)}, for a generic type: {@code new TypeRef<Send<A>>() {}}.
     */
    public <C, T> NeedsDecider<S, C, E, T> tasks(TypeRef<T> tasks, TaskHandler<T, C> handler) {
      return new NeedsDecider<>(this, basis.codec("tasks", tasks), handler);
    }
  }

  /** The last step for rules of their own: what a command means. */
  public static final class NeedsDecider<S, C, E, T> {
    private final Basis basis;
    private final History<S, E> history;
    private final BoundCodecFactory<Saved.Task, T> tasks;
    private final TaskHandler<T, C> handler;

    private NeedsDecider(
        NeedsTask<S, E> settled,
        BoundCodecFactory<Saved.Task, T> tasks,
        TaskHandler<T, C> handler) {
      this.basis = settled.basis;
      this.history = settled.history;
      this.tasks = tasks;
      this.handler = Objects.requireNonNull(handler, "handler must not be null");
    }

    /** What each command means: what happened, and what is to be done about it. */
    public StateMachineBuilder<S, C, E, T> decider(Decider<S, C, E, T> decider) {
      return new StateMachineBuilder<>(this, decider);
    }
  }

  /** The last step for states that carry their own rules: what performs the tasks. */
  public static final class NeedsTaskHandler<S extends SmartState<S, C, E, T>, C, E, T> {
    private final NeedsTask<S, E> settled;
    private final BoundCodecFactory<Saved.Task, T> tasks;

    private NeedsTaskHandler(NeedsTask<S, E> settled, BoundCodecFactory<Saved.Task, T> tasks) {
      this.settled = settled;
      this.tasks = tasks;
    }

    /** What performs the tasks. */
    public StateMachineBuilder<S, C, E, T> tasks(TaskHandler<T, C> handler) {
      return new NeedsDecider<>(settled, tasks, handler).decider(SmartState::decide);
    }
  }

  /** The most tasks this server performs at the same time. Ten, unless told otherwise. */
  public StateMachineBuilder<S, C, E, T> tasksAtOnce(int most) {
    if (most < 1) {
      throw new IllegalArgumentException("a state machine must perform at least one at a time");
    }
    this.atOnce = most;
    return this;
  }

  /**
   * How long to remember that a task was answered, or that nobody answered it in time. Until then,
   * a late or repeated reply gets {@link ReplyOutcome.AlreadyAnswered} or {@link
   * ReplyOutcome.Expired} rather than {@link ReplyOutcome.NotWaiting}.
   *
   * <p>Nothing is remembered unless told otherwise. The answer itself is not kept here: what came
   * of it is in the instance's history.
   *
   * <p>Have every server on 0.3.0 or later before you use this. An earlier one cannot read what it
   * leaves in the database.
   *
   * @param howLong from when the wait ended: from a millisecond to a hundred years, or zero to
   *     remember nothing. A change affects waits that end from then on.
   */
  public StateMachineBuilder<S, C, E, T> rememberReplies(Duration howLong) {
    Objects.requireNonNull(howLong, "howLong must not be null");
    boolean sensible =
        howLong.compareTo(Duration.ofMillis(1)) >= 0 && howLong.compareTo(LONGEST_MEMORY) <= 0;
    if (!howLong.isZero() && !sensible) {
      throw new IllegalArgumentException(
          "replies can be remembered for a millisecond to a hundred years, or not at all");
    }
    this.remembering = howLong.truncatedTo(ChronoUnit.MILLIS);
    return this;
  }

  /**
   * Makes the state machine. Its tasks are performed in the background once {@link Pawl#start} has
   * been called, including any left from before.
   *
   * @throws IllegalStateException if the {@link Pawl} already has one of this name
   */
  public StateMachine<S, C, E> build() {
    TestableMachine<S, C, E, T> made = testable();
    if (basis.surroundings().testable()) {
      return made;
    }
    WorkerGroup workers = basis.surroundings().workers();
    workers.add(
        basis.name(),
        () -> Worker.start(made.runner(), basis.surroundings().pollInterval(), atOnce));
    made.stepper().onWork(() -> workers.due(basis.name()));
    return made.machine();
  }

  /** One that performs nothing until told to. */
  TestableMachine<S, C, E, T> testable() {
    Clock clock = basis.surroundings().clock();
    EventStore<S, E> eventStore =
        basis
            .backend()
            .eventStore(basis.name(), history.projection(), history.states(), history.events());
    var taskCodec = new TaskCodec<>(basis.name(), tasks);
    TaskStore taskStore = basis.backend().taskStore(basis.name());
    var observations = new Observations(basis.surroundings().observations(), basis.name());
    var stepper =
        new Stepper<>(decider, handler, basis.backend(), eventStore, taskStore, taskCodec, clock);
    var runner =
        new TaskRunner<>(
            basis.name(),
            stepper,
            handler,
            basis.backend(),
            eventStore,
            taskStore,
            taskCodec,
            remembering,
            basis.surroundings().random(),
            observations);
    return new TestableMachine<>(
        basis.name(),
        new DefaultStateMachine<>(stepper, eventStore, taskStore, remembering, observations),
        history.projection(),
        stepper,
        runner,
        eventStore,
        taskStore,
        history.states(),
        taskCodec);
  }
}
