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

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.Objects;
import java.util.Optional;
import org.jwcarman.pawl.store.Store;

/** The last few things to settle about a state machine before it starts. */
public final class StateMachineBuilder<S, C, E, T> {

  private static final int USUALLY_AT_ONCE = 10;

  private final String name;
  private final Decider<S, C, E, T> decider;
  private final Store store;
  private final Instances.Codecs<S, E, T> codecs;
  private final Surroundings surroundings;
  private final Optional<Duration> pollInterval;
  private TaskHandler<T, C> handler;
  private Snapshots<S> snapshots = Snapshots.everyStep();

  /** Later than any database or clock minds. */
  private static final Duration LONGEST_MEMORY = Duration.ofDays(36_525);

  private int atOnce = USUALLY_AT_ONCE;
  private Duration remembering = Duration.ZERO;

  /**
   * @param pollInterval empty to perform nothing until told to
   */
  StateMachineBuilder(
      String name,
      Decider<S, C, E, T> decider,
      Store store,
      Instances.Codecs<S, E, T> codecs,
      Surroundings surroundings,
      Optional<Duration> pollInterval) {
    this.name = name;
    this.decider = Objects.requireNonNull(decider, "decider must not be null");
    this.store = store;
    this.codecs = codecs;
    this.surroundings = surroundings;
    this.pollInterval = pollInterval;
  }

  /** What performs its tasks. Required. */
  public StateMachineBuilder<S, C, E, T> taskHandler(TaskHandler<T, C> handler) {
    this.handler = Objects.requireNonNull(handler, "handler must not be null");
    return this;
  }

  /** When to save the state. After every step, unless told otherwise. */
  public StateMachineBuilder<S, C, E, T> snapshots(Snapshots<S> when) {
    this.snapshots = Objects.requireNonNull(when, "when must not be null");
    return this;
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
    boolean sensible =
        howLong.compareTo(Duration.ofMillis(1)) >= 0 && howLong.compareTo(LONGEST_MEMORY) <= 0;
    if (!howLong.isZero() && !sensible) {
      throw new IllegalArgumentException(
          "replies can be remembered for a millisecond to a hundred years, or not at all");
    }
    this.remembering = howLong.truncatedTo(ChronoUnit.MILLIS);
    return this;
  }

  /** Starts performing tasks in the background, including any left from before. */
  public StateMachine<S, C, E> start() {
    Engine<S, C, E, T> engine = engine();
    if (pollInterval.isEmpty()) {
      return engine;
    }
    return new RunningStateMachine<>(
        engine, Worker.start(engine, pollInterval.orElseThrow(), atOnce));
  }

  Engine<S, C, E, T> engine() {
    if (handler == null) {
      throw new IllegalStateException("say what performs the tasks of " + name);
    }
    var instances = new Instances<>(name, store, codecs, snapshots.revision());
    return new Engine<>(name, decider, handler, instances, snapshots, remembering, surroundings);
  }
}
