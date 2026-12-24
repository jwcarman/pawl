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
import java.util.Objects;
import java.util.Optional;
import java.util.random.RandomGenerator;
import org.jwcarman.pawl.store.Store;

/** The last few things to settle about a state machine before it starts. */
public final class StateMachineBuilder<S, C, E, T> {

  private static final int USUALLY_AT_ONCE = 10;

  private final String name;
  private final Decider<S, C, E, T> decider;
  private final Store store;
  private final Instances.Codecs<S, E, T> codecs;
  private final Clock clock;
  private final RandomGenerator random;
  private final Optional<Duration> pollInterval;
  private TaskHandler<T, C> handler;
  private Snapshots<S> snapshots = Snapshots.everyStep();
  private int atOnce = USUALLY_AT_ONCE;

  /**
   * @param pollInterval empty to perform nothing until told to
   */
  StateMachineBuilder(
      String name,
      Decider<S, C, E, T> decider,
      Store store,
      Instances.Codecs<S, E, T> codecs,
      Clock clock,
      RandomGenerator random,
      Optional<Duration> pollInterval) {
    this.name = name;
    this.decider = Objects.requireNonNull(decider, "decider must not be null");
    this.store = store;
    this.codecs = codecs;
    this.clock = clock;
    this.random = random;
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
    return new Engine<>(name, decider, handler, instances, snapshots, clock, random);
  }
}
