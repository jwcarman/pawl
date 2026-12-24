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
import java.util.function.Supplier;
import java.util.random.RandomGenerator;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.CodecException;
import org.jwcarman.pawl.store.Storage;

/** The last few things to settle about a state machine before it starts. */
public final class StateMachineBuilder<S, C, E, T> {

  private static final int USUALLY_AT_ONCE = 10;

  private final String name;
  private final Decider<S, C, E, T> decider;
  private final Storage storage;
  private final Optional<Codec<byte[]>> transform;
  private final Clock clock;
  private final RandomGenerator random;
  private final Duration pollInterval;
  private Supplier<Instances.Codecs<S, E, T>> codecs;
  private TaskHandler<T, C> handler;
  private Snapshots<S> snapshots = Snapshots.everyStep();
  private int atOnce = USUALLY_AT_ONCE;

  StateMachineBuilder(
      String name,
      Decider<S, C, E, T> decider,
      Storage storage,
      Supplier<Instances.Codecs<S, E, T>> codecs,
      Optional<Codec<byte[]>> transform,
      Clock clock,
      RandomGenerator random,
      Duration pollInterval) {
    this.name = name;
    this.decider = Objects.requireNonNull(decider, "decider must not be null");
    this.storage = storage;
    this.codecs = codecs;
    this.transform = transform;
    this.clock = clock;
    this.random = random;
    this.pollInterval = pollInterval;
  }

  /** What performs its tasks. Required. */
  public StateMachineBuilder<S, C, E, T> performing(TaskHandler<T, C> tasks) {
    this.handler = Objects.requireNonNull(tasks, "tasks must not be null");
    return this;
  }

  /**
   * How to write its states, events and tasks, when it is not to be as JSON. Whatever {@link
   * Pawl#transform} adds is still done to them.
   *
   * <p>Pawl refuses to start unless the initial state can be written and read back. It has no other
   * state, event or task to try, so test those with {@code RoundTrip} from {@code pawl-test}. The
   * messages of a codec's exceptions may be logged, so they should not quote the data.
   */
  public StateMachineBuilder<S, C, E, T> codecs(Codec<S> states, Codec<E> events, Codec<T> tasks) {
    var given = new Instances.Codecs<>(states, events, tasks);
    this.codecs = () -> given;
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
   * Starts performing tasks in the background, including any left from before.
   *
   * @throws IllegalArgumentException if what it saves could not be read back
   */
  public StateMachine<S, C, E> start() {
    Engine<S, C, E, T> engine = engine();
    return new RunningStateMachine<>(engine, Worker.start(engine, pollInterval, atOnce));
  }

  /** For tests: performs tasks only when told to. */
  public ManualStateMachine<S, C, E, T> manual() {
    return engine();
  }

  Engine<S, C, E, T> engine() {
    var written = codecs.get();
    requireReadable(written.states(), decider.initial());
    if (handler == null) {
      throw new IllegalStateException("say what performs the tasks of " + name);
    }
    var saved = transform.map(written::andThen).orElse(written);
    var instances = new Instances<>(name, storage.open(name), saved, snapshots.revision());
    return new Engine<>(name, decider, handler, instances, snapshots, clock, random);
  }

  /** The one value there is to try before anything has happened. */
  private void requireReadable(Codec<S> states, S initial) {
    S again;
    try {
      again = states.decode(states.encode(initial));
    } catch (CodecException e) {
      throw new IllegalArgumentException(
          "the initial state of " + name + " cannot be saved and read back: " + e.getMessage(), e);
    }
    // Not everything has an equals, and a list may come back as another sort of list.
    if (!Objects.equals(initial, again) && !Objects.equals(kind(initial), kind(again))) {
      throw new IllegalArgumentException(
          "the initial state of %s is saved as a %s and read back as a %s"
              .formatted(name, kind(initial), kind(again)));
    }
  }

  private static String kind(Object value) {
    return value == null ? "null" : value.getClass().getName();
  }
}
