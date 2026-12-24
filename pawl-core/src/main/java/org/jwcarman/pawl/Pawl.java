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
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.random.RandomGenerator;
import org.jwcarman.codec.Codec;
import org.jwcarman.pawl.store.Storage;
import tools.jackson.databind.JavaType;
import tools.jackson.databind.json.JsonMapper;

/**
 * Durable state machines in the database an application already has. This says where and how they
 * are kept; {@link #stateMachine} says what they do.
 *
 * <p>Immutable: each setting returns a changed copy.
 */
public final class Pawl {

  private static final Duration USUAL_POLL_INTERVAL = Duration.ofSeconds(1);

  private final Storage storage;
  private final JsonMapper json;
  private final Clock clock;
  private final RandomGenerator random;
  private final Duration pollInterval;

  private Pawl(
      Storage storage,
      JsonMapper json,
      Clock clock,
      RandomGenerator random,
      Duration pollInterval) {
    this.storage = Objects.requireNonNull(storage, "storage must not be null");
    this.json = json;
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
    this.random = Objects.requireNonNull(random, "random must not be null");
    this.pollInterval = pollInterval;
  }

  /**
   * @param storage where to keep them, such as {@code PostgresStorage} from {@code pawl-postgres}
   */
  public static Pawl on(Storage storage) {
    return new Pawl(
        storage,
        SealedTypes.taughtTo(JsonMapper.builder().build()),
        Clock.systemUTC(),
        () -> ThreadLocalRandom.current().nextLong(),
        USUAL_POLL_INTERVAL);
  }

  /** What time it is. The clocks of servers sharing a database should agree. */
  public Pawl clock(Clock time) {
    return new Pawl(storage, json, time, random, pollInterval);
  }

  /** Where the jitter in a {@link Backoff} comes from. Must be safe to share between threads. */
  public Pawl random(RandomGenerator source) {
    return new Pawl(storage, json, clock, source, pollInterval);
  }

  /**
   * How states, events and tasks are written. Sealed types need no annotations: each is saved with
   * its simple class name, so such a class can be moved but not renamed.
   */
  public Pawl json(JsonMapper mapper) {
    return new Pawl(storage, SealedTypes.taughtTo(mapper), clock, random, pollInterval);
  }

  /**
   * How late a timer, a retry, or a task left by another server may be noticed. Tasks this server
   * saves are started at once. A second, unless told otherwise.
   */
  public Pawl pollEvery(Duration interval) {
    if (interval.toMillis() < 1) {
      throw new IllegalArgumentException("the interval must be at least a millisecond");
    }
    return new Pawl(storage, json, clock, random, interval);
  }

  /**
   * A state machine whose states carry their own rules.
   *
   * @param name kept with everything saved, so it must not change
   * @param initial where every instance starts
   */
  public <S extends SmartState<S, C, E, T>, C, E, T> StateMachineBuilder<S, C, E, T> stateMachine(
      String name, S initial) {
    return stateMachine(name, Decider.startingAt(initial));
  }

  /**
   * A state machine whose rules are all in one place.
   *
   * @param name kept with everything saved, so it must not change
   */
  public <S, C, E, T> StateMachineBuilder<S, C, E, T> stateMachine(
      String name, Decider<S, C, E, T> decider) {
    Ids.requireValid("a state machine's name", name);
    Declaration declared = declaration(decider);
    Instances.Codecs<S, E, T> codecs =
        new Instances.Codecs<>(
            codec("states", declared, 0),
            codec("events", declared, 2),
            codec("tasks", declared, 3));
    return new StateMachineBuilder<>(
        name, decider, storage.open(name), codecs, clock, random, pollInterval);
  }

  /** The types a decider works in, and which of them, by position, are not fully known. */
  private record Declaration(JavaType[] types, Set<Integer> unknown) {}

  /** What a decider works in, from where the application wrote it down. */
  private Declaration declaration(Decider<?, ?, ?, ?> decider) {
    return decider instanceof SmartStateDecider<?, ?, ?, ?>(var initial)
        ? declaration(initial.getClass(), SmartState.class)
        : declaration(decider.getClass(), Decider.class);
  }

  private Declaration declaration(Class<?> type, Class<?> target) {
    return new Declaration(
        json.constructType(type).findTypeParameters(target), DeclaredTypes.unknown(type, target));
  }

  private <X> Codec<X> codec(String what, Declaration declared, int position) {
    JavaType type = declared.types()[position];
    if (declared.unknown().contains(position) || type.isJavaLangObject()) {
      throw new IllegalArgumentException(
          "cannot tell the type of the "
              + what
              + ": name it where the class is declared, or fill it in with a subclass, as in"
              + " new Rules<Order>() {}");
    }
    SealedTypes.requireDistinctNames(type.getRawClass());
    return new JsonCodec<>(json, type);
  }
}
