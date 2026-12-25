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

import io.micrometer.observation.ObservationRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.random.RandomGenerator;
import java.util.stream.Stream;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.CodecFactory;
import org.jwcarman.pawl.store.Storage;
import org.jwcarman.specular.TypeRef;

/**
 * Durable state machines in the database an application already has. This says where and how they
 * are kept; {@link #stateMachine} says what they do.
 *
 * <p>Immutable: each setting returns a changed copy.
 */
public final class Pawl {

  private static final Duration USUAL_POLL_INTERVAL = Duration.ofSeconds(1);

  private final Storage storage;
  private final CodecFactory codecs;
  private final Surroundings surroundings;
  private final Duration pollInterval;
  private final boolean testable;

  private Pawl(
      Storage storage,
      CodecFactory codecs,
      Surroundings surroundings,
      Duration pollInterval,
      boolean testable) {
    this.storage = Objects.requireNonNull(storage, "storage must not be null");
    this.codecs = Objects.requireNonNull(codecs, "codecs must not be null");
    this.surroundings = surroundings;
    this.pollInterval = pollInterval;
    this.testable = testable;
  }

  /**
   * As JSON, a sealed type needs Jackson's {@code JsonTypeInfo}, or nothing would say which of its
   * kinds was saved. {@code JsonTypeInfo.Id.SIMPLE_NAME} is a good choice: a class saved under its
   * simple name can be moved, though not renamed.
   *
   * @param storage where to keep them, such as {@code PostgresStorage} from {@code pawl-postgres}
   * @param codecs how to save states, events and tasks, such as {@code JacksonCodecFactory} from
   *     {@code codec-jackson}. What was saved with one may not be readable with another, so settle
   *     this first, and test with the same one. Its codecs must be safe to share between threads,
   *     and the messages of their exceptions may be logged, so should not quote the data. To
   *     compress or encrypt everything, add that with {@link CodecFactory#andThen}. Ids, names,
   *     versions, times and policies are saved as they are, because work is found by them.
   */
  public static Pawl on(Storage storage, CodecFactory codecs) {
    return new Pawl(
        storage,
        codecs,
        new Surroundings(
            Clock.systemUTC(),
            () -> ThreadLocalRandom.current().nextLong(),
            ObservationRegistry.NOOP),
        USUAL_POLL_INTERVAL,
        false);
  }

  /** What time it is. The clocks of servers sharing a database should agree. */
  public Pawl clock(Clock time) {
    Objects.requireNonNull(time, "time must not be null");
    return in(new Surroundings(time, surroundings.random(), surroundings.observations()));
  }

  /** Where the jitter in a {@link Backoff} comes from. Must be safe to share between threads. */
  Pawl random(RandomGenerator source) {
    Objects.requireNonNull(source, "source must not be null");
    return in(new Surroundings(surroundings.clock(), source, surroundings.observations()));
  }

  /**
   * Where to report every command, reply, attempt at a task and abandoned task, for metrics and
   * traces. Nowhere, unless told otherwise.
   *
   * <p>If the registry traces, each task is saved with the trace that asked for it, and is
   * performed as part of that trace whenever and wherever that is. This needs W3C Trace Context,
   * which is what Micrometer Tracing uses unless set up otherwise.
   */
  public Pawl observations(ObservationRegistry registry) {
    Objects.requireNonNull(registry, "registry must not be null");
    return in(new Surroundings(surroundings.clock(), surroundings.random(), registry));
  }

  private Pawl in(Surroundings changed) {
    return new Pawl(storage, codecs, changed, pollInterval, testable);
  }

  /**
   * How late a delayed task, a retry, or a task left by another server may be noticed. Tasks this
   * server saves are started at once. A second, unless told otherwise.
   */
  public Pawl pollEvery(Duration interval) {
    if (interval.toMillis() < 1) {
      throw new IllegalArgumentException("the interval must be at least a millisecond");
    }
    return new Pawl(storage, codecs, surroundings, interval, testable);
  }

  /**
   * For test tools, such as {@code PawlFixture} from {@code pawl-test}. What is started from this
   * is a {@link TestableStateMachine}: it performs nothing until told to, and fails if anything it
   * saves cannot be read back. Pauses are exactly as long as the {@link Backoff} says, with no
   * jitter, so that a test does the same thing every time.
   */
  public Pawl testable() {
    Pawl steady = random(() -> 0);
    return new Pawl(storage, codecs, steady.surroundings, pollInterval, true);
  }

  /**
   * A state machine whose states carry their own rules.
   *
   * @param name kept with everything saved, so it must not change
   * @param initial where every instance starts
   * @throws IllegalArgumentException if a type it saves could be anything
   */
  public <S extends SmartState<S, C, E, T>, C, E, T> StateMachineBuilder<S, C, E, T> stateMachine(
      String name, S initial) {
    return stateMachine(name, Decider.startingAt(initial));
  }

  /**
   * A state machine whose rules are all in one place.
   *
   * @param name kept with everything saved, so it must not change
   * @throws IllegalArgumentException if a type it saves could be anything
   */
  public <S, C, E, T> StateMachineBuilder<S, C, E, T> stateMachine(
      String name, Decider<S, C, E, T> decider) {
    Ids.requireValid("a state machine's name", name);
    IntFunction<Optional<TypeRef<?>>> declared = declaration(decider);
    Instances.Codecs<S, E, T> saving =
        new Instances.Codecs<>(
            codec("states", declared.apply(0)),
            codec("events", declared.apply(2)),
            codec("tasks", declared.apply(3)));
    return new StateMachineBuilder<>(
        name,
        decider,
        storage.open(name),
        saving,
        surroundings,
        Optional.of(pollInterval).filter(_ -> !testable));
  }

  /**
   * @param what its values are, for the message
   * @param <X> what the decider says it is, which reflection finds and the compiler cannot
   */
  private <X> Codec<X> codec(String what, Optional<TypeRef<?>> declared) {
    TypeRef<X> type =
        declared
            .filter(found -> !isVague(found))
            .orElseThrow(() ->
                new IllegalArgumentException(
                    "cannot tell the type of the "
                        + what
                        + ": name it where the class is declared, or fill it in with a subclass, as in"
                        + " new Rules<Order>() {}"))
            .coerced();
    Codec<X> codec = codecs.create(type);
    return testable ? new CheckedCodec<>(what, codec) : codec;
  }

  /** Whether any part of it could be anything at all, so nobody could say how to read it back. */
  private static boolean isVague(TypeRef<?> type) {
    return type.type() == Object.class
        || type.isRaw()
        || type.isTypeVariable()
        || Stream.of(
                type.componentType().stream(),
                type.typeArguments().stream(),
                type.upperBounds().stream())
            .flatMap(Function.identity())
            .anyMatch(Pawl::isVague);
  }

  /** The types a decider works in, by position, from where the application wrote them down. */
  private static IntFunction<Optional<TypeRef<?>>> declaration(Decider<?, ?, ?, ?> decider) {
    return decider instanceof SmartStateDecider<?, ?, ?, ?>(var initial)
        ? position -> declaredBy(initial.getClass()).typeArgument(SmartState.class, position)
        : position -> declaredBy(decider.getClass()).typeArgument(Decider.class, position);
  }

  /**
   * A generic class with its type variables standing for themselves. Without them it would be a raw
   * type, which forgets all it says of its supertypes, even what has no type variable in it.
   */
  private static TypeRef<?> declaredBy(Class<?> type) {
    TypeRef<?>[] variables =
        Stream.of(type.getTypeParameters()).map(TypeRef::of).toArray(TypeRef<?>[]::new);
    return variables.length == 0 ? TypeRef.of(type) : TypeRef.parameterized(type, variables);
  }
}
