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
  private final Optional<Codec<byte[]>> transform;
  private final Clock clock;
  private final RandomGenerator random;
  private final Duration pollInterval;
  private final boolean testable;

  private Pawl(
      Storage storage,
      CodecFactory codecs,
      Optional<Codec<byte[]>> transform,
      Clock clock,
      RandomGenerator random,
      Duration pollInterval,
      boolean testable) {
    this.storage = Objects.requireNonNull(storage, "storage must not be null");
    this.codecs = Objects.requireNonNull(codecs, "codecs must not be null");
    this.transform = transform;
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
    this.random = Objects.requireNonNull(random, "random must not be null");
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
   *     and the messages of their exceptions may be logged, so should not quote the data.
   */
  public static Pawl on(Storage storage, CodecFactory codecs) {
    return new Pawl(
        storage,
        codecs,
        Optional.empty(),
        Clock.systemUTC(),
        () -> ThreadLocalRandom.current().nextLong(),
        USUAL_POLL_INTERVAL,
        false);
  }

  /** What time it is. The clocks of servers sharing a database should agree. */
  public Pawl clock(Clock time) {
    return new Pawl(storage, codecs, transform, time, random, pollInterval, testable);
  }

  /** Where the jitter in a {@link Backoff} comes from. Must be safe to share between threads. */
  public Pawl random(RandomGenerator source) {
    return new Pawl(storage, codecs, transform, clock, source, pollInterval, testable);
  }

  /**
   * Adds something to do to the bytes of states, events and tasks before they are saved, and to
   * undo when they are read. Compression and encryption are what it is for. The first one added is
   * given what they were written as, and each one after it what the one before made, so add
   * encryption last. Ids, names, versions, times and policies are saved as they are, because work
   * is found by them.
   *
   * <p>Nothing says which transforms a value was saved with, so settle them before saving anything:
   * what was written with some cannot be read with others. Codec's {@code VersionedCodec} does say,
   * so start with that if they may ever change.
   *
   * @param next must be safe to share between threads
   */
  public Pawl transform(Codec<byte[]> next) {
    Objects.requireNonNull(next, "next must not be null");
    return new Pawl(
        storage,
        codecs,
        Optional.of(transform.map(before -> before.andThen(next)).orElse(next)),
        clock,
        random,
        pollInterval,
        testable);
  }

  /**
   * How late a timer, a retry, or a task left by another server may be noticed. Tasks this server
   * saves are started at once. A second, unless told otherwise.
   */
  public Pawl pollEvery(Duration interval) {
    if (interval.toMillis() < 1) {
      throw new IllegalArgumentException("the interval must be at least a millisecond");
    }
    return new Pawl(storage, codecs, transform, clock, random, interval, testable);
  }

  /**
   * For test tools, such as {@code PawlFixture} from {@code pawl-test}. What is started from this
   * is a {@link TestableStateMachine}: it performs nothing until told to, and fails if anything it
   * saves cannot be read back.
   */
  public Pawl testable() {
    return new Pawl(storage, codecs, transform, clock, random, pollInterval, true);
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
        clock,
        random,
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
    Codec<X> written = codecs.create(type);
    Codec<X> transformed = transform.map(written::andThen).orElse(written);
    return testable ? new CheckedCodec<>(what, transformed) : transformed;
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
