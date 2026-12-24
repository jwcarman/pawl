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
import java.util.concurrent.ThreadLocalRandom;
import java.util.random.RandomGenerator;
import javax.sql.DataSource;
import org.jwcarman.codec.Codec;
import org.springframework.core.ResolvableType;
import org.springframework.transaction.PlatformTransactionManager;
import tools.jackson.databind.json.JsonMapper;

/**
 * Durable state machines in the Postgres an application already has. This says where and how they
 * are kept; {@link #stateMachine} says what they do.
 *
 * <p>Immutable: each setting returns a changed copy.
 */
public final class Pawl {

  private static final Duration USUAL_POLL_INTERVAL = Duration.ofSeconds(1);

  private final DataSource dataSource;
  private final PlatformTransactionManager transactions;
  private final JsonMapper json;
  private final Clock clock;
  private final RandomGenerator random;
  private final Duration pollInterval;

  private Pawl(
      DataSource dataSource,
      PlatformTransactionManager transactions,
      JsonMapper json,
      Clock clock,
      RandomGenerator random,
      Duration pollInterval) {
    this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    this.transactions = Objects.requireNonNull(transactions, "transactions must not be null");
    this.json = json;
    this.clock = Objects.requireNonNull(clock, "clock must not be null");
    this.random = Objects.requireNonNull(random, "random must not be null");
    this.pollInterval = pollInterval;
  }

  /**
   * @param transactions the application's own manager for {@code dataSource}, so a command can join
   *     the caller's transaction
   */
  public static Pawl on(DataSource dataSource, PlatformTransactionManager transactions) {
    return new Pawl(
        dataSource,
        transactions,
        SealedTypes.taughtTo(JsonMapper.builder().build()),
        Clock.systemUTC(),
        () -> ThreadLocalRandom.current().nextLong(),
        USUAL_POLL_INTERVAL);
  }

  /** What time it is. The clocks of servers sharing a database should agree. */
  public Pawl clock(Clock time) {
    return new Pawl(dataSource, transactions, json, time, random, pollInterval);
  }

  /** Where the jitter in a {@link Backoff} comes from. Must be safe to share between threads. */
  public Pawl random(RandomGenerator source) {
    return new Pawl(dataSource, transactions, json, clock, source, pollInterval);
  }

  /**
   * How states, events and tasks are written. Sealed types need no annotations: each is saved with
   * its simple class name, so such a class can be moved but not renamed.
   */
  public Pawl json(JsonMapper mapper) {
    return new Pawl(
        dataSource, transactions, SealedTypes.taughtTo(mapper), clock, random, pollInterval);
  }

  /**
   * How late a timer, a retry, or a task left by another server may be noticed. Tasks this server
   * saves are started at once. A second, unless told otherwise.
   */
  public Pawl pollEvery(Duration interval) {
    if (interval.toMillis() < 1) {
      throw new IllegalArgumentException("the interval must be at least a millisecond");
    }
    return new Pawl(dataSource, transactions, json, clock, random, interval);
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
    ResolvableType declared = declaration(decider);
    Store<S, E, T> store =
        new PostgresStore<>(
            name,
            dataSource,
            transactions,
            codec("states", declared.getGeneric(0)),
            codec("events", declared.getGeneric(2)),
            codec("tasks", declared.getGeneric(3)));
    return new StateMachineBuilder<>(name, decider, store, clock, random, pollInterval);
  }

  /** Where the application wrote down its own types. */
  private static ResolvableType declaration(Decider<?, ?, ?, ?> decider) {
    return decider instanceof SmartStateDecider<?, ?, ?, ?> smart
        ? ResolvableType.forClass(smart.initial().getClass()).as(SmartState.class)
        : ResolvableType.forClass(decider.getClass()).as(Decider.class);
  }

  private <X> Codec<X> codec(String what, ResolvableType type) {
    Class<?> raw = type.resolve();
    if (raw == null) {
      throw new IllegalArgumentException(
          "cannot tell the type of the " + what + ": name it where the class is declared");
    }
    SealedTypes.requireDistinctNames(raw);
    return new JsonCodec<>(json, json.constructType(type.getType()));
  }
}
