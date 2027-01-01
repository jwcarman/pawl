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
package org.jwcarman.pawl.postgres;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;
import org.jwcarman.codec.BoundCodecFactory;
import org.jwcarman.pawl.Projection;
import org.jwcarman.pawl.Saved;
import org.jwcarman.pawl.snapshot.SnapshotStrategy;
import org.jwcarman.pawl.store.Backend;
import org.jwcarman.pawl.store.EventStore;
import org.jwcarman.pawl.store.TaskStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Keeps state machines in Postgres, beside the application's own tables.
 *
 * <p>The tables are made by the Liquibase changelog that {@code META-INF/migratory.properties}
 * names. Run it with Migratory, or as part of the application's own.
 *
 * <p>Needs PostgreSQL itself, 15 or later. A database that only speaks its language, such as
 * CockroachDB or YugabyteDB, is refused with an {@link IllegalStateException} the first time it is
 * used to change an instance or to look for tasks.
 *
 * <p>Immutable: each setting returns a changed copy.
 */
public final class PostgresBackend implements Backend {

  private static final Logger LOG = LoggerFactory.getLogger(PostgresBackend.class);

  private final Database database;
  private final Map<String, Snapshotting> snapshotting;
  private final Set<String> made = ConcurrentHashMap.newKeySet();
  private final AtomicBoolean started = new AtomicBoolean();

  /**
   * @param transactions the application's own manager for {@code dataSource}, so a command can join
   *     the caller's transaction
   */
  public PostgresBackend(DataSource dataSource, PlatformTransactionManager transactions) {
    this(
        database(
            Objects.requireNonNull(dataSource, "dataSource must not be null"),
            Objects.requireNonNull(transactions, "transactions must not be null")),
        Map.of());
  }

  private PostgresBackend(Database database, Map<String, Snapshotting> snapshotting) {
    this.database = database;
    this.snapshotting = snapshotting;
  }

  private static Database database(DataSource dataSource, PlatformTransactionManager manager) {
    var operations = new JdbcTemplate(dataSource);
    var transactions = new TransactionTemplate(manager);
    transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
    return new Database(
        operations, JdbcClient.create(operations), transactions, new OnlyPostgres());
  }

  /**
   * When to save the states of a state machine. At every step, unless told otherwise. This may be
   * changed at any time.
   */
  public PostgresBackend snapshots(String stateMachine, SnapshotStrategy<Object> strategy) {
    Objects.requireNonNull(strategy, "strategy must not be null");
    return with(stateMachine, now -> new Snapshotting(strategy, now.revision()));
  }

  /**
   * As {@link #snapshots(String, SnapshotStrategy)}, for a strategy that looks at the state.
   *
   * @param type what its states are
   */
  public <S> PostgresBackend snapshots(
      String stateMachine, Class<S> type, SnapshotStrategy<? super S> strategy) {
    Objects.requireNonNull(type, "type must not be null");
    Objects.requireNonNull(strategy, "strategy must not be null");
    return snapshots(
        stateMachine,
        (state, eventsSinceLast) -> strategy.shouldSnapshot(type.cast(state), eventsSinceLast));
  }

  /**
   * Raise this when the {@link Projection} of a state machine or the shape of its states changes,
   * so that states saved by the old code are worked out again from their events rather than
   * believed. It starts at 1.
   */
  public PostgresBackend revision(String stateMachine, int number) {
    return with(stateMachine, now -> new Snapshotting(now.strategy(), number));
  }

  private PostgresBackend with(String stateMachine, UnaryOperator<Snapshotting> change) {
    Objects.requireNonNull(stateMachine, "stateMachine must not be null");
    Map<String, Snapshotting> changed = new HashMap<>(snapshotting);
    changed.put(stateMachine, change.apply(snapshottingOf(stateMachine)));
    return new PostgresBackend(database, Map.copyOf(changed));
  }

  private Snapshotting snapshottingOf(String stateMachine) {
    return snapshotting.getOrDefault(stateMachine, Snapshotting.USUAL);
  }

  @Override
  public <S, E> EventStore<S, E> eventStore(
      String stateMachine,
      Projection<S, E> projection,
      BoundCodecFactory<Saved.Snapshot, S> states,
      BoundCodecFactory<Saved.Event, E> events) {
    made.add(stateMachine);
    return new PostgresEventStore<>(
        stateMachine, database, projection, states, events, snapshottingOf(stateMachine));
  }

  @Override
  public TaskStore taskStore(String stateMachine) {
    return new PostgresTaskStore(stateMachine, database);
  }

  /**
   * Warns, the first time, of settings for a state machine that has not been made. If its name is
   * mistyped, states are believed that the old rules led to. So make them all before starting.
   */
  @Override
  public void starting() {
    if (started.getAndSet(true)) {
      return;
    }
    snapshotting.keySet().stream()
        .filter(name -> !made.contains(name))
        .sorted()
        .forEach(name ->
            LOG.warn(
                "there are snapshot settings for {}, but no state machine of that name so far; there are"
                    + " {}",
                name,
                new TreeSet<>(made)));
  }

  @Override
  public <R> R inTransaction(Supplier<R> work) {
    return database.inTransaction(work);
  }

  @Override
  public void afterCommit(Runnable action) {
    if (!TransactionSynchronizationManager.isSynchronizationActive()) {
      action.run();
      return;
    }
    TransactionSynchronizationManager.registerSynchronization(
        new TransactionSynchronization() {
          @Override
          public void afterCommit() {
            action.run();
          }
        });
  }
}
