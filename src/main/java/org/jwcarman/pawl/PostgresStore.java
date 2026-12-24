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

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import javax.sql.DataSource;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.codec.UnsupportedFormatException;
import org.jwcarman.pawl.Row.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Keeps machines in Postgres, beside the application's own tables.
 *
 * <p>A change holds an advisory lock on its machine until the transaction ends. Locking rather than
 * comparing versions is what lets a change join the caller's transaction: there is no conflict to
 * replay, which matters because the caller's own writes could not be replayed with it.
 *
 * <p>The version is still checked on writing. Under repeatable read the caller's snapshot can
 * predate the lock, and then the change must fail rather than overwrite what it did not see.
 */
public final class PostgresStore<S, E, F> implements Store<S, E, F> {

  private static final Logger LOG = LoggerFactory.getLogger(PostgresStore.class);

  private final String type;
  private final JdbcClient jdbc;
  private final TransactionTemplate transactions;
  private final Codec<S> states;
  private final Codec<E> events;
  private final Codec<F> effects;

  /**
   * @param type names this kind of machine; machines of different types may share ids
   * @param transactions the application's own manager for {@code dataSource}, so a change can join
   */
  public PostgresStore(
      String type,
      DataSource dataSource,
      PlatformTransactionManager transactions,
      Codec<S> states,
      Codec<E> events,
      Codec<F> effects) {
    this.type = type;
    this.jdbc = JdbcClient.create(dataSource);
    this.transactions = new TransactionTemplate(transactions);
    this.transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
    this.states = states;
    this.events = events;
    this.effects = effects;
  }

  @Override
  public Snapshot<S, F> load(String machineId, int revision) {
    // Two statements see two moments at read committed, so a torn read is taken again.
    while (true) {
      Snapshot<S, F> snapshot = read(machineId, revision);
      if (read(machineId, revision).version() == snapshot.version()) {
        return snapshot;
      }
    }
  }

  @Override
  public List<Written<E>> history(String machineId, int skip) {
    return jdbc.sql(
            """
            SELECT at, body FROM pawl_event
            WHERE type = ? AND machine_id = ? AND seq >= ? ORDER BY seq
            """)
        .params(type, machineId, skip)
        .query((row, n) -> new Written<>(instant(row, "at"), events.decode(row.getBytes("body"))))
        .list();
  }

  @Override
  public <T> T update(
      String machineId, int revision, Function<Snapshot<S, F>, Change<S, E, F, T>> change) {
    return transactions.execute(status -> {
      jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")
          .param(lockKey(machineId))
          .query(row -> {});
      return apply(machineId, revision, change);
    });
  }

  @Override
  public <T> Optional<T> tryUpdate(
      String machineId, int revision, Function<Snapshot<S, F>, Change<S, E, F, T>> change) {
    return transactions.execute(status -> {
      boolean ours =
          jdbc.sql("SELECT pg_try_advisory_xact_lock(hashtextextended(?, 0))")
              .param(lockKey(machineId))
              .query(Boolean.class)
              .single();
      return ours ? Optional.of(apply(machineId, revision, change)) : Optional.empty();
    });
  }

  /** Advisory locks are shared by the whole database, hence the prefix. */
  private String lockKey(String machineId) {
    return "pawl:" + type + "/" + machineId;
  }

  private <T> T apply(
      String machineId, int revision, Function<Snapshot<S, F>, Change<S, E, F, T>> change) {
    Snapshot<S, F> before = read(machineId, revision);
    Change<S, E, F, T> made = change.apply(before);
    if (made.after() != before) {
      write(before, made, revision);
    }
    return made.result();
  }

  private record Found<S>(long version, int events, Optional<Snapshot.Saved<S>> saved) {}

  private Snapshot<S, F> read(String machineId, int revision) {
    Optional<Found<S>> machine =
        jdbc.sql(
                """
                SELECT version, events, revision, state, state_events
                FROM pawl_machine WHERE type = ? AND id = ?
                """)
            .params(type, machineId)
            .query((row, n) ->
                new Found<>(
                    row.getLong("version"), row.getInt("events"), saved(machineId, row, revision)))
            .optional();
    return machine
        .map(found ->
            new Snapshot<>(
                machineId, found.version(), found.events(), found.saved(), rows(machineId)))
        .orElseGet(() -> Snapshot.empty(machineId));
  }

  private Optional<Snapshot.Saved<S>> saved(String machineId, ResultSet row, int revision)
      throws SQLException {
    byte[] state = row.getBytes("state");
    int events = row.getInt("state_events");
    return state == null || row.getInt("revision") != revision
        ? Optional.empty()
        : decoded(machineId, state).map(read -> new Snapshot.Saved<>(read, events));
  }

  /** Empty when it cannot be read, because the events can still say what it was. */
  private Optional<S> decoded(String machineId, byte[] state) {
    try {
      return Optional.of(states.decode(state));
    } catch (InvalidPayloadException | UnsupportedFormatException e) {
      LOG.warn(
          "could not read the saved state of {}/{}; replaying its events instead",
          type,
          machineId,
          e);
      return Optional.empty();
    }
  }

  private Map<String, Row<F>> rows(String machineId) {
    Map<String, Row<F>> rows = new LinkedHashMap<>();
    jdbc.sql(
            """
            SELECT version, n, body, status, attempts, actionable_at, deadline
            FROM pawl_effect WHERE type = ? AND machine_id = ? ORDER BY version, n
            """)
        .params(type, machineId)
        .query((row, n) ->
            new Row<>(
                machineId,
                row.getLong("version"),
                row.getInt("n"),
                effects.decode(row.getBytes("body")),
                Status.valueOf(row.getString("status")),
                row.getInt("attempts"),
                instant(row, "actionable_at"),
                instant(row, "deadline")))
        .list()
        .forEach(row -> rows.put(row.key(), row));
    return rows;
  }

  private void write(Snapshot<S, F> before, Change<S, E, F, ?> made, int revision) {
    Snapshot<S, F> after = made.after();
    String id = before.machineId();
    if (moved(before, after, revision) != 1) {
      throw new OptimisticLockingFailureException(type + "/" + id + " moved on");
    }
    int seq = before.events();
    for (Written<E> written : made.happened()) {
      jdbc.sql("INSERT INTO pawl_event (type, machine_id, seq, at, body) VALUES (?, ?, ?, ?, ?)")
          .params(type, id, seq++, utc(written.at()), events.encode(written.event()))
          .update();
    }
    for (Row<F> old : before.rows().values()) {
      if (!after.rows().containsKey(old.key())) {
        jdbc.sql(
                "DELETE FROM pawl_effect WHERE type = ? AND machine_id = ? AND version = ? AND n = ?")
            .params(type, id, old.version(), old.n())
            .update();
      }
    }
    for (Row<F> row : after.rows().values()) {
      if (!row.equals(before.rows().get(row.key()))) {
        put(row);
      }
    }
  }

  /** The state is written only when there is a new one, so claiming work does not rewrite it. */
  private int moved(Snapshot<S, F> before, Snapshot<S, F> after, int revision) {
    String id = before.machineId();
    if (before.version() == 0) {
      jdbc.sql("INSERT INTO pawl_machine (type, id, version, events) VALUES (?, ?, 0, 0)")
          .params(type, id)
          .update();
    }
    if (after.saved().isEmpty() || after.saved().equals(before.saved())) {
      return jdbc.sql(
              """
              UPDATE pawl_machine SET version = ?, events = ?
              WHERE type = ? AND id = ? AND version = ?
              """)
          .params(after.version(), after.events(), type, id, before.version())
          .update();
    }
    Snapshot.Saved<S> saved = after.saved().orElseThrow();
    return jdbc.sql(
            """
            UPDATE pawl_machine
            SET version = ?, events = ?, revision = ?, state = ?, state_events = ?
            WHERE type = ? AND id = ? AND version = ?
            """)
        .params(
            after.version(),
            after.events(),
            revision,
            states.encode(saved.state()),
            saved.events(),
            type,
            id,
            before.version())
        .update();
  }

  private void put(Row<F> row) {
    jdbc.sql(
            """
            INSERT INTO pawl_effect
              (type, machine_id, version, n, body, status, attempts, actionable_at, deadline)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (type, machine_id, version, n) DO UPDATE SET
              status = EXCLUDED.status,
              attempts = EXCLUDED.attempts,
              actionable_at = EXCLUDED.actionable_at
            """)
        .params(
            type,
            row.machineId(),
            row.version(),
            row.n(),
            effects.encode(row.effect()),
            row.status().name(),
            row.attempts(),
            utc(row.actionableAt()),
            utc(row.deadline()))
        .update();
  }

  @Override
  public List<Due> due(Instant now, int skip, int limit) {
    if (TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new IllegalStateException("work cannot be performed inside a caller's transaction");
    }
    return jdbc.sql(
            """
            SELECT machine_id, version, n FROM pawl_effect
            WHERE type = ? AND actionable_at <= ?
            ORDER BY actionable_at, machine_id, version, n OFFSET ? LIMIT ?
            """)
        .params(type, utc(now), skip, limit)
        .query((row, n) -> {
          String id = row.getString("machine_id");
          return new Due(id, Row.key(id, row.getLong("version"), row.getInt("n")));
        })
        .list();
  }

  @Override
  public Optional<Instant> nextDue(Instant now) {
    return jdbc.sql(
            """
            SELECT actionable_at FROM pawl_effect WHERE type = ? AND actionable_at > ?
            ORDER BY actionable_at LIMIT 1
            """)
        .params(type, utc(now))
        .query((row, n) -> instant(row, "actionable_at"))
        .optional();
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

  private static OffsetDateTime utc(Instant instant) {
    return instant.atOffset(ZoneOffset.UTC);
  }

  private static Instant instant(ResultSet row, String column) throws SQLException {
    return row.getObject(column, OffsetDateTime.class).toInstant();
  }
}
