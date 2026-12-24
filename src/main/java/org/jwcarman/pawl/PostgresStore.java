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
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import javax.sql.DataSource;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.codec.UnsupportedFormatException;
import org.jwcarman.pawl.OpenTask.Content;
import org.jwcarman.pawl.OpenTask.Status;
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
 * Keeps instances in Postgres, beside the application's own tables.
 *
 * <p>A change holds an advisory lock on its instance until the transaction ends. Locking rather
 * than comparing versions is what lets a change join the caller's transaction: there is no conflict
 * to replay, which matters because the caller's own writes could not be replayed with it.
 *
 * <p>The version is still checked on writing. Under repeatable read the caller's snapshot can
 * predate the lock, and then the change must fail rather than overwrite what it did not see.
 */
final class PostgresStore<S, E, T> implements Store<S, E, T> {

  private static final Logger LOG = LoggerFactory.getLogger(PostgresStore.class);

  private final String name;
  private final JdbcClient jdbc;
  private final TransactionTemplate transactions;
  private final Codec<S> states;
  private final Codec<E> events;
  private final Codec<T> tasks;

  /**
   * @param name the state machine; instances of different ones may share ids
   * @param transactions the application's own manager for {@code dataSource}, so a change can join
   */
  PostgresStore(
      String name,
      DataSource dataSource,
      PlatformTransactionManager transactions,
      Codec<S> states,
      Codec<E> events,
      Codec<T> tasks) {
    this.name = name;
    this.jdbc = JdbcClient.create(dataSource);
    this.transactions = new TransactionTemplate(transactions);
    this.transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
    this.states = states;
    this.events = events;
    this.tasks = tasks;
  }

  @Override
  public Snapshot<S, T> load(String instanceId, int revision) {
    // Two statements see two moments at read committed, so a torn read is taken again.
    while (true) {
      Snapshot<S, T> snapshot = read(instanceId, revision);
      if (read(instanceId, revision).version() == snapshot.version()) {
        return snapshot;
      }
    }
  }

  @Override
  public List<Recorded<E>> history(String instanceId, int skip) {
    return jdbc.sql(
            """
            SELECT at, body FROM pawl_event
            WHERE state_machine = ? AND instance_id = ? AND seq >= ? ORDER BY seq
            """)
        .params(name, instanceId, skip)
        .query((row, n) -> new Recorded<>(instant(row, "at"), events.decode(row.getBytes("body"))))
        .list();
  }

  @Override
  public <R> R update(
      String instanceId, int revision, Function<Snapshot<S, T>, Change<S, E, T, R>> change) {
    return transactions.execute(status -> {
      jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")
          .param(lockKey(instanceId))
          .query(row -> {});
      return apply(instanceId, revision, change);
    });
  }

  @Override
  public <R> Optional<R> tryUpdate(
      String instanceId, int revision, Function<Snapshot<S, T>, Change<S, E, T, R>> change) {
    return transactions.execute(status -> {
      boolean ours =
          jdbc.sql("SELECT pg_try_advisory_xact_lock(hashtextextended(?, 0))")
              .param(lockKey(instanceId))
              .query(Boolean.class)
              .single();
      return ours ? Optional.of(apply(instanceId, revision, change)) : Optional.empty();
    });
  }

  /** Advisory locks are shared by the whole database, hence the prefix. */
  private String lockKey(String instanceId) {
    return "pawl:" + name + "/" + instanceId;
  }

  private <R> R apply(
      String instanceId, int revision, Function<Snapshot<S, T>, Change<S, E, T, R>> change) {
    Snapshot<S, T> before = read(instanceId, revision);
    Change<S, E, T, R> made = change.apply(before);
    if (made.after() != before) {
      write(before, made, revision);
    }
    return made.result();
  }

  private record Found<S>(long version, int events, Optional<Snapshot.Saved<S>> saved) {}

  private Snapshot<S, T> read(String instanceId, int revision) {
    Optional<Found<S>> instance =
        jdbc.sql(
                """
                SELECT version, events, revision, state, state_events
                FROM pawl_instance WHERE state_machine = ? AND instance_id = ?
                """)
            .params(name, instanceId)
            .query((row, n) ->
                new Found<>(
                    row.getLong("version"), row.getInt("events"), saved(instanceId, row, revision)))
            .optional();
    return instance
        .map(found ->
            new Snapshot<>(
                instanceId, found.version(), found.events(), found.saved(), openTasks(instanceId)))
        .orElseGet(() -> Snapshot.empty(instanceId));
  }

  private Optional<Snapshot.Saved<S>> saved(String instanceId, ResultSet row, int revision)
      throws SQLException {
    byte[] state = row.getBytes("state");
    int events = row.getInt("state_events");
    return state == null || row.getInt("revision") != revision
        ? Optional.empty()
        : decoded(instanceId, state).map(read -> new Snapshot.Saved<>(read, events));
  }

  /** Empty when it cannot be read, because the events can still say what it was. */
  private Optional<S> decoded(String instanceId, byte[] state) {
    try {
      return Optional.of(states.decode(state));
    } catch (InvalidPayloadException | UnsupportedFormatException e) {
      LOG.warn(
          "could not read the saved state of {}/{}; replaying its events instead: {}",
          name,
          instanceId,
          e.getMessage());
      return Optional.empty();
    }
  }

  private Map<UUID, OpenTask<T>> openTasks(String instanceId) {
    Map<UUID, OpenTask<T>> open = new LinkedHashMap<>();
    jdbc.sql(
            """
            SELECT id, position, body, max_attempts, attempt_timeout_ms, backoff_ms,
              backoff_multiplier, max_backoff_ms, created_at, deadline, status, attempts_made,
              actionable_at
            FROM pawl_task WHERE state_machine = ? AND instance_id = ?
            ORDER BY created_at, position, id
            """)
        .params(name, instanceId)
        .query((row, n) -> openTask(instanceId, row))
        .list()
        .forEach(task -> open.put(task.id(), task));
    return open;
  }

  private OpenTask<T> openTask(String instanceId, ResultSet row) throws SQLException {
    return new OpenTask<>(
        row.getObject("id", UUID.class),
        instanceId,
        row.getInt("position"),
        content(row.getBytes("body")),
        new OpenTask.Limits(
            row.getInt("max_attempts"),
            millis(row, "attempt_timeout_ms"),
            new Backoff(
                millis(row, "backoff_ms"),
                row.getDouble("backoff_multiplier"),
                millis(row, "max_backoff_ms"))),
        instant(row, "created_at"),
        instant(row, "deadline"),
        Status.valueOf(row.getString("status")),
        row.getInt("attempts_made"),
        instant(row, "actionable_at"));
  }

  /** One task that cannot be read must not stop the instance, so this does not fail. */
  private Content<T> content(byte[] body) {
    try {
      return new Content.Readable<>(tasks.decode(body));
    } catch (InvalidPayloadException | UnsupportedFormatException e) {
      return new Content.Unreadable<>(body, e);
    }
  }

  private void write(Snapshot<S, T> before, Change<S, E, T, ?> made, int revision) {
    Snapshot<S, T> after = made.after();
    String id = before.instanceId();
    if (moved(before, after, revision) != 1) {
      throw new OptimisticLockingFailureException(name + "/" + id + " moved on");
    }
    int seq = before.events();
    for (Recorded<E> recorded : made.happened()) {
      jdbc.sql(
              """
              INSERT INTO pawl_event (state_machine, instance_id, seq, at, body)
              VALUES (?, ?, ?, ?, ?)
              """)
          .params(name, id, seq++, utc(recorded.at()), events.encode(recorded.event()))
          .update();
    }
    for (UUID old : before.tasks().keySet()) {
      if (!after.tasks().containsKey(old)) {
        jdbc.sql("DELETE FROM pawl_task WHERE id = ?").param(old).update();
      }
    }
    for (OpenTask<T> task : after.tasks().values()) {
      OpenTask<T> old = before.tasks().get(task.id());
      if (old == null) {
        insert(task);
      } else if (!task.equals(old)) {
        progress(task);
      }
    }
  }

  /** The state is written only when there is a new one, so claiming a task does not rewrite it. */
  private int moved(Snapshot<S, T> before, Snapshot<S, T> after, int revision) {
    String id = before.instanceId();
    if (before.version() == 0) {
      jdbc.sql(
              """
              INSERT INTO pawl_instance (state_machine, instance_id, version, events)
              VALUES (?, ?, 0, 0)
              """)
          .params(name, id)
          .update();
    }
    if (after.saved().isEmpty() || after.saved().equals(before.saved())) {
      return jdbc.sql(
              """
              UPDATE pawl_instance SET version = ?, events = ?
              WHERE state_machine = ? AND instance_id = ? AND version = ?
              """)
          .params(after.version(), after.events(), name, id, before.version())
          .update();
    }
    Snapshot.Saved<S> saved = after.saved().orElseThrow();
    return jdbc.sql(
            """
            UPDATE pawl_instance
            SET version = ?, events = ?, revision = ?, state = ?, state_events = ?
            WHERE state_machine = ? AND instance_id = ? AND version = ?
            """)
        .params(
            after.version(),
            after.events(),
            revision,
            states.encode(saved.state()),
            saved.events(),
            name,
            id,
            before.version())
        .update();
  }

  private void insert(OpenTask<T> task) {
    OpenTask.Limits policy = task.policy();
    jdbc.sql(
            """
            INSERT INTO pawl_task
              (id, state_machine, instance_id, position, body, max_attempts,
               attempt_timeout_ms, backoff_ms, backoff_multiplier, max_backoff_ms, created_at,
               deadline, status, attempts_made, actionable_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """)
        .params(
            task.id(),
            name,
            task.instanceId(),
            task.position(),
            tasks.encode(task.task().orElseThrow()),
            policy.maxAttempts(),
            policy.attemptTimeout().toMillis(),
            policy.backoff().first().toMillis(),
            policy.backoff().multiplier(),
            policy.backoff().max().toMillis(),
            utc(task.createdAt()),
            utc(task.deadline()),
            task.status().name(),
            task.attemptsMade(),
            utc(task.actionableAt()))
        .update();
  }

  /** The rest of a task never changes. */
  private void progress(OpenTask<T> task) {
    jdbc.sql("UPDATE pawl_task SET status = ?, attempts_made = ?, actionable_at = ? WHERE id = ?")
        .params(task.status().name(), task.attemptsMade(), utc(task.actionableAt()), task.id())
        .update();
  }

  @Override
  public List<Due> due(Instant now, int skip, int limit) {
    if (TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new IllegalStateException("tasks cannot be performed inside a caller's transaction");
    }
    return jdbc.sql(
            """
            SELECT instance_id, id FROM pawl_task
            WHERE state_machine = ? AND actionable_at <= ?
            ORDER BY actionable_at, created_at, position, id OFFSET ? LIMIT ?
            """)
        .params(name, utc(now), skip, limit)
        .query((row, n) -> new Due(row.getString("instance_id"), row.getObject("id", UUID.class)))
        .list();
  }

  @Override
  public Optional<Instant> nextDue(Instant now) {
    return jdbc.sql(
            """
            SELECT actionable_at FROM pawl_task WHERE state_machine = ? AND actionable_at > ?
            ORDER BY actionable_at LIMIT 1
            """)
        .params(name, utc(now))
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

  private static Duration millis(ResultSet row, String column) throws SQLException {
    return Duration.ofMillis(row.getLong(column));
  }

  private static OffsetDateTime utc(Instant instant) {
    return instant.atOffset(ZoneOffset.UTC);
  }

  private static Instant instant(ResultSet row, String column) throws SQLException {
    return row.getObject(column, OffsetDateTime.class).toInstant();
  }
}
