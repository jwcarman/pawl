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

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import org.jwcarman.pawl.Backoff;
import org.jwcarman.pawl.store.Change;
import org.jwcarman.pawl.store.SavedEvent;
import org.jwcarman.pawl.store.SavedInstance;
import org.jwcarman.pawl.store.SavedState;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.Store;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The instances of one state machine.
 *
 * <p>A change holds an advisory lock on its instance until the transaction ends. Locking rather
 * than comparing versions is what lets a change join the caller's transaction: there is no conflict
 * to replay, which matters because the caller's own writes could not be replayed with it.
 *
 * <p>The version is still checked on writing. Under repeatable read the caller's snapshot can
 * predate the lock, and then the change must fail rather than overwrite what it did not see.
 */
record PostgresStore(
    String name, JdbcOperations operations, JdbcClient jdbc, TransactionTemplate transactions)
    implements Store {

  /**
   * @param version goes up by one with every change. Zero before the first.
   */
  private record Versioned(long version, SavedInstance instance) {}

  private record Row(long version, int events, Optional<SavedState> state) {}

  @Override
  public SavedInstance load(String instanceId) {
    // Two statements see two moments at read committed, so a torn read is taken again.
    while (true) {
      Versioned read = read(instanceId);
      if (read(instanceId).version() == read.version()) {
        return read.instance();
      }
    }
  }

  @Override
  public List<SavedEvent> events(String instanceId, int skip) {
    return jdbc.sql(
            """
            SELECT at, body FROM pawl_event
            WHERE state_machine = ? AND instance_id = ? AND seq >= ? ORDER BY seq
            """)
        .params(name, instanceId, skip)
        .query((row, n) -> new SavedEvent(instant(row, "at"), row.getBytes("body")))
        .list();
  }

  @Override
  public <R> R update(String instanceId, Function<SavedInstance, Change<R>> change) {
    return transactions.execute(status -> {
      requireTransaction();
      jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")
          .param(lockKey(instanceId))
          .query(row -> {});
      return apply(instanceId, change);
    });
  }

  @Override
  public <R> Optional<R> tryUpdate(String instanceId, Function<SavedInstance, Change<R>> change) {
    return transactions.execute(status -> {
      requireTransaction();
      boolean ours =
          jdbc.sql("SELECT pg_try_advisory_xact_lock(hashtextextended(?, 0))")
              .param(lockKey(instanceId))
              .query(Boolean.class)
              .single();
      return ours ? Optional.of(apply(instanceId, change)) : Optional.empty();
    });
  }

  /** Without one, each statement would commit alone and the lock would be let go at once. */
  private void requireTransaction() {
    if (Boolean.TRUE.equals(operations.execute(Connection::getAutoCommit))) {
      throw new IllegalStateException(
          "the transaction manager given to PostgresStorage is not the one for its DataSource");
    }
  }

  /** Advisory locks are shared by the whole database, hence the prefix. */
  private String lockKey(String instanceId) {
    return "pawl:" + name + "/" + instanceId;
  }

  private <R> R apply(String instanceId, Function<SavedInstance, Change<R>> change) {
    Versioned before = read(instanceId);
    Change<R> made = change.apply(before.instance());
    made.write().ifPresent(write -> write(instanceId, before, write));
    return made.result();
  }

  private Versioned read(String instanceId) {
    Optional<Row> found =
        jdbc.sql(
                """
                SELECT version, events, revision, state, state_events
                FROM pawl_instance WHERE state_machine = ? AND instance_id = ?
                """)
            .params(name, instanceId)
            .query((row, n) -> new Row(row.getLong("version"), row.getInt("events"), state(row)))
            .optional();
    return found
        .map(row ->
            new Versioned(
                row.version(), new SavedInstance(row.events(), row.state(), tasks(instanceId))))
        .orElseGet(() -> new Versioned(0, SavedInstance.EMPTY));
  }

  private static Optional<SavedState> state(ResultSet row) throws SQLException {
    byte[] body = row.getBytes("state");
    return body == null
        ? Optional.empty()
        : Optional.of(new SavedState(row.getInt("revision"), row.getInt("state_events"), body));
  }

  private List<SavedTask> tasks(String instanceId) {
    return jdbc.sql(
            """
            SELECT id, position, body, max_attempts, attempt_timeout_ms, backoff_ms,
              backoff_multiplier, max_backoff_ms, created_at, first_due_at, deadline,
              trace_context, status, attempts_made, actionable_at
            FROM pawl_task WHERE state_machine = ? AND instance_id = ?
            ORDER BY created_at, position, id
            """)
        .params(name, instanceId)
        .query((row, n) -> task(row))
        .list();
  }

  private static SavedTask task(ResultSet row) throws SQLException {
    return new SavedTask(
        row.getObject("id", UUID.class),
        row.getInt("position"),
        row.getBytes("body"),
        new SavedTask.Limits(
            row.getInt("max_attempts"),
            millis(row, "attempt_timeout_ms"),
            new Backoff(
                millis(row, "backoff_ms"),
                row.getDouble("backoff_multiplier"),
                millis(row, "max_backoff_ms"))),
        instant(row, "created_at"),
        instant(row, "first_due_at"),
        instant(row, "deadline"),
        Optional.ofNullable(row.getString("trace_context")),
        new SavedTask.Progress(
            SavedTask.Status.valueOf(row.getString("status")),
            row.getInt("attempts_made"),
            instant(row, "actionable_at")));
  }

  private void write(String instanceId, Versioned before, Change.Write write) {
    if (moved(instanceId, before, write.happened().size()) != 1) {
      throw new OptimisticLockingFailureException(name + "/" + instanceId + " moved on");
    }
    write.state().ifPresent(state -> save(instanceId, state));
    int seq = before.instance().events();
    for (SavedEvent event : write.happened()) {
      jdbc.sql(
              """
              INSERT INTO pawl_event (state_machine, instance_id, seq, at, body)
              VALUES (?, ?, ?, ?, ?)
              """)
          .params(name, instanceId, seq++, utc(event.at()), event.body())
          .update();
    }
    for (UUID id : write.over()) {
      jdbc.sql("DELETE FROM pawl_task WHERE id = ?").param(id).update();
    }
    write.created().forEach(task -> insert(instanceId, task));
    write.progressed().forEach(this::progress);
  }

  /** How many rows went from the version that was read to the next. One, or somebody else won. */
  private int moved(String instanceId, Versioned before, int happened) {
    if (before.version() == 0) {
      return jdbc.sql(
              """
              INSERT INTO pawl_instance
                (state_machine, instance_id, version, events, created_at, updated_at)
              VALUES (?, ?, 1, ?, now(), now())
              """)
          .params(name, instanceId, happened)
          .update();
    }
    return jdbc.sql(
            """
            UPDATE pawl_instance SET version = version + 1, events = events + ?, updated_at = now()
            WHERE state_machine = ? AND instance_id = ? AND version = ?
            """)
        .params(happened, name, instanceId, before.version())
        .update();
  }

  private void save(String instanceId, SavedState state) {
    jdbc.sql(
            """
            UPDATE pawl_instance SET revision = ?, state = ?, state_events = ?
            WHERE state_machine = ? AND instance_id = ?
            """)
        .params(state.revision(), state.body(), state.events(), name, instanceId)
        .update();
  }

  private void insert(String instanceId, SavedTask task) {
    SavedTask.Limits limits = task.limits();
    SavedTask.Progress progress = task.progress();
    jdbc.sql(
            """
            INSERT INTO pawl_task
              (id, state_machine, instance_id, position, body, max_attempts,
               attempt_timeout_ms, backoff_ms, backoff_multiplier, max_backoff_ms, created_at,
               first_due_at, deadline, trace_context, status, attempts_made, actionable_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """)
        .params(
            task.id(),
            name,
            instanceId,
            task.position(),
            task.body(),
            limits.maxAttempts(),
            limits.attemptTimeout().toMillis(),
            limits.backoff().first().toMillis(),
            limits.backoff().multiplier(),
            limits.backoff().max().toMillis(),
            utc(task.createdAt()),
            utc(task.firstDue()),
            utc(task.deadline()),
            task.traceContext().orElse(null),
            progress.status().name(),
            progress.attemptsMade(),
            utc(progress.actionableAt()))
        .update();
  }

  private void progress(UUID id, SavedTask.Progress progress) {
    jdbc.sql("UPDATE pawl_task SET status = ?, attempts_made = ?, actionable_at = ? WHERE id = ?")
        .params(progress.status().name(), progress.attemptsMade(), utc(progress.actionableAt()), id)
        .update();
  }

  @Override
  public List<Due> due(Instant now, int skip, int limit) {
    return found(
        """
        SELECT instance_id, id FROM pawl_task
        WHERE state_machine = ? AND actionable_at <= ?
        ORDER BY actionable_at, created_at, position, id OFFSET ? LIMIT ?
        """,
        name,
        utc(now),
        skip,
        limit);
  }

  @Override
  public List<Due> spent(Instant now, int skip, int limit) {
    return found(
        """
        SELECT instance_id, id FROM pawl_task
        WHERE state_machine = ? AND actionable_at <= ?
          AND (deadline <= ? OR attempts_made >= max_attempts)
        ORDER BY actionable_at, created_at, position, id OFFSET ? LIMIT ?
        """,
        name,
        utc(now),
        utc(now),
        skip,
        limit);
  }

  private List<Due> found(String sql, Object... params) {
    if (TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new IllegalStateException("tasks cannot be performed inside a caller's transaction");
    }
    return jdbc.sql(sql)
        .params(params)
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
