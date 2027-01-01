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
import java.util.function.BiFunction;
import java.util.function.Function;
import org.jwcarman.pawl.Backoff;
import org.jwcarman.pawl.store.Change;
import org.jwcarman.pawl.store.Ending;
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
 * <p>An update holds an advisory lock on its instance until the transaction ends. Locking rather
 * than comparing versions is what lets it join the caller's transaction: there is no conflict to
 * replay, which matters because the caller's own writes could not be replayed with it. It also
 * locks the row of the task it was given, which is what keeps {@link #claim} away from it.
 *
 * <p>What is written is still checked against what was read. Under repeatable read the caller's
 * snapshot can predate the lock, and then the update must fail rather than overwrite what it did
 * not see. The number of events will do for that, as an instance only changes when it has another.
 */
record PostgresStore(
    String name,
    JdbcOperations operations,
    JdbcClient jdbc,
    TransactionTemplate transactions,
    OnlyPostgres onlyPostgres)
    implements Store {

  private static final String TASK_COLUMNS =
      """
      id, position, body, max_attempts, attempt_timeout_ms, backoff_ms, backoff_multiplier,
        max_backoff_ms, created_at, first_due_at, deadline, trace_context, status, attempts_made,
        actionable_at
      """;

  /**
   * Leaves out the rows that only remember how a task ended. Their status is the ending, and both
   * their deadline and the moment they are actionable are when to forget them. So a claim, which
   * wants a task that is due before its deadline, can never find one.
   */
  private static final String NOT_OVER = " AND status NOT IN ('ANSWERED', 'EXPIRED')";

  private static final String TASKS =
      "SELECT "
          + TASK_COLUMNS
          + "FROM pawl_task WHERE state_machine = ? AND instance_id = ?"
          + NOT_OVER;

  /** Materialized for the same reason as {@link #CLAIM}. */
  private static final String FORGET =
      """
      WITH old AS MATERIALIZED (
        SELECT id AS old_id FROM pawl_task
        WHERE state_machine = ? AND deadline <= ? AND status IN ('ANSWERED', 'EXPIRED')
        ORDER BY deadline LIMIT ?
        FOR UPDATE SKIP LOCKED
      )
      DELETE FROM pawl_task USING old WHERE id = old_id
      """;

  /**
   * Materialized, or the planner may run the part with the limit more than once and claim more.
   *
   * <p>A task somebody has locked is skipped, so servers never wait for each other here.
   */
  private static final String CLAIM =
      """
      WITH due AS MATERIALIZED (
        SELECT id AS due_id, actionable_at AS due_at FROM pawl_task
        WHERE state_machine = ? AND actionable_at <= ? AND deadline > ?
          AND attempts_made < max_attempts
        ORDER BY actionable_at, created_at, position, id LIMIT ?
        FOR UPDATE SKIP LOCKED
      ), claimed AS (
        UPDATE pawl_task SET status = 'RUNNING', attempts_made = attempts_made + 1,
          actionable_at = LEAST(? + attempt_timeout_ms * INTERVAL '1 millisecond', deadline)
        FROM due WHERE id = due_id
        RETURNING pawl_task.*, due_at
      )
      SELECT instance_id, %s FROM claimed ORDER BY due_at, created_at, position, id
      """
          .formatted(TASK_COLUMNS);

  /**
   * Added to a statement that writes the instance, so the first event costs no round trip of its
   * own. It writes a row only if the instance was written, which is what the caller counts.
   */
  private static final String AND_ITS_FIRST_EVENT =
      """
      INSERT INTO pawl_event (state_machine, instance_id, seq, at, body)
      SELECT state_machine, instance_id, ?, ?, ? FROM written
      """;

  @Override
  public SavedInstance load(String instanceId) {
    return jdbc.sql(
            """
            SELECT events, revision, state, state_events
            FROM pawl_instance WHERE state_machine = ? AND instance_id = ?
            """)
        .params(name, instanceId)
        .query((row, n) -> new SavedInstance(row.getInt("events"), state(row)))
        .optional()
        .orElse(SavedInstance.EMPTY);
  }

  @Override
  public List<SavedTask> tasks(String instanceId) {
    return jdbc.sql(TASKS + " ORDER BY created_at, position, id")
        .params(name, instanceId)
        .query((row, n) -> task(row))
        .list();
  }

  private Optional<SavedTask> locked(String instanceId, UUID taskId) {
    return jdbc.sql(TASKS + " AND id = ? FOR UPDATE")
        .params(name, instanceId, taskId)
        .query((row, n) -> task(row))
        .optional();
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
      lock(instanceId);
      return apply(instanceId, change);
    });
  }

  @Override
  public <R> R update(
      String instanceId,
      UUID taskId,
      BiFunction<SavedInstance, Optional<SavedTask>, Change<R>> change) {
    return transactions.execute(status -> {
      lock(instanceId);
      return apply(instanceId, taskId, change);
    });
  }

  @Override
  public <R> Optional<R> tryUpdate(
      String instanceId,
      UUID taskId,
      BiFunction<SavedInstance, Optional<SavedTask>, Change<R>> change) {
    return transactions.execute(status ->
        tryLock(instanceId) ? Optional.of(apply(instanceId, taskId, change)) : Optional.empty());
  }

  private void lock(String instanceId) {
    requireTransaction();
    jdbc.sql("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")
        .param(lockKey(instanceId))
        .query(row -> {});
  }

  private boolean tryLock(String instanceId) {
    requireTransaction();
    return jdbc.sql("SELECT pg_try_advisory_xact_lock(hashtextextended(?, 0))")
        .param(lockKey(instanceId))
        .query(Boolean.class)
        .single();
  }

  /** Without one, each statement would commit alone and the lock would be let go at once. */
  private void requireTransaction() {
    if (Boolean.TRUE.equals(operations.execute(this::commitsAlone))) {
      throw new IllegalStateException(
          "the transaction manager given to PostgresStorage is not the one for its DataSource");
    }
  }

  private boolean commitsAlone(Connection connection) throws SQLException {
    onlyPostgres.require(connection);
    return connection.getAutoCommit();
  }

  /** Advisory locks are shared by the whole database, hence the prefix. */
  private String lockKey(String instanceId) {
    return "pawl:" + name + "/" + instanceId;
  }

  private <R> R apply(String instanceId, Function<SavedInstance, Change<R>> change) {
    return apply(instanceId, Optional.empty(), change);
  }

  private <R> R apply(
      String instanceId,
      UUID taskId,
      BiFunction<SavedInstance, Optional<SavedTask>, Change<R>> change) {
    Optional<SavedTask> task = locked(instanceId, taskId);
    return apply(instanceId, task, before -> change.apply(before, task));
  }

  private <R> R apply(
      String instanceId, Optional<SavedTask> task, Function<SavedInstance, Change<R>> change) {
    SavedInstance before = load(instanceId);
    Change<R> made = change.apply(before);
    made.write()
        .ifPresent(write -> {
          write.answered().ifPresent(fate -> settle(instanceId, task, fate));
          write(instanceId, before, write);
        });
    return made.result();
  }

  private void settle(String instanceId, Optional<SavedTask> task, Change.Fate fate) {
    UUID taskId =
        task.map(SavedTask::id)
            .orElseThrow(() -> new IllegalArgumentException("there is no task to settle"));
    requireOne(instanceId, settled(taskId, fate));
  }

  private int settled(UUID taskId, Change.Fate fate) {
    return switch (fate) {
      case Change.Fate.Over() ->
          jdbc.sql("DELETE FROM pawl_task WHERE id = ?").param(taskId).update();
      case Change.Fate.Progressed(SavedTask.Progress(var status, int attemptsMade, var at)) ->
          jdbc.sql(
                  """
                  UPDATE pawl_task SET status = ?, attempts_made = ?, actionable_at = ?
                  WHERE id = ?
                  """)
              .params(status.name(), attemptsMade, utc(at), taskId)
              .update();
      case Change.Fate.Remembered(Ending ending, Instant until) ->
          jdbc.sql(
                  """
                  UPDATE pawl_task SET status = ?, deadline = ?, actionable_at = ?, body = '',
                    trace_context = NULL
                  WHERE id = ?
                  """)
              .params(ending.name(), utc(until), utc(until), taskId)
              .update();
    };
  }

  /** Or what was read is not what is there now, and somebody else's change would be lost. */
  private void requireOne(String instanceId, int rows) {
    if (rows != 1) {
      throw new OptimisticLockingFailureException(name + "/" + instanceId + " moved on");
    }
  }

  private static Optional<SavedState> state(ResultSet row) throws SQLException {
    byte[] body = row.getBytes("state");
    return body == null
        ? Optional.empty()
        : Optional.of(new SavedState(row.getInt("revision"), row.getInt("state_events"), body));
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

  private void write(String instanceId, SavedInstance before, Change.Write write) {
    List<SavedEvent> happened = write.happened();
    if (!happened.isEmpty()) {
      int from = before.events();
      requireOne(
          instanceId,
          from == 0
              ? create(instanceId, happened, write.state())
              : advance(instanceId, from, happened, write.state()));
      for (int i = 1; i < happened.size(); i++) {
        SavedEvent event = happened.get(i);
        jdbc.sql(
                """
                INSERT INTO pawl_event (state_machine, instance_id, seq, at, body)
                VALUES (?, ?, ?, ?, ?)
                """)
            .params(name, instanceId, from + i, utc(event.at()), event.body())
            .update();
      }
    }
    write.created().forEach(task -> insert(instanceId, task));
  }

  private int create(String instanceId, List<SavedEvent> happened, Optional<SavedState> state) {
    SavedEvent first = happened.getFirst();
    return jdbc.sql(
            """
            WITH written AS (
              INSERT INTO pawl_instance (state_machine, instance_id, events, revision, state,
                state_events, created_at, updated_at)
              VALUES (?, ?, ?, ?, ?, ?, now(), now())
              ON CONFLICT DO NOTHING
              RETURNING state_machine, instance_id)
            """
                + AND_ITS_FIRST_EVENT)
        .params(
            name,
            instanceId,
            happened.size(),
            state.map(SavedState::revision).orElse(null),
            state.map(SavedState::body).orElse(null),
            state.map(SavedState::events).orElse(null),
            0,
            utc(first.at()),
            first.body())
        .update();
  }

  /** A state that is not given stays as it was. */
  private int advance(
      String instanceId, int from, List<SavedEvent> happened, Optional<SavedState> state) {
    SavedEvent first = happened.getFirst();
    return jdbc.sql(
            """
            WITH written AS (
              UPDATE pawl_instance
              SET events = ?, revision = COALESCE(?, revision), state = COALESCE(?, state),
                state_events = COALESCE(?, state_events), updated_at = now()
              WHERE state_machine = ? AND instance_id = ? AND events = ?
              RETURNING state_machine, instance_id)
            """
                + AND_ITS_FIRST_EVENT)
        .params(
            from + happened.size(),
            state.map(SavedState::revision).orElse(null),
            state.map(SavedState::body).orElse(null),
            state.map(SavedState::events).orElse(null),
            name,
            instanceId,
            from,
            from,
            utc(first.at()),
            first.body())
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

  @Override
  public List<Claimed> claim(Instant now, int limit) {
    requireNoCaller();
    return transactions.execute(status -> {
      requireTransaction();
      return jdbc.sql(CLAIM)
          .params(name, utc(now), utc(now), limit, utc(now))
          .query((row, n) -> new Claimed(row.getString("instance_id"), task(row)))
          .list();
    });
  }

  @Override
  public List<Spent> spent(Instant now, int skip, int limit) {
    requireNoCaller();
    // Two searches, each in the order of its own index, so that neither reads more than it returns
    // however much is due. No task is found by both.
    return jdbc.sql(
            """
            SELECT instance_id, id FROM (
              (SELECT instance_id, id, deadline AS since FROM pawl_task
               WHERE state_machine = ? AND actionable_at <= ? AND deadline <= ?
                 AND status NOT IN ('ANSWERED', 'EXPIRED')
               ORDER BY deadline, id LIMIT ?)
              UNION ALL
              (SELECT instance_id, id, actionable_at FROM pawl_task
               WHERE state_machine = ? AND actionable_at <= ? AND deadline > ?
                 AND attempts_made >= max_attempts
               ORDER BY actionable_at, id LIMIT ?)
            ) spent
            ORDER BY since, id OFFSET ? LIMIT ?
            """)
        .params(name, utc(now), utc(now), skip + limit)
        .params(name, utc(now), utc(now), skip + limit, skip, limit)
        .query((row, n) -> new Spent(row.getString("instance_id"), row.getObject("id", UUID.class)))
        .list();
  }

  @Override
  public Optional<Ending> ending(String instanceId, UUID taskId, Instant now) {
    return jdbc.sql(
            """
            SELECT status FROM pawl_task
            WHERE state_machine = ? AND instance_id = ? AND id = ? AND deadline > ?
              AND status IN ('ANSWERED', 'EXPIRED')
            """)
        .params(name, instanceId, taskId, utc(now))
        .query((row, n) -> Ending.valueOf(row.getString("status")))
        .optional();
  }

  @Override
  public int forget(Instant now, int limit) {
    requireNoCaller();
    return transactions.execute(status -> {
      requireTransaction();
      return jdbc.sql(FORGET).params(name, utc(now), limit).update();
    });
  }

  private static void requireNoCaller() {
    if (TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new IllegalStateException("tasks cannot be performed inside a caller's transaction");
    }
  }

  @Override
  public Optional<Instant> nextDue(Instant now) {
    return jdbc.sql(
            """
            SELECT actionable_at FROM pawl_task WHERE state_machine = ? AND actionable_at > ?
              AND status NOT IN ('ANSWERED', 'EXPIRED')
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
