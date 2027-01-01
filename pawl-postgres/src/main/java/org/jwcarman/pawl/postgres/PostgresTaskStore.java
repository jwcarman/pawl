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

import static org.jwcarman.pawl.postgres.Database.instant;
import static org.jwcarman.pawl.postgres.Database.requireOne;
import static org.jwcarman.pawl.postgres.Database.utc;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.jwcarman.pawl.Backoff;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.TaskStore;

/** The tasks of one state machine, a row for each. Locking a task locks its row. */
record PostgresTaskStore(String name, Database database) implements TaskStore {

  private static final String TASK_COLUMNS =
      """
      id, instance_id, position, body, max_attempts, attempt_timeout_ms, backoff_ms, backoff_multiplier,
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
      "SELECT " + TASK_COLUMNS + "FROM pawl_task WHERE state_machine = ? AND instance_id = ?";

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
      SELECT %s FROM claimed ORDER BY due_at, created_at, position, id
      """
          .formatted(TASK_COLUMNS);

  /**
   * Two searches, each in the order of its own index, so that neither reads more than it returns
   * however much is due. No task is found by both.
   */
  private static final String SPENT =
      """
      SELECT %1$s FROM (
        (SELECT *, deadline AS since FROM pawl_task
         WHERE state_machine = ? AND actionable_at <= ? AND deadline <= ?
           AND status NOT IN ('ANSWERED', 'EXPIRED')
         ORDER BY deadline, id LIMIT ?)
        UNION ALL
        (SELECT *, actionable_at FROM pawl_task
         WHERE state_machine = ? AND actionable_at <= ? AND deadline > ?
           AND attempts_made >= max_attempts
         ORDER BY actionable_at, id LIMIT ?)
      ) spent
      ORDER BY since, id OFFSET ? LIMIT ?
      """
          .formatted(TASK_COLUMNS);

  @Override
  public void add(List<SavedTask> tasks) {
    tasks.forEach(this::insert);
  }

  private void insert(SavedTask task) {
    SavedTask.Limits limits = task.limits();
    SavedTask.Progress progress = task.progress();
    database
        .jdbc()
        .sql(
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
            task.instanceId(),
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
  public Optional<SavedTask> find(String instanceId, UUID taskId) {
    return one(TASKS + " AND id = ?", instanceId, taskId);
  }

  @Override
  public Optional<SavedTask> lock(String instanceId, UUID taskId) {
    return one(TASKS + " AND id = ? FOR UPDATE", instanceId, taskId);
  }

  private Optional<SavedTask> one(String sql, String instanceId, UUID taskId) {
    return database
        .jdbc()
        .sql(sql)
        .params(name, instanceId, taskId)
        .query((row, n) -> task(row))
        .optional();
  }

  @Override
  public void save(SavedTask task) {
    requireOne(task.progress().status().isOver() ? remember(task) : progress(task), what(task));
  }

  private int progress(SavedTask task) {
    SavedTask.Progress progress = task.progress();
    return database
        .jdbc()
        .sql(
            """
            UPDATE pawl_task SET status = ?, attempts_made = ?, actionable_at = ? WHERE id = ?
            """)
        .params(
            progress.status().name(),
            progress.attemptsMade(),
            utc(progress.actionableAt()),
            task.id())
        .update();
  }

  private int remember(SavedTask task) {
    SavedTask.Progress progress = task.progress();
    return database
        .jdbc()
        .sql(
            """
            UPDATE pawl_task SET status = ?, attempts_made = ?, actionable_at = ?, deadline = ?,
              body = ?, trace_context = ?
            WHERE id = ?
            """)
        .params(
            progress.status().name(),
            progress.attemptsMade(),
            utc(progress.actionableAt()),
            utc(task.deadline()),
            task.body(),
            task.traceContext().orElse(null),
            task.id())
        .update();
  }

  @Override
  public void remove(SavedTask task) {
    requireOne(
        database.jdbc().sql("DELETE FROM pawl_task WHERE id = ?").param(task.id()).update(),
        what(task));
  }

  private String what(SavedTask task) {
    return "task " + task.id() + " of " + name + "/" + task.instanceId();
  }

  @Override
  public List<SavedTask> open(String instanceId) {
    return database
        .jdbc()
        .sql(TASKS + NOT_OVER + " ORDER BY created_at, position, id")
        .params(name, instanceId)
        .query((row, n) -> task(row))
        .list();
  }

  @Override
  public List<SavedTask> claim(Instant now, int limit) {
    return database.inOwnTransaction(() ->
        database
            .jdbc()
            .sql(CLAIM)
            .params(name, utc(now), utc(now), limit, utc(now))
            .query((row, n) -> task(row))
            .list());
  }

  @Override
  public List<SavedTask> spent(Instant now, int skip, int limit) {
    database.requireNoCaller();
    return database
        .jdbc()
        .sql(SPENT)
        .params(name, utc(now), utc(now), skip + limit)
        .params(name, utc(now), utc(now), skip + limit, skip, limit)
        .query((row, n) -> task(row))
        .list();
  }

  @Override
  public int forget(Instant now, int limit) {
    return database.inOwnTransaction(
        () -> database.jdbc().sql(FORGET).params(name, utc(now), limit).update());
  }

  @Override
  public Optional<Instant> nextDue(Instant now) {
    return database
        .jdbc()
        .sql(
            """
            SELECT actionable_at FROM pawl_task WHERE state_machine = ? AND actionable_at > ?
              AND status NOT IN ('ANSWERED', 'EXPIRED')
            ORDER BY actionable_at LIMIT 1
            """)
        .params(name, utc(now))
        .query((row, n) -> instant(row, "actionable_at"))
        .optional();
  }

  private static SavedTask task(ResultSet row) throws SQLException {
    return new SavedTask(
        row.getObject("id", UUID.class),
        row.getString("instance_id"),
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

  private static Duration millis(ResultSet row, String column) throws SQLException {
    return Duration.ofMillis(row.getLong(column));
  }
}
