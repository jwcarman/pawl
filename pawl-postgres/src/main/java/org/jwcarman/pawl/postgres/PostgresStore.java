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

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.jwcarman.pawl.jdbc.JdbcStore;
import org.jwcarman.pawl.store.SavedEvent;
import org.jwcarman.pawl.store.SavedInstance;
import org.jwcarman.pawl.store.SavedState;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The instances of one state machine.
 *
 * <p>An instance is locked with an advisory lock, which it need not exist for. Under repeatable
 * read the caller's snapshot can predate the lock, and then what is read may be out of date and the
 * update fails.
 */
final class PostgresStore extends JdbcStore {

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

  /**
   * Two searches, each in the order of its own index, so that neither reads more than it returns
   * however much is due. No task is found by both.
   */
  private static final String SPENT =
      """
      SELECT instance_id, id FROM (
        (SELECT instance_id, id, deadline AS since FROM pawl_task
         WHERE state_machine = ? AND actionable_at <= ? AND deadline <= ?
         ORDER BY deadline, id LIMIT ?)
        UNION ALL
        (SELECT instance_id, id, actionable_at FROM pawl_task
         WHERE state_machine = ? AND actionable_at <= ? AND deadline > ?
           AND attempts_made >= max_attempts
         ORDER BY actionable_at, id LIMIT ?)
      ) spent
      ORDER BY since, id LIMIT ? OFFSET ?
      """;

  PostgresStore(String name, JdbcOperations operations, TransactionTemplate transactions) {
    super(name, operations, transactions);
  }

  @Override
  protected SavedInstance lock(String instanceId) {
    jdbc()
        .sql("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")
        .param(lockKey(instanceId))
        .query(row -> {});
    return load(instanceId);
  }

  @Override
  protected Optional<SavedInstance> tryLock(String instanceId) {
    boolean locked =
        jdbc()
            .sql("SELECT pg_try_advisory_xact_lock(hashtextextended(?, 0))")
            .param(lockKey(instanceId))
            .query(Boolean.class)
            .single();
    return locked ? Optional.of(load(instanceId)) : Optional.empty();
  }

  /** Advisory locks are shared by the whole database, hence the prefix. */
  private String lockKey(String instanceId) {
    return "pawl:" + name() + "/" + instanceId;
  }

  @Override
  protected int advance(
      String instanceId, int from, List<SavedEvent> happened, Optional<SavedState> state) {
    int written =
        from == 0 ? create(instanceId, happened, state) : change(instanceId, from, happened, state);
    if (written == 1) {
      insert(instanceId, from + 1, happened.subList(1, happened.size()));
    }
    return written;
  }

  private int create(String instanceId, List<SavedEvent> happened, Optional<SavedState> state) {
    SavedEvent first = happened.getFirst();
    return jdbc()
        .sql(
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
            name(),
            instanceId,
            happened.size(),
            state.map(SavedState::revision).orElse(null),
            state.map(SavedState::body).orElse(null),
            state.map(SavedState::events).orElse(null),
            0,
            moment(first.at()),
            first.body())
        .update();
  }

  private int change(
      String instanceId, int from, List<SavedEvent> happened, Optional<SavedState> state) {
    SavedEvent first = happened.getFirst();
    return jdbc()
        .sql(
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
            name(),
            instanceId,
            from,
            from,
            moment(first.at()),
            first.body())
        .update();
  }

  @Override
  protected List<Claimed> take(Instant now, int limit) {
    return jdbc()
        .sql(CLAIM)
        .params(name(), moment(now), moment(now), limit, moment(now))
        .query((row, n) -> claimed(row))
        .list();
  }

  @Override
  protected List<Spent> findSpent(Object now, int skip, int limit) {
    return jdbc()
        .sql(SPENT)
        .params(name(), now, now, skip + limit)
        .params(name(), now, now, skip + limit, limit, skip)
        .query((row, n) -> spent(row))
        .list();
  }

  @Override
  protected OffsetDateTime moment(Instant instant) {
    return instant.atOffset(ZoneOffset.UTC);
  }

  @Override
  protected Instant instant(ResultSet row, String column) throws SQLException {
    return row.getObject(column, OffsetDateTime.class).toInstant();
  }

  @Override
  protected UUID id(UUID taskId) {
    return taskId;
  }

  @Override
  protected UUID id(ResultSet row) throws SQLException {
    return row.getObject("id", UUID.class);
  }
}
