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
package org.jwcarman.pawl.jdbc;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.locks.ReentrantLock;
import org.jwcarman.pawl.store.SavedEvent;
import org.jwcarman.pawl.store.SavedInstance;
import org.jwcarman.pawl.store.SavedState;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The least a store can add to {@link JdbcStore}, so that what it inherits can be tested here.
 *
 * <p>Its database lives in this process, so an instance is locked by a lock in this process too.
 */
final class H2Store extends JdbcStore {

  static final String TABLES =
      """
      CREATE TABLE pawl_instance (
        state_machine VARCHAR(200) NOT NULL,
        instance_id VARCHAR(200) NOT NULL,
        events INT NOT NULL,
        state VARBINARY,
        state_events INT,
        revision INT,
        PRIMARY KEY (state_machine, instance_id)
      );
      CREATE TABLE pawl_event (
        state_machine VARCHAR(200) NOT NULL,
        instance_id VARCHAR(200) NOT NULL,
        seq INT NOT NULL,
        at TIMESTAMP(3) WITH TIME ZONE NOT NULL,
        body VARBINARY NOT NULL,
        PRIMARY KEY (state_machine, instance_id, seq)
      );
      CREATE TABLE pawl_task (
        id UUID NOT NULL PRIMARY KEY,
        state_machine VARCHAR(200) NOT NULL,
        instance_id VARCHAR(200) NOT NULL,
        position INT NOT NULL,
        body VARBINARY NOT NULL,
        max_attempts INT NOT NULL,
        attempt_timeout_ms BIGINT NOT NULL,
        backoff_ms BIGINT NOT NULL,
        backoff_multiplier DOUBLE PRECISION NOT NULL,
        max_backoff_ms BIGINT NOT NULL,
        created_at TIMESTAMP(3) WITH TIME ZONE NOT NULL,
        first_due_at TIMESTAMP(3) WITH TIME ZONE NOT NULL,
        deadline TIMESTAMP(3) WITH TIME ZONE NOT NULL,
        trace_context VARCHAR,
        status VARCHAR(20) NOT NULL,
        attempts_made INT NOT NULL,
        actionable_at TIMESTAMP(3) WITH TIME ZONE NOT NULL
      );
      """;

  private static final String DUE =
      """
      SELECT instance_id, %s FROM pawl_task
      WHERE state_machine = ? AND actionable_at <= ? AND deadline > ?
        AND attempts_made < max_attempts
      ORDER BY actionable_at, created_at, position, id LIMIT ?
      FOR UPDATE SKIP LOCKED
      """
          .formatted(TASK_COLUMNS);

  private static final String TASK =
      "SELECT instance_id, %s FROM pawl_task WHERE id = ?".formatted(TASK_COLUMNS);

  private final ConcurrentMap<String, ReentrantLock> locks = new ConcurrentHashMap<>();

  H2Store(String name, JdbcOperations operations, TransactionTemplate transactions) {
    super(name, operations, transactions);
  }

  private ReentrantLock lockOf(String instanceId) {
    return locks.computeIfAbsent(instanceId, id -> new ReentrantLock());
  }

  @Override
  protected SavedInstance lock(String instanceId) {
    ReentrantLock lock = lockOf(instanceId);
    lock.lock();
    return locked(instanceId, lock);
  }

  @Override
  protected Optional<SavedInstance> tryLock(String instanceId) {
    ReentrantLock lock = lockOf(instanceId);
    return lock.tryLock() ? Optional.of(locked(instanceId, lock)) : Optional.empty();
  }

  private SavedInstance locked(String instanceId, ReentrantLock lock) {
    TransactionSynchronizationManager.registerSynchronization(
        new TransactionSynchronization() {
          @Override
          public void afterCompletion(int status) {
            lock.unlock();
          }
        });
    return load(instanceId);
  }

  @Override
  protected int advance(
      String instanceId, int from, List<SavedEvent> happened, Optional<SavedState> state) {
    int written = from == 0 ? create(instanceId) : 1;
    written *=
        jdbc()
            .sql(
                """
                UPDATE pawl_instance
                SET events = ?, revision = COALESCE(?, revision), state = COALESCE(?, state),
                  state_events = COALESCE(?, state_events)
                WHERE state_machine = ? AND instance_id = ? AND events = ?
                """)
            .params(
                from + happened.size(),
                state.map(SavedState::revision).orElse(null),
                state.map(SavedState::body).orElse(null),
                state.map(SavedState::events).orElse(null),
                name(),
                instanceId,
                from)
            .update();
    if (written == 1) {
      insert(instanceId, from, happened);
    }
    return written;
  }

  private int create(String instanceId) {
    return jdbc()
        .sql("INSERT INTO pawl_instance (state_machine, instance_id, events) VALUES (?, ?, 0)")
        .params(name(), instanceId)
        .update();
  }

  @Override
  protected List<Claimed> take(Instant now, int limit) {
    return jdbc()
        .sql(DUE)
        .params(name(), moment(now), moment(now), limit)
        .query((row, n) -> id(row))
        .list()
        .stream()
        .map(taskId -> started(taskId, now))
        .toList();
  }

  private Claimed started(UUID taskId, Instant now) {
    jdbc()
        .sql(
            """
            UPDATE pawl_task SET status = 'RUNNING', attempts_made = attempts_made + 1,
              actionable_at = LEAST(deadline, DATEADD(MILLISECOND, attempt_timeout_ms,
                CAST(? AS TIMESTAMP(3) WITH TIME ZONE)))
            WHERE id = ?
            """)
        .params(moment(now), taskId)
        .update();
    return jdbc().sql(TASK).param(taskId).query((row, n) -> claimed(row)).single();
  }

  @Override
  protected List<Spent> findSpent(Object now, int skip, int limit) {
    return jdbc()
        .sql(
            """
            SELECT instance_id, id FROM pawl_task
            WHERE state_machine = ? AND actionable_at <= ?
              AND (deadline <= ? OR attempts_made >= max_attempts)
            ORDER BY CASE WHEN deadline <= ? THEN deadline ELSE actionable_at END, id
            LIMIT ? OFFSET ?
            """)
        .params(name(), now, now, now, limit, skip)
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
