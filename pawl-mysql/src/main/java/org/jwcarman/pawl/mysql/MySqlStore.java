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
package org.jwcarman.pawl.mysql;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import org.jwcarman.pawl.jdbc.JdbcStore;
import org.jwcarman.pawl.store.Change;
import org.jwcarman.pawl.store.SavedEvent;
import org.jwcarman.pawl.store.SavedInstance;
import org.jwcarman.pawl.store.SavedState;
import org.jwcarman.pawl.store.SavedTask;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * The instances of one state machine.
 *
 * <p>MySQL's advisory locks outlive a transaction, so an instance is locked by its row. One that
 * does not exist yet is given a row first, with no events, which goes again if nothing happens.
 *
 * <p>At MySQL's default isolation, a caller who has already read something sees everything as it
 * was then, except in reads that lock and what it has written itself. So whatever an update reads,
 * it locks, and events are read again if some are missing.
 */
final class MySqlStore extends JdbcStore {

  private static final String INSTANCE =
      """
      SELECT events, revision, state, state_events FROM pawl_instance
      WHERE state_machine = ? AND instance_id = ? FOR UPDATE
      """;

  /**
   * In the order of its index, and told to use it: a search that sorted would lock all that is due,
   * and not only what it takes. A task somebody has locked is skipped, so servers never wait for
   * each other here.
   */
  private static final String DUE =
      """
      SELECT instance_id, %s FROM pawl_task FORCE INDEX (ix_pawl_task_due)
      WHERE state_machine = ? AND actionable_at <= ? AND deadline > ?
        AND attempts_made < max_attempts
      ORDER BY actionable_at, created_at, position, id LIMIT ?
      FOR UPDATE SKIP LOCKED
      """
          .formatted(TASK_COLUMNS);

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
        (SELECT instance_id, id, last_attempt_over_at FROM pawl_task
         WHERE state_machine = ? AND last_attempt_over_at <= ? AND deadline > ?
         ORDER BY last_attempt_over_at, id LIMIT ?)
      ) spent
      ORDER BY since, id LIMIT ? OFFSET ?
      """;

  /** What MySQL says of a row somebody else has locked, to those who will not wait. */
  private static final int LOCKED = 3572;

  /** An instance that is being changed, and how many events it has. */
  private record Changing(String instanceId, int events) {}

  /** An event, and how many the instance had before it. */
  private record Numbered(int seq, SavedEvent event) {}

  private final ScopedValue<Changing> changing = ScopedValue.newInstance();

  MySqlStore(String name, JdbcOperations operations, TransactionTemplate transactions) {
    super(name, operations, transactions);
  }

  @Override
  protected SavedInstance lock(String instanceId) {
    // First, even if there is a row: were two callers to look and find none, each would keep the
    // other from adding it.
    place(instanceId);
    return locked(INSTANCE, instanceId).orElseThrow();
  }

  @Override
  protected Optional<SavedInstance> tryLock(String instanceId) {
    try {
      // To skip a locked row would look the same as there being none, and that is worth knowing:
      // the
      // one who has it may be adding it.
      return locked(INSTANCE + "NOWAIT", instanceId).or(() -> Optional.of(lock(instanceId)));
    } catch (DataAccessException e) {
      if (e.getMostSpecificCause() instanceof SQLException cause
          && cause.getErrorCode() == LOCKED) {
        return Optional.empty();
      }
      throw e;
    }
  }

  private Optional<SavedInstance> locked(String query, String instanceId) {
    return jdbc().sql(query).params(name(), instanceId).query((row, n) -> instance(row)).optional();
  }

  /** Makes sure of a row, and locks it whether or not it was there. */
  private void place(String instanceId) {
    jdbc()
        .sql(
            """
            INSERT INTO pawl_instance (state_machine, instance_id, events, created_at, updated_at)
            VALUES (?, ?, 0, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6))
            ON DUPLICATE KEY UPDATE events = events
            """)
        .params(name(), instanceId)
        .update();
  }

  @Override
  protected <R> Change<R> workOut(
      String instanceId, SavedInstance before, Function<SavedInstance, Change<R>> change) {
    Change<R> made =
        ScopedValue.where(changing, new Changing(instanceId, before.events()))
            .call(() -> change.apply(before));
    if (before.events() == 0
        && made.write().map(Change.Write::happened).orElse(List.of()).isEmpty()) {
      jdbc()
          .sql(
              """
              DELETE FROM pawl_instance WHERE state_machine = ? AND instance_id = ? AND events = 0
              """)
          .params(name(), instanceId)
          .update();
    }
    return made;
  }

  @Override
  public List<SavedEvent> events(String instanceId, int skip) {
    if (changing.isBound() && changing.get().instanceId().equals(instanceId)) {
      return lockedEvents(instanceId, skip, changing.get().events() - 1);
    }
    List<Numbered> seen =
        jdbc()
            .sql(
                """
                SELECT seq, at, body FROM pawl_event
                WHERE state_machine = ? AND instance_id = ? AND seq >= ? ORDER BY seq
                """)
            .params(name(), instanceId, skip)
            .query((row, n) -> new Numbered(row.getInt("seq"), event(row)))
            .list();
    // A caller who has changed the instance sees their own events, but not those that somebody else
    // added just before. They hold its lock, so to lock its events too keeps nobody waiting.
    return seen.isEmpty() || seen.getLast().seq() == skip + seen.size() - 1
        ? seen.stream().map(Numbered::event).toList()
        : lockedEvents(instanceId, skip, seen.getLast().seq());
  }

  /**
   * Up to the last there is and no further, or it would lock the start of the next instance too.
   */
  private List<SavedEvent> lockedEvents(String instanceId, int skip, int last) {
    return jdbc()
        .sql(
            """
            SELECT at, body FROM pawl_event
            WHERE state_machine = ? AND instance_id = ? AND seq BETWEEN ? AND ? ORDER BY seq
            FOR SHARE
            """)
        .params(name(), instanceId, skip, last)
        .query((row, n) -> event(row))
        .list();
  }

  @Override
  protected int advance(
      String instanceId, int from, List<SavedEvent> happened, Optional<SavedState> state) {
    int written =
        jdbc()
            .sql(
                """
                UPDATE pawl_instance
                SET events = ?, revision = COALESCE(?, revision), state = COALESCE(?, state),
                  state_events = COALESCE(?, state_events), updated_at = UTC_TIMESTAMP(6)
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

  /** MySQL cannot return what it updates, so what it is about to write is worked out here too. */
  @Override
  protected List<Claimed> take(Instant now, int limit) {
    List<Claimed> due =
        jdbc()
            .sql(DUE)
            .params(name(), moment(now), moment(now), limit)
            .query((row, n) -> claimed(row))
            .list();
    if (!due.isEmpty()) {
      jdbc()
          .sql(
              """
              UPDATE pawl_task SET status = 'RUNNING', attempts_made = attempts_made + 1,
                actionable_at = TIMESTAMPADD(MICROSECOND, 1000 * LEAST(attempt_timeout_ms,
                  TIMESTAMPDIFF(MICROSECOND, :now, deadline) DIV 1000), :now)
              WHERE id IN (:ids)
              """)
          .param("now", moment(now))
          .param("ids", due.stream().map(Claimed::task).map(SavedTask::id).map(this::id).toList())
          .update();
    }
    return due.stream()
        .map(claimed -> new Claimed(claimed.instanceId(), running(claimed.task(), now)))
        .toList();
  }

  private static SavedTask running(SavedTask task, Instant now) {
    Duration left = Duration.between(now, task.deadline());
    Duration timeout = task.limits().attemptTimeout();
    return new SavedTask(
        task.id(),
        task.position(),
        task.body(),
        task.limits(),
        task.createdAt(),
        task.firstDue(),
        task.deadline(),
        task.traceContext(),
        new SavedTask.Progress(
            SavedTask.Status.RUNNING,
            task.progress().attemptsMade() + 1,
            now.plus(timeout.compareTo(left) < 0 ? timeout : left)));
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

  /** Without a zone, so that neither the driver nor the server converts it. Always UTC. */
  @Override
  protected LocalDateTime moment(Instant instant) {
    return LocalDateTime.ofInstant(instant, ZoneOffset.UTC);
  }

  @Override
  protected Instant instant(ResultSet row, String column) throws SQLException {
    return row.getObject(column, LocalDateTime.class).toInstant(ZoneOffset.UTC);
  }

  @Override
  protected String id(UUID taskId) {
    return taskId.toString();
  }

  @Override
  protected UUID id(ResultSet row) throws SQLException {
    return UUID.fromString(row.getString("id"));
  }
}
