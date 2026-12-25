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

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.BiFunction;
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
 * What the stores of different databases have in common. Each says how it locks an instance, takes
 * tasks, and writes times and ids.
 *
 * <p>An update locks its instance until the transaction ends. Locking rather than comparing
 * versions is what lets it join the caller's transaction: there is no conflict to replay, which
 * matters because the caller's own writes could not be replayed with it. It also locks the row of
 * the task it was given, which is what keeps {@link #claim} away from it.
 *
 * <p>What is written is still checked against what was read, so that an update fails rather than
 * overwrite what it did not see. The number of events will do for that, as an instance only changes
 * when it has another.
 *
 * <p>For the stores that come with Pawl. It may change in any release.
 */
public abstract class JdbcStore implements Store {

  /** Every column of a task but its state machine and instance. */
  protected static final String TASK_COLUMNS =
      """
      id, position, body, max_attempts, attempt_timeout_ms, backoff_ms, backoff_multiplier,
        max_backoff_ms, created_at, first_due_at, deadline, trace_context, status, attempts_made,
        actionable_at
      """;

  private static final String TASKS =
      "SELECT " + TASK_COLUMNS + "FROM pawl_task WHERE state_machine = ? AND instance_id = ?";

  private final String name;
  private final JdbcOperations operations;
  private final JdbcClient jdbc;
  private final TransactionTemplate transactions;

  /**
   * @param name the state machine whose instances these are
   * @param transactions joins the caller's transaction if there is one
   */
  protected JdbcStore(String name, JdbcOperations operations, TransactionTemplate transactions) {
    this.name = name;
    this.operations = operations;
    this.jdbc = JdbcClient.create(operations);
    this.transactions = transactions;
  }

  /** The state machine whose instances these are. */
  protected final String name() {
    return name;
  }

  /** The database. */
  protected final JdbcClient jdbc() {
    return jdbc;
  }

  /**
   * Keeps everybody else from changing an instance until the transaction ends, waiting for whoever
   * is changing it now.
   *
   * @return the instance as it then is
   */
  protected abstract SavedInstance lock(String instanceId);

  /** As {@link #lock}, but empty if somebody else is changing the instance now. */
  protected abstract Optional<SavedInstance> tryLock(String instanceId);

  /**
   * Adds events to an instance that has been locked.
   *
   * @param from how many events the instance had
   * @param happened at least one
   * @param state if there is none, the state saved before stays as it was
   * @return 1, or something else if the instance did not have that many events and nothing was
   *     written
   */
  protected abstract int advance(
      String instanceId, int from, List<SavedEvent> happened, Optional<SavedState> state);

  /** As {@link #claim}, in a transaction of its own. */
  protected abstract List<Claimed> take(Instant now, int limit);

  /**
   * A query for tasks that have made every attempt, soonest first: the instance, the task and when
   * the last attempt ran out of time. Given the state machine, the time by which that must have
   * been, a time the deadline must be after, and how many to find.
   */
  protected abstract String spentByAttempts();

  /** A time, as the database takes it. */
  protected abstract Object moment(Instant instant);

  /** A time, as the database gives it. */
  protected abstract Instant instant(ResultSet row, String column) throws SQLException;

  /** A task's id, as the database takes it. */
  protected abstract Object id(UUID taskId);

  /** A task's id, from the column {@code id}. */
  protected abstract UUID id(ResultSet row) throws SQLException;

  /** Works out a change to an instance that has been locked. */
  protected <R> Change<R> workOut(
      String instanceId, SavedInstance before, Function<SavedInstance, Change<R>> change) {
    return change.apply(before);
  }

  @Override
  public SavedInstance load(String instanceId) {
    return jdbc.sql(
            """
            SELECT events, revision, state, state_events
            FROM pawl_instance WHERE state_machine = ? AND instance_id = ?
            """)
        .params(name, instanceId)
        .query((row, n) -> instance(row))
        .optional()
        .orElse(SavedInstance.EMPTY);
  }

  /** An instance, from its events, revision, state and state_events. */
  protected static SavedInstance instance(ResultSet row) throws SQLException {
    return new SavedInstance(row.getInt("events"), state(row));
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
        .params(name, instanceId, id(taskId))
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
        .query((row, n) -> event(row))
        .list();
  }

  /** An event, from its at and body. */
  protected final SavedEvent event(ResultSet row) throws SQLException {
    return new SavedEvent(instant(row, "at"), row.getBytes("body"));
  }

  @Override
  public <R> R update(String instanceId, Function<SavedInstance, Change<R>> change) {
    return transactions.execute(status -> {
      requireTransaction();
      return apply(instanceId, lock(instanceId), Optional.empty(), change);
    });
  }

  @Override
  public <R> R update(
      String instanceId,
      UUID taskId,
      BiFunction<SavedInstance, Optional<SavedTask>, Change<R>> change) {
    return transactions.execute(status -> {
      requireTransaction();
      return apply(instanceId, lock(instanceId), taskId, change);
    });
  }

  @Override
  public <R> Optional<R> tryUpdate(
      String instanceId,
      UUID taskId,
      BiFunction<SavedInstance, Optional<SavedTask>, Change<R>> change) {
    return transactions.execute(status -> {
      requireTransaction();
      return tryLock(instanceId).map(before -> apply(instanceId, before, taskId, change));
    });
  }

  /** Without one, each statement would commit alone and the lock would be let go at once. */
  private void requireTransaction() {
    if (Boolean.TRUE.equals(operations.execute(Connection::getAutoCommit))) {
      throw new IllegalStateException(
          "the transaction manager given to the storage is not the one for its DataSource");
    }
  }

  private <R> R apply(
      String instanceId,
      SavedInstance before,
      UUID taskId,
      BiFunction<SavedInstance, Optional<SavedTask>, Change<R>> change) {
    Optional<SavedTask> task = locked(instanceId, taskId);
    return apply(instanceId, before, task, instance -> change.apply(instance, task));
  }

  private <R> R apply(
      String instanceId,
      SavedInstance before,
      Optional<SavedTask> task,
      Function<SavedInstance, Change<R>> change) {
    Change<R> made = workOut(instanceId, before, change);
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
          jdbc.sql("DELETE FROM pawl_task WHERE id = ?").param(id(taskId)).update();
      case Change.Fate.Progressed(SavedTask.Progress(var status, int attemptsMade, var at)) ->
          jdbc.sql(
                  """
                  UPDATE pawl_task SET status = ?, attempts_made = ?, actionable_at = ?
                  WHERE id = ?
                  """)
              .params(status.name(), attemptsMade, moment(at), id(taskId))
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

  private SavedTask task(ResultSet row) throws SQLException {
    return new SavedTask(
        id(row),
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
    if (!write.happened().isEmpty()) {
      requireOne(instanceId, advance(instanceId, before.events(), write.happened(), write.state()));
    }
    write.created().forEach(task -> insert(instanceId, task));
  }

  /** Writes events, the first of them with this many before it. */
  protected final void insert(String instanceId, int seq, List<SavedEvent> events) {
    for (SavedEvent event : events) {
      jdbc.sql(
              """
              INSERT INTO pawl_event (state_machine, instance_id, seq, at, body)
              VALUES (?, ?, ?, ?, ?)
              """)
          .params(name, instanceId, seq++, moment(event.at()), event.body())
          .update();
    }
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
            id(task.id()),
            name,
            instanceId,
            task.position(),
            task.body(),
            limits.maxAttempts(),
            limits.attemptTimeout().toMillis(),
            limits.backoff().first().toMillis(),
            limits.backoff().multiplier(),
            limits.backoff().max().toMillis(),
            moment(task.createdAt()),
            moment(task.firstDue()),
            moment(task.deadline()),
            task.traceContext().orElse(null),
            progress.status().name(),
            progress.attemptsMade(),
            moment(progress.actionableAt()))
        .update();
  }

  @Override
  public List<Claimed> claim(Instant now, int limit) {
    requireNoCaller();
    return transactions.execute(status -> {
      requireTransaction();
      return take(now, limit);
    });
  }

  /** A task to perform, from its instance_id and {@link #TASK_COLUMNS}. */
  protected final Claimed claimed(ResultSet row) throws SQLException {
    return new Claimed(row.getString("instance_id"), task(row));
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
               ORDER BY deadline, id LIMIT ?)
              UNION ALL
              (%s)
            ) spent
            ORDER BY since, id LIMIT ? OFFSET ?
            """
                .formatted(spentByAttempts()))
        .params(name, moment(now), moment(now), skip + limit)
        .params(name, moment(now), moment(now), skip + limit, limit, skip)
        .query((row, n) -> new Spent(row.getString("instance_id"), id(row)))
        .list();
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
            ORDER BY actionable_at LIMIT 1
            """)
        .params(name, moment(now))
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
}
