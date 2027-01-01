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
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.jwcarman.codec.BoundCodecFactory;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.codec.UnsupportedFormatException;
import org.jwcarman.pawl.Projection;
import org.jwcarman.pawl.Recorded;
import org.jwcarman.pawl.Saved;
import org.jwcarman.pawl.store.Current;
import org.jwcarman.pawl.store.EventStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The instances of one state machine: a row for each, and one for each of its events. Now and then
 * the state is saved with the instance, so that the events before it need not be applied again.
 *
 * <p>An instance is locked by an advisory lock. Locking rather than comparing versions is what lets
 * a step join the caller's transaction: there is no conflict to try again, which matters because
 * the caller's own writes could not be tried again with it.
 *
 * <p>What is written is still checked against what was read. Under repeatable read the caller's
 * view can be older than the lock, and then the step must fail rather than overwrite what it did
 * not see. The number of events will do for that, as an instance only changes when it has another.
 */
record PostgresEventStore<S, E>(
    String name,
    Database database,
    Projection<S, E> projection,
    BoundCodecFactory<Saved.Snapshot, S> states,
    BoundCodecFactory<Saved.Event, E> events,
    Snapshotting snapshotting)
    implements EventStore<S, E> {

  private static final Logger LOG = LoggerFactory.getLogger(PostgresEventStore.class);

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
   * @param snapshot how many events had happened when the state it was worked out from was saved
   */
  private record Loaded<S>(String instanceId, S state, int version, int snapshot)
      implements Current<S> {}

  /** A state as it was saved, and how many events led to it. */
  private static final class Snapshot {
    private final int events;
    private final int revision;
    private final byte[] body;

    private Snapshot(int events, int revision, byte[] body) {
      this.events = events;
      this.revision = revision;
      this.body = body;
    }

    static Optional<Snapshot> in(ResultSet row) throws SQLException {
      byte[] body = row.getBytes("state");
      return body == null
          ? Optional.empty()
          : Optional.of(new Snapshot(row.getInt("state_events"), row.getInt("revision"), body));
    }
  }

  private record Row(int events, Optional<Snapshot> snapshot) {}

  @Override
  public Current<S> current(String instanceId) {
    return database
        .jdbc()
        .sql(
            """
            SELECT events, revision, state, state_events
            FROM pawl_instance WHERE state_machine = ? AND instance_id = ?
            """)
        .params(name, instanceId)
        .query((row, n) -> new Row(row.getInt("events"), Snapshot.in(row)))
        .optional()
        .map(row -> loaded(instanceId, row))
        .orElseGet(() -> new Loaded<>(instanceId, projection.initial(instanceId), 0, 0));
  }

  private Loaded<S> loaded(String instanceId, Row row) {
    return row.snapshot()
        .flatMap(snapshot -> read(instanceId, snapshot))
        .map(saved -> upTo(row.events(), saved))
        .orElseGet(() ->
            upTo(row.events(), new Loaded<>(instanceId, projection.initial(instanceId), 0, 0)));
  }

  /** Empty when it cannot be used, because the events can still say what it was. */
  private Optional<Loaded<S>> read(String instanceId, Snapshot snapshot) {
    if (snapshot.revision != snapshotting.revision()) {
      return Optional.empty();
    }
    try {
      int version = snapshot.events;
      S state = stateCodec(instanceId, version).decode(snapshot.body);
      return Optional.of(new Loaded<>(instanceId, state, version, version));
    } catch (InvalidPayloadException | UnsupportedFormatException e) {
      LOG.warn(
          "could not read the saved state of {}/{}; applying its events again instead: {}",
          name,
          instanceId,
          e.getMessage());
      return Optional.empty();
    }
  }

  private Loaded<S> upTo(int version, Loaded<S> saved) {
    if (saved.version() == version) {
      return saved;
    }
    S state = saved.state();
    for (Recorded<E> recorded : events(saved.instanceId(), saved.version(), version)) {
      state = projection.apply(state, recorded.event());
    }
    return new Loaded<>(saved.instanceId(), state, version, saved.snapshot());
  }

  @Override
  public List<Recorded<E>> history(String instanceId) {
    return events(instanceId, 0, Integer.MAX_VALUE);
  }

  /** Those that took it from one version to another. In the table they count from zero. */
  private List<Recorded<E>> events(String instanceId, int from, int to) {
    return database
        .jdbc()
        .sql(
            """
            SELECT seq, at, body FROM pawl_event
            WHERE state_machine = ? AND instance_id = ? AND seq >= ? AND seq < ? ORDER BY seq
            """)
        .params(name, instanceId, from, to)
        .query((row, n) -> {
          int version = row.getInt("seq") + 1;
          E event = eventCodec(instanceId, version).decode(row.getBytes("body"));
          return new Recorded<>(version, instant(row, "at"), event);
        })
        .list();
  }

  private Codec<S> stateCodec(String instanceId, int version) {
    return states.create(new Saved.Snapshot(name, instanceId, version));
  }

  private Codec<E> eventCodec(String instanceId, int version) {
    return events.create(new Saved.Event(name, instanceId, version));
  }

  @Override
  public Current<S> lock(String instanceId) {
    database.requireTransaction();
    database
        .jdbc()
        .sql("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")
        .param(lockKey(instanceId))
        .query(row -> {});
    // Not in the same statement, which would see the instance as it was before the wait.
    return current(instanceId);
  }

  @Override
  public Optional<Current<S>> tryLock(String instanceId) {
    database.requireTransaction();
    boolean locked =
        database
            .jdbc()
            .sql("SELECT pg_try_advisory_xact_lock(hashtextextended(?, 0))")
            .param(lockKey(instanceId))
            .query(Boolean.class)
            .single();
    return locked ? Optional.of(current(instanceId)) : Optional.empty();
  }

  /** Advisory locks are shared by the whole database, hence the prefix. */
  private String lockKey(String instanceId) {
    return "pawl:" + name + "/" + instanceId;
  }

  @Override
  public Current<S> append(Current<S> before, List<? extends E> happened, Instant now) {
    if (happened.isEmpty()) {
      return before;
    }
    S state = before.state();
    for (E event : happened) {
      state = projection.apply(state, event);
    }
    String instanceId = before.instanceId();
    int version = before.version() + happened.size();
    int last = before instanceof Loaded<S> loaded ? loaded.snapshot() : 0;
    Optional<byte[]> snapshot =
        snapshotting.strategy().shouldSnapshot(state, version - last)
            ? Optional.of(stateCodec(instanceId, version).encode(state))
            : Optional.empty();
    List<byte[]> bodies = new ArrayList<>();
    for (E event : happened) {
      int reached = before.version() + bodies.size() + 1;
      bodies.add(eventCodec(instanceId, reached).encode(event));
    }
    requireOne(
        before.version() == 0
            ? create(instanceId, version, snapshot, now, bodies.getFirst())
            : advance(instanceId, before.version(), version, snapshot, now, bodies.getFirst()),
        name + "/" + instanceId);
    for (int i = 1; i < bodies.size(); i++) {
      database
          .jdbc()
          .sql(
              """
              INSERT INTO pawl_event (state_machine, instance_id, seq, at, body)
              VALUES (?, ?, ?, ?, ?)
              """)
          .params(name, instanceId, before.version() + i, utc(now), bodies.get(i))
          .update();
    }
    return new Loaded<>(instanceId, state, version, snapshot.isPresent() ? version : last);
  }

  private int create(
      String instanceId, int version, Optional<byte[]> snapshot, Instant now, byte[] first) {
    return database
        .jdbc()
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
            name,
            instanceId,
            version,
            snapshot.map(_ -> snapshotting.revision()).orElse(null),
            snapshot.orElse(null),
            snapshot.map(_ -> version).orElse(null),
            0,
            utc(now),
            first)
        .update();
  }

  /** If there is no state to save, the one saved before stays. */
  private int advance(
      String instanceId,
      int from,
      int version,
      Optional<byte[]> snapshot,
      Instant now,
      byte[] first) {
    return database
        .jdbc()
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
            version,
            snapshot.map(_ -> snapshotting.revision()).orElse(null),
            snapshot.orElse(null),
            snapshot.map(_ -> version).orElse(null),
            name,
            instanceId,
            from,
            from,
            utc(now),
            first)
        .update();
  }
}
