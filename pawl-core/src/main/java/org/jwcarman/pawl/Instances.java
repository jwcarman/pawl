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

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.codec.UnsupportedFormatException;
import org.jwcarman.pawl.OpenTask.Content;
import org.jwcarman.pawl.store.Change;
import org.jwcarman.pawl.store.SavedEvent;
import org.jwcarman.pawl.store.SavedInstance;
import org.jwcarman.pawl.store.SavedState;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.Store;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The instances of one state machine, in its own types. Stands between the engine and a {@link
 * Store}, which knows only bytes.
 *
 * @param revision the {@link Snapshots#revision} in use. A state saved by any other is left out.
 */
record Instances<S, E, T>(String name, Store store, Codecs<S, E, T> codecs, int revision) {

  private static final Logger LOG = LoggerFactory.getLogger(Instances.class);

  record Codecs<S, E, T>(Codec<S> states, Codec<E> events, Codec<T> tasks) {
    Codecs {
      Objects.requireNonNull(states, "states must not be null");
      Objects.requireNonNull(events, "events must not be null");
      Objects.requireNonNull(tasks, "tasks must not be null");
    }

    Codecs<S, E, T> andThen(Codec<byte[]> transform) {
      return new Codecs<>(
          states.andThen(transform), events.andThen(transform), tasks.andThen(transform));
    }
  }

  /**
   * What a change came to. Nothing is written when {@code after} is the snapshot it was given.
   *
   * @param happened the events to add. The state is only written when {@code after} has a new one.
   */
  record Made<S, E, T, R>(R result, Snapshot<S, T> after, List<Recorded<E>> happened) {}

  Snapshot<S, T> load(String instanceId) {
    return snapshot(instanceId, store.load(instanceId));
  }

  List<Recorded<E>> history(String instanceId, int skip) {
    return store.events(instanceId, skip).stream()
        .map(event -> new Recorded<>(event.at(), codecs.events().decode(event.body())))
        .toList();
  }

  <R> R update(String instanceId, Function<Snapshot<S, T>, Made<S, E, T, R>> change) {
    return store.update(instanceId, saved -> changed(snapshot(instanceId, saved), change));
  }

  <R> Optional<R> tryUpdate(String instanceId, Function<Snapshot<S, T>, Made<S, E, T, R>> change) {
    return store.tryUpdate(instanceId, saved -> changed(snapshot(instanceId, saved), change));
  }

  /**
   * As {@link #tryUpdate(String, Function)}, but if that change cannot be worked out or written
   * down, makes the one {@code instead} gives for what went wrong.
   */
  <R> Optional<R> tryUpdate(
      String instanceId,
      Function<Snapshot<S, T>, Made<S, E, T, R>> change,
      Function<Exception, Function<Snapshot<S, T>, Made<S, E, T, R>>> instead) {
    return store.tryUpdate(
        instanceId,
        saved -> {
          try {
            return Trouble.contain(() -> changed(snapshot(instanceId, saved), change));
          } catch (RuntimeException e) {
            return changed(snapshot(instanceId, saved), instead.apply(e));
          }
        });
  }

  List<Store.Due> due(Instant now, int skip, int limit) {
    return store.due(now, skip, limit);
  }

  List<Store.Due> spent(Instant now, int skip, int limit) {
    return store.spent(now, skip, limit);
  }

  Optional<Instant> nextDue(Instant now) {
    return store.nextDue(now);
  }

  void afterCommit(Runnable action) {
    store.afterCommit(action);
  }

  private Snapshot<S, T> snapshot(String instanceId, SavedInstance saved) {
    Map<UUID, OpenTask<T>> tasks = new LinkedHashMap<>();
    for (SavedTask task : saved.tasks()) {
      tasks.put(task.id(), opened(instanceId, task));
    }
    return new Snapshot<>(
        instanceId, saved.events(), saved.state().flatMap(state -> read(instanceId, state)), tasks);
  }

  /** Empty when it cannot be used, because the events can still say what it was. */
  private Optional<Snapshot.Saved<S>> read(String instanceId, SavedState state) {
    if (state.revision() != revision) {
      return Optional.empty();
    }
    try {
      return Optional.of(
          new Snapshot.Saved<>(codecs.states().decode(state.body()), state.events()));
    } catch (InvalidPayloadException | UnsupportedFormatException e) {
      LOG.warn(
          "could not read the saved state of {}/{}; replaying its events instead: {}",
          name,
          instanceId,
          e.getMessage());
      return Optional.empty();
    }
  }

  private OpenTask<T> opened(String instanceId, SavedTask task) {
    return new OpenTask<>(
        task.id(),
        instanceId,
        task.position(),
        content(task.body()),
        task.limits(),
        task.createdAt(),
        task.deadline(),
        task.progress());
  }

  /** One task that cannot be read must not stop the instance, so this does not fail. */
  private Content<T> content(byte[] body) {
    try {
      return new Content.Readable<>(codecs.tasks().decode(body));
    } catch (InvalidPayloadException | UnsupportedFormatException e) {
      return new Content.Unreadable<>(body, e);
    }
  }

  private <R> Change<R> changed(
      Snapshot<S, T> before, Function<Snapshot<S, T>, Made<S, E, T, R>> change) {
    Made<S, E, T, R> made = change.apply(before);
    return new Change<>(
        made.result(),
        made.after() == before ? Optional.empty() : Optional.of(write(before, made)));
  }

  private Change.Write write(Snapshot<S, T> before, Made<S, E, T, ?> made) {
    Snapshot<S, T> after = made.after();
    List<SavedTask> created = new ArrayList<>();
    Map<UUID, SavedTask.Progress> progressed = new LinkedHashMap<>();
    for (OpenTask<T> task : after.tasks().values()) {
      OpenTask<T> old = before.tasks().get(task.id());
      if (old == null) {
        created.add(saved(task));
      } else if (!task.progress().equals(old.progress())) {
        progressed.put(task.id(), task.progress());
      }
    }
    return new Change.Write(
        made.happened().stream()
            .map(event -> new SavedEvent(event.at(), codecs.events().encode(event.event())))
            .toList(),
        // Written only when there is a new one, so claiming a task does not rewrite it.
        after.saved().equals(before.saved()) ? Optional.empty() : after.saved().map(this::saved),
        created,
        progressed,
        before.tasks().keySet().stream().filter(id -> !after.tasks().containsKey(id)).toList());
  }

  private SavedState saved(Snapshot.Saved<S> state) {
    return new SavedState(revision, state.events(), codecs.states().encode(state.state()));
  }

  private SavedTask saved(OpenTask<T> task) {
    return new SavedTask(
        task.id(),
        task.position(),
        codecs.tasks().encode(task.task().orElseThrow()),
        task.policy(),
        task.createdAt(),
        task.deadline(),
        task.progress());
  }
}
