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
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.codec.UnsupportedFormatException;
import org.jwcarman.pawl.OpenTask.Content;
import org.jwcarman.pawl.store.Change;
import org.jwcarman.pawl.store.Ending;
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

  record Codecs<S, E, T>(Codec<S> states, Codec<E> events, Codec<T> tasks) {}

  /**
   * What a change came to.
   *
   * @param happened the events to add
   * @param state to save, if there is a new one to
   * @param created the tasks to add
   * @param task what the task the change was given has become. Empty if it is over.
   * @param memory how it ended and until when to remember that, if it is over and worth it
   */
  record Made<S, E, T, R>(
      R result,
      List<Recorded<E>> happened,
      Optional<Snapshot.Saved<S>> state,
      List<OpenTask<T>> created,
      Optional<OpenTask<T>> task,
      Optional<Change.Fate.Remembered> memory) {}

  /** Works out a change from an instance and the task it is about, if it is about one. */
  @FunctionalInterface
  interface Step<S, E, T, R> {
    /**
     * @param before as it is kept, because a step that is only about the task has no need of the
     *     state, and should not fail for want of it. See {@link Instances#snapshot}.
     */
    Made<S, E, T, R> take(String instanceId, SavedInstance before, Optional<OpenTask<T>> task);
  }

  Snapshot<S> load(String instanceId) {
    return snapshot(instanceId, store.load(instanceId));
  }

  List<OpenTask<T>> tasks(String instanceId) {
    return store.tasks(instanceId).stream().map(task -> opened(instanceId, task)).toList();
  }

  /** The trace that asked for a task, if it is still open. */
  Optional<String> traceOf(String instanceId, UUID taskId) {
    return store.tasks(instanceId).stream()
        .filter(task -> task.id().equals(taskId))
        .findFirst()
        .flatMap(SavedTask::traceContext);
  }

  List<Recorded<E>> history(String instanceId, int skip) {
    return store.events(instanceId, skip).stream()
        .map(event -> new Recorded<>(event.at(), codecs.events().decode(event.body())))
        .toList();
  }

  <R> R update(String instanceId, Step<S, E, T, R> step) {
    return store.update(instanceId, saved -> changed(instanceId, saved, Optional.empty(), step));
  }

  <R> R update(String instanceId, UUID taskId, Step<S, E, T, R> step) {
    return store.update(
        instanceId, taskId, (saved, task) -> changed(instanceId, saved, task, step));
  }

  <R> Optional<R> tryUpdate(String instanceId, UUID taskId, Step<S, E, T, R> step) {
    return store.tryUpdate(
        instanceId, taskId, (saved, task) -> changed(instanceId, saved, task, step));
  }

  /**
   * As {@link #tryUpdate(String, UUID, Step)}, but if that step cannot be worked out or put into
   * bytes, takes the one {@code instead} gives for what went wrong.
   */
  <R> Optional<R> tryUpdate(
      String instanceId,
      UUID taskId,
      Step<S, E, T, R> step,
      Function<Exception, Step<S, E, T, R>> instead) {
    return store.tryUpdate(
        instanceId,
        taskId,
        (saved, task) -> {
          try {
            return Trouble.contain(() -> changed(instanceId, saved, task, step));
          } catch (RuntimeException e) {
            return changed(instanceId, saved, task, instead.apply(e));
          }
        });
  }

  List<OpenTask<T>> claim(Instant now, int limit) {
    return store.claim(now, limit).stream()
        .map(claimed -> opened(claimed.instanceId(), claimed.task()))
        .toList();
  }

  List<Store.Spent> spent(Instant now, int skip, int limit) {
    return store.spent(now, skip, limit);
  }

  Optional<Ending> ending(String instanceId, UUID taskId, Instant now) {
    return store.ending(instanceId, taskId, now);
  }

  int forget(Instant now, int limit) {
    return store.forget(now, limit);
  }

  Optional<Instant> nextDue(Instant now) {
    return store.nextDue(now);
  }

  void afterCommit(Runnable action) {
    store.afterCommit(action);
  }

  Snapshot<S> snapshot(String instanceId, SavedInstance saved) {
    return new Snapshot<>(
        instanceId, saved.events(), saved.state().flatMap(state -> read(instanceId, state)));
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
        task.firstDue(),
        task.deadline(),
        task.traceContext(),
        task.progress());
  }

  /** One task that cannot be read must not stop the others, so this does not fail. */
  private Content<T> content(byte[] body) {
    try {
      return new Content.Readable<>(Trouble.contain(() -> codecs.tasks().decode(body)));
    } catch (RuntimeException e) {
      return new Content.Unreadable<>(body, e);
    }
  }

  private <R> Change<R> changed(
      String instanceId,
      SavedInstance saved,
      Optional<SavedTask> savedTask,
      Step<S, E, T, R> step) {
    Optional<OpenTask<T>> task = savedTask.map(it -> opened(instanceId, it));
    Made<S, E, T, R> made = step.take(instanceId, saved, task);
    Optional<Change.Fate> fate = task.flatMap(before -> fate(before, made));
    boolean nothing = made.happened().isEmpty() && made.created().isEmpty() && fate.isEmpty();
    return new Change<>(made.result(), nothing ? Optional.empty() : Optional.of(write(made, fate)));
  }

  private static <T> Optional<Change.Fate> fate(OpenTask<T> before, Made<?, ?, T, ?> made) {
    if (made.task().isEmpty()) {
      Change.Fate over = new Change.Fate.Over();
      return Optional.of(made.memory().map(Change.Fate.class::cast).orElse(over));
    }
    return made.task()
        .map(OpenTask::progress)
        .filter(progress -> !progress.equals(before.progress()))
        .map(Change.Fate.Progressed::new);
  }

  private Change.Write write(Made<S, E, T, ?> made, Optional<Change.Fate> fate) {
    return new Change.Write(
        made.happened().stream()
            .map(event -> new SavedEvent(event.at(), codecs.events().encode(event.event())))
            .toList(),
        made.state().map(this::saved),
        made.created().stream().map(this::saved).toList(),
        fate);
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
        task.firstDue(),
        task.deadline(),
        task.traceContext(),
        task.progress());
  }
}
