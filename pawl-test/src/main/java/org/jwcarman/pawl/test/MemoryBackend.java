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
package org.jwcarman.pawl.test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.jwcarman.codec.BoundCodecFactory;
import org.jwcarman.codec.Codec;
import org.jwcarman.pawl.Projection;
import org.jwcarman.pawl.Recorded;
import org.jwcarman.pawl.Saved;
import org.jwcarman.pawl.store.Backend;
import org.jwcarman.pawl.store.Current;
import org.jwcarman.pawl.store.EventStore;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.SavedTask.Progress;
import org.jwcarman.pawl.store.SavedTask.Status;
import org.jwcarman.pawl.store.TaskStore;

/**
 * Keeps state machines in memory, for tests that need no database.
 *
 * <p>It behaves as a database would: what a transaction writes is seen by nobody else until it
 * commits, and by nobody at all if it fails. It applies every event each time it is asked for a
 * state, so a {@link Projection} that cannot be trusted to give the same answer twice shows itself.
 *
 * <p>Not for production. Everything is lost when the process ends, no other server can see it, and
 * it takes no part in anybody else's transaction.
 */
public final class MemoryBackend implements Backend {

  /** An instance or a task, in one of the state machines kept here. */
  private record Key(String stateMachine, Object id) {}

  private record Standing<S>(String instanceId, S state, int version) implements Current<S> {}

  private static final class SavedEvent {
    private final Instant at;
    private final byte[] body;

    private SavedEvent(Instant at, byte[] body) {
      this.at = at;
      this.body = body;
    }
  }

  /** What one thread has locked and written, and nobody else can see yet. */
  private static final class Transaction {
    private final Map<Key, List<SavedEvent>> events = new HashMap<>();
    private final Map<Key, Optional<SavedTask>> tasks = new LinkedHashMap<>();
    private final List<Runnable> afterCommit = new ArrayList<>();
  }

  private final Object monitor = new Object();
  private final ThreadLocal<Transaction> current = new ThreadLocal<>();

  // All three are only touched by whoever has the monitor, which nobody keeps for long.
  private final Map<Key, List<SavedEvent>> events = new HashMap<>();
  private final Map<Key, SavedTask> tasks = new LinkedHashMap<>();
  private final Map<Key, Transaction> locks = new HashMap<>();

  @Override
  public <S, E> EventStore<S, E> eventStore(
      String stateMachine,
      Projection<S, E> projection,
      BoundCodecFactory<Saved.Snapshot, S> states,
      BoundCodecFactory<Saved.Event, E> events) {
    return new MemoryEventStore<>(stateMachine, projection, events);
  }

  @Override
  public TaskStore taskStore(String stateMachine) {
    return new MemoryTaskStore(stateMachine);
  }

  @Override
  public <R> R inTransaction(Supplier<R> work) {
    if (current.get() != null) {
      return work.get();
    }
    Transaction transaction = new Transaction();
    current.set(transaction);
    R result;
    try {
      result = work.get();
      commit(transaction);
    } finally {
      current.remove();
      release(transaction);
    }
    transaction.afterCommit.forEach(Runnable::run);
    return result;
  }

  private void commit(Transaction transaction) {
    synchronized (monitor) {
      events.putAll(transaction.events);
      transaction.tasks.forEach((key, task) ->
          task.ifPresentOrElse(saved -> tasks.put(key, saved), () -> tasks.remove(key)));
    }
  }

  private void release(Transaction transaction) {
    synchronized (monitor) {
      locks.values().removeIf(owner -> owner == transaction);
      monitor.notifyAll();
    }
  }

  @Override
  public void afterCommit(Runnable action) {
    Transaction transaction = current.get();
    if (transaction == null) {
      action.run();
    } else {
      transaction.afterCommit.add(action);
    }
  }

  private Transaction transaction() {
    Transaction transaction = current.get();
    if (transaction == null) {
      throw new IllegalStateException("this needs a transaction");
    }
    return transaction;
  }

  private void requireNoTransaction() {
    if (current.get() != null) {
      throw new IllegalStateException(
          "tasks must not be performed inside a transaction, because they would wait for it");
    }
  }

  private boolean tryLock(Key key) {
    Transaction transaction = transaction();
    synchronized (monitor) {
      return locks.computeIfAbsent(key, _ -> transaction) == transaction;
    }
  }

  private void lock(Key key) {
    synchronized (monitor) {
      while (!tryLock(key)) {
        try {
          monitor.wait();
        } catch (InterruptedException _) {
          // Waits on all the same, and leaves it to the caller to notice.
          lock(key);
          Thread.currentThread().interrupt();
        }
      }
    }
  }

  private void requireLock(Key key) {
    synchronized (monitor) {
      if (locks.get(key) != transaction()) {
        throw new IllegalStateException("lock it first: " + key.id());
      }
    }
  }

  private final class MemoryEventStore<S, E> implements EventStore<S, E> {
    private final String stateMachine;
    private final Projection<S, E> projection;
    private final BoundCodecFactory<Saved.Event, E> codecs;

    private MemoryEventStore(
        String stateMachine,
        Projection<S, E> projection,
        BoundCodecFactory<Saved.Event, E> codecs) {
      this.stateMachine = stateMachine;
      this.projection = projection;
      this.codecs = codecs;
    }

    private Key key(String instanceId) {
      return new Key(stateMachine, instanceId);
    }

    private Codec<E> codec(String instanceId, int version) {
      return codecs.create(new Saved.Event(stateMachine, instanceId, version));
    }

    private List<SavedEvent> saved(String instanceId) {
      Transaction transaction = current.get();
      if (transaction != null && transaction.events.containsKey(key(instanceId))) {
        return transaction.events.get(key(instanceId));
      }
      synchronized (monitor) {
        return events.getOrDefault(key(instanceId), List.of());
      }
    }

    @Override
    public Current<S> current(String instanceId) {
      List<Recorded<E>> history = history(instanceId);
      S state = projection.initial(instanceId);
      for (Recorded<E> recorded : history) {
        state = projection.apply(state, recorded.event());
      }
      return new Standing<>(instanceId, state, history.size());
    }

    @Override
    public List<Recorded<E>> history(String instanceId) {
      List<Recorded<E>> history = new ArrayList<>();
      for (SavedEvent event : saved(instanceId)) {
        int version = history.size() + 1;
        E read = codec(instanceId, version).decode(event.body);
        history.add(new Recorded<>(version, event.at, read));
      }
      return history;
    }

    @Override
    public Current<S> lock(String instanceId) {
      MemoryBackend.this.lock(key(instanceId));
      return current(instanceId);
    }

    @Override
    public Optional<Current<S>> tryLock(String instanceId) {
      return MemoryBackend.this.tryLock(key(instanceId))
          ? Optional.of(current(instanceId))
          : Optional.empty();
    }

    @Override
    public Current<S> append(Current<S> before, List<? extends E> happened, Instant now) {
      Key key = key(before.instanceId());
      requireLock(key);
      List<SavedEvent> longer = new ArrayList<>(saved(before.instanceId()));
      if (longer.size() != before.version()) {
        throw new IllegalStateException(
            before.instanceId() + " has changed since it was read: read it again");
      }
      S state = before.state();
      for (E event : happened) {
        state = projection.apply(state, event);
        Codec<E> codec = codec(before.instanceId(), longer.size() + 1);
        longer.add(new SavedEvent(now, codec.encode(event)));
      }
      transaction().events.put(key, List.copyOf(longer));
      return new Standing<>(before.instanceId(), state, longer.size());
    }
  }

  private final class MemoryTaskStore implements TaskStore {

    private static final Comparator<SavedTask> BY_AGE =
        Comparator.comparing(SavedTask::createdAt).thenComparing(SavedTask::position);

    private static final Comparator<SavedTask> SOONEST_FIRST =
        Comparator.comparing(MemoryTaskStore::actionableAt).thenComparing(BY_AGE);

    private final String stateMachine;

    private MemoryTaskStore(String stateMachine) {
      this.stateMachine = stateMachine;
    }

    private Key key(UUID taskId) {
      return new Key(stateMachine, taskId);
    }

    private static Instant actionableAt(SavedTask task) {
      return task.progress().actionableAt();
    }

    private static boolean isOver(SavedTask task) {
      return task.progress().status().isOver();
    }

    @Override
    public void add(List<SavedTask> added) {
      added.forEach(task -> transaction().tasks.put(key(task.id()), Optional.of(task)));
    }

    @Override
    public Optional<SavedTask> find(String instanceId, UUID taskId) {
      return seen()
          .filter(task -> task.id().equals(taskId) && task.instanceId().equals(instanceId))
          .findFirst();
    }

    @Override
    public Optional<SavedTask> lock(String instanceId, UUID taskId) {
      // So that nobody waits for a task that is not there.
      if (find(instanceId, taskId).isEmpty()) {
        return Optional.empty();
      }
      MemoryBackend.this.lock(key(taskId));
      return find(instanceId, taskId);
    }

    @Override
    public void save(SavedTask task) {
      requireLock(key(task.id()));
      transaction().tasks.put(key(task.id()), Optional.of(task));
    }

    @Override
    public void remove(SavedTask task) {
      requireLock(key(task.id()));
      transaction().tasks.put(key(task.id()), Optional.empty());
    }

    @Override
    public List<SavedTask> open(String instanceId) {
      return seen()
          .filter(task -> task.instanceId().equals(instanceId) && !isOver(task))
          .sorted(BY_AGE)
          .toList();
    }

    @Override
    public List<SavedTask> claim(Instant now, int limit) {
      requireNoTransaction();
      synchronized (monitor) {
        List<SavedTask> claimed =
            due(now)
                .filter(task -> !isSpent(task, now) && !locks.containsKey(key(task.id())))
                .sorted(SOONEST_FIRST)
                .limit(limit)
                .map(task -> running(task, now))
                .toList();
        claimed.forEach(task -> tasks.put(key(task.id()), task));
        return claimed;
      }
    }

    private static SavedTask running(SavedTask task, Instant now) {
      Instant timeout = now.plus(task.limits().attemptTimeout());
      return task.with(
          new Progress(
              Status.RUNNING,
              task.progress().attemptsMade() + 1,
              timeout.isBefore(task.deadline()) ? timeout : task.deadline()));
    }

    @Override
    public List<SavedTask> spent(Instant now, int skip, int limit) {
      requireNoTransaction();
      return due(now)
          .filter(task -> isSpent(task, now))
          .sorted(Comparator.comparing(task -> spentSince(task, now)))
          .skip(skip)
          .limit(limit)
          .toList();
    }

    private Stream<SavedTask> due(Instant now) {
      return seen().filter(task -> !isOver(task) && !actionableAt(task).isAfter(now));
    }

    private static Instant spentSince(SavedTask task, Instant now) {
      return now.isBefore(task.deadline()) ? actionableAt(task) : task.deadline();
    }

    private static boolean isSpent(SavedTask task, Instant now) {
      return !now.isBefore(task.deadline())
          || task.progress().attemptsMade() >= task.limits().maxAttempts();
    }

    @Override
    public int forget(Instant now, int limit) {
      requireNoTransaction();
      synchronized (monitor) {
        List<Key> old =
            seen()
                .filter(task -> isOver(task) && !task.deadline().isAfter(now))
                .map(task -> key(task.id()))
                .filter(key -> !locks.containsKey(key))
                .limit(limit)
                .toList();
        old.forEach(tasks::remove);
        return old.size();
      }
    }

    @Override
    public Optional<Instant> nextDue(Instant now) {
      return seen()
          .filter(task -> !isOver(task))
          .map(MemoryTaskStore::actionableAt)
          .filter(at -> at.isAfter(now))
          .min(Comparator.naturalOrder());
    }

    /** What is committed, and over it what this thread has written. */
    private Stream<SavedTask> seen() {
      Map<Key, SavedTask> seen;
      synchronized (monitor) {
        seen = new LinkedHashMap<>(tasks);
      }
      Transaction transaction = current.get();
      if (transaction != null) {
        transaction.tasks.forEach((key, task) ->
            task.ifPresentOrElse(saved -> seen.put(key, saved), () -> seen.remove(key)));
      }
      return seen.entrySet().stream()
          .filter(entry -> entry.getKey().stateMachine().equals(stateMachine))
          .map(Map.Entry::getValue);
    }
  }
}
