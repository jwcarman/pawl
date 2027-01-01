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

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.jwcarman.codec.BoundCodecFactory;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.CodecFactory;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.store.Backend;
import org.jwcarman.pawl.store.Current;
import org.jwcarman.pawl.store.EventStore;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.SavedTask.Progress;
import org.jwcarman.pawl.store.SavedTask.Status;
import org.jwcarman.pawl.store.TaskStore;
import tools.jackson.databind.json.JsonMapper;

/**
 * A backend in memory whose contents can be made unreadable, and which can be told to fail. This
 * module is tested on it, because {@code pawl-test}, which has the one applications use, depends on
 * this module. One thread at a time may use it, for as long as its transaction lasts.
 */
final class Shelf implements Backend {

  /** How the tests save things, unless that is what they are about. */
  static final CodecFactory JSON = new JacksonCodecFactory(JsonMapper.builder().build());

  /** Not JSON, so whatever reads it fails, and Jackson's own message quotes it. */
  static final String RUBBISH = "card4111111111111111";

  private record Standing<S>(String instanceId, S state, int version) implements Current<S> {}

  private record SavedEvent(Instant at, byte[] body) {}

  /** Of a state machine, an instance. */
  private record Key(String stateMachine, String instanceId) {}

  private record Kept(String stateMachine, SavedTask task) {}

  private final AtomicInteger starts = new AtomicInteger();
  private final ReentrantLock lock = new ReentrantLock();
  private Map<Key, List<SavedEvent>> events = new HashMap<>();
  private Map<UUID, Kept> tasks = new LinkedHashMap<>();
  private List<Runnable> afterCommit = new ArrayList<>();

  private final Set<byte[]> spoiled = Collections.newSetFromMap(new IdentityHashMap<>());
  private final Set<String> busy = new HashSet<>();
  private Optional<String> retraced = Optional.empty();
  private final AtomicInteger failingClaims = new AtomicInteger();
  private final AtomicInteger failingTries = new AtomicInteger();
  private final AtomicInteger failingTaskLocks = new AtomicInteger();
  private final AtomicInteger failingForgets = new AtomicInteger();

  /** One whose rules are settled, but not what performs its tasks. */
  record Ruled<S, C, E, T>(
      StateMachineBuilder.NeedsTask<S, E> settled, Class<T> tasks, Decider<S, C, E, T> decider) {
    StateMachineBuilder<S, C, E, T> tasks(TaskHandler<T, C> handler) {
      return settled.tasks(tasks, handler).decider(decider);
    }
  }

  /** Each builder is one more server, or the same one restarted: they share what is saved. */
  <S, C, E, T> Supplier<Ruled<S, C, E, T>> servers(
      Clock clock,
      Class<S> states,
      Class<E> events,
      Class<T> tasks,
      Projection<S, E> projection,
      Decider<S, C, E, T> decider) {
    Pawl pawl = Pawl.on(this, JSON).clock(clock);
    return () ->
        new Ruled<>(
            pawl.stateMachine("test")
                .states(states, projection::initial)
                .events(events, projection::apply),
            tasks,
            decider);
  }

  /** As above, for rules that are all in one class. */
  <S, C, E, T, R extends Projection<S, E> & Decider<S, C, E, T>>
      Supplier<Ruled<S, C, E, T>> servers(
          Clock clock, Class<S> states, Class<E> events, Class<T> tasks, R rules) {
    return servers(clock, states, events, tasks, rules, rules);
  }

  private <R> R alone(Supplier<R> work) {
    lock.lock();
    try {
      return work.get();
    } finally {
      lock.unlock();
    }
  }

  private void change(Runnable work) {
    alone(() -> {
      work.run();
      return null;
    });
  }

  @Override
  public <R> R inTransaction(Supplier<R> work) {
    if (lock.isHeldByCurrentThread()) {
      return work.get();
    }
    List<Runnable> actions = new ArrayList<>();
    R result =
        alone(() -> {
          var eventsBefore = new HashMap<>(events);
          var tasksBefore = new LinkedHashMap<>(tasks);
          afterCommit = actions;
          boolean committed = false;
          try {
            R done = work.get();
            committed = true;
            return done;
          } finally {
            if (!committed) {
              events = eventsBefore;
              tasks = tasksBefore;
            }
          }
        });
    actions.forEach(Runnable::run);
    return result;
  }

  @Override
  public void afterCommit(Runnable action) {
    if (lock.isHeldByCurrentThread()) {
      afterCommit.add(action);
    } else {
      action.run();
    }
  }

  void spoilTasks() {
    change(() -> tasks.values().forEach(kept -> spoiled.add(kept.task().body())));
  }

  /** The oldest few of every instance. */
  void spoilEvents(int oldest) {
    change(() ->
        events.values().stream()
            .flatMap(history -> history.stream().limit(oldest))
            .forEach(event -> spoiled.add(event.body())));
  }

  /** Has every task seem to have been saved with this trace. */
  void retrace(String traceContext) {
    change(() -> retraced = Optional.of(traceContext));
  }

  void restore() {
    change(spoiled::clear);
  }

  /** Has somebody else always be changing these instances. */
  void keepBusy(Collection<String> instanceIds) {
    change(() -> busy.addAll(instanceIds));
  }

  /** Has the next few attempts to claim tasks fail, as when a database is away. */
  void failNextClaims(int claims) {
    failingClaims.set(claims);
  }

  /** Has the next few attempts to lock an instance without waiting fail. */
  void failNextTries(int tries) {
    failingTries.set(tries);
  }

  /** Has the next few attempts to lock a task fail. */
  void failNextTaskLocks(int locks) {
    failingTaskLocks.set(locks);
  }

  /** Has the next few attempts to forget how tasks ended fail. */
  void failNextForgets(int forgets) {
    failingForgets.set(forgets);
  }

  /** How many tasks of any state machine are over, and remembered. */
  long remembered() {
    return alone(() -> tasks.values().stream().filter(kept -> isOver(kept.task())).count());
  }

  /** The events of an instance, as they were given to this. */
  List<byte[]> savedEvents(String stateMachine, String instanceId) {
    return alone(() ->
        events.getOrDefault(new Key(stateMachine, instanceId), List.of()).stream()
            .map(event -> read(event.body()))
            .toList());
  }

  /** The first open task of an instance. */
  SavedTask task(String instanceId) {
    return taskStore("test").open(instanceId).getFirst();
  }

  private static void failIfAsked(AtomicInteger left) {
    if (left.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
      throw new IllegalStateException("the shelf is away");
    }
  }

  private byte[] read(byte[] body) {
    return spoiled.contains(body) ? RUBBISH.getBytes(StandardCharsets.UTF_8) : body;
  }

  private static boolean isOver(SavedTask task) {
    return task.progress().status().isOver();
  }

  @Override
  public void starting() {
    starts.incrementAndGet();
  }

  int starts() {
    return starts.get();
  }

  @Override
  public <S, E> EventStore<S, E> eventStore(
      String stateMachine,
      Projection<S, E> projection,
      BoundCodecFactory<Saved.Snapshot, S> states,
      BoundCodecFactory<Saved.Event, E> codecs) {
    return new EventStore<>() {
      @Override
      public Current<S> current(String instanceId) {
        S state = projection.initial(instanceId);
        List<Recorded<E>> history = history(instanceId);
        for (Recorded<E> recorded : history) {
          state = projection.apply(state, recorded.event());
        }
        return new Standing<>(instanceId, state, history.size());
      }

      @Override
      public List<Recorded<E>> history(String instanceId) {
        List<SavedEvent> saved =
            alone(() -> events.getOrDefault(new Key(stateMachine, instanceId), List.of()));
        List<Recorded<E>> history = new ArrayList<>();
        for (SavedEvent event : saved) {
          byte[] body = alone(() -> read(event.body()));
          int version = history.size() + 1;
          E read = codecs.create(new Saved.Event(stateMachine, instanceId, version)).decode(body);
          history.add(new Recorded<>(version, event.at(), read));
        }
        return history;
      }

      @Override
      public Current<S> lock(String instanceId) {
        // Whoever has a transaction has everything.
        return current(instanceId);
      }

      @Override
      public Optional<Current<S>> tryLock(String instanceId) {
        failIfAsked(failingTries);
        return busy.contains(instanceId) ? Optional.empty() : Optional.of(current(instanceId));
      }

      @Override
      public Current<S> append(Current<S> before, List<? extends E> happened, Instant now) {
        Key key = new Key(stateMachine, before.instanceId());
        List<SavedEvent> longer = new ArrayList<>(events.getOrDefault(key, List.of()));
        S state = before.state();
        for (E event : happened) {
          state = projection.apply(state, event);
          Codec<E> codec =
              codecs.create(new Saved.Event(stateMachine, before.instanceId(), longer.size() + 1));
          longer.add(new SavedEvent(now, codec.encode(event)));
        }
        events.put(key, longer);
        return new Standing<>(before.instanceId(), state, longer.size());
      }
    };
  }

  @Override
  public TaskStore taskStore(String stateMachine) {
    return new Tray(stateMachine);
  }

  private final class Tray implements TaskStore {
    private final String stateMachine;

    Tray(String stateMachine) {
      this.stateMachine = stateMachine;
    }

    private SavedTask seen(SavedTask task) {
      return new SavedTask(
          task.id(),
          task.instanceId(),
          task.position(),
          read(task.body()),
          task.limits(),
          task.createdAt(),
          task.firstDue(),
          task.deadline(),
          retraced.or(task::traceContext),
          task.progress());
    }

    private Stream<SavedTask> mine() {
      return tasks.values().stream()
          .filter(kept -> kept.stateMachine().equals(stateMachine))
          .map(Kept::task)
          .toList()
          .stream();
    }

    private Stream<SavedTask> due(Instant now) {
      return mine()
          .filter(task -> !isOver(task) && !task.progress().actionableAt().isAfter(now))
          .sorted(Comparator.comparing(task -> task.progress().actionableAt()));
    }

    private static boolean isSpent(SavedTask task, Instant now) {
      return !now.isBefore(task.deadline())
          || task.progress().attemptsMade() >= task.limits().maxAttempts();
    }

    private static Instant spentSince(SavedTask task, Instant now) {
      return now.isBefore(task.deadline()) ? task.progress().actionableAt() : task.deadline();
    }

    @Override
    public void add(List<SavedTask> added) {
      added.forEach(task -> tasks.put(task.id(), new Kept(stateMachine, task)));
    }

    @Override
    public Optional<SavedTask> find(String instanceId, UUID taskId) {
      return alone(() ->
          mine()
              .filter(task -> task.id().equals(taskId) && task.instanceId().equals(instanceId))
              .map(this::seen)
              .findFirst());
    }

    @Override
    public Optional<SavedTask> lock(String instanceId, UUID taskId) {
      failIfAsked(failingTaskLocks);
      return find(instanceId, taskId);
    }

    @Override
    public void save(SavedTask task) {
      SavedTask before = tasks.get(task.id()).task();
      add(List.of(isOver(task) ? task : before.with(task.progress())));
    }

    @Override
    public void remove(SavedTask task) {
      tasks.remove(task.id());
    }

    @Override
    public List<SavedTask> open(String instanceId) {
      return alone(() ->
          mine()
              .filter(task -> task.instanceId().equals(instanceId) && !isOver(task))
              .map(this::seen)
              .toList());
    }

    @Override
    public List<SavedTask> claim(Instant now, int limit) {
      failIfAsked(failingClaims);
      return alone(() -> {
        List<SavedTask> claimed =
            due(now)
                .filter(task -> !isSpent(task, now))
                .limit(limit)
                .map(task -> running(task, now))
                .toList();
        add(claimed);
        return claimed.stream().map(this::seen).toList();
      });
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
      return alone(() ->
          due(now)
              .filter(task -> isSpent(task, now))
              .sorted(Comparator.comparing(task -> spentSince(task, now)))
              .skip(skip)
              .limit(limit)
              .map(this::seen)
              .toList());
    }

    @Override
    public int forget(Instant now, int limit) {
      failIfAsked(failingForgets);
      return alone(() -> {
        List<UUID> old =
            mine()
                .filter(task -> isOver(task) && !task.deadline().isAfter(now))
                .map(SavedTask::id)
                .limit(limit)
                .toList();
        old.forEach(tasks::remove);
        return old.size();
      });
    }

    @Override
    public Optional<Instant> nextDue(Instant now) {
      return alone(() ->
          mine()
              .filter(task -> !isOver(task))
              .map(task -> task.progress().actionableAt())
              .filter(at -> at.isAfter(now))
              .min(Comparator.naturalOrder()));
    }
  }
}
