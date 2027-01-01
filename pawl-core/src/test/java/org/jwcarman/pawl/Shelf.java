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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.jwcarman.codec.CodecFactory;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.store.Change;
import org.jwcarman.pawl.store.Ending;
import org.jwcarman.pawl.store.SavedEvent;
import org.jwcarman.pawl.store.SavedInstance;
import org.jwcarman.pawl.store.SavedState;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.Storage;
import org.jwcarman.pawl.store.Store;
import tools.jackson.databind.json.JsonMapper;

/**
 * Storage in memory whose contents can be made unreadable. The engine is tested on this, because
 * {@code pawl-test}, which has the one applications use, depends on this module.
 */
final class Shelf implements Storage {

  /** How the tests save things, unless that is what they are about. */
  static final CodecFactory JSON = new JacksonCodecFactory(JsonMapper.builder().build());

  /** Not JSON, so whatever reads it fails, and Jackson's own message quotes it. */
  static final String RUBBISH = "card4111111111111111";

  private Optional<String> retraced = Optional.empty();
  private final Map<String, Books> machines = new HashMap<>();
  private final Set<String> busy = new HashSet<>();
  private final AtomicInteger failingClaims = new AtomicInteger();
  private final AtomicInteger failingTries = new AtomicInteger();
  private final AtomicInteger failingSettlements = new AtomicInteger();
  private final AtomicInteger failingForgets = new AtomicInteger();
  private final Set<byte[]> spoiled = Collections.newSetFromMap(new IdentityHashMap<>());

  /** Each builder is one more server, or the same one restarted: they share what is saved. */
  <S, C, E, T> Supplier<StateMachineBuilder<S, C, E, T>> servers(
      Clock clock, Decider<S, C, E, T> decider) {
    Pawl pawl = Pawl.on(this, JSON).clock(clock);
    return () -> pawl.stateMachine("test", decider);
  }

  @Override
  public synchronized Store open(String stateMachine) {
    return machines.computeIfAbsent(stateMachine, name -> new Books());
  }

  synchronized void spoilTasks() {
    kept().flatMap(kept -> kept.tasks().stream()).forEach(t -> spoiled.add(t.body()));
  }

  synchronized void spoilStates() {
    kept().flatMap(kept -> kept.instance().state().stream()).forEach(s -> spoiled.add(s.body()));
  }

  /** The oldest few of every instance. */
  synchronized void spoilEvents(int oldest) {
    kept()
        .flatMap(kept -> kept.events().stream().limit(oldest))
        .forEach(e -> spoiled.add(e.body()));
  }

  /** Has every task seem to have been saved with this trace. */
  synchronized void retrace(String traceContext) {
    retraced = Optional.of(traceContext);
  }

  synchronized void restore() {
    spoiled.clear();
  }

  /** Has somebody else always be changing these instances. */
  synchronized void keepBusy(Collection<String> instanceIds) {
    busy.addAll(instanceIds);
  }

  /** Has the next few attempts to claim tasks fail, as when a database is away. */
  void failNextClaims(int claims) {
    failingClaims.set(claims);
  }

  /** Has the next few attempts to change an instance without waiting fail. */
  void failNextTries(int tries) {
    failingTries.set(tries);
  }

  /** Has the next few attempts to say what became of a task fail. */
  void failNextSettlements(int settlements) {
    failingSettlements.set(settlements);
  }

  /** Has the next few attempts to forget how tasks ended fail. */
  void failNextForgets(int forgets) {
    failingForgets.set(forgets);
  }

  synchronized void remember(String instanceId, UUID taskId, Ending ending, Instant until) {
    ((Books) open("test"))
        .endings.put(instanceId + "/" + taskId, new Change.Fate.Remembered(ending, until));
  }

  synchronized int remembered() {
    return ((Books) open("test")).endings.size();
  }

  private static void failIfAsked(AtomicInteger left) {
    if (left.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
      throw new IllegalStateException("the shelf is away");
    }
  }

  private Stream<Kept> kept() {
    return machines.values().stream().flatMap(books -> books.instances.values().stream());
  }

  private byte[] read(byte[] body) {
    return spoiled.contains(body) ? RUBBISH.getBytes(StandardCharsets.UTF_8) : body;
  }

  private record Kept(SavedInstance instance, List<SavedEvent> events, List<SavedTask> tasks) {
    static final Kept NOTHING = new Kept(SavedInstance.EMPTY, List.of(), List.of());
  }

  /** Compares and sets, so a change may run more than once. */
  private final class Books implements Store {

    private final Map<String, Kept> instances = new HashMap<>();
    private final Map<String, Change.Fate.Remembered> endings = new HashMap<>();

    private Kept latest(String instanceId) {
      synchronized (Shelf.this) {
        return instances.getOrDefault(instanceId, Kept.NOTHING);
      }
    }

    private SavedInstance seen(SavedInstance instance) {
      synchronized (Shelf.this) {
        return new SavedInstance(
            instance.events(),
            instance
                .state()
                .map(
                    state -> new SavedState(state.revision(), state.events(), read(state.body()))));
      }
    }

    private SavedTask seen(SavedTask task) {
      synchronized (Shelf.this) {
        return copy(task, read(task.body()), task.progress());
      }
    }

    private SavedTask copy(SavedTask task, byte[] body, SavedTask.Progress progress) {
      return new SavedTask(
          task.id(),
          task.position(),
          body,
          task.limits(),
          task.createdAt(),
          task.firstDue(),
          task.deadline(),
          retraced.or(task::traceContext),
          progress);
    }

    @Override
    public SavedInstance load(String instanceId) {
      return seen(latest(instanceId).instance());
    }

    @Override
    public List<SavedTask> tasks(String instanceId) {
      return latest(instanceId).tasks().stream().map(this::seen).toList();
    }

    @Override
    public List<SavedEvent> events(String instanceId, int skip) {
      synchronized (Shelf.this) {
        return latest(instanceId).events().stream()
            .skip(skip)
            .map(event -> new SavedEvent(event.at(), read(event.body())))
            .toList();
      }
    }

    @Override
    public <R> R update(String instanceId, Function<SavedInstance, Change<R>> change) {
      return changed(instanceId, null, (instance, _) -> change.apply(instance));
    }

    @Override
    public <R> R update(
        String instanceId,
        UUID taskId,
        BiFunction<SavedInstance, Optional<SavedTask>, Change<R>> change) {
      failIfAsked(failingSettlements);
      return changed(instanceId, taskId, change);
    }

    @Override
    public <R> Optional<R> tryUpdate(
        String instanceId,
        UUID taskId,
        BiFunction<SavedInstance, Optional<SavedTask>, Change<R>> change) {
      failIfAsked(failingTries);
      synchronized (Shelf.this) {
        if (busy.contains(instanceId)) {
          return Optional.empty();
        }
      }
      return Optional.of(changed(instanceId, taskId, change));
    }

    private <R> R changed(
        String instanceId,
        UUID taskId,
        BiFunction<SavedInstance, Optional<SavedTask>, Change<R>> change) {
      while (true) {
        Kept before = latest(instanceId);
        Optional<SavedTask> task =
            before.tasks().stream().filter(it -> it.id().equals(taskId)).findFirst();
        Change<R> made = change.apply(seen(before.instance()), task.map(this::seen));
        if (made.write().isEmpty() || replaced(instanceId, before, task, made.write().get())) {
          return made.result();
        }
      }
    }

    private boolean replaced(
        String instanceId, Kept before, Optional<SavedTask> answered, Change.Write write) {
      synchronized (Shelf.this) {
        if (latest(instanceId) != before) {
          return false;
        }
        List<SavedEvent> events = new ArrayList<>(before.events());
        events.addAll(write.happened());
        List<SavedTask> tasks = new ArrayList<>(before.tasks());
        write
            .answered()
            .ifPresent(fate -> {
              SavedTask task = answered.orElseThrow();
              settle(tasks, task, fate);
              if (fate instanceof Change.Fate.Remembered memory) {
                endings.put(instanceId + "/" + task.id(), memory);
              }
            });
        tasks.addAll(write.created());
        Optional<SavedState> state = write.state().or(before.instance()::state);
        instances.put(instanceId, new Kept(new SavedInstance(events.size(), state), events, tasks));
        return true;
      }
    }

    private void settle(List<SavedTask> tasks, SavedTask task, Change.Fate fate) {
      switch (fate) {
        case Change.Fate.Over(), Change.Fate.Remembered(_, _) -> tasks.remove(task);
        case Change.Fate.Progressed(var progress) ->
            tasks.set(tasks.indexOf(task), copy(task, task.body(), progress));
      }
    }

    private record Waiting(String instanceId, SavedTask task) {
      Instant at() {
        return task.progress().actionableAt();
      }
    }

    private List<Waiting> waiting() {
      synchronized (Shelf.this) {
        return instances.entrySet().stream()
            .map(entry -> waiting(entry.getKey(), entry.getValue()))
            .flatMap(Collection::stream)
            .sorted(Comparator.comparing(Waiting::at))
            .toList();
      }
    }

    private static List<Waiting> waiting(String instanceId, Kept kept) {
      return kept.tasks().stream().map(task -> new Waiting(instanceId, task)).toList();
    }

    @Override
    public List<Claimed> claim(Instant now, int limit) {
      failIfAsked(failingClaims);
      synchronized (Shelf.this) {
        return due(now)
            .filter(waiting -> !isSpent(waiting.task(), now))
            .limit(limit)
            .map(waiting -> running(waiting, now))
            .toList();
      }
    }

    private Claimed running(Waiting waiting, Instant now) {
      SavedTask task = waiting.task();
      Instant timeout = now.plus(task.limits().attemptTimeout());
      var progress =
          new SavedTask.Progress(
              SavedTask.Status.RUNNING,
              task.progress().attemptsMade() + 1,
              timeout.isBefore(task.deadline()) ? timeout : task.deadline());
      Kept kept = latest(waiting.instanceId());
      List<SavedTask> tasks = new ArrayList<>(kept.tasks());
      settle(tasks, task, new Change.Fate.Progressed(progress));
      instances.put(waiting.instanceId(), new Kept(kept.instance(), kept.events(), tasks));
      return new Claimed(waiting.instanceId(), copy(task, read(task.body()), progress));
    }

    @Override
    public List<Spent> spent(Instant now, int skip, int limit) {
      return due(now)
          .filter(waiting -> isSpent(waiting.task(), now))
          .sorted(Comparator.comparing(waiting -> spentSince(waiting.task(), now)))
          .skip(skip)
          .limit(limit)
          .map(waiting -> new Spent(waiting.instanceId(), waiting.task().id()))
          .toList();
    }

    private Stream<Waiting> due(Instant now) {
      return waiting().stream().filter(waiting -> !waiting.at().isAfter(now));
    }

    private static Instant spentSince(SavedTask task, Instant now) {
      return now.isBefore(task.deadline()) ? task.progress().actionableAt() : task.deadline();
    }

    private static boolean isSpent(SavedTask task, Instant now) {
      return !now.isBefore(task.deadline())
          || task.progress().attemptsMade() >= task.limits().maxAttempts();
    }

    @Override
    public Optional<Ending> ending(String instanceId, UUID taskId, Instant now) {
      synchronized (Shelf.this) {
        return Optional.ofNullable(endings.get(instanceId + "/" + taskId))
            .filter(memory -> memory.until().isAfter(now))
            .map(Change.Fate.Remembered::ending);
      }
    }

    @Override
    public int forget(Instant now, int limit) {
      failIfAsked(failingForgets);
      synchronized (Shelf.this) {
        List<String> old =
            endings.entrySet().stream()
                .filter(entry -> !entry.getValue().until().isAfter(now))
                .map(Map.Entry::getKey)
                .limit(limit)
                .toList();
        old.forEach(endings::remove);
        return old.size();
      }
    }

    @Override
    public Optional<Instant> nextDue(Instant now) {
      return waiting().stream().map(Waiting::at).filter(at -> at.isAfter(now)).findFirst();
    }

    @Override
    public void afterCommit(Runnable action) {
      action.run();
    }
  }
}
