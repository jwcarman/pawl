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

import java.time.Clock;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import org.jwcarman.pawl.store.Backend;
import org.jwcarman.pawl.store.Current;
import org.jwcarman.pawl.store.EventStore;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.TaskStore;

/**
 * Takes the one kind of step there is: asks the rules what a command means, then gives the events
 * to one store and the tasks to the other. Whatever brings a command, it ends up here.
 */
final class Stepper<S, C, E, T> {

  private final Decider<S, C, E, T> decider;
  private final TaskHandler<T, C> handler;
  private final Backend backend;
  private final EventStore<S, E> eventStore;
  private final TaskStore taskStore;
  private final TaskCodec<T> tasks;
  private final Clock clock;
  private final List<Runnable> listeners = new CopyOnWriteArrayList<>();

  Stepper(
      Decider<S, C, E, T> decider,
      TaskHandler<T, C> handler,
      Backend backend,
      EventStore<S, E> eventStore,
      TaskStore taskStore,
      TaskCodec<T> tasks,
      Clock clock) {
    this.decider = decider;
    this.handler = handler;
    this.backend = backend;
    this.eventStore = eventStore;
    this.taskStore = taskStore;
    this.tasks = tasks;
    this.clock = clock;
  }

  /** Milliseconds, because that is all some databases keep. */
  Instant now() {
    return clock.instant().truncatedTo(ChronoUnit.MILLIS);
  }

  /** Does {@code work} in one transaction, while nobody else can change the instance. */
  <R> R withLock(String instanceId, Function<Current<S>, R> work) {
    return backend.inTransaction(() -> work.apply(eventStore.lock(instanceId)));
  }

  /**
   * Gives an instance a command. It must be locked.
   *
   * @param trace to save with any task this creates
   */
  TellOutcome<S, E> step(Current<S> current, C command, Instant now, Optional<String> trace) {
    Decision<E, T> decision = decider.decide(current.state(), command, now);
    if (decision.ignored()) {
      return new TellOutcome.Ignored<>(current.state());
    }
    List<SavedTask> created = created(current.instanceId(), decision.tasks(), now, trace);
    Current<S> next = eventStore.append(current, decision.events(), now);
    if (!created.isEmpty()) {
      taskStore.add(created);
      created.stream()
          .map(task -> task.progress().actionableAt())
          .min(Instant::compareTo)
          .ifPresent(this::wakeIfDue);
    }
    return new TellOutcome.Accepted<>(
        next.state(), recorded(current.version(), decision.events(), now));
  }

  private List<SavedTask> created(
      String instanceId, List<Decision.Planned<T>> planned, Instant now, Optional<String> trace) {
    List<SavedTask> created = new ArrayList<>();
    for (Decision.Planned<T> plan : planned) {
      UUID id = UUID.randomUUID();
      created.add(
          Task.create(
              id,
              instanceId,
              created.size(),
              tasks.encode(instanceId, id, plan.task()),
              plan.when(),
              handler.policyFor(plan.task()),
              now,
              trace));
    }
    return created;
  }

  private static <E> List<Recorded<E>> recorded(int before, List<E> events, Instant now) {
    List<Recorded<E>> recorded = new ArrayList<>();
    for (E event : events) {
      recorded.add(new Recorded<>(before + recorded.size() + 1, now, event));
    }
    return recorded;
  }

  /**
   * As {@link #wakeIfDue(Instant)}, for a task that was locked and is still open. Somebody who
   * looked for work meanwhile will have passed over it.
   */
  void wakeIfDue(SavedTask passedOver) {
    wakeIfDue(passedOver.progress().actionableAt());
  }

  /** Once committed, has the listeners told if there is something to do by then. */
  void wakeIfDue(Instant due) {
    // Asked then and not now, because a caller may take its time to commit.
    backend.afterCommit(() -> {
      if (!due.isAfter(now())) {
        listeners.forEach(Runnable::run);
      }
    });
  }

  /** Has {@code listener} told whenever a commit may have left something to do. */
  void onWork(Runnable listener) {
    listeners.add(listener);
  }

  void offWork(Runnable listener) {
    listeners.remove(listener);
  }
}
