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
import java.util.Optional;
import java.util.function.BooleanSupplier;
import org.jwcarman.codec.BoundCodecFactory;
import org.jwcarman.codec.Codec;
import org.jwcarman.pawl.store.EventStore;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.SavedTask.Status;
import org.jwcarman.pawl.store.TaskStore;

/** A state machine with no worker, whose tasks are performed when a test says so. */
record TestableMachine<S, C, E, T>(
    String name,
    StateMachine<S, C, E> machine,
    Projection<S, E> projection,
    Stepper<S, C, E, T> stepper,
    TaskRunner<S, C, E, T> runner,
    EventStore<S, E> eventStore,
    TaskStore taskStore,
    BoundCodecFactory<Saved.Snapshot, S> states,
    TaskCodec<T> tasks)
    implements TestableStateMachine<S, C, E> {

  @Override
  public TellOutcome<S, E> tell(String instanceId, C command) {
    return machine.tell(instanceId, command);
  }

  @Override
  public ReplyOutcome<S, E> reply(String instanceId, String taskId, C command) {
    return machine.reply(instanceId, taskId, command);
  }

  @Override
  public S state(String instanceId) {
    return machine.state(instanceId);
  }

  @Override
  public List<Recorded<E>> history(String instanceId) {
    return machine.history(instanceId);
  }

  @Override
  public void runDue() {
    List<RuntimeException> failures = new ArrayList<>();
    boolean progress = true;
    while (progress) {
      progress =
          runner.eachSpent(() -> false, spent -> succeeds(() -> runner.giveUp(spent), failures));
      // All of them first, so that what one leads to waits its turn behind the others.
      for (Task<T> claimed : runner.claim(TaskRunner.PAGE)) {
        succeeds(() -> performOrFail(claimed), failures);
        progress = true;
      }
    }
    try {
      runner.forget(() -> false);
    } catch (RuntimeException e) {
      failures.add(e);
    }
    if (!failures.isEmpty()) {
      RuntimeException first = failures.getFirst();
      failures.stream().skip(1).filter(e -> e != first).forEach(first::addSuppressed);
      throw first;
    }
  }

  /** Does {@code work}, which says whether it changed anything. A failure is kept for later. */
  private static boolean succeeds(BooleanSupplier work, List<RuntimeException> failures) {
    try {
      return work.getAsBoolean();
    } catch (RuntimeException e) {
      failures.add(e);
      return false;
    }
  }

  private boolean performOrFail(Task<T> claimed) {
    Optional<RuntimeException> obstacle = runner.obstacleTo(claimed);
    if (obstacle.isPresent()) {
      runner.handBack(claimed, obstacle.get());
      // To be expected while a newer version is being deployed. Anything else is worth hearing of.
      if (!Trouble.isUnreadable(obstacle.get())) {
        throw obstacle.get();
      }
    } else {
      runner.perform(claimed);
    }
    return true;
  }

  @Override
  public Optional<Instant> nextDue() {
    return taskStore.nextDue(stepper.now());
  }

  @Override
  public List<Object> openTasks(String instanceId) {
    return taskStore.open(instanceId).stream()
        .<Object>flatMap(saved -> tasks.read(saved).known().stream())
        .toList();
  }

  @Override
  public Map<String, Object> awaitingReply(String instanceId) {
    Map<String, Object> waiting = new LinkedHashMap<>();
    for (SavedTask saved : taskStore.open(instanceId)) {
      if (saved.progress().status() == Status.AWAITING_REPLY) {
        tasks.read(saved).known().ifPresent(task -> waiting.put(saved.id().toString(), task));
      }
    }
    return waiting;
  }

  @Override
  public void recordEvents(String instanceId, List<? extends E> events) {
    Ids.requireValid("an instance's id", instanceId);
    stepper.withLock(instanceId, current -> eventStore.append(current, events, stepper.now()));
  }

  @Override
  public void verify(String instanceId) {
    S replayed = projection.initial(instanceId);
    requireReadable(instanceId, 0, replayed);
    for (Recorded<E> recorded : history(instanceId)) {
      replayed = projection.apply(replayed, recorded.event());
      requireReadable(instanceId, recorded.version(), replayed);
    }
    S state = state(instanceId);
    if (!replayed.equals(state)) {
      throw new AssertionError(
          "applying the events again leads to " + replayed + ", but the state is " + state);
    }
  }

  private void requireReadable(String instanceId, int version, S state) {
    Codec<S> codec = states.create(new Saved.Snapshot(name, instanceId, version));
    new CheckedCodec<>("states", codec).encode(state);
  }
}
