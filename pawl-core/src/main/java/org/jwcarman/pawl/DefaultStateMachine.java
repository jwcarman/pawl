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

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.jwcarman.pawl.store.Current;
import org.jwcarman.pawl.store.EventStore;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.SavedTask.Status;
import org.jwcarman.pawl.store.TaskStore;

/** What an application uses. Everything here runs on the caller's own thread. */
final class DefaultStateMachine<S, C, E> implements StateMachine<S, C, E> {

  private final Stepper<S, C, E, ?> stepper;
  private final EventStore<S, E> eventStore;
  private final TaskStore taskStore;
  private final Duration remembering;
  private final Observations observations;

  DefaultStateMachine(
      Stepper<S, C, E, ?> stepper,
      EventStore<S, E> eventStore,
      TaskStore taskStore,
      Duration remembering,
      Observations observations) {
    this.stepper = stepper;
    this.eventStore = eventStore;
    this.taskStore = taskStore;
    this.remembering = remembering;
    this.observations = observations;
  }

  @Override
  public TellOutcome<S, E> tell(String instanceId, C command) {
    Ids.requireValid("an instance's id", instanceId);
    return observations.tell(
        instanceId,
        trace ->
            stepper.withLock(
                instanceId, current -> stepper.step(current, command, stepper.now(), trace)),
        TellOutcome.Accepted.class::isInstance);
  }

  @Override
  public ReplyOutcome<S, E> reply(String instanceId, String taskId, C command) {
    // The database may not even take an instance id that is not valid.
    return parsed(taskId)
        .filter(_ -> Ids.isValid(instanceId))
        .map(id -> reply(instanceId, id, command))
        .orElseGet(ReplyOutcome.NotWaiting::new);
  }

  /** Empty for anything that is not an id, because it may have come from anybody. */
  private static Optional<UUID> parsed(String taskId) {
    try {
      return Optional.of(UUID.fromString(taskId));
    } catch (IllegalArgumentException _) {
      return Optional.empty();
    }
  }

  private ReplyOutcome<S, E> reply(String instanceId, UUID taskId, C command) {
    return observations.reply(
        instanceId,
        taskId,
        () -> taskStore.find(instanceId, taskId).flatMap(SavedTask::traceContext),
        trace ->
            // Without one there is no need to lock the instance, whose id may be anybody's guess.
            taskStore
                .find(instanceId, taskId)
                .flatMap(_ -> answerLocked(instanceId, taskId, command, trace))
                .orElseGet(ReplyOutcome.NotWaiting::new),
        ReplyOutcome.Accepted.class::isInstance);
  }

  /** Empty if the task was over by the time its instance could be locked. */
  private Optional<ReplyOutcome<S, E>> answerLocked(
      String instanceId, UUID taskId, C command, Optional<String> trace) {
    return stepper.withLock(
        instanceId,
        current ->
            taskStore.lock(instanceId, taskId).map(task -> answer(current, task, command, trace)));
  }

  private ReplyOutcome<S, E> answer(
      Current<S> current, SavedTask task, C command, Optional<String> trace) {
    Instant now = stepper.now();
    boolean late = !now.isBefore(task.deadline());
    return switch (task.progress().status()) {
      case ANSWERED ->
          late
              ? new ReplyOutcome.NotWaiting<>()
              : new ReplyOutcome.AlreadyAnswered<>(current.state());
      case EXPIRED ->
          late ? new ReplyOutcome.NotWaiting<>() : new ReplyOutcome.Expired<>(current.state());
      case PENDING, RUNNING, AWAITING_REPLY -> {
        ReplyOutcome<S, E> outcome = answerOpen(current, task, late, command, now, trace);
        if (!(outcome instanceof ReplyOutcome.Accepted)) {
          stepper.wakeIfDue(task);
        }
        yield outcome;
      }
    };
  }

  private ReplyOutcome<S, E> answerOpen(
      Current<S> current,
      SavedTask task,
      boolean late,
      C command,
      Instant now,
      Optional<String> trace) {
    // Any attempt may have asked the question, whether it is still running or has since failed.
    if (task.progress().attemptsMade() == 0 || (late && !remembering.isPositive())) {
      return new ReplyOutcome.NotWaiting<>();
    }
    return late
        ? new ReplyOutcome.Expired<>(current.state())
        : accept(current, task, command, now, trace);
  }

  private ReplyOutcome<S, E> accept(
      Current<S> current, SavedTask task, C command, Instant now, Optional<String> trace) {
    return switch (stepper.step(current, command, now, trace)) {
      case TellOutcome.Ignored<S, E>(S state) -> new ReplyOutcome.Ignored<>(state);
      case TellOutcome.Accepted<S, E>(S state, List<Recorded<E>> events) -> {
        if (remembering.isPositive()) {
          taskStore.save(task.over(Status.ANSWERED, now.plus(remembering)));
        } else {
          taskStore.remove(task);
        }
        yield new ReplyOutcome.Accepted<>(state, events);
      }
    };
  }

  @Override
  public S state(String instanceId) {
    return eventStore.current(instanceId).state();
  }

  @Override
  public List<Recorded<E>> history(String instanceId) {
    return eventStore.history(instanceId);
  }
}
