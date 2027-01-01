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

import io.micrometer.observation.Observation;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.codec.TransientCodecException;
import org.jwcarman.codec.UnsupportedFormatException;
import org.jwcarman.pawl.Task.Content;
import org.jwcarman.pawl.store.Backend;
import org.jwcarman.pawl.store.Current;
import org.jwcarman.pawl.store.EventStore;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.SavedTask.Status;
import org.jwcarman.pawl.store.TaskStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Performs the tasks of one state machine, at least once each, and sees to what comes of them.
 *
 * <p>Owns no threads. Several, here and on other servers, may work from one store.
 */
final class TaskRunner<S, C, E, T> {

  static final int PAGE = 100;

  /** Enough to keep up, and few enough that no one statement is long. */
  private static final int FORGOTTEN_AT_ONCE = 1_000;

  /** Long enough for a newer version of the application to be deployed and take the task. */
  private static final Duration LOOK_AGAIN = Duration.ofMinutes(1);

  private static final Logger LOG = LoggerFactory.getLogger(TaskRunner.class);

  private final String name;
  private final Stepper<S, C, E, T> stepper;
  private final TaskHandler<T, C> handler;
  private final Backend backend;
  private final EventStore<S, E> eventStore;
  private final TaskStore taskStore;
  private final Codec<T> tasks;
  private final Duration remembering;
  private final RandomGenerator random;
  private final Observations observations;

  TaskRunner(
      String name,
      Stepper<S, C, E, T> stepper,
      TaskHandler<T, C> handler,
      Backend backend,
      EventStore<S, E> eventStore,
      TaskStore taskStore,
      Codec<T> tasks,
      Duration remembering,
      RandomGenerator random,
      Observations observations) {
    this.name = name;
    this.stepper = stepper;
    this.handler = handler;
    this.backend = backend;
    this.eventStore = eventStore;
    this.taskStore = taskStore;
    this.tasks = tasks;
    this.remembering = remembering;
    this.random = random;
    this.observations = observations;
  }

  void onWork(Runnable listener) {
    stepper.onWork(listener);
  }

  void offWork(Runnable listener) {
    stepper.offWork(listener);
  }

  /**
   * Takes due tasks for the caller to {@link #perform}, unless there is an {@link #obstacleTo} it.
   */
  List<Task<T>> claim(int limit) {
    return taskStore.claim(stepper.now(), Math.min(limit, PAGE)).stream()
        .map(saved -> Task.read(saved, tasks))
        .toList();
  }

  /** How long a claimed task has before it is presumed lost. */
  Duration timeLeft(Task<T> claimed) {
    return Duration.between(stepper.now(), claimed.saved().progress().actionableAt());
  }

  /**
   * What stops this server from performing a claimed task, if anything does. Asked before the work
   * and not after it, when it would be too late to leave it to somebody else.
   */
  Optional<RuntimeException> obstacleTo(Task<T> claimed) {
    if (claimed.content() instanceof Content.Unreadable<T>(_, RuntimeException cause)) {
      return Optional.of(cause);
    }
    try {
      Trouble.contain(() -> eventStore.current(claimed.instanceId()));
      return Optional.empty();
    } catch (RuntimeException e) {
      return Optional.of(e);
    }
  }

  /** Leaves a claimed task for a server that can perform it, as if it had not been claimed. */
  void handBack(Task<T> claimed, RuntimeException obstacle) {
    changing(claimed, (task, now) -> lookAgain(task.unclaimed(now), now, obstacle));
  }

  /** One attempt at a claimed task. */
  void perform(Task<T> claimed) {
    observe(claimed, attempt -> attempt(claimed, attempt).run());
  }

  /** Observes {@code work}, which is to make an attempt and to save what it came to. */
  void observe(Task<T> claimed, Consumer<Observation> work) {
    observations.attempt(claimed, work);
  }

  /**
   * Makes one attempt at a claimed task. What it came to is saved when the result is run.
   *
   * @param observation told what it came to
   */
  Runnable attempt(Task<T> claimed, Observation observation) {
    TaskOutcome<C> outcome;
    try {
      outcome =
          Objects.requireNonNull(
              handler.perform(claimed.known().orElseThrow(), claimed.context()),
              "an attempt must come to something");
    } catch (Exception e) {
      Observations.failed(observation, e);
      return () -> failed(claimed, e);
    }
    Observations.cameTo(observation, outcome);
    return () -> performed(claimed, outcome);
  }

  /**
   * Saves what an attempt came to. A command it has for the state machine is observed like any
   * other, so that what the command asks for is seen to come from it.
   */
  private void performed(Task<T> attempt, TaskOutcome<C> outcome) {
    outcome
        .command()
        .ifPresentOrElse(
            command ->
                observations.tell(
                    attempt.instanceId(),
                    trace ->
                        stepper.withLock(
                            attempt.instanceId(),
                            current ->
                                settled(attempt, outcome)
                                    && isAccepted(
                                        stepper.step(current, command, stepper.now(), trace))),
                    Boolean::booleanValue),
            () -> backend.inTransaction(() -> settled(attempt, outcome)));
  }

  private static boolean isAccepted(TellOutcome<?, ?> outcome) {
    return outcome instanceof TellOutcome.Accepted;
  }

  /**
   * Saves what becomes of a task after an attempt at it. False if the attempt no longer counts.
   *
   * <p>The first answer wins, whichever attempt it comes from: it is known, and a later attempt may
   * never have one. Waiting for a reply is not an answer, so only the latest attempt can do that.
   */
  private boolean settled(Task<T> attempt, TaskOutcome<C> outcome) {
    Optional<Task<T>> task = locked(attempt.saved());
    return switch (outcome) {
      case TaskOutcome.Finished<C> _ -> {
        task.ifPresentOrElse(open -> taskStore.remove(open.saved()), () -> noteUnused(attempt));
        yield task.isPresent();
      }
      case TaskOutcome.AwaitingReply<C> _ -> {
        Optional<Task<T>> latest = task.filter(open -> open.isStillRunning(attempt));
        latest.ifPresentOrElse(
            open -> taskStore.save(open.awaitingReply()),
            () -> task.map(Task::saved).ifPresent(stepper::wakeIfDue));
        yield latest.isPresent();
      }
    };
  }

  private void noteUnused(Task<T> attempt) {
    backend.afterCommit(() ->
        LOG.warn(
            "attempt {} at {} of {}/{} finished after the task was over, so its answer was"
                + " not used; the work may have been done twice",
            attempt.attemptsMade(),
            attempt.describe(),
            name,
            attempt.instanceId()));
  }

  /** Saves that an attempt had no answer: it is tried again later, or abandoned. */
  void failed(Task<T> attempt, Exception cause) {
    attempt
        .retried(stepper.now(), random)
        .ifPresentOrElse(
            next -> changing(attempt, (_, _) -> tryAgain(attempt, next, cause)),
            () ->
                stepper.withLock(
                    attempt.instanceId(),
                    current -> {
                      changing(
                          attempt,
                          (task, now) ->
                              abandon(
                                  task,
                                  current,
                                  new AbandonedTask.Failed<>(attempt.known().orElseThrow(), cause),
                                  now));
                      return current;
                    }));
  }

  private void tryAgain(Task<T> attempt, SavedTask next, Exception cause) {
    Instant due = next.progress().actionableAt();
    taskStore.save(next);
    backend.afterCommit(() ->
        LOG.warn(
            "attempt {} of {} at {} failed for {}/{}; trying again at {}",
            attempt.attemptsMade(),
            attempt.maxAttempts(),
            attempt.describe(),
            name,
            attempt.instanceId(),
            due,
            Trouble.loggable(cause)));
    stepper.wakeIfDue(due);
  }

  /**
   * Finds tasks with no attempt left to make, for as long as dealing with them changes anything.
   *
   * @param enough asked before each one. Stops for good when it says so.
   * @param settle says whether anything changed, so that what is found has moved up
   * @return whether anything did
   */
  boolean eachSpent(BooleanSupplier enough, Predicate<SavedTask> settle) {
    boolean ever = false;
    int skip = 0;
    while (true) {
      List<SavedTask> page = spent(skip);
      boolean progress = false;
      for (SavedTask spent : page) {
        if (enough.getAsBoolean()) {
          return ever;
        }
        progress |= settle.test(spent);
      }
      ever |= progress;
      if (progress) {
        skip = 0;
      } else if (page.size() == PAGE) {
        skip += PAGE;
      } else {
        return ever;
      }
    }
  }

  /** A page of committed tasks with no attempt left to make. */
  List<SavedTask> spent(int skip) {
    return taskStore.spent(stepper.now(), skip, PAGE);
  }

  /**
   * Gives up on a {@link #spent} task, unless somebody else has its instance. Says whether anything
   * was written.
   */
  boolean giveUp(SavedTask spent) {
    return backend.inTransaction(() -> {
      Optional<Current<S>> free;
      // Before saying it is abandoned, or there would be nobody who could be told.
      try {
        free = eventStore.tryLock(spent.instanceId());
      } catch (InvalidPayloadException | UnsupportedFormatException | TransientCodecException e) {
        return ifSpent(spent, (task, now) -> lookAgain(task, now, e));
      }
      return free.map(current -> ifSpent(spent, (task, now) -> giveUp(task, current, now)))
          .orElse(false);
    });
  }

  private boolean ifSpent(SavedTask spent, BiConsumer<Task<T>, Instant> change) {
    Instant now = stepper.now();
    Optional<Task<T>> task = locked(spent).filter(open -> open.isSpent(now));
    task.ifPresent(open -> change.accept(open, now));
    return task.isPresent();
  }

  /** As {@link #giveUp(SavedTask)}, but if that fails, leaves the task for a minute. */
  boolean giveUpOrPutOff(SavedTask spent) {
    try {
      return Trouble.contain(() -> giveUp(spent));
    } catch (RuntimeException e) {
      // Or whatever failed would be tried on every pass, by every server, for as long as it fails.
      Trouble.report(LOG, "deal with", spent.id(), "leaving it for " + LOOK_AGAIN, e);
      return backend.inTransaction(() -> {
        Instant now = stepper.now();
        // Unless an attempt thought lost has ended meanwhile.
        Optional<Task<T>> task = locked(spent).filter(open -> open.isSpent(now));
        task.ifPresent(open -> taskStore.save(open.leftUntil(now.plus(LOOK_AGAIN), now)));
        return task.isPresent();
      });
    }
  }

  /**
   * Makes a change to a task, unless the attempt at it no longer counts. If it may change the
   * instance too, that must be locked already: whoever locks both starts with the instance.
   */
  private void changing(Task<T> attempt, BiConsumer<Task<T>, Instant> change) {
    backend.inTransaction(() -> {
      Optional<Task<T>> task = locked(attempt.saved());
      task.filter(open -> open.isStillRunning(attempt))
          .ifPresentOrElse(
              open -> change.accept(open, stepper.now()),
              () -> task.map(Task::saved).ifPresent(stepper::wakeIfDue));
      return task;
    });
  }

  private void giveUp(Task<T> task, Current<S> current, Instant now) {
    if (task.content() instanceof Content.Unreadable<T>(_, var cause)
        && (!task.isExpired(now) || cause instanceof TransientCodecException)) {
      lookAgain(task, now, cause);
      return;
    }
    abandon(
        task,
        current,
        task.isExpired(now) ? expired(task) : new AbandonedTask.Lost<>(task.known().orElseThrow()),
        now);
  }

  private AbandonedTask<T> expired(Task<T> task) {
    return switch (task.content()) {
      case Content.Readable<T>(T readable) -> new AbandonedTask.Expired<>(readable);
      case Content.Unreadable<T>(byte[] body, RuntimeException cause) ->
          new AbandonedTask.Unreadable<>(body, cause);
    };
  }

  private void abandon(Task<T> task, Current<S> current, AbandonedTask<T> abandoned, Instant now) {
    // For whoever replies after this.
    if (remembering.isPositive() && task.status() == Status.AWAITING_REPLY) {
      taskStore.save(task.saved().over(Status.EXPIRED, now.plus(remembering)));
    } else {
      taskStore.remove(task.saved());
    }
    backend.afterCommit(() -> noteAbandoned(task, abandoned));
    handler
        .onAbandoned(abandoned, task.context())
        .ifPresent(command -> stepper.step(current, command, now, task.saved().traceContext()));
  }

  private void noteAbandoned(Task<T> task, AbandonedTask<T> abandoned) {
    observations.abandoned(task, abandoned);
    LOG.atWarn()
        .setCause(
            abandoned instanceof AbandonedTask.Failed<T> failed
                ? Trouble.loggable(failed.cause())
                : null)
        .log(
            "abandoned {} of {}/{} after {} attempts: {}",
            task.describe(),
            name,
            task.instanceId(),
            task.attemptsMade(),
            abandoned.getClass().getSimpleName());
  }

  /** Leaves a task for a version of the application that can do what this one cannot. */
  private void lookAgain(Task<T> task, Instant now, RuntimeException obstacle) {
    SavedTask later = task.leftUntil(now.plus(LOOK_AGAIN), now);
    taskStore.save(later);
    backend.afterCommit(() ->
        LOG.error(
            "leaving task {} of {}/{} alone, because this server could not read it or its"
                + " instance; looking again at {}",
            task.id(),
            name,
            task.instanceId(),
            later.progress().actionableAt(),
            Trouble.loggable(obstacle)));
  }

  /**
   * Forgets how tasks ended, where that has been remembered for long enough. Even if this state
   * machine remembers nothing now, because it may have once.
   *
   * @param enough asked between one lot and the next. Stops when it says so.
   */
  void forget(BooleanSupplier enough) {
    while (taskStore.forget(stepper.now(), FORGOTTEN_AT_ONCE) == FORGOTTEN_AT_ONCE) {
      if (enough.getAsBoolean()) {
        return;
      }
    }
  }

  /** The task as it now is. Empty if it is over. */
  private Optional<Task<T>> locked(SavedTask task) {
    return taskStore
        .lock(task.instanceId(), task.id())
        .filter(saved -> !saved.progress().status().isOver())
        .map(saved -> Task.read(saved, tasks));
  }
}
