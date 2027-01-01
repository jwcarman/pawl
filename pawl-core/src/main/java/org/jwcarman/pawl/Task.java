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
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.random.RandomGenerator;
import org.jwcarman.codec.Codec;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.SavedTask.Limits;
import org.jwcarman.pawl.store.SavedTask.Progress;
import org.jwcarman.pawl.store.SavedTask.Status;

/**
 * A task that is not over, and all there is to work out about one: when it is due, whether an
 * attempt still counts, and what comes after a failure. What it says of that is a new {@link
 * SavedTask}, for somebody else to save.
 */
record Task<T>(SavedTask saved, Content<T> content) {

  sealed interface Content<T> {

    record Readable<T>(T task) implements Content<T> {}

    /** Perhaps saved by a newer version of the application than this one. */
    record Unreadable<T>(byte[] body, RuntimeException cause) implements Content<T> {

      @Override
      public boolean equals(Object other) {
        return other instanceof Unreadable<?>(var itsBody, var itsCause)
            && Arrays.equals(body, itsBody)
            && cause.equals(itsCause);
      }

      @Override
      public int hashCode() {
        return Objects.hash(Arrays.hashCode(body), cause);
      }

      /** Says how long the body is and not what is in it, which may be private. */
      @Override
      public String toString() {
        return "Unreadable[" + "body=" + body.length + " bytes" + ", " + "cause=" + cause + "]";
      }
    }
  }

  /** One that cannot be read must not stop the others, so this does not fail. */
  static <T> Task<T> read(SavedTask saved, Codec<T> codec) {
    return new Task<>(saved, content(saved.body(), codec));
  }

  private static <T> Content<T> content(byte[] body, Codec<T> codec) {
    try {
      return new Content.Readable<>(Trouble.contain(() -> codec.decode(body)));
    } catch (RuntimeException e) {
      return new Content.Unreadable<>(body, e);
    }
  }

  /**
   * One to add.
   *
   * @param position its place among the tasks of the same step
   * @param policy fixed from now on. Its total timeout becomes the deadline.
   * @param trace the trace that asked for it, if anybody is tracing
   */
  static SavedTask create(
      String instanceId,
      int position,
      byte[] body,
      Decision.When when,
      TaskPolicy policy,
      Instant now,
      Optional<String> trace) {
    Instant due = due(when, now);
    return new SavedTask(
        UUID.randomUUID(),
        instanceId,
        position,
        body,
        new Limits(
            policy.maxAttempts(),
            // No attempt may outlive the task, so a longer one than that means nothing.
            shorter(policy.attemptTimeout(), policy.totalTimeout()),
            policy.backoff()),
        now,
        due,
        due.plus(policy.totalTimeout()),
        trace,
        new Progress(Status.PENDING, 0, due));
  }

  private static Instant due(Decision.When when, Instant now) {
    return switch (when) {
      case Decision.When.Immediate() -> now;
      case Decision.When.After(Duration delay) -> now.plus(delay).truncatedTo(ChronoUnit.MILLIS);
      case Decision.When.At(Instant moment) ->
          moment.isBefore(now) ? now : moment.truncatedTo(ChronoUnit.MILLIS);
    };
  }

  private static Duration shorter(Duration one, Duration other) {
    return one.compareTo(other) < 0 ? one : other;
  }

  UUID id() {
    return saved.id();
  }

  String instanceId() {
    return saved.instanceId();
  }

  Status status() {
    return saved.progress().status();
  }

  int attemptsMade() {
    return saved.progress().attemptsMade();
  }

  int maxAttempts() {
    return saved.limits().maxAttempts();
  }

  /** What is to be done. Empty when it cannot be read. */
  Optional<T> known() {
    return switch (content) {
      case Content.Readable<T>(T task) -> Optional.of(task);
      case Content.Unreadable<T> _ -> Optional.empty();
    };
  }

  /** Whether the state machine asked for it to be done later, and not at once. */
  boolean isPutOff() {
    return saved.firstDue().isAfter(saved.createdAt());
  }

  boolean isExpired(Instant now) {
    return !now.isBefore(saved.deadline());
  }

  boolean hasAttemptsLeft() {
    return attemptsMade() < maxAttempts();
  }

  /** Whether it is time to act on it, and there is no attempt left to make. */
  boolean isSpent(Instant now) {
    return !saved.progress().actionableAt().isAfter(now) && (isExpired(now) || !hasAttemptsLeft());
  }

  /** False when {@code attempt} outlived its timeout and another has been made since. */
  boolean isStillRunning(Task<T> attempt) {
    return status() == Status.RUNNING && attemptsMade() == attempt.attemptsMade();
  }

  TaskContext context() {
    return new TaskContext(instanceId(), id().toString(), attemptsMade(), saved.deadline());
  }

  SavedTask awaitingReply() {
    return progressed(Status.AWAITING_REPLY, attemptsMade(), saved.deadline());
  }

  /** Empty if it is not to be tried again. */
  Optional<SavedTask> retried(Instant now, RandomGenerator random) {
    Instant next = now.plus(saved.limits().backoff().pauseAfter(attemptsMade(), random));
    return Optional.of(next)
        .filter(_ -> hasAttemptsLeft())
        .filter(at -> at.isBefore(saved.deadline()))
        .map(at -> progressed(Status.PENDING, attemptsMade(), at));
  }

  /** As if it had not been claimed. */
  Task<T> unclaimed(Instant now) {
    return new Task<>(progressed(Status.PENDING, attemptsMade() - 1, now), content);
  }

  /** The same, but not to be looked at until {@code later}, or its deadline if that is sooner. */
  SavedTask leftUntil(Instant later, Instant now) {
    boolean wait = isExpired(now) || later.isBefore(saved.deadline());
    return progressed(status(), attemptsMade(), wait ? later : saved.deadline());
  }

  private SavedTask progressed(Status status, int attempts, Instant at) {
    return saved.with(new Progress(status, attempts, at));
  }

  /** What to call it in a log, which must not say what is in it. */
  String describe() {
    return known().map(task -> task.getClass().getSimpleName()).orElse("unreadable task")
        + " "
        + id();
  }
}
