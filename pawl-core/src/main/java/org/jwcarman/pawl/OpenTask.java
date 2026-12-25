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
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.jwcarman.pawl.store.SavedTask.Limits;
import org.jwcarman.pawl.store.SavedTask.Progress;
import org.jwcarman.pawl.store.SavedTask.Status;

/**
 * A task that is not over.
 *
 * @param id random. Also what the application knows the task by.
 * @param position its place among the tasks saved by the same step
 * @param policy fixed when it was saved, like everything but {@code progress}. Its total timeout
 *     has become the deadline.
 * @param firstDue when it was first to be performed
 * @param traceContext the trace that asked for it, if anybody was tracing
 */
record OpenTask<T>(
    UUID id,
    String instanceId,
    int position,
    Content<T> content,
    Limits policy,
    Instant createdAt,
    Instant firstDue,
    Instant deadline,
    Optional<String> traceContext,
    Progress progress) {

  sealed interface Content<T> {
    /** Empty when it cannot be read. */
    Optional<T> known();

    record Readable<T>(T task) implements Content<T> {
      @Override
      public Optional<T> known() {
        return Optional.of(task);
      }
    }

    /** Perhaps saved by a newer version of the application than this one. */
    record Unreadable<T>(byte[] body, RuntimeException cause) implements Content<T> {

      @Override
      public Optional<T> known() {
        return Optional.empty();
      }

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

  static <T> OpenTask<T> create(
      String instanceId,
      int position,
      T task,
      TaskPolicy policy,
      Instant now,
      Instant due,
      Optional<String> traceContext) {
    return new OpenTask<>(
        UUID.randomUUID(),
        instanceId,
        position,
        new Content.Readable<>(task),
        new Limits(
            policy.maxAttempts(),
            // No attempt may outlive the task, so a longer one than that means nothing.
            shorter(policy.attemptTimeout(), policy.totalTimeout()),
            policy.backoff()),
        now,
        due,
        due.plus(policy.totalTimeout()),
        traceContext,
        new Progress(Status.PENDING, 0, due));
  }

  private static Duration shorter(Duration one, Duration other) {
    return one.compareTo(other) < 0 ? one : other;
  }

  Optional<T> task() {
    return content.known();
  }

  /** Whether the state machine asked for it to be done later, and not at once. */
  boolean isPutOff() {
    return firstDue.isAfter(createdAt);
  }

  Status status() {
    return progress.status();
  }

  int attemptsMade() {
    return progress.attemptsMade();
  }

  Instant actionableAt() {
    return progress.actionableAt();
  }

  OpenTask<T> now(Status next, int attempts, Instant at) {
    return new OpenTask<>(
        id,
        instanceId,
        position,
        content,
        policy,
        createdAt,
        firstDue,
        deadline,
        traceContext,
        new Progress(next, attempts, at));
  }

  /** What to call it in a log, which must not say what is in it. */
  String describe() {
    return task().map(task -> task.getClass().getSimpleName()).orElse("unreadable task") + " " + id;
  }
}
