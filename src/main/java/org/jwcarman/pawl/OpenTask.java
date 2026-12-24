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
import java.util.Optional;
import java.util.UUID;

/**
 * A task that is not over.
 *
 * @param id random. Also what the application knows the task by.
 * @param position its place among the tasks saved by the same step
 * @param policy fixed when it was saved, like everything above {@code status}
 * @param actionableAt when to look at it again: to start it, to presume an attempt lost, or to
 *     abandon it
 */
record OpenTask<T>(
    UUID id,
    String instanceId,
    int position,
    Content<T> content,
    Limits policy,
    Instant createdAt,
    Instant deadline,
    Status status,
    int attemptsMade,
    Instant actionableAt) {

  enum Status {
    PENDING,
    RUNNING,
    AWAITING_REPLY
  }

  /** A policy whose total timeout has become the deadline. */
  record Limits(int maxAttempts, Duration attemptTimeout, Backoff backoff) {}

  sealed interface Content<T> {
    record Readable<T>(T task) implements Content<T> {}

    /** Perhaps saved by a newer version of the application than this one. */
    record Unreadable<T>(byte[] body, Exception cause) implements Content<T> {}
  }

  static <T> OpenTask<T> create(
      String instanceId, int position, T task, TaskPolicy policy, Instant now, Instant due) {
    return new OpenTask<>(
        UUID.randomUUID(),
        instanceId,
        position,
        new Content.Readable<>(task),
        new Limits(policy.maxAttempts(), policy.attemptTimeout(), policy.backoff()),
        now,
        due.plus(policy.totalTimeout()),
        Status.PENDING,
        0,
        due);
  }

  Optional<T> task() {
    return content instanceof Content.Readable<T>(T task) ? Optional.of(task) : Optional.empty();
  }

  OpenTask<T> now(Status next, int attempts, Instant at) {
    return new OpenTask<>(
        id, instanceId, position, content, policy, createdAt, deadline, next, attempts, at);
  }

  /** What to call it in a log, which must not say what is in it. */
  String describe() {
    return task().map(task -> task.getClass().getSimpleName()).orElse("unreadable task") + " " + id;
  }
}
