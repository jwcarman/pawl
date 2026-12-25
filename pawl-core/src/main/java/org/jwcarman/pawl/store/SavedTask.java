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
package org.jwcarman.pawl.store;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import org.jwcarman.pawl.Backoff;

/**
 * A task that is not over. Only its progress ever changes.
 *
 * @param id different for every task, in any instance
 * @param position its place among the tasks created by the same step
 * @param traceParent the trace that asked for it, as the {@code traceparent} of W3C Trace Context.
 *     Empty if nobody was tracing.
 */
public record SavedTask(
    UUID id,
    int position,
    byte[] body,
    Limits limits,
    Instant createdAt,
    Instant deadline,
    Optional<String> traceParent,
    Progress progress) {

  @Override
  public boolean equals(Object other) {
    return other
            instanceof
            SavedTask(
                var itsId,
                var itsPosition,
                var itsBody,
                var itsLimits,
                var itsCreatedAt,
                var itsDeadline,
                var itsTraceParent,
                var itsProgress)
        && id.equals(itsId)
        && position == itsPosition
        && Arrays.equals(body, itsBody)
        && limits.equals(itsLimits)
        && createdAt.equals(itsCreatedAt)
        && deadline.equals(itsDeadline)
        && traceParent.equals(itsTraceParent)
        && progress.equals(itsProgress);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        id, position, Arrays.hashCode(body), limits, createdAt, deadline, traceParent, progress);
  }

  /** Says how long the body is and not what is in it, which may be private. */
  @Override
  public String toString() {
    return "SavedTask["
        + "id="
        + id
        + ", "
        + "position="
        + position
        + ", "
        + "body="
        + body.length
        + " bytes"
        + ", "
        + "limits="
        + limits
        + ", "
        + "createdAt="
        + createdAt
        + ", "
        + "deadline="
        + deadline
        + ", "
        + "traceParent="
        + traceParent
        + ", "
        + "progress="
        + progress
        + "]";
  }

  /** How hard to try, as it was settled when the task was created. */
  public record Limits(int maxAttempts, Duration attemptTimeout, Backoff backoff) {}

  /**
   * How far a task has got.
   *
   * @param actionableAt when to look at it again: to start it, to presume an attempt lost, or to
   *     abandon it
   */
  public record Progress(Status status, int attemptsMade, Instant actionableAt) {}

  public enum Status {
    PENDING,
    RUNNING,
    AWAITING_REPLY,
    /** Cancelled with an attempt under way, whose answer still counts. There will be no other. */
    CANCELLED
  }
}
