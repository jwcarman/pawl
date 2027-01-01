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
 * A task, as it is kept. One that is over is kept only to remember how it ended.
 *
 * @param id different for every task, in any instance
 * @param body the task itself, as bytes that only the state machine can read
 * @param position its place among the tasks created by the same step
 * @param firstDue when it was first to be performed. The same as {@code createdAt}, unless it was
 *     put off on purpose.
 * @param deadline when it expires. If it is over, when to forget it.
 * @param traceContext the trace that asked for it, as the headers a tracer would send with a
 *     request, each on a line of its own. Empty if nobody was tracing.
 */
public record SavedTask(
    UUID id,
    String instanceId,
    int position,
    byte[] body,
    Limits limits,
    Instant createdAt,
    Instant firstDue,
    Instant deadline,
    Optional<String> traceContext,
    Progress progress) {

  /** As it is once it has got this far. */
  public SavedTask with(Progress next) {
    return new SavedTask(
        id, instanceId, position, body, limits, createdAt, firstDue, deadline, traceContext, next);
  }

  /** What is left of it once it is over: how it ended, until a moment that is still to come. */
  public SavedTask over(Status ending, Instant until) {
    if (!ending.isOver()) {
      throw new IllegalArgumentException(ending + " is not how a task ends");
    }
    return new SavedTask(
        id,
        instanceId,
        position,
        new byte[0],
        limits,
        createdAt,
        firstDue,
        until,
        Optional.empty(),
        new Progress(ending, progress.attemptsMade(), until));
  }

  @Override
  public boolean equals(Object other) {
    return other
            instanceof
            SavedTask(
                var itsId,
                var itsInstanceId,
                var itsPosition,
                var itsBody,
                var itsLimits,
                var itsCreatedAt,
                var itsFirstDue,
                var itsDeadline,
                var itsTraceContext,
                var itsProgress)
        && id.equals(itsId)
        && instanceId.equals(itsInstanceId)
        && position == itsPosition
        && Arrays.equals(body, itsBody)
        && limits.equals(itsLimits)
        && createdAt.equals(itsCreatedAt)
        && firstDue.equals(itsFirstDue)
        && deadline.equals(itsDeadline)
        && traceContext.equals(itsTraceContext)
        && progress.equals(itsProgress);
  }

  @Override
  public int hashCode() {
    return Objects.hash(
        id,
        instanceId,
        position,
        Arrays.hashCode(body),
        limits,
        createdAt,
        firstDue,
        deadline,
        traceContext,
        progress);
  }

  /** Leaves out the body and the trace headers, which may be private. */
  @Override
  public String toString() {
    return "SavedTask["
        + "id="
        + id
        + ", "
        + "instanceId="
        + instanceId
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
        + "firstDue="
        + firstDue
        + ", "
        + "deadline="
        + deadline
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
   *     abandon it. If it is over, when to forget it.
   */
  public record Progress(Status status, int attemptsMade, Instant actionableAt) {}

  public enum Status {
    PENDING,
    RUNNING,
    AWAITING_REPLY,
    /** Over: a reply was accepted. */
    ANSWERED,
    /** Over: it waited for a reply, and its deadline passed first. */
    EXPIRED;

    public boolean isOver() {
      return this == ANSWERED || this == EXPIRED;
    }
  }
}
