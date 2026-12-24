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
import java.util.Objects;

/**
 * How hard a task is worth trying. Saved with the task, so changing a policy does not affect tasks
 * already waiting.
 *
 * @param maxAttempts tries in total, counting the first and any lost in a crash
 * @param attemptTimeout how long one attempt may stay silent before it is presumed lost. Nothing
 *     stops it, so a slow attempt may still be running when the next one starts. Whichever answers
 *     first is believed, and any other answer is logged and not used.
 * @param backoff how long to pause between attempts
 * @param totalTimeout how long the task is worth pursuing, from when it is first due. Covers
 *     everything: queueing, attempts, pauses and waiting for a reply.
 */
public record TaskPolicy(
    int maxAttempts, Duration attemptTimeout, Backoff backoff, Duration totalTimeout) {

  public TaskPolicy {
    Objects.requireNonNull(backoff, "backoff must not be null");
    if (maxAttempts < 1) {
      throw new IllegalArgumentException("a task needs at least one attempt");
    }
    if (attemptTimeout.toMillis() < 1 || totalTimeout.toMillis() < 1) {
      throw new IllegalArgumentException("a timeout must be at least a millisecond");
    }
  }

  /** One attempt, never repeated, for work that is not safe to do twice. */
  public static TaskPolicy once() {
    return retrying(1);
  }

  /** As {@link #once()}, for an attempt that takes longer or should take less. */
  public static TaskPolicy once(Duration attemptTimeout) {
    TaskPolicy once = once().attemptTimeout(attemptTimeout);
    return attemptTimeout.compareTo(once.totalTimeout) > 0 ? once.within(attemptTimeout) : once;
  }

  /**
   * For work that is safe to repeat. A minute an attempt, pausing for a second and then twice as
   * long each time, and a week in all, unless told otherwise: long enough that a weekend with every
   * server down does not end a task nobody has tried.
   */
  public static TaskPolicy retrying(int maxAttempts) {
    return new TaskPolicy(
        maxAttempts,
        Duration.ofMinutes(1),
        Backoff.doubling(Duration.ofSeconds(1)),
        Duration.ofDays(7));
  }

  public TaskPolicy attemptTimeout(Duration timeout) {
    return new TaskPolicy(maxAttempts, timeout, backoff, totalTimeout);
  }

  public TaskPolicy backoff(Backoff pauses) {
    return new TaskPolicy(maxAttempts, attemptTimeout, pauses, totalTimeout);
  }

  /** Sets the {@link #totalTimeout}. */
  public TaskPolicy within(Duration timeout) {
    return new TaskPolicy(maxAttempts, attemptTimeout, backoff, timeout);
  }
}
