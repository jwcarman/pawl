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

/**
 * How hard an effect is worth trying.
 *
 * @param timeout how long one attempt may stay silent before it is presumed dead
 * @param deadline how long after coming due the work is worth doing at all
 * @param maxAttempts attempts in total, counting those lost in a crash
 * @param backoff the wait after the first failure, doubling each time
 */
public record EffectPolicy(Duration timeout, Duration deadline, int maxAttempts, Duration backoff) {

  /** One attempt of up to a minute, never repeated. */
  public static final EffectPolicy ONCE = once(Duration.ofMinutes(1));

  /**
   * One attempt, never repeated, for work that is not safe to do twice.
   *
   * @param timeout also the deadline, counted from when the work comes due. Work that waits longer
   *     than this for a free worker expires without being tried, so leave room for a restart.
   */
  public static EffectPolicy once(Duration timeout) {
    return new EffectPolicy(timeout, timeout, 1, Duration.ZERO);
  }

  /** For work that is safe to repeat. */
  public static EffectPolicy retrying(
      int maxAttempts, Duration timeout, Duration backoff, Duration deadline) {
    return new EffectPolicy(timeout, deadline, maxAttempts, backoff);
  }

  /** For work that is asked once and then waits on somebody else. */
  public static EffectPolicy waitingUpTo(Duration deadline) {
    return new EffectPolicy(Duration.ofMinutes(1), deadline, 1, Duration.ZERO);
  }

  Duration backoffAfter(int attempts) {
    return backoff.multipliedBy(1L << Math.min(attempts - 1, 20));
  }
}
