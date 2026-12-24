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
import java.util.random.RandomGenerator;

/**
 * How long to pause before trying again. Each pause is shortened by up to a fifth at random, so
 * tasks that fail together do not all come back together.
 *
 * @param first the pause after the first failure
 * @param multiplier how much longer each pause is than the last; 1 keeps them the same
 * @param max no pause is longer than this
 */
public record Backoff(Duration first, double multiplier, Duration max) {

  private static final Duration USUAL_MAX = Duration.ofMinutes(1);
  private static final double JITTER = 0.2;

  public Backoff {
    if (first.toMillis() < 1) {
      throw new IllegalArgumentException("the first pause must be at least a millisecond");
    }
    if (!Double.isFinite(multiplier) || multiplier < 1) {
      throw new IllegalArgumentException("the multiplier must be at least 1");
    }
    if (max.compareTo(first) < 0) {
      throw new IllegalArgumentException("the maximum is shorter than the first pause");
    }
  }

  /** The same pause every time. */
  public static Backoff fixed(Duration pause) {
    return new Backoff(pause, 1, pause);
  }

  /** Twice as long each time, up to a minute unless {@link #upTo} says otherwise. */
  public static Backoff doubling(Duration first) {
    return new Backoff(first, 2, first.compareTo(USUAL_MAX) > 0 ? first : USUAL_MAX);
  }

  public Backoff upTo(Duration longest) {
    return new Backoff(first, multiplier, longest);
  }

  Duration pauseAfter(int attemptsMade, RandomGenerator random) {
    double grown = (double) first.toMillis() * Math.pow(multiplier, attemptsMade - 1.0);
    // Capped as a double, because a long would overflow after enough attempts.
    double capped = Math.min(grown, (double) max.toMillis());
    return Duration.ofMillis((long) (capped * (1 - JITTER * random.nextDouble())));
  }
}
