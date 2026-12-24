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
package org.jwcarman.pawl.test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Optional;
import org.jwcarman.pawl.TestableStateMachine;

/** A clock that moves only when told, so a ten-day wait takes no time to test. */
public final class VirtualTime extends Clock {

  private volatile Instant now;

  public VirtualTime(Instant start) {
    this.now = start;
  }

  /** Lets time pass with every server down. */
  public void advance(Duration duration) {
    now = now.plus(duration);
  }

  /** Lets time pass, stopping at each moment something comes due to run it then. */
  public void elapse(Duration duration, TestableStateMachine<?, ?, ?, ?> machine) {
    Instant end = now.plus(duration);
    machine.runDue();
    for (Optional<Instant> next = machine.nextDue();
        next.isPresent() && !next.get().isAfter(end);
        next = machine.nextDue()) {
      now = next.get();
      machine.runDue();
    }
    now = end;
  }

  /** Only itself: two that agree now may not once one of them moves. */
  @Override
  public boolean equals(Object other) {
    return this == other;
  }

  @Override
  public int hashCode() {
    return System.identityHashCode(this);
  }

  @Override
  public Instant instant() {
    return now;
  }

  @Override
  public ZoneId getZone() {
    return ZoneOffset.UTC;
  }

  @Override
  public Clock withZone(ZoneId zone) {
    return this;
  }
}
