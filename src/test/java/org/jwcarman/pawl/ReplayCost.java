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

import java.time.Clock;
import java.util.UUID;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.jwcarman.pawl.Counter.Command;

/** What a step costs as a machine's history grows. A measurement, so it asserts nothing. */
@Tag("cost")
class ReplayCost {

  private static final int STEPS = 200;

  @Test
  void measure() {
    var counters =
        Counter.engine(
            Counter.store("cost-" + UUID.randomUUID()), Clock.systemUTC(), context -> {});
    steps(counters, "warm-up", 2_000);
    int events = 0;
    for (int target : new int[] {10, 100, 1_000, 5_000, 10_000}) {
      while (events < target) {
        counters.tell("a", new Command.Reported());
        events++;
      }
      double millis = steps(counters, "a", STEPS);
      events += STEPS;
      System.out.printf("COST %d events: %.2f ms a step%n", target, millis);
    }
  }

  private static double steps(Engine<Integer, Command, ?, ?> counters, String id, int count) {
    long start = System.nanoTime();
    for (int i = 0; i < count; i++) {
      counters.tell(id, new Command.Reported());
    }
    return (System.nanoTime() - start) / 1e6 / count;
  }
}
