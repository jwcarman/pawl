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

import io.micrometer.observation.ObservationRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.random.RandomGenerator;

/**
 * What a state machine needs of the world outside, other than somewhere to keep things.
 *
 * @param testable whether it performs nothing until told to
 * @param workers shared by every copy, so that whichever is started starts them all
 */
record Surroundings(
    Clock clock,
    RandomGenerator random,
    ObservationRegistry observations,
    Duration pollInterval,
    boolean testable,
    WorkerGroup workers) {

  Surroundings withClock(Clock time) {
    return new Surroundings(time, random, observations, pollInterval, testable, workers);
  }

  Surroundings withRandom(RandomGenerator source) {
    return new Surroundings(clock, source, observations, pollInterval, testable, workers);
  }

  Surroundings withObservations(ObservationRegistry registry) {
    return new Surroundings(clock, random, registry, pollInterval, testable, workers);
  }

  Surroundings withPollInterval(Duration interval) {
    return new Surroundings(clock, random, observations, interval, testable, workers);
  }

  Surroundings forTesting() {
    return new Surroundings(clock, () -> 0, observations, pollInterval, true, workers);
  }
}
