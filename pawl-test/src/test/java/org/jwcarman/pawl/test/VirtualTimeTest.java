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

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Decider;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.Projection;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.jwcarman.pawl.TestableStateMachine;
import tools.jackson.databind.json.JsonMapper;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class VirtualTimeTest {

  private static final Instant NOON = Instant.parse("2026-01-01T12:00:00Z");

  record Ring() {}

  /** Rings a day after it is wound, and winds itself again. */
  private static final class Alarm
      implements Projection<Integer, String>, Decider<Integer, String, String, Ring> {
    @Override
    public Integer initial(String instanceId) {
      return 0;
    }

    @Override
    public Decision<String, Ring> decide(Integer rung, String command, Instant now) {
      return happened(command).performAfter(Duration.ofDays(1), new Ring());
    }

    @Override
    public Integer apply(Integer rung, String event) {
      return event.equals("rung") ? rung + 1 : rung;
    }
  }

  private final VirtualTime time = new VirtualTime(NOON);
  private final List<Instant> rang = new ArrayList<>();

  private final class Bell implements TaskHandler<Ring, String> {
    @Override
    public TaskPolicy policyFor(Ring task) {
      return TaskPolicy.once();
    }

    @Override
    public TaskOutcome<String> perform(Ring task, TaskContext context) {
      rang.add(time.instant());
      return TaskOutcome.tell("rung");
    }

    @Override
    public Optional<String> onAbandoned(AbandonedTask<Ring> abandoned, TaskContext context) {
      return Optional.empty();
    }
  }

  private final TestableStateMachine<Integer, String, String> alarms =
      TestableStateMachine.of(
          Pawl.on(new MemoryBackend(), new JacksonCodecFactory(new JsonMapper()))
              .testable()
              .clock(time)
              .stateMachine("alarms")
              .states(Integer.class, new Alarm()::initial)
              .events(String.class, new Alarm()::apply)
              .tasks(Ring.class, new Bell())
              .decider(new Alarm())
              .build());

  @Test
  void stops_at_each_moment_something_comes_due() {
    alarms.tell("a", "wound");
    time.elapse(Duration.ofDays(3).plusHours(1), alarms);
    assertThat(rang)
        .containsExactly(
            NOON.plus(Duration.ofDays(1)),
            NOON.plus(Duration.ofDays(2)),
            NOON.plus(Duration.ofDays(3)));
    assertThat(alarms.state("a")).isEqualTo(3);
    assertThat(time.instant()).isEqualTo(NOON.plus(Duration.ofDays(3).plusHours(1)));
  }

  @Test
  void passes_quietly_when_nothing_is_due() {
    time.elapse(Duration.ofDays(1), alarms);
    assertThat(rang).isEmpty();
    assertThat(time.instant()).isEqualTo(NOON.plus(Duration.ofDays(1)));
  }

  @Test
  void can_pass_with_every_server_down() {
    alarms.tell("a", "wound");
    time.advance(Duration.ofMinutes(59).plusDays(1));
    assertThat(rang).isEmpty();
    alarms.runDue();
    assertThat(rang).containsExactly(time.instant());
  }

  @Test
  void is_the_same_time_everywhere() {
    assertThat(time.getZone()).isEqualTo(ZoneOffset.UTC);
    assertThat(time.withZone(ZoneId.of("Asia/Tokyo"))).isSameAs(time);
  }

  @Test
  void two_clocks_that_agree_are_still_two() {
    assertThat(Set.of(time, new VirtualTime(NOON))).hasSize(2);
  }
}
