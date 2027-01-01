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

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;

/** The worker is woken when there is something to do, and only then. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class WakingTest {

  private static final Duration ATTEMPT = Duration.ofMinutes(1);

  /** Notes a command. One to do something also asks for it, now or tomorrow. */
  private static final class Rules
      implements Projection<Integer, String>, Decider<Integer, String, String, String> {
    @Override
    public Integer initial(String instanceId) {
      return 0;
    }

    @Override
    public Integer apply(Integer count, String event) {
      return count + 1;
    }

    @Override
    public Decision<String, String> decide(Integer count, String command, Instant now) {
      return switch (command) {
        case "do it" -> happened(command).perform(command);
        case "do it tomorrow" -> happened(command).performAfter(Duration.ofDays(1), command);
        case "nonsense" -> ignore();
        default -> happened(command);
      };
    }
  }

  private static final class Handler implements TaskHandler<String, String> {
    @Override
    public TaskPolicy policyFor(String task) {
      return TaskPolicy.retrying(2).attemptTimeout(ATTEMPT);
    }

    @Override
    public TaskOutcome<String> perform(String task, TaskContext context) {
      return TaskOutcome.done();
    }

    @Override
    public Optional<String> onAbandoned(AbandonedTask<String> abandoned, TaskContext context) {
      return Optional.empty();
    }
  }

  private final AtomicInteger woken = new AtomicInteger();
  private final VirtualTime time = new VirtualTime(Instant.parse("2026-01-01T12:00:00Z"));
  private final TestableMachine<Integer, String, String, String> engine =
      new Shelf()
          .servers(time, Integer.class, String.class, String.class, new Rules())
          .get()
          .tasks(new Handler())
          .testable();

  @BeforeEach
  void listen() {
    engine.runner().onWork(woken::incrementAndGet);
  }

  @Test
  void by_a_task_that_is_due() {
    engine.tell("a", "do it");
    assertThat(woken).hasValue(1);
  }

  @Test
  void not_by_a_command_that_asks_for_nothing() {
    engine.tell("a", "note this");
    engine.tell("a", "nonsense");
    assertThat(woken).hasValue(0);
  }

  @Test
  void not_by_a_task_that_is_not_due_yet() {
    engine.tell("a", "do it tomorrow");
    assertThat(woken).hasValue(0);
  }

  @Test
  void not_by_an_answer_that_ends_its_task() {
    engine.tell("a", "do it");
    String taskId = engine.runner().claim(1).getFirst().id().toString();
    woken.set(0);
    assertThat(engine.reply("a", taskId, "note this")).isInstanceOf(ReplyOutcome.Accepted.class);
    assertThat(woken).hasValue(0);
  }

  @Test
  void by_an_ignored_answer_to_a_task_that_is_due_again() {
    // A worker that looked while the answer was being saved would have passed over its task.
    engine.tell("a", "do it");
    String taskId = engine.runner().claim(1).getFirst().id().toString();
    time.advance(ATTEMPT);
    woken.set(0);
    assertThat(engine.reply("a", taskId, "nonsense")).isInstanceOf(ReplyOutcome.Ignored.class);
    assertThat(woken).hasValue(1);
  }
}
