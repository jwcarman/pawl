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
import static org.jwcarman.pawl.TaskOutcome.failed;
import static org.jwcarman.pawl.TaskOutcome.tell;
import static org.jwcarman.pawl.TaskOutcome.tellAndAwaitReply;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/** What an attempt may come to, how policies are chosen, and when work is done. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class AttemptTest {

  private static final Instant START = Instant.parse("2026-01-05T09:00:00Z");

  /** Writes down whatever it is told, and when. */
  record Diary(List<String> heard, Instant last) {}

  /** One kind of task, and no sealed interface to wrap it in. */
  record Errand(String name) {}

  private static final class Listening implements Decider<Diary, String, Diary, Errand> {
    @Override
    public Diary initial() {
      return new Diary(List.of(), Instant.EPOCH);
    }

    /** The diary is its own event, as anything may be. */
    @Override
    public Diary apply(Diary diary, Diary next) {
      return next;
    }

    @Override
    public Decision<Diary, Errand> decide(Diary diary, String command, Instant now) {
      List<String> heard = new ArrayList<>(diary.heard());
      heard.add(command);
      var written = happened(new Diary(heard, now));
      return switch (command) {
        case "go" -> written.perform(new Errand("run"));
        case "both" -> written.perform(new Errand("short")).perform(new Errand("long"));
        case "stop" -> written.cancel(new Errand("run"));
        case "tomorrow" -> written.performAt(now.plus(Duration.ofDays(1)), new Errand("run"));
        case "yesterday" -> written.performAt(now.minus(Duration.ofDays(1)), new Errand("run"));
        default -> written;
      };
    }
  }

  private final VirtualTime time = new VirtualTime(START);

  @FunctionalInterface
  private interface Work {
    TaskOutcome<String> perform(TaskContext context) throws Exception;
  }

  private final List<TaskContext> attempts = new ArrayList<>();
  private Function<Errand, TaskPolicy> policy =
      errand -> TaskPolicy.retrying(3).backoff(Backoff.fixed(Duration.ofSeconds(1)));
  private Work work = context -> tell("ok");

  private TestableStateMachine<Diary, String, Diary, Errand> diaries() {
    return diaries(new Shelf().servers(time, new Listening()));
  }

  private TestableStateMachine<Diary, String, Diary, Errand> diaries(
      Supplier<StateMachineBuilder<Diary, String, Diary, Errand>> servers) {
    return servers.get().taskHandler(new Errands()).engine();
  }

  private final class Errands implements TaskHandler<Errand, String> {
    @Override
    public TaskPolicy policyFor(Errand errand) {
      return policy.apply(errand);
    }

    @Override
    public TaskOutcome<String> perform(Errand errand, TaskContext context) throws Exception {
      attempts.add(context);
      return work.perform(context);
    }

    @Override
    public Optional<String> onAbandoned(AbandonedTask<Errand> abandoned, TaskContext context) {
      return Optional.of("abandoned: " + abandoned.getClass().getSimpleName().toLowerCase());
    }
  }

  @Test
  void each_task_may_have_limits_of_its_own() {
    policy =
        errand ->
            TaskPolicy.once().within(Duration.ofMinutes(errand.name().equals("long") ? 60 : 1));
    var diaries = diaries();
    diaries.tell("a", "both");
    diaries.runDue();
    assertThat(attempts)
        .extracting(TaskContext::deadline)
        .containsExactly(START.plus(Duration.ofMinutes(1)), START.plus(Duration.ofMinutes(60)));
  }

  @Test
  void once_means_once() {
    policy = errand -> TaskPolicy.once();
    work =
        context -> {
          throw new IOException("down");
        };
    var diaries = diaries();
    diaries.tell("a", "go");
    time.elapse(Duration.ofDays(1), diaries);
    assertThat(attempts).hasSize(1);
    assertThat(diaries.state("a").heard()).containsExactly("go", "abandoned: failed");
  }

  @Test
  void a_failed_attempt_can_say_what_it_learned() {
    work =
        context ->
            context.attempt() < 3
                ? failed("busy " + context.attempt(), new IOException("busy"))
                : tell("ok");
    var diaries = diaries();
    diaries.tell("a", "go");
    time.elapse(Duration.ofMinutes(1), diaries);
    assertThat(diaries.state("a").heard()).containsExactly("go", "busy 1", "busy 2", "ok");
    assertThat(diaries.openTasks("a")).isEmpty();
  }

  @Test
  void the_last_failed_attempt_is_heard_before_it_is_abandoned() {
    work = context -> failed("busy " + context.attempt(), new IOException("busy"));
    var diaries = diaries();
    diaries.tell("a", "go");
    time.elapse(Duration.ofMinutes(1), diaries);
    assertThat(diaries.state("a").heard())
        .containsExactly("go", "busy 1", "busy 2", "busy 3", "abandoned: failed");
    assertThat(diaries.openTasks("a")).isEmpty();
  }

  @Test
  void a_machine_can_call_off_the_next_attempt() {
    work = context -> failed("stop", new IOException("busy"));
    var diaries = diaries();
    diaries.tell("a", "go");
    time.elapse(Duration.ofMinutes(1), diaries);
    assertThat(diaries.state("a").heard()).containsExactly("go", "stop");
    assertThat(attempts).hasSize(1);
    assertThat(diaries.openTasks("a")).isEmpty();
  }

  @Test
  void a_waiting_task_can_say_something_meanwhile() {
    work = context -> tellAndAwaitReply("asked dana");
    var diaries = diaries();
    diaries.tell("a", "go");
    diaries.runDue();
    assertThat(diaries.state("a").heard()).containsExactly("go", "asked dana");
    assertThat(diaries.openTasks("a")).hasSize(1);
    assertThat(diaries.reply("a", attempts.getFirst().taskId(), "yes")).isEqualTo(Receipt.ACCEPTED);
    assertThat(diaries.state("a").heard()).containsExactly("go", "asked dana", "yes");
    assertThat(diaries.openTasks("a")).isEmpty();
  }

  @Test
  void work_can_wait_for_a_moment() {
    var diaries = diaries();
    diaries.tell("a", "tomorrow");
    time.elapse(Duration.ofHours(23), diaries);
    assertThat(attempts).isEmpty();
    time.elapse(Duration.ofHours(1), diaries);
    assertThat(attempts)
        .singleElement()
        .extracting(TaskContext::deadline)
        .as("counted from when it was due, not from when it was saved")
        .isEqualTo(START.plus(Duration.ofDays(1)).plus(Duration.ofDays(7)));
    assertThat(diaries.state("a").last()).isEqualTo(START.plus(Duration.ofDays(1)));
  }

  @Test
  void a_moment_that_has_gone_means_now() {
    var diaries = diaries();
    diaries.tell("a", "yesterday");
    diaries.runDue();
    assertThat(diaries.state("a").heard()).containsExactly("yesterday", "ok");
  }

  @Test
  void cancelling_a_task_leaves_the_others() {
    var diaries = diaries();
    diaries.tell("a", "both");
    diaries.tell("a", "tomorrow");
    diaries.tell("a", "stop");
    assertThat(diaries.openTasks("a")).containsExactly(new Errand("short"), new Errand("long"));
  }

  @Test
  void work_that_asks_for_more_work_is_followed_to_the_end() {
    work = context -> tell(attempts.size() < 3 ? "go" : "ok");
    var diaries = diaries();
    diaries.tell("a", "go");
    diaries.runDue();
    assertThat(diaries.state("a").heard()).containsExactly("go", "go", "go", "ok");
  }

  /** Somebody cancels while the attempt is under way, and then it comes to {@code outcome}. */
  @Nested
  class Cancelled_while_running {

    private final Supplier<StateMachineBuilder<Diary, String, Diary, Errand>> servers =
        new Shelf().servers(time, new Listening());
    private final TestableStateMachine<Diary, String, Diary, Errand> diaries = diaries(servers);

    private List<String> heardWhen(Work outcome) {
      var other = diaries(servers);
      work =
          context -> {
            other.tell("a", "stop");
            return outcome.perform(context);
          };
      diaries.tell("a", "go");
      diaries.runDue();
      assertThat(diaries.openTasks("a")).isEmpty();
      time.elapse(Duration.ofDays(1), diaries);
      assertThat(attempts).hasSize(1);
      return diaries.state("a").heard();
    }

    @Test
    void an_answer_still_counts() {
      assertThat(heardWhen(context -> tell("ok"))).containsExactly("go", "stop", "ok");
    }

    @Test
    void a_failure_is_the_end_of_it() {
      assertThat(
              heardWhen(context -> {
                throw new IOException("down");
              }))
          .containsExactly("go", "stop");
    }

    @Test
    void what_a_failure_has_to_say_is_heard() {
      assertThat(heardWhen(context -> failed("busy", new IOException("busy"))))
          .containsExactly("go", "stop", "busy");
    }

    @Test
    void a_different_task_gets_its_other_attempts() {
      var other = diaries(servers);
      work =
          context -> {
            if (context.attempt() == 1) {
              other.tell("a", "stop");
              throw new IOException("down");
            }
            return tell("ok");
          };
      diaries.tell("a", "both");
      time.elapse(Duration.ofDays(1), diaries);
      assertThat(attempts).extracting(TaskContext::attempt).containsExactly(1, 1, 2, 2);
      assertThat(diaries.state("a").heard()).containsExactly("both", "stop", "stop", "ok", "ok");
    }

    @Test
    void no_reply_is_waited_for() {
      assertThat(heardWhen(context -> tellAndAwaitReply("asked dana")))
          .containsExactly("go", "stop", "asked dana");
    }

    @Test
    void an_attempt_that_never_reports_back_is_forgotten() {
      var engine = servers.get().taskHandler(new Errands()).engine();
      engine.tell("a", "go");
      engine.claim(engine.due(0).getFirst());
      engine.tell("a", "stop");
      time.elapse(Duration.ofDays(1), engine);
      assertThat(attempts).isEmpty();
      assertThat(engine.openTasks("a")).isEmpty();
      assertThat(engine.state("a").heard()).containsExactly("go", "stop");
    }
  }

  @Test
  void a_last_failure_that_cancels_its_own_task_is_not_abandoned_too() {
    policy = errand -> TaskPolicy.once();
    work = context -> failed("stop", new IOException("busy"));
    var diaries = diaries();
    diaries.tell("a", "go");
    diaries.runDue();
    assertThat(diaries.state("a").heard()).containsExactly("go", "stop");
    assertThat(diaries.openTasks("a")).isEmpty();
  }
}
