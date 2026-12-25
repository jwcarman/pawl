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
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.Notebook.Job;
import org.jwcarman.pawl.Notebook.Jobs;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

/** What an application starts, as it would start it. */
@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class RunningStateMachineTest {

  private final Shelf shelf = new Shelf();
  private final Pawl pawl = Pawl.on(shelf, Shelf.JSON);
  private final BlockingQueue<TaskContext> asked = new LinkedBlockingQueue<>();

  private StateMachineBuilder<Notebook, String, String, Job> notebooks(Pawl on) {
    return on.stateMachine("notebooks", new Notebook());
  }

  private Jobs asking() {
    return new Jobs(
        TaskPolicy.once(),
        (job, context) -> {
          asked.add(context);
          return TaskOutcome.awaitReply();
        });
  }

  @Test
  void performs_answers_and_remembers() throws Exception {
    try (var notebooks = notebooks(pawl).taskHandler(asking()).tasksAtOnce(2).start()) {
      assertThat(notebooks.tell("a", "do ship")).isInstanceOf(TellOutcome.Accepted.class);
      assertThat(notebooks.tell("a", "nonsense"))
          .isEqualTo(new TellOutcome.Ignored<>(new Notebook(List.of("do ship"))));

      TaskContext question = asked.take();
      assertThat(notebooks.reply("a", question.taskId(), "shipped"))
          .isInstanceOf(ReplyOutcome.Accepted.class);
      assertThat(notebooks.reply("a", question.taskId(), "shipped"))
          .isInstanceOf(ReplyOutcome.NotWaiting.class);

      assertThat(notebooks.state("a").notes()).containsExactly("do ship", "shipped");
      assertThat(notebooks.history("a"))
          .extracting(Recorded::event)
          .containsExactly("do ship", "shipped");
    }
  }

  @Test
  void a_task_with_nothing_to_say_is_simply_over() {
    var quiet = new Jobs(TaskPolicy.once(), (job, context) -> TaskOutcome.done());
    var notebooks = notebooks(pawl).taskHandler(quiet).engine();
    notebooks.tell("a", "do ship");
    notebooks.runDue();
    assertThat(notebooks.state("a").notes()).containsExactly("do ship");
    assertThat(notebooks.openTasks("a")).isEmpty();
    notebooks.close();
  }

  @Test
  void starts_work_left_by_a_server_that_stopped() {
    var jobs = new Jobs(TaskPolicy.once(), (job, context) -> TaskOutcome.tell("done"));
    notebooks(pawl).taskHandler(jobs).engine().tell("a", "do ship");
    try (var restarted =
        notebooks(pawl.pollEvery(Duration.ofMillis(10))).taskHandler(jobs).start()) {
      await().until(() -> restarted.state("a").notes().contains("done"));
    }
    assertThat(jobs.attempts).hasSize(1);
  }

  @Test
  void can_be_told_how_to_write_json() {
    var mapper =
        JsonMapper.builder().propertyNamingStrategy(PropertyNamingStrategies.UPPER_CAMEL_CASE);
    var notebooks =
        notebooks(Pawl.on(shelf, new JacksonCodecFactory(mapper.build())))
            .taskHandler(asking())
            .engine();
    notebooks.tell("a", "hello");
    assertThat(notebooks.state("a").notes()).containsExactly("hello");
    assertThat(notebooks(pawl).taskHandler(asking()).engine().state("a").notes())
        .as("the usual names do not find what was written under others")
        .isNull();
  }

  @Test
  void takes_its_jitter_from_where_it_is_told() {
    var failing =
        new Jobs(
            TaskPolicy.retrying(2).backoff(Backoff.fixed(Duration.ofSeconds(100))),
            (job, context) -> {
              throw new IllegalStateException("down");
            });
    var time = new VirtualTime(Instant.EPOCH);
    var notebooks = notebooks(pawl.clock(time).random(() -> 0L)).taskHandler(failing).engine();
    notebooks.tell("a", "do ship");
    notebooks.runDue();
    assertThat(notebooks.nextDue()).contains(time.instant().plusSeconds(100));
  }

  @Test
  void needs_something_to_perform_its_tasks() {
    var unfinished = notebooks(pawl);
    assertThatIllegalStateException()
        .isThrownBy(unfinished::start)
        .withMessageContaining("notebooks");
  }

  @Test
  void must_look_for_work_at_some_interval() {
    assertThatIllegalArgumentException().isThrownBy(() -> pawl.pollEvery(Duration.ZERO));
  }

  @Test
  void performs_nothing_more_once_it_is_closed() throws Exception {
    var notebooks = notebooks(pawl.pollEvery(Duration.ofMillis(5))).taskHandler(asking()).start();
    notebooks.tell("a", "do ship");
    asked.take();
    notebooks.close();
    notebooks.tell("b", "do ship");
    assertThat(asked.poll(100, TimeUnit.MILLISECONDS)).isNull();
    assertThat(notebooks.state("b").notes()).containsExactly("do ship");
  }

  @Test
  void the_smallest_settings_are_allowed() {
    var frequent = notebooks(pawl.pollEvery(Duration.ofMillis(1))).taskHandler(asking());
    assertThatNoException().isThrownBy(() -> frequent.tasksAtOnce(1));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "a\0b", "a\nb"})
  void needs_a_usable_name(String name) {
    var initial = new Notebook();
    assertThatIllegalArgumentException().isThrownBy(() -> pawl.stateMachine(name, initial));
  }
}
