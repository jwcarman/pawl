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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.read.ListAppender;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.jwcarman.codec.CodecException;
import org.jwcarman.pawl.Notebook.Jobs;
import org.slf4j.LoggerFactory;
import tools.jackson.databind.json.JsonMapper;

/** Saved data may be private, so a log may say that it cannot be read and never what it was. */
@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PrivateDataTest {

  private final Shelf shelf = new Shelf();
  private final Jobs jobs = new Jobs(TaskPolicy.once(), (job, context) -> TaskOutcome.tell("done"));
  private final StateMachineBuilder<Notebook, String, String, Notebook.Job> notebooks =
      Notebook.servers(shelf, Clock.systemUTC()).get().performing(jobs);
  private final Logger logger = (Logger) LoggerFactory.getLogger("org.jwcarman.pawl");
  private final ListAppender<ILoggingEvent> logged = new ListAppender<>();

  @BeforeEach
  void listen() {
    logged.start();
    logger.addAppender(logged);
  }

  @AfterEach
  void stop() {
    logger.detachAppender(logged);
  }

  /** What a log file would hold, stack traces and all. */
  private List<String> lines() {
    return List.copyOf(logged.list).stream()
        .map(event ->
            event.getFormattedMessage()
                + (event.getThrowableProxy() == null
                    ? ""
                    : ThrowableProxyUtil.asString(event.getThrowableProxy())))
        .toList();
  }

  private void assertSaidWhereAndNotWhat() {
    assertThat(lines())
        .isNotEmpty()
        .allSatisfy(
            line -> assertThat(line).contains("line 1, column").doesNotContain(Shelf.RUBBISH));
  }

  @Test
  void an_unreadable_task_is_not_quoted() {
    var machine = notebooks.manual();
    machine.tell("a", "do charge");
    shelf.spoilTasks();
    machine.runDue();
    assertSaidWhereAndNotWhat();
  }

  @Test
  void an_unreadable_state_is_not_quoted() {
    var machine = notebooks.manual();
    machine.tell("a", "hello");
    shelf.spoilStates();
    assertThat(machine.state("a").notes()).containsExactly("hello");
    assertSaidWhereAndNotWhat();
  }

  /** One that Jackson cannot write, and says so with the value. */
  private record Awkward(String secret) {
    public String getCard() {
      throw new IllegalStateException(secret);
    }
  }

  @Test
  void something_that_cannot_be_written_is_not_quoted() {
    var mapper = JsonMapper.builder().build();
    var codec = new JsonCodec<Awkward>(mapper, mapper.constructType(Awkward.class));
    var awkward = new Awkward(Shelf.RUBBISH);
    assertThatThrownBy(() -> codec.encode(awkward))
        .isInstanceOf(CodecException.class)
        .hasMessageStartingWith("could not write a ")
        .message()
        .doesNotContain(Shelf.RUBBISH);
  }

  @Test
  void an_unreadable_event_is_not_quoted() {
    var engine = notebooks.snapshots(Snapshots.when(state -> false)).engine();
    engine.tell("a", "do charge");
    shelf.spoilEvents(1);
    try (var _ = Worker.start(engine, Duration.ofHours(1), 1)) {
      await().until(() -> !lines().isEmpty());
    }
    assertSaidWhereAndNotWhat();
  }

  @Test
  void nor_when_the_applications_own_code_could_not_read_something() {
    var time = new VirtualTime(Instant.EPOCH);
    var strings =
        new JsonCodec<String>(new JsonMapper(), new JsonMapper().constructType(String.class));
    var reading =
        new TaskHandler<Notebook.Job, String>() {
          @Override
          public TaskPolicy policyFor(Notebook.Job job) {
            return TaskPolicy.once();
          }

          @Override
          public TaskOutcome<String> perform(Notebook.Job job, TaskContext context) {
            return TaskOutcome.done();
          }

          @Override
          public Optional<String> onAbandoned(
              AbandonedTask<Notebook.Job> abandoned, TaskContext context) {
            return Optional.of(strings.decode(Shelf.RUBBISH.getBytes(StandardCharsets.UTF_8)));
          }
        };
    var engine = Notebook.servers(shelf, time).get().performing(reading).engine();
    engine.tell("a", "do charge");
    time.advance(Duration.ofDays(7));
    try (var _ = Worker.start(engine, Duration.ofHours(1), 1)) {
      await().until(() -> !lines().isEmpty());
    }
    assertThat(lines()).singleElement().asString().contains("could not deal with task");
    assertSaidWhereAndNotWhat();
  }

  /** As when a task's code talks to another state machine, whose data it cannot read. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void nor_when_an_attempt_failed_because_of_it(boolean wrapped) {
    var strings =
        new JsonCodec<String>(new JsonMapper(), new JsonMapper().constructType(String.class));
    var reading =
        new Jobs(
            TaskPolicy.retrying(2).backoff(Backoff.fixed(Duration.ofMillis(1))),
            (job, context) -> {
              try {
                return TaskOutcome.tell(
                    strings.decode(Shelf.RUBBISH.getBytes(StandardCharsets.UTF_8)));
              } catch (CodecException e) {
                throw wrapped ? new IllegalStateException(e) : e;
              }
            });
    var time = new VirtualTime(Instant.EPOCH);
    var machine = Notebook.servers(shelf, time).get().performing(reading).manual();
    machine.tell("a", "do charge");
    time.elapse(Duration.ofSeconds(1), machine);
    assertThat(lines())
        .satisfiesExactly(
            line -> assertThat(line).contains("trying again", "PrivateDataTest"),
            line -> assertThat(line).contains("abandoned", "PrivateDataTest"));
    assertSaidWhereAndNotWhat();
  }
}
