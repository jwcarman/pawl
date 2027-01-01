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

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.time.Clock;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.slf4j.LoggerFactory;

@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class WorkerGroupTest {

  private final WorkerGroup group = new WorkerGroup();
  private final AtomicInteger workers = new AtomicInteger();
  private final Logger logger = (Logger) LoggerFactory.getLogger(WorkerGroup.class);
  private final ListAppender<ILoggingEvent> logged = new ListAppender<>();

  @BeforeEach
  void listen() {
    logged.start();
    logger.addAppender(logged);
    group.add("notebooks", this::worker);
  }

  @AfterEach
  void stop() {
    logger.detachAppender(logged);
    group.close();
  }

  private Worker worker() {
    workers.incrementAndGet();
    var notebooks =
        Notebook.servers(Clock.systemUTC())
            .get()
            .tasks(new Notebook.Jobs(TaskPolicy.once(), (_, _) -> TaskOutcome.done()))
            .testable();
    return Worker.start(notebooks.runner(), Duration.ofHours(1), 1);
  }

  @Test
  void starting_again_does_not_start_a_second_worker() {
    group.start();
    group.start();
    assertThat(workers).hasValue(1);
  }

  @Test
  void says_once_for_each_state_machine_that_nobody_here_performs_its_tasks() {
    group.due("notebooks");
    group.due("notebooks");
    group.due("purchases");
    assertThat(logged.list)
        .extracting(ILoggingEvent::getFormattedMessage)
        .satisfiesExactly(
            first -> assertThat(first).startsWith("a task of notebooks is due"),
            second -> assertThat(second).startsWith("a task of purchases is due"));
  }

  @Test
  void says_nothing_of_a_due_task_while_started() {
    group.start();
    group.due("notebooks");
    assertThat(logged.list).isEmpty();
  }
}
