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
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import ch.qos.logback.core.read.ListAppender;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.jwcarman.pawl.Notebook.Jobs;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;

/** Saved data may be private, so a log may say that it cannot be read and never what it was. */
@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PrivateDataTest {

  /** Not JSON, so whatever reads it fails, and Jackson's own message quotes it. */
  private static final String PRIVATE = "card4111111111111111";

  private final String instanceId = "private-" + UUID.randomUUID();
  private final Jobs jobs = new Jobs(TaskPolicy.ONCE, (job, context) -> TaskOutcome.tell("done"));
  private final StateMachineBuilder<Notebook, String, String, Notebook.Job> notebooks =
      Notebook.servers(Backing.POSTGRES, Clock.systemUTC()).get().performing(jobs);
  private final JdbcClient jdbc = JdbcClient.create(Backing.dataSource());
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

  private void spoil(String table, String column) {
    int spoiled =
        jdbc.sql("UPDATE " + table + " SET " + column + " = ? WHERE instance_id = ?")
            .params(PRIVATE.getBytes(StandardCharsets.UTF_8), instanceId)
            .update();
    assertThat(spoiled).isPositive();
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
        .allSatisfy(line -> assertThat(line).contains("line 1, column").doesNotContain(PRIVATE));
  }

  @Test
  void an_unreadable_task_is_not_quoted() {
    var machine = notebooks.manual();
    machine.tell(instanceId, "do charge");
    spoil("pawl_task", "body");
    machine.runDue();
    assertSaidWhereAndNotWhat();
  }

  @Test
  void an_unreadable_state_is_not_quoted() {
    var machine = notebooks.manual();
    machine.tell(instanceId, "hello");
    spoil("pawl_instance", "state");
    assertThat(machine.state(instanceId).notes()).containsExactly("hello");
    assertSaidWhereAndNotWhat();
  }

  @Test
  void an_unreadable_event_is_not_quoted() throws Exception {
    var engine = notebooks.snapshots(Snapshots.when(state -> false)).engine();
    engine.tell(instanceId, "do charge");
    spoil("pawl_event", "body");
    try (Worker _ = Worker.start(engine, Duration.ofHours(1), 1)) {
      while (lines().isEmpty()) {
        TimeUnit.MILLISECONDS.sleep(5);
      }
    }
    assertSaidWhereAndNotWhat();
  }
}
