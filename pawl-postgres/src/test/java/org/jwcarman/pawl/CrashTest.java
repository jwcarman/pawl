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
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariDataSource;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.jwcarman.pawl.Counter.Command;

/** Kills a real process between claiming work and finishing it. */
@Timeout(60)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class CrashTest {

  /** The victim: claims the report, then dies without a word. */
  static final class Victim {
    private Victim() {}

    public static void main(String[] args) {
      Backing.connectTo(args[0], args[1], args[2]);
      Counter.builder(args[3], context -> Runtime.getRuntime().halt(42)).testable().runDue();
    }
  }

  @Test
  void another_process_picks_up_what_a_killed_one_was_doing() throws Exception {
    String type = "crash-" + UUID.randomUUID();
    List<TaskContext> attempts = new ArrayList<>();
    var survivor = Counter.builder(type, attempts::add).testable();
    survivor.tell("a", new Command.Add(1));

    HikariDataSource database = (HikariDataSource) Backing.dataSource();
    int exit =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                Victim.class.getName(),
                database.getJdbcUrl(),
                database.getUsername(),
                database.getPassword(),
                type)
            .redirectErrorStream(true)
            .redirectOutput(ProcessBuilder.Redirect.DISCARD)
            .start()
            .waitFor();
    assertThat(exit).isEqualTo(42);

    survivor.runDue();
    assertThat(attempts).as("not presumed dead yet").isEmpty();
    await()
        .until(() -> {
          survivor.runDue();
          return survivor.openTasks("a").isEmpty();
        });
    assertThat(attempts).singleElement().extracting(TaskContext::attempt).isEqualTo(2);
  }
}
