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
package org.jwcarman.pawl.autoconfigure;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.StateMachine;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.jwcarman.pawl.test.MemoryBackend;
import tools.jackson.databind.json.JsonMapper;

@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PawlLifecycleTest {

  private final CountDownLatch started = new CountDownLatch(1);
  private final CountDownLatch finish = new CountDownLatch(1);

  /** Performs "hold" until told to finish, and anything else at once. */
  private final class Holding implements TaskHandler<String, String> {
    @Override
    public TaskPolicy policyFor(String task) {
      return TaskPolicy.once();
    }

    @Override
    public TaskOutcome<String> perform(String task, TaskContext context) throws Exception {
      if (task.equals("hold")) {
        started.countDown();
        finish.await();
      }
      return TaskOutcome.tell("done");
    }

    @Override
    public Optional<String> onAbandoned(AbandonedTask<String> abandoned, TaskContext context) {
      return Optional.empty();
    }
  }

  private static Pawl pawl() {
    return Pawl.on(new MemoryBackend(), new JacksonCodecFactory(JsonMapper.shared()));
  }

  /** Performs whatever it is told, and then is done. */
  private StateMachine<String, String, String> errands(Pawl pawl) {
    return pawl.stateMachine("errands")
        .states(String.class, _ -> "")
        .events(String.class, (_, event) -> event)
        .tasks(String.class, new Holding())
        .decider((_, command, _) ->
            command.equals("done")
                ? Decision.happened(command)
                : Decision.<String, String>happened(command).perform(command))
        .build();
  }

  @Test
  void no_pawl_takes_another_task_while_one_of_them_finishes() throws Exception {
    Pawl here = pawl();
    Pawl there = pawl();
    var busy = errands(here);
    var free = errands(there);
    var lifecycle = new PawlLifecycle(List.of(here, there), true);
    lifecycle.start();
    try {
      busy.tell("a", "hold");
      started.await();
      Thread stopping = Thread.startVirtualThread(lifecycle::stop);
      await().until(() -> stopping.getState() == Thread.State.WAITING);
      free.tell("b", "go");
      await().during(Duration.ofMillis(200)).until(() -> free.state("b").equals("go"));
      assertThat(stopping.isAlive()).isTrue();
      finish.countDown();
      stopping.join();
      assertThat(busy.state("a")).isEqualTo("done");
      assertThat(free.state("b")).isEqualTo("go");
    } finally {
      finish.countDown();
      lifecycle.stop();
    }
  }
}
