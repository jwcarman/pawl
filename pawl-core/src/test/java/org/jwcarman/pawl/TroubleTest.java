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
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.jwcarman.pawl.Counter.Command;
import org.jwcarman.pawl.Counter.Event;
import org.jwcarman.pawl.Counter.Task;

/** One instance's trouble, or a moment without a database, must not stop the rest. */
@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class TroubleTest {

  private static final Duration OFTEN = Duration.ofMillis(10);

  private final VirtualTime time = new VirtualTime(Instant.EPOCH);
  private final Shelf shelf = new Shelf();
  private final List<String> reported = Collections.synchronizedList(new ArrayList<>());
  private final Engine<Integer, Command, Event, Task> counters =
      shelf
          .servers(time, new Counter())
          .get()
          .taskHandler(new Counter.Reporter(context -> reported.add(context.instanceId())))
          .engine();

  /** More than a page of work that comes first and that nobody can take. */
  private void fillAPageWithBusyInstances() {
    List<String> busy = IntStream.range(0, Engine.PAGE).mapToObj(i -> "busy-" + i).toList();
    busy.forEach(id -> counters.tell(id, new Command.Add(1)));
    shelf.keepBusy(busy);
    time.advance(Duration.ofMillis(1));
    counters.tell("free", new Command.Add(1));
  }

  @Test
  void a_page_of_busy_instances_does_not_hide_the_work_behind_it() {
    fillAPageWithBusyInstances();
    counters.runDue();
    assertThat(reported).containsExactly("free");
  }

  @Test
  void nor_from_a_worker() {
    fillAPageWithBusyInstances();
    try (var _ = Worker.start(counters, OFTEN, 2)) {
      await().until(() -> reported.contains("free"));
    }
    assertThat(reported).containsExactly("free");
  }

  @Test
  void every_failure_is_told_once_the_rest_is_done() {
    counters.tell("bad-1", new Command.Add(-1));
    counters.tell("bad-2", new Command.Add(-1));
    counters.tell("good", new Command.Add(1));
    assertThatIllegalStateException()
        .isThrownBy(counters::runDue)
        .withMessage("broken machine")
        .satisfies(first -> assertThat(first.getSuppressed()).hasSize(1));
    assertThat(counters.openTasks("good")).isEmpty();
  }

  @Test
  void a_worker_that_cannot_look_for_work_looks_again() {
    shelf.failNextLooks(2);
    counters.tell("a", new Command.Add(1));
    try (var _ = Worker.start(counters, OFTEN, 1)) {
      await().until(() -> reported.contains("a"));
    }
    assertThat(counters.openTasks("a")).isEmpty();
  }

  @Test
  void a_worker_that_cannot_take_a_task_tries_again() {
    shelf.failNextClaims(2);
    counters.tell("a", new Command.Add(1));
    try (var _ = Worker.start(counters, OFTEN, 1)) {
      await().until(() -> reported.contains("a"));
    }
    assertThat(counters.openTasks("a")).isEmpty();
  }

  @Test
  void a_task_somebody_else_has_just_taken_or_finished_is_left_alone() {
    counters.tell("a", new Command.Add(1));
    var due = counters.due(0).getFirst();
    var taken = counters.claim(due);
    assertThat(taken.task()).isPresent();
    assertThat(counters.claim(due).changed()).isFalse();
    counters.perform(taken.task().orElseThrow());
    assertThat(counters.claim(due).changed()).isFalse();
    assertThat(reported).hasSize(1);
  }

  @Test
  void closing_from_an_interrupted_thread_still_stops_it() {
    Worker worker = Worker.start(counters, OFTEN, 1);
    Thread.currentThread().interrupt();
    worker.close();
    assertThat(Thread.interrupted()).as("the interruption is passed on").isTrue();
    counters.tell("late", new Command.Add(1));
    assertThat(reported).isEmpty();
  }

  @Test
  void ignoring_is_deciding_that_nothing_happened() {
    assertThat(new Counter().ignore()).isEqualTo(Decision.nothing());
  }
}
