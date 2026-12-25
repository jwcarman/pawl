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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.jwcarman.pawl.Notebook.Job;

/** An application's own code may fail in any way at all, and a worker must go on. */
@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class BrokenCodeTest {

  private static final Duration OFTEN = Duration.ofMillis(5);

  enum Failure {
    EXCEPTION {
      @Override
      void happen() {
        throw new IllegalStateException("broken");
      }
    },
    ERROR {
      @Override
      void happen() {
        throw new AssertionError("cannot get here");
      }
    };

    abstract void happen();
  }

  /** Breaks when performing "break", and when told that "spoil" was abandoned. */
  private static final class Breaking implements TaskHandler<Job, String> {
    private final AtomicInteger performed = new AtomicInteger();
    private final AtomicInteger toldOfSpoil = new AtomicInteger();
    private final Failure failure;

    Breaking(Failure failure) {
      this.failure = failure;
    }

    @Override
    public TaskPolicy policyFor(Job job) {
      return TaskPolicy.once().backoff(Backoff.fixed(OFTEN));
    }

    @Override
    public TaskOutcome<String> perform(Job job, TaskContext context) throws Exception {
      performed.incrementAndGet();
      if (job.name().equals("break")) {
        failure.happen();
      }
      if (job.name().equals("spoil")) {
        throw new IOException("down");
      }
      return TaskOutcome.tell("done");
    }

    @Override
    public Optional<String> onAbandoned(AbandonedTask<Job> abandoned, TaskContext context) {
      if (abandoned instanceof AbandonedTask.Known<Job> known
          && known.task().name().equals("spoil")) {
        toldOfSpoil.incrementAndGet();
        failure.happen();
      }
      return Optional.of("abandoned");
    }
  }

  private final Shelf shelf = new Shelf();

  private Engine<Notebook, String, String, Job> notebooks(Clock clock, Breaking handler) {
    return Notebook.servers(shelf, clock).get().taskHandler(handler).engine();
  }

  @ParameterizedTest
  @EnumSource
  void an_attempt_that_breaks_has_failed(Failure failure) {
    var notebooks = notebooks(Clock.systemUTC(), new Breaking(failure));
    try (var _ = Worker.start(notebooks, OFTEN, 1)) {
      notebooks.tell("a", "do break");
      await().until(() -> notebooks.state("a").notes().contains("abandoned"));
      notebooks.tell("b", "do ship");
      await().until(() -> notebooks.state("b").notes().contains("done"));
    }
  }

  @ParameterizedTest
  @EnumSource
  void a_task_that_cannot_be_abandoned_is_tried_once_a_minute_and_holds_up_nobody(Failure failure) {
    var time = new VirtualTime(Instant.EPOCH);
    var handler = new Breaking(failure);
    var notebooks = notebooks(time, handler);
    notebooks.tell("a", "do spoil");
    time.advance(Duration.ofDays(7));
    try (var _ = Worker.start(notebooks, OFTEN, 1)) {
      for (int i = 0; i < 20; i++) {
        String id = "ok-" + i;
        notebooks.tell(id, "do ship");
        await().until(() -> notebooks.state(id).notes().contains("done"));
      }
      assertThat(handler.toldOfSpoil).hasValue(1);
      time.advance(Duration.ofMinutes(1));
      await().until(() -> handler.toldOfSpoil.get() == 2);
    }
    assertThat(notebooks.openTasks("a")).containsExactly(new Job("spoil"));
  }

  @ParameterizedTest
  @EnumSource
  void being_told_of_an_abandoned_task_breaks_only_once(Failure failure) {
    var handler = new Breaking(failure);
    var notebooks = notebooks(new VirtualTime(Instant.EPOCH), handler);
    try (var _ = Worker.start(notebooks, OFTEN, 1)) {
      notebooks.tell("a", "do spoil");
      await().until(() -> handler.toldOfSpoil.get() > 0);
      // There is one slot, so by now the other is dealt with.
      notebooks.tell("b", "do ship");
      await().until(() -> notebooks.state("b").notes().contains("done"));
    }
    assertThat(handler.toldOfSpoil).hasValue(1);
  }

  /** Rules that can no longer apply what has happened, as after a bad release. */
  @ParameterizedTest
  @EnumSource
  void nothing_is_attempted_while_the_rules_cannot_say_what_has_happened(Failure failure) {
    var time = new VirtualTime(Instant.EPOCH);
    var handler = new Breaking(failure);
    notebooks(time, handler).tell("a", "do ship");
    var broken =
        shelf
            .servers(
                time,
                new Decider<Notebook, String, String, Job>() {
                  @Override
                  public Notebook initial() {
                    return new Notebook();
                  }

                  @Override
                  public Notebook apply(Notebook state, String event) {
                    failure.happen();
                    return state;
                  }

                  @Override
                  public Decision<String, Job> decide(Notebook state, String command, Instant now) {
                    return ignore();
                  }
                })
            .get()
            .snapshots(Snapshots.<Notebook>everyStep().revision(2))
            .taskHandler(handler)
            .engine();
    assertThatThrownBy(broken::runDue).isInstanceOf(RuntimeException.class);
    assertThat(handler.performed).hasValue(0);
    time.advance(Duration.ofMinutes(1));
    var mended = notebooks(time, handler);
    mended.runDue();
    assertThat(mended.state("a").notes()).containsExactly("do ship", "done");
  }

  /** A test that drives the state machine itself should fail for the same reason its code did. */
  @Test
  void somebody_running_it_by_hand_sees_what_broke() {
    var time = new VirtualTime(Instant.EPOCH);
    var notebooks = notebooks(time, new Breaking(Failure.EXCEPTION));
    notebooks.tell("a", "do spoil");
    time.advance(Duration.ofDays(7));
    assertThatIllegalStateException().isThrownBy(notebooks::runDue).withMessage("broken");
  }

  @Test
  void a_task_that_cannot_be_handed_back_gives_up_its_place() {
    var handler = new Breaking(Failure.EXCEPTION);
    var time = new VirtualTime(Instant.EPOCH);
    var notebooks = notebooks(time, handler);
    notebooks.tell("a", "do ship");
    shelf.spoilTasks();
    shelf.failNextSettlements(1);
    try (var _ = Worker.start(notebooks, OFTEN, 1)) {
      await().until(() -> shelf.open("test").tasks("a").getFirst().progress().attemptsMade() == 1);
      notebooks.tell("b", "do ship");
      await().until(() -> notebooks.state("b").notes().contains("done"));
    }
    assertThat(handler.performed).hasValue(1);
  }
}
