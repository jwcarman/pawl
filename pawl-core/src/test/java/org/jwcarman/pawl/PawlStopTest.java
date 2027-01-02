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
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Taking no more tasks, whatever else is going on. */
@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PawlStopTest {

  private static final Duration SOON = Duration.ofSeconds(10);

  private final Pawl pawl = Pawl.on(new Shelf(), Shelf.JSON).pollEvery(Duration.ofMillis(5));
  private final BlockingQueue<String> performed = new LinkedBlockingQueue<>();
  private final CountDownLatch finish = new CountDownLatch(1);
  private final Semaphore finished = new Semaphore(0);

  @AfterEach
  void leave_nothing_running() {
    finish.countDown();
    finished.release();
    pawl.close();
  }

  /**
   * Its "hold" goes on until {@link #finish}, and its "cling" until {@link #finished}, even if
   * interrupted.
   */
  private StateMachine<Notebook, String, String> notebooks(Pawl on, String name) {
    var jobs =
        new Notebook.Jobs(
            TaskPolicy.once(),
            (job, context) -> {
              performed.add(context.instanceId());
              if (job.name().equals("hold")) {
                finish.await();
              } else if (job.name().equals("cling")) {
                finished.acquireUninterruptibly();
                finished.release();
              }
              return TaskOutcome.tell("done");
            });
    return on.stateMachine(name)
        .smartStates(Notebook.class, _ -> new Notebook())
        .tasks(jobs)
        .build();
  }

  private StateMachine<Notebook, String, String> holding() throws InterruptedException {
    var notebooks = notebooks(pawl, "notebooks");
    pawl.start();
    notebooks.tell("held", "do hold");
    assertThat(performed.take()).isEqualTo("held");
    return notebooks;
  }

  /** Another thread that is waiting in {@link Pawl#close}. */
  private Thread closing() {
    Thread closer = Thread.startVirtualThread(pawl::close);
    await().until(() -> closer.getState() == Thread.State.WAITING);
    return closer;
  }

  private void assertNothingIsPerformed() {
    await().during(Duration.ofMillis(200)).until(performed::isEmpty);
  }

  @Test
  void does_not_wait_for_a_running_attempt_whose_outcome_is_still_saved() throws Exception {
    var notebooks = holding();
    assertTimeoutPreemptively(SOON, pawl::stop);
    assertThat(notebooks.state("held").notes()).containsExactly("do hold");
    finish.countDown();
    await().until(() -> notebooks.state("held").notes().equals(List.of("do hold", "done")));
  }

  @Test
  void commands_are_still_taken_and_their_tasks_left_until_it_is_started_again() throws Exception {
    var notebooks = holding();
    pawl.stop();
    assertThat(notebooks.tell("b", "do ship")).isInstanceOf(TellOutcome.Accepted.class);
    assertNothingIsPerformed();
    finish.countDown();
    pawl.close();
    assertThat(performed).isEmpty();
    assertThat(notebooks.state("b").notes()).containsExactly("do ship");
    pawl.start();
    await().until(() -> notebooks.state("b").notes().contains("done"));
  }

  @Test
  void stops_every_state_machine() {
    var one = notebooks(pawl, "one");
    var other = notebooks(pawl.pollEvery(Duration.ofMillis(10)), "other");
    pawl.start();
    pawl.stop();
    one.tell("a", "do ship");
    other.tell("b", "do ship");
    assertNothingIsPerformed();
  }

  @Test
  void does_not_wait_for_somebody_who_is_closing() throws Exception {
    var notebooks = holding();
    Thread closer = closing();
    assertTimeoutPreemptively(SOON, pawl::stop);
    assertThat(closer.isAlive()).isTrue();
    finish.countDown();
    closer.join();
    assertThat(notebooks.state("held").notes()).containsExactly("do hold", "done");
  }

  @Test
  void closing_afterwards_waits_for_what_is_still_running() throws Exception {
    var notebooks = holding();
    pawl.stop();
    Thread closer = closing();
    assertThat(closer.join(Duration.ofMillis(200))).isFalse();
    finish.countDown();
    closer.join();
    assertThat(notebooks.state("held").notes()).containsExactly("do hold", "done");
  }

  @Test
  void everybody_who_is_closing_waits() throws Exception {
    holding();
    Thread one = closing();
    Thread other = closing();
    assertThat(one.join(Duration.ofMillis(200))).isFalse();
    assertThat(other.isAlive()).isTrue();
    finish.countDown();
    one.join();
    other.join();
  }

  @Test
  void a_state_machine_made_afterwards_is_not_started() throws Exception {
    holding();
    pawl.stop();
    notebooks(pawl, "stopped").tell("a", "do ship");
    Thread closer = closing();
    notebooks(pawl, "closing").tell("b", "do ship");
    assertNothingIsPerformed();
    finish.countDown();
    closer.join();
    assertThat(performed).isEmpty();
    pawl.start();
    assertThat(List.of(performed.take(), performed.take())).containsExactlyInAnyOrder("a", "b");
  }

  @Test
  void cannot_be_started_again_until_it_is_closed() {
    pawl.start();
    pawl.stop();
    assertThatIllegalStateException().isThrownBy(pawl::start).withMessageContaining("close()");
    pawl.close();
    assertThatNoException().isThrownBy(pawl::start);
  }

  @Test
  void cannot_be_started_while_somebody_is_closing() throws Exception {
    holding();
    Thread closer = closing();
    assertTimeoutPreemptively(
        SOON, () -> assertThatIllegalStateException().isThrownBy(pawl::start));
    finish.countDown();
    closer.join();
    assertThatNoException().isThrownBy(pawl::start);
  }

  @Test
  void stopping_what_was_never_started_does_not_keep_it_from_starting() throws Exception {
    pawl.stop();
    notebooks(pawl, "notebooks").tell("a", "do ship");
    pawl.start();
    assertThat(performed.take()).isEqualTo("a");
  }

  @Test
  void stopping_again_or_once_closed_does_nothing() throws Exception {
    var notebooks = notebooks(pawl, "notebooks");
    pawl.start();
    pawl.stop();
    pawl.stop();
    pawl.close();
    pawl.stop();
    pawl.start();
    notebooks.tell("a", "do ship");
    assertThat(performed.take()).isEqualTo("a");
  }

  @Test
  void somebody_who_gives_up_closing_leaves_it_to_be_closed() throws Exception {
    var notebooks = notebooks(pawl, "notebooks");
    pawl.start();
    notebooks.tell("held", "do cling");
    assertThat(performed.take()).isEqualTo("held");
    Thread impatient = closing();
    impatient.interrupt();
    impatient.join();
    assertThatIllegalStateException().isThrownBy(pawl::start);
    Thread closer = closing();
    assertThat(closer.join(Duration.ofMillis(200))).isFalse();
    finished.release();
    closer.join();
    assertThatNoException().isThrownBy(pawl::start);
  }

  /** However late the other is, it must not take the new worker for the one it was closing. */
  @Test
  void can_be_started_again_while_somebody_else_is_still_returning_from_a_close() throws Exception {
    try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
      for (int round = 0; round < 500; round++) {
        Pawl raced = Pawl.on(new Shelf(), Shelf.JSON).pollEvery(Duration.ofMillis(5));
        var notebooks = notebooks(raced, "raced");
        raced.start();
        var one = threads.submit(raced::close);
        var other = threads.submit(raced::close);
        while (!one.isDone() && !other.isDone()) {
          Thread.onSpinWait();
        }
        raced.start();
        one.get();
        other.get();
        raced.close();
        notebooks.tell("a", "do ship");
      }
    }
    assertNothingIsPerformed();
  }

  /** Whoever comes first, nothing is left running once all of those closing have returned. */
  @Test
  void no_worker_is_left_running_however_it_is_raced() throws Exception {
    try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
      for (int round = 0; round < 200; round++) {
        Pawl raced = Pawl.on(new Shelf(), Shelf.JSON).pollEvery(Duration.ofMillis(5));
        var before = notebooks(raced, "before");
        raced.start();
        var during = threads.submit(() -> notebooks(raced, "during"));
        threads.invokeAll(
            List.of(
                Executors.callable(raced::close),
                Executors.callable(raced::stop),
                Executors.callable(raced::close)));
        before.tell("a", "do ship");
        during.get().tell("b", "do ship");
      }
    }
    assertNothingIsPerformed();
  }
}
