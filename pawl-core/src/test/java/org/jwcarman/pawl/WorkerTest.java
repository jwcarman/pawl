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
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.jwcarman.pawl.Counter.Command;
import org.jwcarman.pawl.Counter.Event;
import org.jwcarman.pawl.store.SavedTask.Status;

@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class WorkerTest {

  /** So long that anything performed was started by a wake-up, not a poll. */
  private static final Duration NEVER = Duration.ofHours(1);

  private final List<String> reported = Collections.synchronizedList(new ArrayList<>());
  private final Consumer<TaskContext> report = context -> reported.add(context.instanceId());

  /** Counters on several servers that share what is saved. */
  private static Supplier<Shelf.Ruled<Integer, Command, Event, Counter.Task>> servers() {
    return new Shelf()
        .servers(Clock.systemUTC(), Integer.class, Event.class, Counter.Task.class, new Counter());
  }

  private static TestableMachine<Integer, Command, Event, Counter.Task> counters(
      Supplier<Shelf.Ruled<Integer, Command, Event, Counter.Task>> servers,
      Consumer<TaskContext> reporter) {
    return servers.get().tasks(new Counter.Reporter(reporter)).testable();
  }

  private static void hold(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  @Test
  void performs_what_is_told_without_waiting_for_a_poll() {
    var counters = counters(servers(), report);
    try (var _ = Worker.start(counters.runner(), NEVER, 4)) {
      for (int i = 0; i < 50; i++) {
        counters.tell("m" + i % 5, new Command.Add(1));
      }
      await()
          .until(() -> IntStream.range(0, 5).allMatch(i -> counters.openTasks("m" + i).isEmpty()));
    }
    assertThat(reported).hasSize(50);
    for (int i = 0; i < 5; i++) {
      assertThat(counters.openTasks("m" + i)).isEmpty();
      assertThat(counters.state("m" + i)).isEqualTo(10);
    }
  }

  @Test
  void performs_several_at_once_but_no_more_than_asked() {
    AtomicInteger running = new AtomicInteger();
    AtomicInteger most = new AtomicInteger();
    CountDownLatch full = new CountDownLatch(3);
    var counters =
        counters(
            servers(),
            context -> {
              most.accumulateAndGet(running.incrementAndGet(), Math::max);
              full.countDown();
              hold(full);
              running.decrementAndGet();
            });
    for (int i = 0; i < 12; i++) {
      counters.tell("m" + i, new Command.Add(1));
    }
    try (var _ = Worker.start(counters.runner(), NEVER, 3)) {
      await()
          .until(() -> IntStream.range(0, 12).allMatch(i -> counters.openTasks("m" + i).isEmpty()));
    }
    assertThat(most.get()).isEqualTo(3);
  }

  @Test
  void polls_for_work_left_by_somebody_else() {
    var servers = servers();
    try (var _ = Worker.start(counters(servers, report).runner(), Duration.ofMillis(50), 1)) {
      counters(servers, report).tell("a", new Command.Add(1));
      await().until(() -> !reported.isEmpty());
    }
    assertThat(reported).containsExactly("a");
  }

  @Test
  void closing_waits_for_what_is_running_and_starts_nothing_else() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch finish = new CountDownLatch(1);
    var counters =
        counters(
            servers(),
            context -> {
              started.countDown();
              hold(finish);
              report.accept(context);
            });
    counters.tell("a", new Command.Add(1));
    counters.tell("b", new Command.Add(1));
    Worker worker = Worker.start(counters.runner(), NEVER, 1);
    started.await();
    Thread closer = Thread.startVirtualThread(worker::close);
    assertThat(closer.join(Duration.ofMillis(200))).isFalse();
    finish.countDown();
    closer.join();
    assertThat(reported).hasSize(1);
    assertThat(counters.openTasks(reported.getFirst())).isEmpty();
  }

  @Test
  void closing_does_not_wait_for_an_attempt_that_is_out_of_time() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    CountDownLatch interrupted = new CountDownLatch(1);
    TaskHandler<Notebook.Job, String> stuck =
        new TaskHandler<>() {
          @Override
          public TaskPolicy policyFor(Notebook.Job job) {
            return TaskPolicy.once().attemptTimeout(Duration.ofMillis(100));
          }

          @Override
          public TaskOutcome<String> perform(Notebook.Job job, TaskContext context)
              throws Exception {
            started.countDown();
            try {
              new CountDownLatch(1).await();
              return TaskOutcome.done();
            } finally {
              interrupted.countDown();
            }
          }

          @Override
          public Optional<String> onAbandoned(
              AbandonedTask<Notebook.Job> abandoned, TaskContext context) {
            return Optional.empty();
          }
        };
    var notebooks = Notebook.servers(Clock.systemUTC()).get().tasks(stuck).testable();
    Worker worker = Worker.start(notebooks.runner(), NEVER, 1);
    notebooks.tell("a", "do hang");
    started.await();
    worker.close();
    assertThat(interrupted.await(5, TimeUnit.SECONDS)).isTrue();
  }

  @Test
  void closing_waits_even_if_somebody_else_gave_up_waiting() throws Exception {
    CountDownLatch started = new CountDownLatch(1);
    Semaphore finish = new Semaphore(0);
    var counters =
        counters(
            servers(),
            context -> {
              started.countDown();
              finish.acquireUninterruptibly();
              report.accept(context);
            });
    counters.tell("a", new Command.Add(1));
    Worker worker = Worker.start(counters.runner(), NEVER, 1);
    started.await();
    Thread impatient = Thread.startVirtualThread(worker::close);
    impatient.interrupt();
    impatient.join();
    Thread closer = Thread.startVirtualThread(worker::close);
    assertThat(closer.join(Duration.ofMillis(200))).isFalse();
    finish.release();
    closer.join();
    assertThat(reported).containsExactly("a");
  }

  @Test
  void closing_again_does_nothing() {
    var counters = counters(servers(), report);
    Worker worker = Worker.start(counters.runner(), NEVER, 2);
    counters.tell("a", new Command.Add(1));
    worker.close();
    assertThatNoException().isThrownBy(worker::close);
  }

  @Test
  void a_broken_machine_does_not_stop_it() {
    var counters = counters(servers(), report);
    try (var _ = Worker.start(counters.runner(), NEVER, 1)) {
      counters.tell("bad", new Command.Add(-1));
      await().until(() -> reported.contains("bad"));
      counters.tell("good", new Command.Add(1));
      await().until(() -> reported.contains("good"));
    }
    assertThat(counters.openTasks("good")).isEmpty();
  }

  /** Performs "do hold" until told to stop, and gives everything else a tenth of a second. */
  private record Holding(Duration holdFor, CountDownLatch finish, List<String> performed)
      implements TaskHandler<Notebook.Job, String> {

    private static final Duration SOON = Duration.ofMillis(100);

    @Override
    public TaskPolicy policyFor(Notebook.Job job) {
      return job.name().equals("hold")
          ? TaskPolicy.once(holdFor)
          : TaskPolicy.once(SOON).totalTimeout(SOON);
    }

    @Override
    public TaskOutcome<String> perform(Notebook.Job job, TaskContext context) {
      performed.add(context.instanceId());
      if (job.name().equals("hold")) {
        hold(finish);
      }
      return TaskOutcome.tell("done");
    }

    @Override
    public Optional<String> onAbandoned(
        AbandonedTask<Notebook.Job> abandoned, TaskContext context) {
      if (abandoned.equals(new AbandonedTask.Expired<>(new Notebook.Job("fail")))) {
        throw new IllegalStateException("broken handler");
      }
      return Optional.of("abandoned");
    }
  }

  @Test
  void an_attempt_that_outlives_its_timeout_gives_up_its_place() {
    CountDownLatch finish = new CountDownLatch(1);
    var handler = new Holding(Duration.ofMillis(100), finish, reported);
    var notebooks = Notebook.servers(Clock.systemUTC()).get().tasks(handler).testable();
    try (var _ = Worker.start(notebooks.runner(), Duration.ofMillis(20), 1)) {
      try {
        notebooks.tell("stuck", "do hold");
        await().until(() -> notebooks.state("stuck").notes().contains("abandoned"));
        notebooks.tell("next", "do hold");
        await().until(() -> notebooks.state("next").notes().contains("abandoned"));
      } finally {
        finish.countDown();
      }
    }
    assertThat(reported).containsExactly("stuck", "next");
    assertThat(notebooks.state("stuck").notes()).containsExactly("do hold", "abandoned");
  }

  @Test
  void a_deadline_is_kept_while_every_place_is_taken() {
    CountDownLatch finish = new CountDownLatch(1);
    var handler = new Holding(NEVER, finish, reported);
    var notebooks = Notebook.servers(Clock.systemUTC()).get().tasks(handler).testable();
    try (var _ = Worker.start(notebooks.runner(), Duration.ofMillis(20), 1)) {
      try {
        notebooks.tell("slow", "do hold");
        await().until(() -> reported.contains("slow"));
        notebooks.tell("broken", "do fail");
        notebooks.tell("late", "do ship");
        await().until(() -> notebooks.state("late").notes().contains("abandoned"));
        assertThat(notebooks.state("slow").notes()).containsExactly("do hold");
      } finally {
        finish.countDown();
      }
    }
    assertThat(reported).containsExactly("slow");
    assertThat(notebooks.state("slow").notes()).containsExactly("do hold", "done");
  }

  @Test
  void needs_somewhere_to_put_work() {
    var counters = servers().get().tasks(new Counter.Reporter(report));
    assertThatThrownBy(() -> counters.tasksAtOnce(0)).isInstanceOf(IllegalArgumentException.class);
  }

  /** More than one statement forgets, so that it is seen to go round again. */
  @Test
  void forgets_old_replies_however_many_there_are() {
    Shelf shelf = new Shelf();
    remembered(shelf, 2_500);
    var counters =
        counters(
            () ->
                shelf
                    .servers(
                        Clock.systemUTC(),
                        Integer.class,
                        Event.class,
                        Counter.Task.class,
                        new Counter())
                    .get(),
            report);
    try (var _ = Worker.start(counters.runner(), NEVER, 4)) {
      await().until(() -> shelf.remembered() == 0);
    }
  }

  @Test
  void goes_on_performing_tasks_while_old_replies_cannot_be_forgotten() {
    Shelf shelf = new Shelf();
    remembered(shelf, 1);
    shelf.failNextForgets(3);
    var counters =
        counters(
            () ->
                shelf
                    .servers(
                        Clock.systemUTC(),
                        Integer.class,
                        Event.class,
                        Counter.Task.class,
                        new Counter())
                    .get(),
            report);
    try (var _ = Worker.start(counters.runner(), Duration.ofMillis(10), 4)) {
      counters.tell("a", new Command.Add(1));
      await().until(() -> reported.contains("a"));
      await().until(() -> shelf.remembered() == 0);
    }
  }

  private static void remembered(Shelf shelf, int replies) {
    var store = shelf.taskStore("test");
    for (int i = 0; i < replies; i++) {
      store.add(
          List.of(
              Task.create(
                      UUID.randomUUID(),
                      "a",
                      0,
                      new byte[0],
                      new Decision.When.Immediate(),
                      TaskPolicy.once(),
                      Instant.EPOCH,
                      Optional.empty())
                  .over(Status.ANSWERED, Instant.EPOCH)));
    }
  }
}
