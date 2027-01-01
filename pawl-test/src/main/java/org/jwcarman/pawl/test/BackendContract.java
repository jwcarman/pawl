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
package org.jwcarman.pawl.test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.jwcarman.codec.Codec;
import org.jwcarman.pawl.Backoff;
import org.jwcarman.pawl.Projection;
import org.jwcarman.pawl.Recorded;
import org.jwcarman.pawl.Saved;
import org.jwcarman.pawl.store.Backend;
import org.jwcarman.pawl.store.Current;
import org.jwcarman.pawl.store.EventStore;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.SavedTask.Progress;
import org.jwcarman.pawl.store.SavedTask.Status;
import org.jwcarman.pawl.store.TaskStore;

/**
 * The tests every {@link Backend} must pass. Extend this and say which to test.
 *
 * <p>It cannot check how a backend joins a transaction that the application began itself, because
 * each has its own kind. One that can needs tests of its own for that.
 */
@Timeout(60)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
public abstract class BackendContract {

  private static final Instant NOON = Instant.parse("2026-01-01T12:00:00.123Z");

  /** Strings with where they belong, which is the only place they can be read. */
  private record Placed(Saved place) implements Codec<String> {
    @Override
    public byte[] encode(String value) {
      return bytes(place + "|" + value);
    }

    @Override
    public String decode(byte[] bytes) {
      String text = new String(bytes, StandardCharsets.UTF_8);
      if (!text.startsWith(place + "|")) {
        throw new AssertionError("read as " + place + ", but saved as " + text);
      }
      return text.substring(place.toString().length() + 1);
    }
  }

  /** Everything that has happened, one after another. "bad" cannot be taken. */
  private static final Projection<String, String> STORY =
      Projection.of(
          id -> id + ":",
          (state, event) -> {
            if (event.equals("bad")) {
              throw new IllegalArgumentException("cannot take that");
            }
            return state + " " + event;
          });

  private final String name = "contract-" + UUID.randomUUID();
  private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();

  /** What to test. May be shared by every test: each uses a state machine of its own. */
  protected abstract Backend backend();

  @AfterEach
  void stop() {
    threads.shutdownNow();
  }

  private EventStore<String, String> eventStore() {
    return eventStore(name);
  }

  private EventStore<String, String> eventStore(String stateMachine) {
    return backend().eventStore(stateMachine, STORY, Placed::new, Placed::new);
  }

  private TaskStore taskStore() {
    return backend().taskStore(name);
  }

  private static byte[] bytes(String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }

  private void inTransaction(Runnable work) {
    backend()
        .inTransaction(() -> {
          work.run();
          return null;
        });
  }

  private Current<String> append(String instanceId, String... events) {
    return backend()
        .inTransaction(() -> {
          EventStore<String, String> store = eventStore();
          return store.append(store.lock(instanceId), List.of(events), NOON);
        });
  }

  /** An instance to which one thing has happened, with these tasks. */
  private void create(SavedTask... tasks) {
    String instanceId = tasks[0].instanceId();
    inTransaction(() -> {
      append(instanceId, "created");
      taskStore().add(List.of(tasks));
    });
  }

  private static SavedTask task(
      String instanceId, int position, Instant createdAt, Instant actionableAt) {
    return new SavedTask(
        UUID.randomUUID(),
        instanceId,
        position,
        bytes("task " + position),
        new SavedTask.Limits(
            4,
            Duration.ofMillis(1_500),
            new Backoff(Duration.ofMillis(250), 1.5, Duration.ofSeconds(30))),
        createdAt,
        createdAt.plus(Duration.ofHours(position)),
        createdAt.plus(Duration.ofDays(10)),
        // One that was being traced, and one that was not.
        position == 0
            ? Optional.of(
                "traceparent: 00-" + "a".repeat(32) + "-" + "b".repeat(16) + "-01\nbaggage: k=v")
            : Optional.empty(),
        new Progress(Status.PENDING, 0, actionableAt));
  }

  private static SavedTask due(String instanceId, Instant at) {
    return task(instanceId, 0, NOON, at);
  }

  private static SavedTask running(SavedTask task, int attemptsMade, Instant deadline) {
    return new SavedTask(
        task.id(),
        task.instanceId(),
        task.position(),
        task.body(),
        task.limits(),
        task.createdAt(),
        task.firstDue(),
        deadline,
        task.traceContext(),
        new Progress(Status.RUNNING, attemptsMade, task.progress().actionableAt()));
  }

  private Optional<SavedTask> lock(SavedTask task) {
    return taskStore().lock(task.instanceId(), task.id());
  }

  private Optional<SavedTask> find(SavedTask task) {
    return taskStore().find(task.instanceId(), task.id());
  }

  private void save(SavedTask task) {
    inTransaction(() -> {
      assertThat(lock(task)).isPresent();
      taskStore().save(task);
    });
  }

  private void remove(SavedTask task) {
    inTransaction(() -> taskStore().remove(lock(task).orElseThrow()));
  }

  private static List<UUID> ids(List<SavedTask> tasks) {
    return tasks.stream().map(SavedTask::id).toList();
  }

  private <R> R soon(Callable<R> work) throws Exception {
    return threads.submit(work).get(10, TimeUnit.SECONDS);
  }

  private static void await(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  private static void assertThatIs(Current<String> current, String state, int version) {
    assertThat(current.instanceId()).isEqualTo("a");
    assertThat(current.state()).isEqualTo(state);
    assertThat(current.version()).isEqualTo(version);
  }

  @Nested
  class Events {

    @Test
    void have_not_happened_to_a_new_instance() {
      assertThatIs(eventStore().current("a"), "a:", 0);
      assertThat(eventStore().history("a")).isEmpty();
    }

    @Test
    void lead_to_the_state_that_appending_them_says() {
      Current<String> appended = append("a", "one", "two");
      assertThatIs(appended, "a: one two", 2);
      assertThatIs(eventStore().current("a"), "a: one two", 2);
      assertThatIs(append("a", "three"), "a: one two three", 3);
      assertThat(eventStore().current("a").state()).isEqualTo("a: one two three");
    }

    @Test
    void are_numbered_and_kept_in_order_with_when_they_happened() {
      append("a", "one", "two");
      append("a", "three");
      assertThat(eventStore().history("a"))
          .containsExactly(
              new Recorded<>(1, NOON, "one"),
              new Recorded<>(2, NOON, "two"),
              new Recorded<>(3, NOON, "three"));
    }

    @Test
    void and_states_are_saved_as_the_version_they_led_to() {
      List<Saved> saved = new ArrayList<>();
      EventStore<String, String> store =
          backend()
              .eventStore(
                  name, STORY, place -> noting(place, saved), place -> noting(place, saved));
      inTransaction(() -> store.append(store.lock("a"), List.of("one"), NOON));
      inTransaction(() -> store.append(store.lock("a"), List.of("two", "three"), NOON));
      assertThat(saved)
          .filteredOn(Saved.Event.class::isInstance)
          .containsExactly(
              new Saved.Event(name, "a", 1),
              new Saved.Event(name, "a", 2),
              new Saved.Event(name, "a", 3));
      // Not every backend saves states.
      assertThat(saved)
          .filteredOn(Saved.Snapshot.class::isInstance)
          .isSubsetOf(new Saved.Snapshot(name, "a", 1), new Saved.Snapshot(name, "a", 3));
    }

    private static Codec<String> noting(Saved place, List<Saved> saved) {
      var codec = new Placed(place);
      return new Codec<>() {
        @Override
        public byte[] encode(String value) {
          saved.add(place);
          return codec.encode(value);
        }

        @Override
        public String decode(byte[] bytes) {
          return codec.decode(bytes);
        }
      };
    }

    @Test
    void are_not_saved_if_the_state_cannot_take_one() {
      append("a", "one");
      assertThatThrownBy(() -> append("a", "two", "bad")).hasMessage("cannot take that");
      assertThat(eventStore().current("a").state()).isEqualTo("a: one");
      assertThat(append("a", "three").version()).isEqualTo(2);
    }

    @Test
    void can_be_read_by_the_transaction_that_appended_them() {
      inTransaction(() -> {
        append("a", "one");
        assertThat(eventStore().current("a").state()).isEqualTo("a: one");
        assertThat(append("a", "two").state()).isEqualTo("a: one two");
        assertThat(eventStore().history("a")).hasSize(2);
      });
      assertThat(eventStore().current("a").state()).isEqualTo("a: one two");
    }

    @Test
    void cannot_be_appended_to_an_instance_as_it_no_longer_is() {
      Current<String> old = append("a", "one");
      append("a", "two");
      assertThatThrownBy(() ->
              inTransaction(() -> {
                eventStore().lock("a");
                eventStore().append(old, List.of("three"), NOON);
              }))
          .isInstanceOf(RuntimeException.class);
      assertThat(eventStore().current("a").state()).isEqualTo("a: one two");
    }

    @Test
    void cannot_be_lost_by_rivals() throws Exception {
      Callable<Integer> add = () -> append("a", "more").version();
      List<Integer> versions = new ArrayList<>();
      for (Future<Integer> added : threads.invokeAll(Collections.nCopies(100, add))) {
        versions.add(added.get());
      }
      assertThat(versions).doesNotHaveDuplicates();
      assertThat(eventStore().history("a")).hasSize(100);
    }
  }

  @Nested
  class Keeping_apart {

    @Test
    void instances_and_state_machines() {
      create(due("a", NOON));
      String other = name + "-2";
      assertThat(eventStore().current("b").version()).isZero();
      assertThat(taskStore().open("b")).isEmpty();
      assertThat(eventStore(other).current("a").version()).isZero();
      assertThat(eventStore(other).history("a")).isEmpty();
      TaskStore others = backend().taskStore(other);
      assertThat(others.open("a")).isEmpty();
      assertThat(others.claim(NOON, 10)).isEmpty();
      assertThat(others.nextDue(NOON.minusMillis(1))).isEmpty();
    }

    @Test
    void ids_of_200_characters_in_any_language() {
      String id = "\u6CE8\u6587/' \"%_".repeat(25);
      create(due(id, NOON));
      assertThat(eventStore().current(id).version()).isEqualTo(1);
      assertThat(taskStore().claim(NOON, 1)).extracting(SavedTask::instanceId).containsExactly(id);
    }
  }

  @Nested
  class A_transaction {

    @Test
    void that_fails_leaves_nothing() {
      SavedTask kept = due("a", NOON);
      create(kept);
      SavedTask another = due("a", NOON);
      List<String> ran = new ArrayList<>();
      assertThatIllegalStateException()
          .isThrownBy(() ->
              inTransaction(() -> {
                append("a", "one");
                taskStore().add(List.of(another));
                taskStore().remove(lock(kept).orElseThrow());
                backend().afterCommit(() -> ran.add("committed"));
                throw new IllegalStateException("broken");
              }))
          .withMessage("broken");
      assertThat(eventStore().history("a")).hasSize(1);
      assertThat(ids(taskStore().open("a"))).containsExactly(kept.id());
      assertThat(ran).isEmpty();
    }

    @Test
    void is_seen_by_nobody_else_until_it_commits() {
      SavedTask task = due("a", NOON);
      inTransaction(() -> {
        create(task);
        try {
          assertThat(soon(() -> eventStore().current("a").version())).isZero();
          assertThat(soon(() -> taskStore().open("a"))).isEmpty();
          assertThat(soon(() -> taskStore().claim(NOON, 10))).isEmpty();
        } catch (Exception e) {
          throw new IllegalStateException(e);
        }
      });
      assertThat(eventStore().current("a").version()).isEqualTo(1);
      assertThat(ids(taskStore().claim(NOON, 10))).containsExactly(task.id());
    }

    @Test
    void runs_what_waits_for_it_once_it_has_committed() {
      List<Integer> seen = new ArrayList<>();
      inTransaction(() -> {
        inTransaction(
            () -> backend().afterCommit(() -> seen.add(eventStore().current("a").version())));
        append("a", "one");
        assertThat(seen).isEmpty();
      });
      assertThat(seen).containsExactly(1);
    }

    @Test
    void is_not_waited_for_when_there_is_none() {
      List<String> ran = new ArrayList<>();
      backend().afterCommit(() -> ran.add("now"));
      assertThat(ran).containsExactly("now");
    }

    @Test
    void is_needed_to_lock_an_instance() {
      EventStore<String, String> store = eventStore();
      assertThatIllegalStateException().isThrownBy(() -> store.lock("a"));
      assertThatIllegalStateException().isThrownBy(() -> store.tryLock("a"));
    }

    @Test
    void must_not_be_one_that_performs_tasks() {
      TaskStore store = taskStore();
      inTransaction(() -> {
        assertThatIllegalStateException().isThrownBy(() -> store.claim(NOON, 1));
        assertThatIllegalStateException().isThrownBy(() -> store.spent(NOON, 0, 1));
        assertThatIllegalStateException().isThrownBy(() -> store.forget(NOON, 1));
      });
    }
  }

  @Nested
  class A_task {

    @Test
    void comes_back_as_it_was_created() {
      SavedTask task = task("a", 3, NOON, NOON.plusMillis(1));
      create(task);
      assertThat(taskStore().open("a")).containsExactly(task);
      assertThat(find(task)).contains(task);
    }

    @Test
    void may_be_any_bytes() {
      byte[] body = {0, -1, 127, -128, 0};
      SavedTask like = due("a", NOON);
      SavedTask task =
          new SavedTask(
              like.id(),
              "a",
              0,
              body,
              like.limits(),
              like.createdAt(),
              like.firstDue(),
              like.deadline(),
              Optional.empty(),
              like.progress());
      create(task);
      assertThat(taskStore().open("a")).extracting(SavedTask::body).containsExactly(body);
    }

    @Test
    void keeps_everything_else_when_it_gets_further() {
      SavedTask task = due("a", NOON);
      SavedTask other = task("a", 1, NOON, NOON);
      create(task, other);
      SavedTask waiting =
          task.with(new Progress(Status.AWAITING_REPLY, 1, NOON.plus(Duration.ofMinutes(1))));
      save(waiting);
      assertThat(taskStore().open("a")).containsExactly(waiting, other);
      assertThat(eventStore().current("a").version()).as("nothing has happened").isEqualTo(1);
    }

    @Test
    void is_gone_once_it_is_removed() {
      SavedTask over = due("a", NOON);
      SavedTask open = task("a", 1, NOON, NOON);
      create(over, open);
      remove(over);
      assertThat(find(over)).isEmpty();
      assertThat(ids(taskStore().open("a"))).containsExactly(open.id());
      assertThat(ids(taskStore().claim(NOON, 10))).containsExactly(open.id());
    }

    @Test
    void is_found_as_it_now_is_and_only_for_its_own_instance() {
      SavedTask task = due("a", NOON);
      create(task);
      append("b", "one");
      SavedTask running = taskStore().claim(NOON, 1).getFirst();
      assertThat(find(task)).contains(running);
      inTransaction(() -> {
        assertThat(lock(task)).contains(running);
        for (String instanceId : List.of("b", "nobody")) {
          assertThat(taskStore().find(instanceId, task.id())).isEmpty();
          assertThat(taskStore().lock(instanceId, task.id())).isEmpty();
        }
        assertThat(taskStore().find("a", UUID.randomUUID())).isEmpty();
        assertThat(taskStore().lock("a", UUID.randomUUID())).isEmpty();
      });
      assertThat(backend().taskStore(name + "-2").find("a", task.id())).isEmpty();
    }

    @Test
    void is_listed_in_the_order_it_was_created() {
      SavedTask third = task("a", 0, NOON.plusMillis(1), NOON);
      SavedTask second = task("a", 1, NOON, NOON);
      SavedTask first = task("a", 0, NOON, NOON);
      create(third, second, first);
      assertThat(ids(taskStore().open("a"))).containsExactly(first.id(), second.id(), third.id());
    }

    @Test
    void is_next_due_after_now() {
      create(due("a", NOON), due("a", NOON.plusSeconds(2)), due("a", NOON.plusSeconds(1)));
      assertThat(taskStore().nextDue(NOON)).contains(NOON.plusSeconds(1));
      assertThat(taskStore().nextDue(NOON.plusSeconds(2))).isEmpty();
    }
  }

  @Nested
  class A_task_that_is_over {

    private final Instant until = NOON.plusSeconds(5);

    @Test
    void is_only_found_by_its_id() {
      SavedTask answered = due("a", NOON);
      SavedTask lastAttempt = running(due("a", NOON), 4, NOON.plusSeconds(1));
      create(answered, lastAttempt);
      save(answered.over(Status.ANSWERED, until));
      save(lastAttempt.over(Status.EXPIRED, until));
      assertThat(find(answered)).contains(answered.over(Status.ANSWERED, until));
      assertThat(find(lastAttempt)).contains(lastAttempt.over(Status.EXPIRED, until));
      assertThat(taskStore().open("a")).isEmpty();
      assertThat(taskStore().nextDue(NOON)).isEmpty();
      for (Instant now : List.of(NOON, until.minusMillis(1), until, until.plusMillis(1))) {
        assertThat(taskStore().claim(now, 10)).isEmpty();
        assertThat(taskStore().spent(now, 0, 10)).isEmpty();
      }
    }

    @Test
    void is_forgotten_when_its_time_comes() {
      SavedTask first = due("a", NOON);
      SavedTask open = due("a", NOON);
      SavedTask second = due("b", NOON);
      create(first, open);
      create(second);
      save(first.over(Status.ANSWERED, NOON.plusSeconds(1)));
      save(second.over(Status.ANSWERED, NOON.plusSeconds(2)));
      assertThat(taskStore().forget(NOON.plusMillis(999), 10)).isZero();
      assertThat(backend().taskStore(name + "-2").forget(NOON.plusSeconds(1), 10)).isZero();
      assertThat(taskStore().forget(NOON.plusSeconds(1), 10)).isEqualTo(1);
      assertThat(find(first)).isEmpty();
      assertThat(find(second)).isPresent();
      assertThat(taskStore().forget(NOON.plus(Duration.ofDays(99)), 10)).isEqualTo(1);
      assertThat(ids(taskStore().open("a"))).as("only those over").containsExactly(open.id());
    }

    @Test
    void is_forgotten_with_no_more_others_than_were_asked_for() {
      for (String instance : List.of("a", "b", "c")) {
        SavedTask one = due(instance, NOON);
        SavedTask two = due(instance, NOON);
        create(one, two);
        save(one.over(Status.ANSWERED, NOON));
        save(two.over(Status.EXPIRED, NOON));
      }
      assertThat(taskStore().forget(NOON, 3)).isEqualTo(3);
      assertThat(taskStore().forget(NOON, 2)).isEqualTo(2);
      assertThat(taskStore().forget(NOON, 3)).isEqualTo(1);
      assertThat(taskStore().forget(NOON, 3)).isZero();
    }
  }

  @Nested
  class Claiming {

    @Test
    void takes_due_tasks_across_instances_soonest_first() {
      create(due("a", NOON.plusMillis(1)));
      create(due("b", NOON));
      create(due("c", NOON.minusMillis(1)));
      assertThat(taskStore().claim(NOON, 10))
          .extracting(SavedTask::instanceId)
          .containsExactly("c", "b");
      assertThat(taskStore().claim(NOON, 10)).as("they have been taken").isEmpty();
    }

    @Test
    void takes_no_more_than_were_asked_for() {
      SavedTask first = due("a", NOON.minusMillis(1));
      SavedTask second = due("a", NOON);
      create(second, first);
      assertThat(ids(taskStore().claim(NOON, 1))).containsExactly(first.id());
      assertThat(ids(taskStore().claim(NOON, 1))).containsExactly(second.id());
    }

    @Test
    void has_a_task_running_until_its_attempt_is_out_of_time() {
      SavedTask task = due("a", NOON);
      create(task);
      Duration attempt = task.limits().attemptTimeout();
      Instant timeout = NOON.plus(attempt);
      SavedTask running = task.with(new Progress(Status.RUNNING, 1, timeout));
      assertThat(taskStore().claim(NOON, 1)).containsExactly(running);
      assertThat(taskStore().open("a")).containsExactly(running);
      assertThat(taskStore().claim(timeout.minusMillis(1), 1)).isEmpty();
      assertThat(taskStore().claim(timeout, 1))
          .containsExactly(task.with(new Progress(Status.RUNNING, 2, timeout.plus(attempt))));
    }

    @Test
    void gives_no_attempt_longer_than_the_task_has() {
      Instant deadline = NOON.plusMillis(700);
      create(running(due("a", NOON), 1, deadline));
      assertThat(taskStore().claim(NOON, 1))
          .extracting(claimed -> claimed.progress().actionableAt())
          .containsExactly(deadline);
    }

    @Test
    void leaves_tasks_with_no_attempt_left_to_make() {
      Instant never = NOON.plus(Duration.ofDays(10));
      SavedTask expired = running(due("b", NOON.minusMillis(3)), 0, NOON.minusMillis(1));
      SavedTask lost = running(due("a", NOON), 4, never);
      SavedTask lastAttemptLeft = running(due("c", NOON), 3, NOON.plusMillis(1));
      SavedTask stillRunning = running(due("d", NOON.plusMillis(1)), 4, never);
      SavedTask both = running(due("e", NOON.minusMillis(2)), 4, NOON.minusMillis(2));
      List.of(lost, expired, lastAttemptLeft, stillRunning, both).forEach(task -> create(task));
      TaskStore store = taskStore();
      assertThat(store.spent(NOON, 0, 10)).containsExactly(both, expired, lost);
      assertThat(store.spent(NOON, 0, 1)).containsExactly(both);
      assertThat(store.spent(NOON, 1, 10)).containsExactly(expired, lost);
      assertThat(backend().taskStore(name + "-2").spent(NOON, 0, 10)).isEmpty();
      assertThat(ids(store.claim(NOON, 10))).containsExactly(lastAttemptLeft.id());
    }

    @Test
    void gives_no_attempt_to_two_servers() throws Exception {
      int tasks = 200;
      for (int i = 0; i < tasks; i++) {
        create(due("m" + i % 20, NOON));
      }
      Callable<List<UUID>> server =
          () -> {
            List<UUID> mine = new ArrayList<>();
            List<SavedTask> batch = taskStore().claim(NOON, 7);
            while (!batch.isEmpty()) {
              assertThat(batch).hasSizeLessThanOrEqualTo(7);
              mine.addAll(ids(batch));
              batch = taskStore().claim(NOON, 7);
            }
            return mine;
          };
      List<UUID> all = new ArrayList<>();
      for (Future<List<UUID>> done : threads.invokeAll(Collections.nCopies(8, server))) {
        all.addAll(done.get());
      }
      // A server may stop while others hold the last few, but nobody is given what another has.
      assertThat(all).doesNotHaveDuplicates().hasSize(tasks);
    }

    /** Late failures, retries and claims, all at the same few tasks. */
    @Test
    void counts_attempts_once_each_however_many_servers_there_are() throws Exception {
      for (int i = 0; i < 5; i++) {
        create(patient(due("m" + i, NOON)));
      }
      Callable<List<String>> server =
          () -> {
            List<String> attempts = new ArrayList<>();
            for (int i = 0; i < 40; i++) {
              for (SavedTask claimed : taskStore().claim(NOON, 2)) {
                attempts.add(claimed.id() + "/" + claimed.progress().attemptsMade());
                again(claimed);
              }
            }
            return attempts;
          };
      List<String> all = new ArrayList<>();
      for (Future<List<String>> done : threads.invokeAll(Collections.nCopies(8, server))) {
        all.addAll(done.get());
      }
      assertThat(all).isNotEmpty().doesNotHaveDuplicates();
      int counted = 0;
      for (int i = 0; i < 5; i++) {
        counted += taskStore().open("m" + i).getFirst().progress().attemptsMade();
      }
      assertThat(counted).isEqualTo(all.size());
    }

    private static SavedTask patient(SavedTask task) {
      return new SavedTask(
          task.id(),
          task.instanceId(),
          task.position(),
          task.body(),
          new SavedTask.Limits(1_000_000, Duration.ofMinutes(1), task.limits().backoff()),
          task.createdAt(),
          task.firstDue(),
          task.deadline(),
          task.traceContext(),
          task.progress());
    }

    /** Has a task due again at once, if the attempt is still the latest. */
    private void again(SavedTask claimed) {
      int attempt = claimed.progress().attemptsMade();
      inTransaction(() ->
          lock(claimed)
              .filter(task -> task.progress().attemptsMade() == attempt)
              .ifPresent(task ->
                  taskStore().save(task.with(new Progress(Status.PENDING, attempt, NOON)))));
    }
  }

  @Nested
  class While_a_rival_is_busy {

    private final CountDownLatch busy = new CountDownLatch(1);
    private final CountDownLatch finish = new CountDownLatch(1);

    /** Does {@code work}, and then keeps what it locked until told to finish. */
    private Future<?> rival(Runnable work) {
      Future<?> rival =
          threads.submit(() ->
              inTransaction(() -> {
                work.run();
                busy.countDown();
                BackendContract.await(finish);
              }));
      BackendContract.await(busy);
      return rival;
    }

    private void finish(Future<?> rival) throws Exception {
      finish.countDown();
      rival.get(10, TimeUnit.SECONDS);
    }

    private Optional<String> tryLock(String instanceId) {
      return backend().inTransaction(() -> eventStore().tryLock(instanceId).map(Current::state));
    }

    @Test
    void trying_for_its_instance_says_so_and_does_not_wait() throws Exception {
      Future<?> rival = rival(() -> append("a", "rival"));
      Callable<Optional<String>> trying = () -> tryLock("a");
      assertThat(soon(trying)).isEmpty();
      assertThat(soon(() -> tryLock("b"))).contains("b:");
      finish(rival);
      assertThat(soon(trying)).contains("a: rival");
    }

    @Test
    void its_instance_is_waited_for() throws Exception {
      Future<?> rival = rival(() -> append("a", "rival"));
      Future<Current<String>> us = threads.submit(() -> append("a", "us"));
      assertThat(soon(() -> eventStore().current("a").version())).as("as it was").isZero();
      finish(rival);
      assertThat(us.get(10, TimeUnit.SECONDS).state()).isEqualTo("a: rival us");
    }

    @Test
    void other_tasks_of_its_instance_can_be_claimed() throws Exception {
      SavedTask task = due("a", NOON);
      create(task);
      Future<?> rival = rival(() -> append("a", "rival"));
      assertThat(ids(soon(() -> taskStore().claim(NOON, 1)))).containsExactly(task.id());
      finish(rival);
      assertThat(taskStore().open("a"))
          .extracting(kept -> kept.progress().status())
          .containsExactly(Status.RUNNING);
    }

    /** Or somebody would perform a task that has just been answered, or lose count of attempts. */
    @Test
    void its_task_is_passed_over() throws Exception {
      SavedTask task = due("a", NOON);
      SavedTask other = due("b", NOON);
      create(task);
      create(other);
      Future<?> rival = rival(() -> taskStore().remove(lock(task).orElseThrow()));
      assertThat(ids(soon(() -> taskStore().claim(NOON, 10)))).containsExactly(other.id());
      finish(rival);
      assertThat(taskStore().open("a")).isEmpty();
    }

    @Test
    void its_task_is_waited_for_by_whoever_needs_that_one() throws Exception {
      SavedTask task = due("a", NOON);
      create(task);
      Future<?> rival = rival(() -> taskStore().remove(lock(task).orElseThrow()));
      Future<Optional<SavedTask>> us =
          threads.submit(() -> backend().inTransaction(() -> lock(task)));
      assertThat(soon(() -> find(task))).as("as it was").contains(task);
      finish(rival);
      assertThat(us.get(10, TimeUnit.SECONDS)).isEmpty();
    }
  }
}
