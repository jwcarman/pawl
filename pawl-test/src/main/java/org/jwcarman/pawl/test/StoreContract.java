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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.jwcarman.pawl.Backoff;
import org.jwcarman.pawl.store.Change;
import org.jwcarman.pawl.store.Ending;
import org.jwcarman.pawl.store.SavedEvent;
import org.jwcarman.pawl.store.SavedInstance;
import org.jwcarman.pawl.store.SavedState;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.Storage;
import org.jwcarman.pawl.store.Store;

/**
 * The tests every {@link Store} must pass. Extend this and say which {@link Storage} to test.
 *
 * <p>It cannot check how a store behaves inside the caller's transaction, because each has its own
 * kind. A store that joins one needs tests of its own for that.
 */
@Timeout(60)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
public abstract class StoreContract {

  private static final Instant NOON = Instant.parse("2026-01-01T12:00:00.123Z");

  private final String name = "contract-" + UUID.randomUUID();
  private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();

  /** Storage to test. May be shared by every test: each uses a state machine of its own. */
  protected abstract Storage storage();

  @AfterEach
  void stop() {
    threads.shutdownNow();
  }

  private Store store() {
    return storage().open(name);
  }

  private static byte[] bytes(String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }

  private static SavedEvent event(String body) {
    return new SavedEvent(NOON, bytes(body));
  }

  private static SavedTask task(int position, Instant createdAt, Instant actionableAt) {
    return new SavedTask(
        UUID.randomUUID(),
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
        new SavedTask.Progress(SavedTask.Status.PENDING, 0, actionableAt));
  }

  private static SavedTask due(Instant at) {
    return task(0, NOON, at);
  }

  private static Change.Write events(String... bodies) {
    return new Change.Write(
        List.of(bodies).stream().map(StoreContract::event).toList(),
        Optional.empty(),
        List.of(),
        Optional.empty());
  }

  private static Change.Write creating(SavedTask... tasks) {
    return new Change.Write(
        List.of(event("created")), Optional.empty(), List.of(tasks), Optional.empty());
  }

  private static Change.Write saving(SavedState state) {
    return new Change.Write(
        List.of(event("saved")), Optional.of(state), List.of(), Optional.empty());
  }

  /** What becomes of a task, and nothing else. */
  private static Change.Write settling(Change.Fate fate) {
    return new Change.Write(List.of(), Optional.empty(), List.of(), Optional.of(fate));
  }

  private static void settle(Store store, String instanceId, UUID taskId, Change.Fate fate) {
    store.update(
        instanceId, taskId, (before, task) -> new Change<>("", Optional.of(settling(fate))));
  }

  private static void write(Store store, String instanceId, Change.Write write) {
    store.update(instanceId, before -> new Change<>("written", Optional.of(write)));
  }

  private static List<String> bodies(List<SavedEvent> events) {
    return events.stream().map(event -> new String(event.body(), StandardCharsets.UTF_8)).toList();
  }

  private static List<UUID> ids(List<SavedTask> tasks) {
    return tasks.stream().map(SavedTask::id).toList();
  }

  private static List<UUID> claimed(List<Store.Claimed> claimed) {
    return claimed.stream().map(Store.Claimed::task).map(SavedTask::id).toList();
  }

  private static List<UUID> found(List<Store.Spent> spent) {
    return spent.stream().map(Store.Spent::taskId).toList();
  }

  @Test
  void an_instance_nobody_has_changed_is_empty() {
    assertThat(store().load("a")).isEqualTo(SavedInstance.EMPTY);
    assertThat(store().tasks("a")).isEmpty();
    assertThat(store().events("a", 0)).isEmpty();
  }

  @Test
  void a_change_that_writes_nothing_leaves_nothing() {
    String result = store().update("a", before -> new Change<>("seen", Optional.empty()));
    assertThat(result).isEqualTo("seen");
    assertThat(store().load("a")).isEqualTo(SavedInstance.EMPTY);
  }

  @Test
  void a_change_that_fails_leaves_nothing() {
    Store store = store();
    write(store, "a", events("one"));
    assertThatThrownBy(() ->
            store.update(
                "a",
                before -> {
                  throw new IllegalStateException("broken");
                }))
        .hasMessage("broken");
    assertThat(bodies(store.events("a", 0))).containsExactly("one");
  }

  @Test
  void events_are_kept_in_order_across_changes() {
    Store store = store();
    write(store, "a", events("one", "two"));
    write(store, "a", events("three", "four"));
    assertThat(store.load("a").events()).isEqualTo(4);
    assertThat(bodies(store.events("a", 0))).containsExactly("one", "two", "three", "four");
    assertThat(bodies(store.events("a", 2))).containsExactly("three", "four");
    assertThat(store.events("a", 4)).isEmpty();
    assertThat(store.events("a", 0).getFirst().at()).isEqualTo(NOON);
  }

  @Test
  void events_can_be_read_while_working_out_a_change() {
    Store store = store();
    write(store, "a", events("one", "two"));
    List<String> read =
        store.update(
            "a",
            before -> new Change<>(bodies(store.events("a", 1)), Optional.of(events("three"))));
    assertThat(read).containsExactly("two");
  }

  @Test
  void a_state_stays_until_another_is_saved() {
    Store store = store();
    SavedState first = new SavedState(7, 1, bytes("first"));
    SavedState second = new SavedState(8, 2, bytes("second"));
    write(store, "a", saving(first));
    write(store, "a", events("one"));
    assertThat(store.load("a").state()).get().usingRecursiveComparison().isEqualTo(first);
    write(store, "a", saving(second));
    assertThat(store.load("a").state()).get().usingRecursiveComparison().isEqualTo(second);
  }

  @Test
  void any_bytes_can_be_kept() {
    byte[] body = {0, -1, 127, -128, 0};
    write(store(), "a", saving(new SavedState(1, 0, body)));
    assertThat(store().load("a").state().orElseThrow().body()).isEqualTo(body);
  }

  @Test
  void a_task_comes_back_as_it_was_created() {
    SavedTask task = task(3, NOON, NOON.plusMillis(1));
    write(store(), "a", creating(task));
    assertThat(store().tasks("a")).singleElement().usingRecursiveComparison().isEqualTo(task);
  }

  private static SavedTask with(SavedTask task, SavedTask.Progress progress) {
    return new SavedTask(
        task.id(),
        task.position(),
        task.body(),
        task.limits(),
        task.createdAt(),
        task.firstDue(),
        task.deadline(),
        task.traceContext(),
        progress);
  }

  @Test
  void a_task_that_progresses_keeps_everything_else() {
    Store store = store();
    SavedTask task = due(NOON);
    SavedTask other = task(1, NOON, NOON);
    write(store, "a", creating(task, other));
    var waiting =
        new SavedTask.Progress(
            SavedTask.Status.AWAITING_REPLY, 1, NOON.plus(Duration.ofMinutes(1)));
    settle(store, "a", task.id(), new Change.Fate.Progressed(waiting));
    assertThat(store.tasks("a"))
        .usingRecursiveComparison()
        .isEqualTo(List.of(with(task, waiting), other));
    assertThat(store.load("a").events()).as("nothing else has happened").isEqualTo(1);
  }

  @Test
  void a_task_that_is_over_is_gone() {
    Store store = store();
    SavedTask over = due(NOON);
    SavedTask open = task(1, NOON, NOON);
    write(store, "a", creating(over, open));
    settle(store, "a", over.id(), new Change.Fate.Over());
    assertThat(ids(store.tasks("a"))).containsExactly(open.id());
    assertThat(claimed(store.claim(NOON, 10))).containsExactly(open.id());
  }

  private static Change.Fate remembered(Ending ending, Instant until) {
    return new Change.Fate.Remembered(ending, until);
  }

  @Test
  void a_remembered_task_is_over_everywhere_but_where_its_ending_is_asked_for() {
    Store store = store();
    SavedTask over = due(NOON);
    SavedTask lastAttempt = at(due(NOON), 4, NOON.plusSeconds(1));
    Instant until = NOON.plusSeconds(5);
    write(store, "a", creating(over, lastAttempt));
    settle(store, "a", over.id(), remembered(Ending.ANSWERED, until));
    settle(store, "a", lastAttempt.id(), remembered(Ending.EXPIRED, until));
    assertThat(store.ending("a", over.id(), NOON)).contains(Ending.ANSWERED);
    assertThat(store.ending("a", lastAttempt.id(), NOON)).contains(Ending.EXPIRED);
    assertThat(store.tasks("a")).isEmpty();
    assertThat(given(store, "a", over.id())).isEmpty();
    assertThat(store.nextDue(NOON)).isEmpty();
    for (Instant now : List.of(NOON, until.minusMillis(1), until, until.plusMillis(1))) {
      assertThat(store.claim(now, 10)).isEmpty();
      assertThat(store.spent(now, 0, 10)).isEmpty();
    }
    assertThat(store.ending("a", over.id(), NOON)).contains(Ending.ANSWERED);
  }

  @Test
  void only_a_remembered_task_of_that_instance_has_an_ending() {
    Store store = store();
    SavedTask open = due(NOON);
    SavedTask over = due(NOON);
    SavedTask remembered = due(NOON);
    write(store, "a", creating(open, over, remembered));
    write(store, "b", events("one"));
    settle(store, "a", over.id(), new Change.Fate.Over());
    settle(store, "a", remembered.id(), remembered(Ending.ANSWERED, NOON.plusSeconds(1)));
    assertThat(store.ending("a", open.id(), NOON)).isEmpty();
    assertThat(store.ending("a", over.id(), NOON)).isEmpty();
    assertThat(store.ending("b", remembered.id(), NOON)).isEmpty();
    assertThat(storage().open(name + "-2").ending("a", remembered.id(), NOON)).isEmpty();
  }

  @Test
  void an_ending_can_be_read_while_working_out_a_change() {
    Store store = store();
    SavedTask over = due(NOON);
    write(store, "a", creating(over));
    settle(store, "a", over.id(), remembered(Ending.EXPIRED, NOON.plusSeconds(1)));
    Optional<Ending> read =
        store.update(
            "a",
            over.id(),
            (before, task) -> new Change<>(store.ending("a", over.id(), NOON), Optional.empty()));
    assertThat(read).contains(Ending.EXPIRED);
  }

  @Test
  void endings_are_forgotten_when_their_time_comes() {
    Store store = store();
    SavedTask first = due(NOON);
    SavedTask second = due(NOON);
    SavedTask open = due(NOON);
    write(store, "a", creating(first, open));
    write(store, "b", creating(second));
    settle(store, "a", first.id(), remembered(Ending.ANSWERED, NOON.plusSeconds(1)));
    settle(store, "b", second.id(), remembered(Ending.ANSWERED, NOON.plusSeconds(2)));
    assertThat(store.forget(NOON.plusMillis(999), 10)).isZero();
    assertThat(storage().open(name + "-2").forget(NOON.plusSeconds(1), 10)).isZero();
    assertThat(store.forget(NOON.plusSeconds(1), 10)).isEqualTo(1);
    assertThat(store.ending("a", first.id(), NOON)).isEmpty();
    assertThat(store.ending("b", second.id(), NOON.plusMillis(1_999))).contains(Ending.ANSWERED);
    assertThat(store.ending("b", second.id(), NOON.plusSeconds(2)))
        .as("its time has come, though nobody has forgotten it yet")
        .isEmpty();
    assertThat(store.forget(NOON.plus(Duration.ofDays(99)), 10)).isEqualTo(1);
    assertThat(ids(store.tasks("a"))).as("only endings are forgotten").containsExactly(open.id());
  }

  @Test
  void no_more_endings_are_forgotten_at_once_than_were_asked_for() {
    Store store = store();
    for (String instance : List.of("a", "b", "c")) {
      SavedTask one = due(NOON);
      SavedTask two = due(NOON);
      write(store, instance, creating(one, two));
      settle(store, instance, one.id(), remembered(Ending.ANSWERED, NOON));
      settle(store, instance, two.id(), remembered(Ending.EXPIRED, NOON));
    }
    assertThat(store.forget(NOON, 3)).isEqualTo(3);
    assertThat(store.forget(NOON, 2)).isEqualTo(2);
    assertThat(store.forget(NOON, 3)).isEqualTo(1);
    assertThat(store.forget(NOON, 3)).isZero();
  }

  @Test
  void an_answer_is_saved_with_all_that_it_leads_to() {
    Store store = store();
    SavedTask answered = due(NOON);
    SavedTask next = task(1, NOON, NOON);
    SavedState state = new SavedState(1, 2, bytes("answered"));
    write(store, "a", creating(answered));
    store.update(
        "a",
        answered.id(),
        (before, task) ->
            new Change<>(
                "",
                Optional.of(
                    new Change.Write(
                        List.of(event("answered")),
                        Optional.of(state),
                        List.of(next),
                        Optional.of(new Change.Fate.Over())))));
    assertThat(bodies(store.events("a", 0))).containsExactly("created", "answered");
    assertThat(store.load("a")).isEqualTo(new SavedInstance(2, Optional.of(state)));
    assertThat(ids(store.tasks("a"))).containsExactly(next.id());
  }

  @Test
  void an_answer_that_cannot_be_worked_out_leaves_its_task() {
    Store store = store();
    SavedTask task = due(NOON);
    write(store, "a", creating(task));
    assertThatThrownBy(() ->
            store.update(
                "a",
                task.id(),
                (before, open) -> {
                  throw new IllegalStateException("broken");
                }))
        .hasMessage("broken");
    assertThat(ids(store.tasks("a"))).containsExactly(task.id());
  }

  @Test
  void nothing_can_become_of_a_task_that_a_change_was_not_given() {
    Store store = store();
    SavedTask task = due(NOON);
    UUID id = task.id();
    write(store, "a", creating(task));
    write(store, "b", events("one"));
    var over = new Change.Fate.Over();
    var write = settling(over);
    assertThatThrownBy(() -> settle(store, "b", id, over))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> write(store, "a", write)).isInstanceOf(IllegalArgumentException.class);
    assertThat(ids(store.tasks("a"))).containsExactly(id);
  }

  @Test
  void a_change_is_given_its_task_as_it_now_is() {
    Store store = store();
    SavedTask task = due(NOON);
    write(store, "a", creating(task));
    write(store, "b", events("one"));
    SavedTask running = store.claim(NOON, 1).getFirst().task();
    assertThat(given(store, "a", task.id())).contains(running);
    assertThat(given(store, "a", UUID.randomUUID())).isEmpty();
    assertThat(given(store, "b", task.id())).as("it is not that instance's").isEmpty();
    assertThat(given(store, "nobody", task.id())).isEmpty();
    settle(store, "a", task.id(), new Change.Fate.Over());
    assertThat(given(store, "a", task.id())).isEmpty();
  }

  private static Optional<SavedTask> given(Store store, String instanceId, UUID taskId) {
    return store.update(instanceId, taskId, (before, task) -> new Change<>(task, Optional.empty()));
  }

  @Test
  void tasks_are_in_the_order_they_were_created() {
    Store store = store();
    SavedTask third = task(0, NOON.plusMillis(1), NOON);
    SavedTask second = task(1, NOON, NOON);
    SavedTask first = task(0, NOON, NOON);
    write(store, "a", creating(third, second, first));
    assertThat(ids(store.tasks("a"))).containsExactly(first.id(), second.id(), third.id());
  }

  @Test
  void instances_and_state_machines_are_kept_apart() {
    Store store = store();
    write(store, "a", events("one"));
    write(store, "a", creating(due(NOON)));
    Store another = storage().open(name + "-2");
    assertThat(store.load("b")).isEqualTo(SavedInstance.EMPTY);
    assertThat(another.load("a")).isEqualTo(SavedInstance.EMPTY);
    assertThat(another.events("a", 0)).isEmpty();
    assertThat(another.tasks("a")).isEmpty();
    assertThat(another.claim(NOON, 10)).isEmpty();
    assertThat(another.nextDue(NOON.minusMillis(1))).isEmpty();
  }

  @Test
  void what_one_store_writes_another_of_the_same_name_reads() {
    write(storage().open(name), "a", events("one"));
    assertThat(bodies(storage().open(name).events("a", 0))).containsExactly("one");
  }

  @Test
  void ids_may_be_200_characters_in_any_language() {
    String id = "\u6CE8\u6587/' \"%_".repeat(25);
    write(store(), id, creating(due(NOON)));
    assertThat(store().claim(NOON, 1)).extracting(Store.Claimed::instanceId).containsExactly(id);
  }

  @Test
  void due_tasks_are_claimed_across_instances_soonest_first() {
    Store store = store();
    SavedTask soonest = due(NOON.minusMillis(1));
    SavedTask exactly = due(NOON);
    SavedTask later = due(NOON.plusMillis(1));
    write(store, "a", creating(later));
    write(store, "b", creating(exactly));
    write(store, "c", creating(soonest));
    assertThat(store.claim(NOON, 10))
        .extracting(Store.Claimed::instanceId)
        .containsExactly("c", "b");
    assertThat(store.claim(NOON, 10)).as("they have been taken").isEmpty();
  }

  @Test
  void no_more_are_claimed_than_were_asked_for() {
    Store store = store();
    SavedTask first = due(NOON.minusMillis(1));
    SavedTask second = due(NOON);
    write(store, "a", creating(second, first));
    assertThat(claimed(store.claim(NOON, 1))).containsExactly(first.id());
    assertThat(claimed(store.claim(NOON, 1))).containsExactly(second.id());
  }

  @Test
  void a_claimed_task_is_running_until_its_attempt_is_out_of_time() {
    Store store = store();
    SavedTask task = due(NOON);
    write(store, "a", creating(task));
    Instant timeout = NOON.plus(task.limits().attemptTimeout());
    SavedTask running = with(task, new SavedTask.Progress(SavedTask.Status.RUNNING, 1, timeout));
    assertThat(store.claim(NOON, 1))
        .usingRecursiveComparison()
        .isEqualTo(List.of(new Store.Claimed("a", running)));
    assertThat(store.tasks("a")).usingRecursiveComparison().isEqualTo(List.of(running));
    assertThat(store.load("a").events()).as("nothing has happened to it").isEqualTo(1);
    assertThat(store.claim(timeout.minusMillis(1), 1)).isEmpty();
    assertThat(store.claim(timeout, 1))
        .extracting(claimed -> claimed.task().progress())
        .containsExactly(
            new SavedTask.Progress(
                SavedTask.Status.RUNNING, 2, timeout.plus(task.limits().attemptTimeout())));
  }

  @Test
  void no_attempt_is_given_longer_than_the_task_has() {
    Store store = store();
    Instant deadline = NOON.plusMillis(700);
    write(store, "a", creating(at(due(NOON), 1, deadline)));
    assertThat(store.claim(NOON, 1))
        .extracting(claimed -> claimed.task().progress().actionableAt())
        .containsExactly(deadline);
  }

  private static SavedTask at(SavedTask task, int attemptsMade, Instant deadline) {
    return new SavedTask(
        task.id(),
        task.position(),
        task.body(),
        task.limits(),
        task.createdAt(),
        task.firstDue(),
        deadline,
        task.traceContext(),
        new SavedTask.Progress(
            SavedTask.Status.RUNNING, attemptsMade, task.progress().actionableAt()));
  }

  @Test
  void spent_tasks_are_those_due_with_no_attempt_left_to_make() {
    Store store = store();
    Instant never = NOON.plus(Duration.ofDays(10));
    SavedTask expired = at(due(NOON.minusMillis(3)), 0, NOON.minusMillis(1));
    SavedTask lost = at(due(NOON), 4, never);
    SavedTask lastAttemptLeft = at(due(NOON), 3, NOON.plusMillis(1));
    SavedTask stillRunning = at(due(NOON.plusMillis(1)), 4, never);
    SavedTask both = at(due(NOON.minusMillis(2)), 4, NOON.minusMillis(2));
    write(store, "a", creating(lost));
    write(store, "b", creating(expired));
    write(store, "c", creating(lastAttemptLeft));
    write(store, "d", creating(stillRunning));
    write(store, "e", creating(both));
    assertThat(store.spent(NOON, 0, 10))
        .containsExactly(
            new Store.Spent("e", both.id()),
            new Store.Spent("b", expired.id()),
            new Store.Spent("a", lost.id()));
    assertThat(found(store.spent(NOON, 0, 1))).containsExactly(both.id());
    assertThat(found(store.spent(NOON, 1, 10))).containsExactly(expired.id(), lost.id());
    assertThat(storage().open(name + "-2").spent(NOON, 0, 10)).isEmpty();
    assertThat(claimed(store.claim(NOON, 10)))
        .as("only what is not spent can be claimed")
        .containsExactly(lastAttemptLeft.id());
  }

  @Test
  void the_next_moment_is_after_now() {
    Store store = store();
    write(store, "a", creating(due(NOON), due(NOON.plusSeconds(2)), due(NOON.plusSeconds(1))));
    assertThat(store.nextDue(NOON)).contains(NOON.plusSeconds(1));
    assertThat(store.nextDue(NOON.plusSeconds(2))).isEmpty();
  }

  @Test
  void with_no_transaction_there_is_no_commit_to_wait_for() {
    List<String> ran = new ArrayList<>();
    store().afterCommit(() -> ran.add("now"));
    assertThat(ran).containsExactly("now");
  }

  @Test
  void rivals_never_lose_a_change() throws Exception {
    Callable<Integer> add =
        () ->
            store()
                .update(
                    "a", before -> new Change<>(before.events(), Optional.of(events("one more"))));
    List<Integer> before = new ArrayList<>();
    for (Future<Integer> added : threads.invokeAll(Collections.nCopies(100, add))) {
      before.add(added.get());
    }
    assertThat(before).as("each saw a different instance").doesNotHaveDuplicates();
    assertThat(store().events("a", 0)).hasSize(100);
  }

  /** Holds an instance, and one of its tasks if it is given one, until told to let go. */
  private final class Rival {
    private final CountDownLatch changing = new CountDownLatch(1);
    private final CountDownLatch finish = new CountDownLatch(1);
    private final Future<SavedTask.Progress> change;

    Rival(Store store, UUID taskId) throws InterruptedException {
      change =
          threads.submit(() ->
              store.update(
                  "a",
                  taskId,
                  (before, task) -> {
                    changing.countDown();
                    StoreContract.await(finish);
                    return new Change<>(
                        task.map(SavedTask::progress).orElse(null),
                        Optional.of(
                            new Change.Write(
                                List.of(event("rival")),
                                Optional.empty(),
                                List.of(),
                                task.map(it -> new Change.Fate.Over()))));
                  }));
      changing.await();
    }

    /** What its task was when it was changed. */
    SavedTask.Progress finish() throws Exception {
      finish.countDown();
      return change.get(10, TimeUnit.SECONDS);
    }
  }

  private <R> R soon(Callable<R> work) throws Exception {
    return threads.submit(work).get(10, TimeUnit.SECONDS);
  }

  @Test
  void trying_does_not_wait_for_a_rival() throws Exception {
    Store store = store();
    UUID nothing = UUID.randomUUID();
    Rival rival = new Rival(store, nothing);
    // Some stores give up and some get in first. Neither may wait, or lose what it wrote.
    boolean gotIn =
        soon(() ->
                store.tryUpdate(
                    "a", nothing, (before, task) -> new Change<>("us", Optional.of(events("us")))))
            .isPresent();
    rival.finish();
    assertThat(bodies(store.events("a", 0)))
        .isEqualTo(gotIn ? List.of("us", "rival") : List.of("rival"));
  }

  @Test
  void trying_succeeds_when_there_is_no_rival() {
    Store store = store();
    SavedTask task = due(NOON);
    write(store, "a", creating(task));
    Optional<UUID> tried =
        store.tryUpdate(
            "a",
            task.id(),
            (before, given) ->
                new Change<>(
                    given.orElseThrow().id(), Optional.of(settling(new Change.Fate.Over()))));
    assertThat(tried).contains(task.id());
    assertThat(store.tasks("a")).isEmpty();
  }

  @Test
  void a_task_can_be_claimed_while_its_instance_is_being_changed() throws Exception {
    Store store = store();
    SavedTask task = due(NOON);
    write(store, "a", creating(task));
    Rival rival = new Rival(store, UUID.randomUUID());
    assertThat(claimed(soon(() -> store.claim(NOON, 1)))).containsExactly(task.id());
    rival.finish();
    assertThat(store.tasks("a"))
        .extracting(kept -> kept.progress().status())
        .containsExactly(SavedTask.Status.RUNNING);
  }

  /** Or somebody would perform a task that has just been answered, or lose count of attempts. */
  @Test
  void a_task_is_not_claimed_between_being_read_and_being_written() throws Exception {
    Store store = store();
    SavedTask task = due(NOON);
    SavedTask other = due(NOON);
    write(store, "a", creating(task));
    write(store, "b", creating(other));
    Rival rival = new Rival(store, task.id());
    // Some stores skip it, and some claim it and have the rival look again.
    boolean gotIn = claimed(soon(() -> store.claim(NOON, 10))).contains(task.id());
    SavedTask.Progress seen = rival.finish();
    assertThat(seen.attemptsMade()).isEqualTo(gotIn ? 1 : 0);
    assertThat(store.tasks("a")).isEmpty();
    assertThat(store.tasks("b"))
        .as("nobody waits for the other")
        .extracting(kept -> kept.progress().attemptsMade())
        .containsExactly(1);
  }

  @Test
  void no_attempt_is_given_to_two_servers() throws Exception {
    int tasks = 200;
    for (int i = 0; i < tasks; i++) {
      write(store(), "m" + i % 20, creating(due(NOON)));
    }
    Callable<List<UUID>> server =
        () -> {
          List<UUID> mine = new ArrayList<>();
          List<Store.Claimed> batch = store().claim(NOON, 7);
          while (!batch.isEmpty()) {
            assertThat(batch).hasSizeLessThanOrEqualTo(7);
            mine.addAll(claimed(batch));
            batch = store().claim(NOON, 7);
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
  void attempts_are_counted_once_each_however_many_servers_there_are() throws Exception {
    for (int i = 0; i < 5; i++) {
      SavedTask task = due(NOON);
      write(store(), "m" + i, creating(patient(task)));
    }
    Callable<List<String>> server =
        () -> {
          List<String> attempts = new ArrayList<>();
          for (int i = 0; i < 40; i++) {
            for (Store.Claimed claimed : store().claim(NOON, 2)) {
              attempts.add(claimed.task().id() + "/" + claimed.task().progress().attemptsMade());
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
      counted += store().tasks("m" + i).getFirst().progress().attemptsMade();
    }
    assertThat(counted).isEqualTo(all.size());
  }

  private static SavedTask patient(SavedTask task) {
    return new SavedTask(
        task.id(),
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
  private void again(Store.Claimed claimed) {
    int attempt = claimed.task().progress().attemptsMade();
    store()
        .update(
            claimed.instanceId(),
            claimed.task().id(),
            (before, task) ->
                new Change<>(
                    "",
                    task.filter(it -> it.progress().attemptsMade() == attempt)
                        .map(it ->
                            settling(
                                new Change.Fate.Progressed(
                                    new SavedTask.Progress(
                                        SavedTask.Status.PENDING, attempt, NOON))))));
  }

  private static void await(CountDownLatch latch) {
    try {
      latch.await();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }
}
