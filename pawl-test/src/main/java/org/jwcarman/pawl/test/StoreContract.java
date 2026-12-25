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
import java.util.Map;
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
        Map.of(),
        List.of());
  }

  private static Change.Write creating(SavedTask... tasks) {
    return new Change.Write(List.of(), Optional.empty(), List.of(tasks), Map.of(), List.of());
  }

  private static Change.Write saving(SavedState state) {
    return new Change.Write(List.of(), Optional.of(state), List.of(), Map.of(), List.of());
  }

  private static void write(Store store, String instanceId, Change.Write write) {
    store.update(instanceId, before -> new Change<>("written", Optional.of(write)));
  }

  private static List<String> bodies(List<SavedEvent> events) {
    return events.stream().map(event -> new String(event.body(), StandardCharsets.UTF_8)).toList();
  }

  private static List<UUID> ids(SavedInstance instance) {
    return instance.tasks().stream().map(SavedTask::id).toList();
  }

  private static List<UUID> found(List<Store.Due> due) {
    return due.stream().map(Store.Due::taskId).toList();
  }

  @Test
  void an_instance_nobody_has_changed_is_empty() {
    assertThat(store().load("a")).isEqualTo(SavedInstance.EMPTY);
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
    write(store, "a", events("three"));
    assertThat(store.load("a").events()).isEqualTo(3);
    assertThat(bodies(store.events("a", 0))).containsExactly("one", "two", "three");
    assertThat(bodies(store.events("a", 2))).containsExactly("three");
    assertThat(store.events("a", 3)).isEmpty();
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
    assertThat(store().load("a").tasks())
        .singleElement()
        .usingRecursiveComparison()
        .isEqualTo(task);
  }

  @Test
  void a_task_that_progresses_keeps_everything_else() {
    Store store = store();
    SavedTask task = due(NOON);
    SavedTask other = task(1, NOON, NOON);
    write(store, "a", creating(task, other));
    var running =
        new SavedTask.Progress(SavedTask.Status.RUNNING, 1, NOON.plus(Duration.ofMinutes(1)));
    write(
        store,
        "a",
        new Change.Write(
            List.of(), Optional.empty(), List.of(), Map.of(task.id(), running), List.of()));
    assertThat(store.load("a").tasks())
        .usingRecursiveComparison()
        .isEqualTo(
            List.of(
                new SavedTask(
                    task.id(),
                    task.position(),
                    task.body(),
                    task.limits(),
                    task.createdAt(),
                    task.firstDue(),
                    task.deadline(),
                    task.traceContext(),
                    running),
                other));
  }

  @Test
  void a_task_that_is_over_is_gone() {
    Store store = store();
    SavedTask over = due(NOON);
    SavedTask open = task(1, NOON, NOON);
    write(store, "a", creating(over, open));
    write(
        store,
        "a",
        new Change.Write(List.of(), Optional.empty(), List.of(), Map.of(), List.of(over.id())));
    assertThat(ids(store.load("a"))).containsExactly(open.id());
    assertThat(found(store.due(NOON, 0, 10))).containsExactly(open.id());
  }

  @Test
  void tasks_are_in_the_order_they_were_created() {
    Store store = store();
    SavedTask third = task(0, NOON.plusMillis(1), NOON);
    SavedTask second = task(1, NOON, NOON);
    SavedTask first = task(0, NOON, NOON);
    write(store, "a", creating(third, second, first));
    assertThat(ids(store.load("a"))).containsExactly(first.id(), second.id(), third.id());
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
    assertThat(another.due(NOON, 0, 10)).isEmpty();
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
    assertThat(store().due(NOON, 0, 1)).extracting(Store.Due::instanceId).containsExactly(id);
  }

  @Test
  void due_tasks_are_found_across_instances_soonest_first() {
    Store store = store();
    SavedTask soonest = due(NOON.minusMillis(1));
    SavedTask exactly = due(NOON);
    SavedTask later = due(NOON.plusMillis(1));
    write(store, "a", creating(later));
    write(store, "b", creating(exactly));
    write(store, "c", creating(soonest));
    assertThat(store.due(NOON, 0, 10))
        .containsExactly(new Store.Due("c", soonest.id()), new Store.Due("b", exactly.id()));
    assertThat(found(store.due(NOON, 0, 1))).containsExactly(soonest.id());
    assertThat(found(store.due(NOON, 1, 10))).containsExactly(exactly.id());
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
    SavedTask expired = at(due(NOON.minusMillis(1)), 0, NOON);
    SavedTask lost = at(due(NOON), 4, never);
    SavedTask lastAttemptLeft = at(due(NOON), 3, NOON.plusMillis(1));
    SavedTask stillRunning = at(due(NOON.plusMillis(1)), 4, never);
    write(store, "a", creating(lost));
    write(store, "b", creating(expired));
    write(store, "c", creating(lastAttemptLeft));
    write(store, "d", creating(stillRunning));
    assertThat(store.spent(NOON, 0, 10))
        .containsExactly(new Store.Due("b", expired.id()), new Store.Due("a", lost.id()));
    assertThat(found(store.spent(NOON, 0, 1))).containsExactly(expired.id());
    assertThat(found(store.spent(NOON, 1, 10))).containsExactly(lost.id());
    assertThat(storage().open(name + "-2").spent(NOON, 0, 10)).isEmpty();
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

  @Test
  void trying_does_not_wait_for_a_rival() throws Exception {
    Store store = store();
    CountDownLatch changing = new CountDownLatch(1);
    CountDownLatch finish = new CountDownLatch(1);
    Future<String> rival =
        threads.submit(() ->
            store.update(
                "a",
                before -> {
                  changing.countDown();
                  await(finish);
                  return new Change<>("rival", Optional.of(events("rival")));
                }));
    changing.await();
    Future<Optional<String>> tried =
        threads.submit(
            () -> store.tryUpdate("a", before -> new Change<>("us", Optional.of(events("us")))));
    // Some stores give up and some get in first. Neither may wait, or lose what it wrote.
    boolean gotIn = tried.get(10, TimeUnit.SECONDS).isPresent();
    finish.countDown();
    rival.get();
    assertThat(bodies(store.events("a", 0)))
        .isEqualTo(gotIn ? List.of("us", "rival") : List.of("rival"));
  }

  @Test
  void trying_succeeds_when_there_is_no_rival() {
    Optional<String> tried =
        store().tryUpdate("a", before -> new Change<>("us", Optional.of(events("us"))));
    assertThat(tried).contains("us");
    assertThat(store().load("a").events()).isEqualTo(1);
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
