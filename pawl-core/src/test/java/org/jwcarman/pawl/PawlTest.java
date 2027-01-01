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
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.Notebook.Job;
import org.jwcarman.pawl.Notebook.Jobs;
import org.jwcarman.specular.TypeRef;
import tools.jackson.databind.PropertyNamingStrategies;
import tools.jackson.databind.json.JsonMapper;

/** What an application builds and starts, as it would. */
@Timeout(30)
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PawlTest {

  private final Shelf shelf = new Shelf();
  private final Pawl pawl = Pawl.on(shelf, Shelf.JSON);
  private final BlockingQueue<TaskContext> asked = new LinkedBlockingQueue<>();

  private StateMachineBuilder.NeedsTaskHandler<Notebook, String, String, Job> notebooks(Pawl on) {
    return on.stateMachine("notebooks").smartStates(Notebook.class, _ -> new Notebook());
  }

  private Jobs asking() {
    return new Jobs(
        TaskPolicy.once(),
        (job, context) -> {
          asked.add(context);
          return TaskOutcome.awaitReply();
        });
  }

  @Test
  void performs_answers_and_remembers() throws Exception {
    var notebooks = notebooks(pawl).tasks(asking()).tasksAtOnce(2).build();
    try (pawl) {
      pawl.start();
      assertThat(notebooks.tell("a", "do ship")).isInstanceOf(TellOutcome.Accepted.class);
      assertThat(notebooks.tell("a", "nonsense"))
          .isEqualTo(new TellOutcome.Ignored<>(new Notebook(List.of("do ship"))));

      TaskContext question = asked.take();
      assertThat(notebooks.reply("a", question.taskId(), "shipped"))
          .isInstanceOf(ReplyOutcome.Accepted.class);
      assertThat(notebooks.reply("a", question.taskId(), "shipped"))
          .isInstanceOf(ReplyOutcome.NotWaiting.class);

      assertThat(notebooks.state("a").notes()).containsExactly("do ship", "shipped");
      assertThat(notebooks.history("a"))
          .extracting(Recorded::event)
          .containsExactly("do ship", "shipped");
    }
  }

  @Test
  void a_task_with_nothing_to_say_is_simply_over() {
    var quiet = new Jobs(TaskPolicy.once(), (job, context) -> TaskOutcome.done());
    var notebooks = notebooks(pawl).tasks(quiet).testable();
    notebooks.tell("a", "do ship");
    notebooks.runDue();
    assertThat(notebooks.state("a").notes()).containsExactly("do ship");
    assertThat(notebooks.openTasks("a")).isEmpty();
  }

  @Test
  void starts_work_left_by_a_server_that_stopped() {
    var jobs = new Jobs(TaskPolicy.once(), (job, context) -> TaskOutcome.tell("done"));
    notebooks(pawl).tasks(jobs).testable().tell("a", "do ship");
    var restarted = notebooks(pawl).tasks(jobs).build();
    try (pawl) {
      pawl.start();
      await().until(() -> restarted.state("a").notes().contains("done"));
    }
    assertThat(jobs.attempts).hasSize(1);
  }

  @Test
  void can_be_told_how_to_write_json() {
    var mapper =
        JsonMapper.builder().propertyNamingStrategy(PropertyNamingStrategies.UPPER_CAMEL_CASE);
    var notebooks =
        notebooks(Pawl.on(shelf, new JacksonCodecFactory(mapper.build())))
            .tasks(asking())
            .testable();
    notebooks.tell("a", "do ship");
    assertThat(shelf.taskStore("notebooks").open("a"))
        .extracting(task -> new String(task.body(), StandardCharsets.UTF_8))
        .containsExactly("{\"Name\":\"ship\"}");
  }

  @Test
  void takes_its_jitter_from_where_it_is_told() {
    var failing =
        new Jobs(
            TaskPolicy.retrying(2).backoff(Backoff.fixed(Duration.ofSeconds(100))),
            (job, context) -> {
              throw new IllegalStateException("down");
            });
    var time = new VirtualTime(Instant.EPOCH);
    var notebooks = notebooks(pawl.clock(time).random(() -> 0L)).tasks(failing).testable();
    notebooks.tell("a", "do ship");
    notebooks.runDue();
    assertThat(notebooks.nextDue()).contains(time.instant().plusSeconds(100));
  }

  @Test
  void needs_something_to_perform_its_tasks() {
    var unfinished = notebooks(pawl);
    assertThatNullPointerException().isThrownBy(() -> unfinished.tasks(null));
  }

  @Test
  void must_look_for_work_at_some_interval() {
    assertThatIllegalArgumentException().isThrownBy(() -> pawl.pollEvery(Duration.ZERO));
  }

  @Test
  void performs_nothing_more_once_it_is_closed() throws Exception {
    var frequent = pawl.pollEvery(Duration.ofMillis(5));
    var notebooks = notebooks(frequent).tasks(asking()).build();
    frequent.start();
    notebooks.tell("a", "do ship");
    asked.take();
    frequent.close();
    notebooks.tell("b", "do ship");
    assertThat(asked.poll(100, TimeUnit.MILLISECONDS)).isNull();
    assertThat(notebooks.state("b").notes()).containsExactly("do ship");
  }

  @Test
  void performs_nothing_until_it_is_started() throws Exception {
    var notebooks = notebooks(pawl).tasks(asking()).build();
    notebooks.tell("a", "do ship");
    assertThat(asked.poll(100, TimeUnit.MILLISECONDS)).isNull();
    try (pawl) {
      pawl.start();
      assertThat(asked.take().instanceId()).isEqualTo("a");
    }
  }

  @Test
  void performs_the_tasks_of_all_that_was_built_from_it_before_and_after() throws Exception {
    var before =
        pawl.stateMachine("before")
            .smartStates(Notebook.class, _ -> new Notebook())
            .tasks(asking())
            .build();
    try (pawl) {
      pawl.start();
      var changed = pawl.pollEvery(Duration.ofHours(1));
      var after =
          changed
              .stateMachine("after")
              .smartStates(Notebook.class, _ -> new Notebook())
              .tasks(asking())
              .build();
      before.tell("b", "do ship");
      after.tell("a", "do ship");
      assertThat(List.of(asked.take().instanceId(), asked.take().instanceId()))
          .containsExactlyInAnyOrder("a", "b");
    }
  }

  @Test
  void may_be_started_twice_and_closed_twice() throws Exception {
    var notebooks = notebooks(pawl).tasks(asking()).build();
    try (pawl) {
      pawl.start();
      pawl.start();
      pawl.close();
      notebooks.tell("a", "do ship");
      assertThat(asked.poll(100, TimeUnit.MILLISECONDS)).isNull();
      pawl.start();
      assertThat(asked.take().instanceId()).isEqualTo("a");
    }
    assertThat(asked).isEmpty();
  }

  @Test
  void closing_does_not_hang_on_a_task_that_leads_to_another() throws Exception {
    var halfway = new CountDownLatch(1);
    var jobs =
        new Jobs(
            TaskPolicy.once(),
            (job, context) -> {
              halfway.countDown();
              TimeUnit.MILLISECONDS.sleep(200);
              return TaskOutcome.tell("do more");
            });
    var notebooks = notebooks(pawl).tasks(jobs).build();
    pawl.start();
    notebooks.tell("a", "do ship");
    halfway.await();
    assertTimeoutPreemptively(Duration.ofSeconds(10), pawl::close);
    assertThat(notebooks.state("a").notes()).containsExactly("do ship", "do more");
  }

  @Test
  void has_no_two_state_machines_of_the_same_name() {
    notebooks(pawl).tasks(asking()).build();
    var again = notebooks(pawl.pollEvery(Duration.ofMillis(5))).tasks(asking());
    assertThatIllegalStateException()
        .isThrownBy(again::build)
        .withMessageContaining("already is a state machine called notebooks");
  }

  @Test
  void gives_each_instance_an_initial_state_of_its_own() {
    var named =
        pawl.stateMachine("named")
            .smartStates(Notebook.class, id -> new Notebook(List.of("this is " + id)))
            .tasks(asking())
            .build();
    assertThat(named.state("a").notes()).containsExactly("this is a");
    named.tell("b", "hello");
    assertThat(named.state("b").notes()).containsExactly("this is b", "hello");
  }

  private static Decision<String, Notebook.Job> write(Notebook state, String command, Instant now) {
    return Decision.happened(command);
  }

  @Test
  void a_decider_can_be_a_lambda_or_a_method() {
    var written =
        pawl.stateMachine("written")
            .states(Notebook.class, _ -> new Notebook())
            .events(String.class, Notebook::apply)
            .tasks(Notebook.Job.class, asking())
            .decider(PawlTest::write)
            .build();
    var shouted =
        pawl.stateMachine("shouted")
            .states(Notebook.class, _ -> new Notebook())
            .events(String.class, Notebook::apply)
            .tasks(Notebook.Job.class, asking())
            .decider((_, command, _) -> Decision.happened(command + "!"))
            .build();
    assertThat(written.tell("a", "hello").state().notes()).containsExactly("hello");
    assertThat(shouted.tell("a", "hello").state().notes()).containsExactly("hello!");
  }

  /** Its events are of a type that no class can name. */
  private record Basket(List<String> items)
      implements SmartState<Basket, String, List<String>, Integer> {
    @Override
    public Decision<List<String>, Integer> decide(String command, Instant now) {
      return happened(List.of(command, command));
    }

    @Override
    public Basket apply(List<String> event) {
      return new Basket(event);
    }
  }

  private record Idle<T, C>() implements TaskHandler<T, C> {
    @Override
    public TaskPolicy policyFor(T task) {
      return TaskPolicy.once();
    }

    @Override
    public TaskOutcome<C> perform(T task, TaskContext context) {
      return TaskOutcome.done();
    }

    @Override
    public Optional<C> onAbandoned(AbandonedTask<T> abandoned, TaskContext context) {
      return Optional.empty();
    }
  }

  @Test
  void smart_states_say_what_their_events_are_however_intricate() {
    var baskets =
        pawl.stateMachine("baskets")
            .smartStates(Basket.class, _ -> new Basket(List.of()))
            .tasks(new Idle<Integer, String>())
            .build();
    baskets.tell("a", "egg");
    assertThat(baskets.history("a"))
        .extracting(Recorded::event)
        .containsExactly(List.of("egg", "egg"));
  }

  /** What its events are depends on where it is made, which its class does not say. */
  private record Bag<I>(List<I> items) implements SmartState<Bag<I>, I, I, String> {
    @Override
    public Decision<I, String> decide(I command, Instant now) {
      return happened(command);
    }

    @Override
    public Bag<I> apply(I event) {
      return new Bag<>(List.of(event));
    }
  }

  @Test
  void smart_states_must_say_what_their_events_are() {
    Class<Bag<String>> bags = new TypeRef<Bag<String>>() {}.rawClass();
    var named = pawl.stateMachine("bags");
    assertThatIllegalArgumentException()
        .isThrownBy(() -> named.smartStates(bags, _ -> new Bag<>(List.of())))
        .withMessageContaining("does not say what its events are");
  }

  @Test
  void a_type_that_does_not_say_what_is_in_it_is_refused() {
    var needsEvent = pawl.stateMachine("lists").states(String.class, _ -> "");
    assertThatIllegalArgumentException()
        .isThrownBy(() -> needsEvent.events(List.class, (state, _) -> state))
        .withMessageContaining("java.util.List does not say what is in it")
        .withMessageContaining("new TypeRef<List<...>>() {}");
  }

  @Test
  void a_type_reference_says_what_is_in_it() {
    record Line(String text) {}
    var lists =
        pawl.stateMachine("lists")
            .states(new TypeRef<List<Line>>() {}, _ -> List.of())
            .events(new TypeRef<List<Line>>() {}, (_, event) -> event)
            .tasks(new TypeRef<Optional<String>>() {}, new Idle<Optional<String>, String>())
            .decider((_, command, _) -> Decision.happened(List.of(new Line(command))))
            .build();
    lists.tell("a", "hello");
    assertThat(lists.state("a")).containsExactly(new Line("hello"));
    assertThat(lists.history("a"))
        .extracting(Recorded::event)
        .containsExactly(List.of(new Line("hello")));
  }

  @Test
  void tells_its_backend_that_it_is_starting() {
    pawl.start();
    assertThat(shelf.starts()).isEqualTo(1);
  }

  @Test
  void the_smallest_settings_are_allowed() {
    var frequent = notebooks(pawl.pollEvery(Duration.ofMillis(1))).tasks(asking());
    assertThatNoException().isThrownBy(() -> frequent.tasksAtOnce(1));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " ", "a\0b", "a\nb"})
  void needs_a_usable_name(String name) {
    assertThatIllegalArgumentException().isThrownBy(() -> pawl.stateMachine(name));
  }
}
