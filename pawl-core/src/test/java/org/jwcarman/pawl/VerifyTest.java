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

import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatNoException;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.jwcarman.codec.CodecException;
import org.jwcarman.pawl.Notebook.Jobs;

/** Finding out in a test what would otherwise come to light when it is too late. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class VerifyTest {

  private final Shelf shelf = new Shelf();

  @Test
  void passes_when_all_is_well() {
    var notebooks =
        TestableStateMachine.of(
            Pawl.on(shelf, Shelf.JSON)
                .testable()
                .stateMachine("test")
                .smartStates(Notebook.class, id -> new Notebook())
                .tasks(Jobs.awaitingReplies())
                .build());
    notebooks.tell("a", "hello");
    notebooks.tell("a", "do ship");
    assertThatNoException().isThrownBy(() -> notebooks.verify("a"));
  }

  @Test
  void needs_a_pawl_that_can_be_tested() {
    var running =
        Pawl.on(shelf, Shelf.JSON)
            .stateMachine("test")
            .smartStates(Notebook.class, id -> new Notebook())
            .tasks(Jobs.awaitingReplies())
            .build();
    assertThatIllegalArgumentException().isThrownBy(() -> TestableStateMachine.of(running));
  }

  /** Records whatever it is told. */
  private abstract static class Adder<S, E> implements Projection<S, E>, Decider<S, E, E, String> {
    private final S initial;
    private final BiFunction<S, E, S> applying;

    Adder(S initial, BiFunction<S, E, S> applying) {
      this.initial = initial;
      this.applying = applying;
    }

    @Override
    public S initial(String instanceId) {
      return initial;
    }

    @Override
    public Decision<E, String> decide(S state, E command, Instant now) {
      return happened(command);
    }

    @Override
    public S apply(S state, E event) {
      return applying.apply(state, event);
    }
  }

  private static final class Nothing<T, C> implements TaskHandler<T, C> {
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

  private <S, E> TestableStateMachine<S, E, E> adding(
      Class<S> states, Class<E> events, Adder<S, E> adder) {
    return TestableStateMachine.of(
        Pawl.on(shelf, Shelf.JSON)
            .testable()
            .stateMachine("sums")
            .states(states, adder::initial)
            .events(events, adder::apply)
            .tasks(String.class, new Nothing<String, E>())
            .decider(adder)
            .build());
  }

  sealed interface Forgotten {
    record Added(int n) implements Forgotten {}
  }

  /** The mistake that would otherwise wait for a new revision of the state. */
  @Test
  void finds_events_that_do_not_say_which_kind_they_are() {
    var sums =
        adding(
            Integer.class,
            Forgotten.class,
            new Adder<Integer, Forgotten>(0, (n, event) -> n + 1) {});
    var event = new Forgotten.Added(1);
    assertThatExceptionOfType(AssertionError.class)
        .isThrownBy(() -> sums.tell("a", event))
        .withMessage("events cannot be read back once saved: Added[n=1]")
        .withCauseInstanceOf(CodecException.class);
  }

  record Counted(int n, @JsonIgnore String note) {}

  @Test
  void finds_events_that_lose_something() {
    var sums =
        adding(
            String.class,
            Counted.class,
            new Adder<String, Counted>("", (all, event) -> all + event.note()) {});
    var event = new Counted(1, "x");
    assertThatExceptionOfType(AssertionError.class)
        .isThrownBy(() -> sums.tell("a", event))
        .withMessage(
            "events are saved as Counted[n=1, note=x] but read back as Counted[n=1, note=null]");
  }

  @Test
  void finds_rules_that_do_not_give_the_same_answer_twice() {
    var calls = new AtomicInteger();
    var sums =
        adding(
            Integer.class,
            String.class,
            new Adder<Integer, String>(0, (n, event) -> calls.incrementAndGet()) {});
    sums.tell("a", "one");
    assertThatExceptionOfType(AssertionError.class)
        .isThrownBy(() -> sums.verify("a"))
        .withMessage("applying the events again leads to 2, but the state is 3");
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  sealed interface Told {
    record Added(int n) implements Told {}
  }

  record Total(int sum, @JsonIgnore List<Integer> parts) {
    Total plus(int n) {
      return new Total(sum + n, List.of(n));
    }
  }

  /** Which would be fine until a backend saved one, long after the test. */
  @Test
  void finds_states_that_lose_something_although_none_is_saved() {
    var sums =
        adding(
            Total.class,
            Told.class,
            new Adder<Total, Told>(
                new Total(0, null), (total, event) -> total.plus(((Told.Added) event).n())) {});
    sums.tell("a", new Told.Added(1));
    assertThatExceptionOfType(AssertionError.class)
        .isThrownBy(() -> sums.verify("a"))
        .withMessage(
            "states are saved as Total[sum=1, parts=[1]] but read back as Total[sum=1, parts=null]");
  }

  /** Which nothing would say until the task was due. */
  @Test
  void finds_tasks_that_lose_something() {
    var chores =
        Pawl.on(shelf, Shelf.JSON)
            .testable()
            .stateMachine("chores")
            .states(String.class, new Chores()::initial)
            .events(String.class, new Chores()::apply)
            .tasks(Counted.class, new Nothing<Counted, String>())
            .decider(new Chores())
            .build();
    assertThatExceptionOfType(AssertionError.class)
        .isThrownBy(() -> chores.tell("a", "sweep"))
        .withMessageStartingWith("tasks are saved as Counted[n=1, note=sweep]");
  }

  private static final class Chores
      implements Projection<String, String>, Decider<String, String, String, Counted> {
    @Override
    public String initial(String instanceId) {
      return "";
    }

    @Override
    public Decision<String, Counted> decide(String state, String command, Instant now) {
      return happened(command).perform(new Counted(1, command));
    }

    @Override
    public String apply(String state, String event) {
      return event;
    }
  }

  sealed interface Mood {
    record Good() implements Mood {}
  }

  @Test
  void finds_states_that_cannot_be_read() {
    var sums =
        adding(
            Mood.class,
            Told.class,
            new Adder<Mood, Told>(new Mood.Good(), (mood, event) -> mood) {});
    sums.tell("a", new Told.Added(1));
    assertThatExceptionOfType(AssertionError.class)
        .isThrownBy(() -> sums.verify("a"))
        .withMessage("states cannot be read back once saved: Good[]")
        .withCauseInstanceOf(CodecException.class);
  }
}
