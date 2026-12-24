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
import static org.assertj.core.api.Assertions.assertThatNoException;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/** Finding out what a state machine is made of, to know what to read its data back as. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class DeclaredTypesTest {

  @Test
  void a_decider_must_say_what_its_types_are() {
    Pawl pawl =
        Pawl.on(
            name -> {
              throw new AssertionError("refused before anything is opened");
            },
            Shelf.JSON);
    Decider<String, String, String, String> vague = new Vague<>("");
    assertThatIllegalArgumentException()
        .isThrownBy(() -> pawl.stateMachine("vague", vague))
        .withMessageContaining("cannot tell the type of the states");
  }

  /** Says what its events are, and nothing useful by it. */
  private abstract static class Telling<E> implements Decider<String, String, E, String> {
    @Override
    public String initial() {
      return "";
    }

    @Override
    public Decision<E, String> decide(String state, String command, Instant now) {
      return ignore();
    }

    @Override
    public String apply(String state, E event) {
      return state;
    }
  }

  static Stream<Decider<String, String, ?, String>> vague() {
    return Stream.of(
        new Telling<Object>() {},
        new Telling<Object[]>() {},
        new Telling<List<?>>() {},
        new Telling<List<? super Order>>() {},
        new Telling<Map<String, List<Object>>>() {},
        new Telling<List<Object>[]>() {});
  }

  @ParameterizedTest
  @MethodSource("vague")
  void a_type_that_could_hold_anything_is_refused(Decider<String, String, ?, String> vague) {
    Pawl pawl = Pawl.on(new Shelf(), Shelf.JSON);
    assertThatIllegalArgumentException()
        .isThrownBy(() -> pawl.stateMachine("vague", vague))
        .withMessageContaining("cannot tell the type of the events");
  }

  @Test
  void a_wildcard_is_as_good_as_its_bound() {
    Pawl pawl = Pawl.on(new Shelf(), Shelf.JSON);
    var telling = new Telling<List<? extends Order>>() {};
    assertThatNoException().isThrownBy(() -> pawl.stateMachine("telling", telling));
  }

  record Order(String item) {}

  record Queue<I>(List<I> waiting) {}

  /** Generic, so what it is made of depends on where it is created. */
  private static class Queueing<I> implements Decider<Queue<I>, I, List<I>, Optional<I>> {
    @Override
    public Queue<I> initial() {
      return new Queue<>(List.of());
    }

    @Override
    public Decision<List<I>, Optional<I>> decide(Queue<I> queue, I command, Instant now) {
      return happened(List.of(command));
    }

    @Override
    public Queue<I> apply(Queue<I> queue, List<I> event) {
      return new Queue<>(Stream.concat(queue.waiting().stream(), event.stream()).toList());
    }
  }

  private static final class Anything implements Decider<Object, String, String, String> {
    @Override
    public Object initial() {
      return "";
    }

    @Override
    public Decision<String, String> decide(Object state, String command, Instant now) {
      return ignore();
    }

    @Override
    public Object apply(Object state, String event) {
      return state;
    }
  }

  private record Chain<I>(List<I> links) implements SmartState<Chain<I>, I, String, String> {
    @Override
    public Decision<String, String> decide(I command, Instant now) {
      return ignore();
    }

    @Override
    public Chain<I> apply(String event) {
      return this;
    }
  }

  /** Its own type variable is nobody else's business. */
  private static final class Labelled<L> implements Decider<String, String, String, String> {
    private final L label;

    Labelled(L label) {
      this.label = label;
    }

    @Override
    public String initial() {
      return label.toString();
    }

    @Override
    public Decision<String, String> decide(String state, String command, Instant now) {
      return happened(command);
    }

    @Override
    public String apply(String state, String event) {
      return event;
    }
  }

  private static class OrderQueue extends Queueing<Order> {}

  private static <I> Decider<Queue<I>, I, List<I>, Optional<I>> queueing() {
    return new Queueing<I>() {};
  }

  @Nested
  class A_generic_state_machine {

    private final Pawl pawl = Pawl.on(new Shelf(), Shelf.JSON);

    @Test
    void is_refused_when_nothing_says_what_is_inside_its_states() {
      var orders = new Queueing<Order>();
      assertThatIllegalArgumentException()
          .isThrownBy(() -> pawl.stateMachine("orders", orders))
          .withMessageContaining("cannot tell the type of the states");
    }

    @Test
    void is_refused_when_its_states_carry_the_rules() {
      var chain = new Chain<Order>(List.of());
      assertThatIllegalArgumentException()
          .isThrownBy(() -> pawl.stateMachine("chain", chain))
          .withMessageContaining("cannot tell the type of the states");
    }

    @Test
    void is_refused_when_a_generic_method_made_it() {
      Decider<Queue<Order>, Order, List<Order>, Optional<Order>> orders = queueing();
      assertThatIllegalArgumentException()
          .isThrownBy(() -> pawl.stateMachine("orders", orders))
          .withMessageContaining("cannot tell the type of the states");
    }

    @Test
    void is_refused_when_what_fills_it_in_could_be_anything() {
      var anything = new Anything();
      assertThatIllegalArgumentException()
          .isThrownBy(() -> pawl.stateMachine("anything", anything))
          .withMessageContaining("cannot tell the type of the states");
    }

    @Test
    void keeps_its_types_when_a_class_fills_them_in() {
      var orders =
          pawl.stateMachine("orders", new Queueing<Order>() {})
              .taskHandler(new Idle<Optional<Order>, Order>())
              .engine();
      orders.tell("a", new Order("lamp"));
      assertThat(orders.state("a").waiting()).containsExactly(new Order("lamp"));
      assertThat(orders.history("a"))
          .extracting(Recorded::event)
          .containsExactly(List.of(new Order("lamp")));
    }

    @Test
    void is_refused_when_only_the_bound_of_its_type_variable_is_known() {
      class Bounded<O extends Order> extends Queueing<O> {}
      var orders = new Bounded<Order>();
      assertThatIllegalArgumentException()
          .isThrownBy(() -> pawl.stateMachine("orders", orders))
          .withMessageContaining("cannot tell the type of the states");
    }

    @Test
    void may_have_a_type_variable_that_is_not_saved() {
      var labelled = new Labelled<>(12);
      assertThatNoException().isThrownBy(() -> pawl.stateMachine("labelled", labelled));
    }

    @Test
    void may_have_one_that_is_bounded_by_itself() {
      class Sorted<L extends Comparable<L>> extends OrderQueue {}
      var sorted = new Sorted<Integer>();
      assertThatNoException().isThrownBy(() -> pawl.stateMachine("sorted", sorted));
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

  private record Vague<X>(X initial) implements Decider<X, X, X, X> {
    @Override
    public Decision<X, X> decide(X state, X command, Instant now) {
      return happened(command);
    }

    @Override
    public X apply(X state, X event) {
      return event;
    }
  }
}
