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

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class JsonTest {

  sealed interface Shape {
    record Circle(double radius) implements Shape {}

    record Group(List<Shape> shapes, Map<String, Shape> named, Optional<Shape> maybe)
        implements Shape {}

    sealed interface Polygon extends Shape {
      record Square(double side) implements Polygon {}
    }

    enum Nothing implements Shape {
      NOTHING
    }
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "kind")
  @JsonSubTypes(@JsonSubTypes.Type(value = Animal.Cat.class, name = "cat"))
  sealed interface Animal {
    record Cat(String name) implements Animal {}
  }

  sealed interface Clash {
    sealed interface One extends Clash {
      record Same() implements One {}
    }

    sealed interface Two extends Clash {
      record Same() implements Two {}
    }
  }

  private static final JsonMapper MAPPER = SealedTypes.taughtTo(JsonMapper.builder().build());

  private static <X> JsonCodec<X> codec(Class<? super X> type) {
    return new JsonCodec<>(MAPPER, MAPPER.constructType(type));
  }

  @Test
  void sealed_types_need_no_annotations() {
    JsonCodec<Shape> shapes = codec(Shape.class);
    Shape circle = new Shape.Circle(1.5);
    Shape square = new Shape.Polygon.Square(2);
    Shape group =
        new Shape.Group(
            List.of(circle, square, Shape.Nothing.NOTHING),
            Map.of("best", square),
            Optional.of(circle));
    assertThat(shapes.decode(shapes.encode(group))).isEqualTo(group);
    assertThat(new String(shapes.encode(circle), StandardCharsets.UTF_8))
        .isEqualTo("{\"@type\":\"Circle\",\"radius\":1.5}");
  }

  /** So a field that is one kind today can hold any of them tomorrow. */
  @Test
  void one_kind_says_which_it_is_even_where_no_other_would_fit() {
    JsonCodec<Shape.Polygon.Square> squares = codec(Shape.Polygon.Square.class);
    byte[] square = squares.encode(new Shape.Polygon.Square(2));
    assertThat(new String(square, StandardCharsets.UTF_8))
        .isEqualTo("{\"@type\":\"Square\",\"side\":2.0}");
    JsonCodec<Shape> shapes = codec(Shape.class);
    assertThat(shapes.decode(square)).isEqualTo(new Shape.Polygon.Square(2));
  }

  abstract static sealed class Vehicle {
    static final class Car extends Vehicle {
      public int getDoors() {
        return 4;
      }
    }
  }

  @Test
  void a_sealed_family_may_be_classes() {
    JsonCodec<Vehicle.Car> cars = codec(Vehicle.Car.class);
    assertThat(new String(cars.encode(new Vehicle.Car()), StandardCharsets.UTF_8))
        .isEqualTo("{\"@type\":\"Car\",\"doors\":4}");
  }

  @Test
  void annotated_types_are_written_as_annotated() {
    JsonCodec<Animal> animals = codec(Animal.class);
    Animal cat = new Animal.Cat("tom");
    assertThat(new String(animals.encode(cat), StandardCharsets.UTF_8))
        .isEqualTo("{\"kind\":\"cat\",\"name\":\"tom\"}");
    assertThat(animals.decode(animals.encode(cat))).isEqualTo(cat);
  }

  @Test
  void ordinary_types_are_untouched() {
    JsonCodec<String> strings = codec(String.class);
    assertThat(new String(strings.encode("a"), StandardCharsets.UTF_8)).isEqualTo("\"a\"");
  }

  @Test
  void two_kinds_saved_under_one_name_are_refused() {
    assertThatIllegalArgumentException()
        .isThrownBy(() -> SealedTypes.requireDistinctNames(Clash.class))
        .withMessageContaining("Same");
  }

  @Test
  void a_decider_must_say_what_its_types_are() {
    Pawl pawl =
        Pawl.on(name -> {
          throw new AssertionError("refused before anything is opened");
        });
    Decider<String, String, String, String> vague = new Vague<>("");
    assertThatIllegalArgumentException()
        .isThrownBy(() -> pawl.stateMachine("vague", vague))
        .withMessageContaining("cannot tell the type of the states");
  }

  private static final class Clashing implements Decider<String, String, Clash, String> {
    @Override
    public String initial() {
      return "";
    }

    @Override
    public Decision<Clash, String> decide(String state, String command, Instant now) {
      return ignore();
    }

    @Override
    public String apply(String state, Clash event) {
      return state;
    }
  }

  @Test
  void a_state_machine_with_two_events_of_one_name_is_refused() {
    Pawl pawl = Pawl.on(new Shelf());
    var clashing = new Clashing();
    assertThatIllegalArgumentException()
        .isThrownBy(() -> pawl.stateMachine("clashing", clashing))
        .withMessageContaining("Same");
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

  private static <I> Decider<Queue<I>, I, List<I>, Optional<I>> queueing() {
    return new Queueing<I>() {};
  }

  @Nested
  class A_generic_state_machine {

    private final Pawl pawl = Pawl.on(new Shelf());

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
              .performing(new Idle<Optional<Order>, Order>())
              .manual();
      orders.tell("a", new Order("lamp"));
      assertThat(orders.state("a").waiting()).containsExactly(new Order("lamp"));
      assertThat(orders.history("a"))
          .extracting(Recorded::event)
          .containsExactly(List.of(new Order("lamp")));
    }

    @Test
    void may_have_a_type_variable_that_is_not_saved() {
      var labelled = new Labelled<>(12);
      assertThatNoException().isThrownBy(() -> pawl.stateMachine("labelled", labelled));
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
    public Optional<C> onAbandoned(AbandonedTask<T> abandoned) {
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
