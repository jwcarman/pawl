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
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.codec.fory.ForyCodecFactory;
import org.jwcarman.codec.transform.compress.GzipCodec;
import org.jwcarman.pawl.store.SavedEvent;

/** A state machine that is not saved as JSON. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class OwnCodecsTest {

  private static final Instant START = Instant.parse("2026-01-05T09:00:00Z");

  /** Not annotated for Jackson, which would refuse all three of them. */
  sealed interface Door {
    record Shut() implements Door {}

    record Open(String by) implements Door {}
  }

  sealed interface Moved {
    record Opened(String by) implements Moved {}

    record Closed() implements Moved {}
  }

  sealed interface Chore {
    record CloseIt() implements Chore {}
  }

  private static final class Doors implements Decider<Door, String, Moved, Chore> {
    @Override
    public Door initial() {
      return new Door.Shut();
    }

    @Override
    public Decision<Moved, Chore> decide(Door door, String command, Instant now) {
      return command.equals("close")
          ? happened(new Moved.Closed())
          : happened(new Moved.Opened(command)).perform(new Chore.CloseIt());
    }

    @Override
    public Door apply(Door door, Moved event) {
      return switch (event) {
        case Moved.Opened(String by) -> new Door.Open(by);
        case Moved.Closed() -> new Door.Shut();
      };
    }
  }

  private static final class Porter implements TaskHandler<Chore, String> {
    @Override
    public TaskPolicy policyFor(Chore chore) {
      return TaskPolicy.once();
    }

    @Override
    public TaskOutcome<String> perform(Chore chore, TaskContext context) {
      return TaskOutcome.tell("close");
    }

    @Override
    public Optional<String> onAbandoned(AbandonedTask<Chore> chore, TaskContext context) {
      return Optional.empty();
    }
  }

  private static final ForyCodecFactory FORY =
      ForyCodecFactory.of(
          Door.Shut.class,
          Door.Open.class,
          Moved.Opened.class,
          Moved.Closed.class,
          Chore.CloseIt.class);

  private final Shelf shelf = new Shelf();
  private final Pawl pawl = Pawl.on(shelf).clock(new VirtualTime(START));

  private static StateMachineBuilder<Door, String, Moved, Chore> doors(Pawl pawl) {
    return pawl.stateMachine("doors", new Doors()).performing(new Porter());
  }

  private static StateMachineBuilder<Door, String, Moved, Chore> inFory(Pawl pawl) {
    return doors(pawl)
        .codecs(FORY.create(Door.class), FORY.create(Moved.class), FORY.create(Chore.class));
  }

  private static ManualStateMachine<Door, String, Moved, Chore> having(
      StateMachineBuilder<Door, String, Moved, Chore> builder, Codec<Door> states) {
    return builder.codecs(states, FORY.create(Moved.class), FORY.create(Chore.class)).manual();
  }

  /** Always reads the same thing, whatever was written. */
  private static Codec<Door> reading(Door door) {
    return new Codec<>() {
      @Override
      public byte[] encode(Door value) {
        return new byte[0];
      }

      @Override
      public Door decode(byte[] bytes) {
        return door;
      }
    };
  }

  @Test
  void is_saved_and_read_back_by_them() {
    var first = inFory(pawl).manual();
    first.tell("a", "mo");
    assertThat(first.state("a")).isEqualTo(new Door.Open("mo"));
    var restarted = inFory(pawl).manual();
    restarted.runDue();
    assertThat(restarted.state("a")).isEqualTo(new Door.Shut());
    assertThat(restarted.history("a"))
        .extracting(Recorded::event)
        .containsExactly(new Moved.Opened("mo"), new Moved.Closed());
  }

  @Test
  void is_transformed_as_json_would_be() {
    var gzip = new GzipCodec();
    inFory(pawl.transform(gzip)).manual().tell("a", "mo");
    List<SavedEvent> events = shelf.open("doors").events("a", 0);
    assertThat(FORY.create(Moved.class).decode(gzip.decode(events.getFirst().body())))
        .isEqualTo(new Moved.Opened("mo"));
  }

  @Test
  void needs_all_three() {
    var builder = doors(pawl);
    var states = FORY.create(Door.class);
    var events = FORY.create(Moved.class);
    var tasks = FORY.create(Chore.class);
    assertThatNullPointerException().isThrownBy(() -> builder.codecs(null, events, tasks));
    assertThatNullPointerException().isThrownBy(() -> builder.codecs(states, null, tasks));
    assertThatNullPointerException().isThrownBy(() -> builder.codecs(states, events, null));
  }

  @Test
  void does_not_start_when_its_initial_state_cannot_be_written() {
    var builder = doors(pawl);
    var knowsNothing = ForyCodecFactory.of().create(Door.class);
    assertThatIllegalArgumentException()
        .isThrownBy(() -> having(builder, knowsNothing))
        .withMessageContaining("the initial state of doors cannot be saved and read back");
  }

  @Test
  void does_not_start_when_its_initial_state_cannot_be_read() {
    var builder = doors(pawl);
    var forgetful =
        FORY.create(Door.class)
            .andThen(
                new Codec<>() {
                  @Override
                  public byte[] encode(byte[] bytes) {
                    return bytes;
                  }

                  @Override
                  public byte[] decode(byte[] bytes) {
                    throw new InvalidPayloadException("cannot make it out");
                  }
                });
    assertThatIllegalArgumentException()
        .isThrownBy(() -> having(builder, forgetful))
        .withMessageContaining("cannot make it out");
  }

  @Test
  void does_not_start_when_its_initial_state_is_read_as_something_else() {
    var builder = doors(pawl);
    var mistaken = reading(new Door.Open("nobody"));
    assertThatIllegalArgumentException()
        .isThrownBy(() -> having(builder, mistaken))
        .withMessageContaining("Shut")
        .withMessageContaining("read back as a")
        .withMessageContaining("Open");
    var empty = reading(null);
    assertThatIllegalArgumentException()
        .isThrownBy(() -> having(builder, empty))
        .withMessageContaining("read back as a null");
  }

  /** A list may be read as another sort of list, and is still the same. */
  @Test
  void starts_when_its_initial_state_is_read_as_an_equal() {
    Decider<List<String>, String, String, String> lists =
        new Decider<>() {
          @Override
          public List<String> initial() {
            return List.of("a");
          }

          @Override
          public Decision<String, String> decide(List<String> state, String command, Instant now) {
            return happened(command);
          }

          @Override
          public List<String> apply(List<String> state, String event) {
            return List.of(event);
          }
        };
    var text =
        new Codec<List<String>>() {
          @Override
          public byte[] encode(List<String> value) {
            return String.join(",", value).getBytes(StandardCharsets.UTF_8);
          }

          @Override
          public List<String> decode(byte[] bytes) {
            return new ArrayList<>(List.of(new String(bytes, StandardCharsets.UTF_8).split(",")));
          }
        };
    var machine =
        pawl.stateMachine("lists", lists)
            .codecs(text, FORY.create(String.class), FORY.create(String.class))
            .performing(Nobody.INSTANCE)
            .manual();
    assertThat(machine.state("a")).containsExactly("a");
  }

  private enum Nobody implements TaskHandler<String, String> {
    INSTANCE;

    @Override
    public TaskPolicy policyFor(String task) {
      return TaskPolicy.once();
    }

    @Override
    public TaskOutcome<String> perform(String task, TaskContext context) {
      return TaskOutcome.done();
    }

    @Override
    public Optional<String> onAbandoned(AbandonedTask<String> task, TaskContext context) {
      return Optional.empty();
    }
  }
}
