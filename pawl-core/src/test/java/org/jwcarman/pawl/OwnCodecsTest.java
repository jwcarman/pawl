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

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.jwcarman.codec.fory.ForyCodecFactory;
import org.jwcarman.codec.transform.compress.GzipCodec;

/** A state machine that is not saved as JSON. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class OwnCodecsTest {

  private static final Instant START = Instant.parse("2026-01-05T09:00:00Z");

  /** Not annotated for Jackson, which could not read back any of the three. */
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

  private static final class Doors
      implements Projection<Door, Moved>, Decider<Door, String, Moved, Chore> {
    @Override
    public Door initial(String instanceId) {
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
  private final Pawl pawl = Pawl.on(shelf, FORY).clock(new VirtualTime(START));

  private static TestableStateMachine<Door, String, Moved> doors(Pawl pawl) {
    return pawl.stateMachine("doors")
        .states(Door.class, new Doors()::initial)
        .events(Moved.class, new Doors()::apply)
        .tasks(Chore.class, new Porter())
        .decider(new Doors())
        .testable();
  }

  @Test
  void is_saved_and_read_back_by_them() {
    var first = doors(pawl);
    first.tell("a", "mo");
    assertThat(first.state("a")).isEqualTo(new Door.Open("mo"));
    var restarted = doors(pawl);
    restarted.runDue();
    assertThat(restarted.state("a")).isEqualTo(new Door.Shut());
    assertThat(restarted.history("a"))
        .extracting(Recorded::event)
        .containsExactly(new Moved.Opened("mo"), new Moved.Closed());
    restarted.verify("a");
  }

  @Test
  void is_transformed_as_json_would_be() {
    var gzip = new GzipCodec();
    doors(Pawl.on(shelf, FORY.andThen(gzip))).tell("a", "mo");
    List<byte[]> events = shelf.savedEvents("doors", "a");
    assertThat(FORY.create(Moved.class).decode(gzip.decode(events.getFirst())))
        .isEqualTo(new Moved.Opened("mo"));
  }

  @Test
  void needs_a_factory() {
    assertThatNullPointerException().isThrownBy(() -> Pawl.on(shelf, null));
  }

  @Test
  void is_refused_when_the_factory_refuses_one_of_its_types() {
    assertThatIllegalArgumentException()
        .isThrownBy(
            () -> pawl.stateMachine("notebooks").smartStates(Notebook.class, _ -> new Notebook()))
        .withMessageContaining("Notebook");
  }
}
