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
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatNoException;

import com.fasterxml.jackson.annotation.JsonIgnore;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.CodecFactory;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Backoff;
import org.jwcarman.pawl.Decider;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.Projection;
import org.jwcarman.pawl.SmartState;
import org.jwcarman.pawl.StateMachine;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.jwcarman.specular.TypeRef;
import tools.jackson.databind.json.JsonMapper;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PawlFixtureTest {

  record Ask(String who) {}

  /** Asks each person it is told of, and notes whatever anybody says. */
  record Survey(List<String> said) implements SmartState<Survey, String, String, Ask> {
    @Override
    public Decision<String, Ask> decide(String command, Instant now) {
      if (command.isEmpty()) {
        return ignore();
      }
      return command.startsWith("ask ")
          ? happened(command).perform(new Ask(command.substring(4)))
          : happened(command + " at " + now);
    }

    @Override
    public Survey apply(String event) {
      List<String> longer = new ArrayList<>(said);
      longer.add(event);
      return new Survey(longer);
    }
  }

  private static final CodecFactory JSON = new JacksonCodecFactory(new JsonMapper());
  private static final Survey BLANK = new Survey(List.of());
  private static final String NINE = " at 2026-01-05T09:00:00Z";

  private final List<String> asked = new ArrayList<>();

  /** Waits a day for each answer. */
  private final class Asking implements TaskHandler<Ask, String> {
    @Override
    public TaskPolicy policyFor(Ask task) {
      return TaskPolicy.once().totalTimeout(Duration.ofDays(1));
    }

    @Override
    public TaskOutcome<String> perform(Ask task, TaskContext context) {
      asked.add(task.who());
      return TaskOutcome.awaitReply();
    }

    @Override
    public Optional<String> onAbandoned(AbandonedTask<Ask> abandoned, TaskContext context) {
      return Optional.of("silence");
    }
  }

  private StateMachine<Survey, String, String> surveys(Pawl pawl) {
    return pawl.stateMachine("surveys")
        .smartStates(Survey.class, _ -> BLANK)
        .tasks(new Asking())
        .build();
  }

  private final PawlFixture<Survey, String, String> rules =
      PawlFixture.with(JSON).of(Survey.class, _ -> BLANK);
  private final PawlFixture<Survey, String, String> surveys =
      PawlFixture.with(JSON).running(this::surveys);

  @Nested
  class The_rules {

    @Test
    void decide_what_a_command_comes_to() {
      var then = rules.given().event("hello").when().command("ask mo").then();
      assertThatNoException()
          .isThrownBy(() ->
              then.expectEvents("ask mo")
                  .expectTasks(new Ask("mo"))
                  .expectState(new Survey(List.of("hello", "ask mo"))));
    }

    @Test
    void may_ignore_it() {
      var then = rules.given().when().command("").then();
      assertThatNoException()
          .isThrownBy(() -> then.expectIgnored().expectTasks().expectState(BLANK));
    }

    @Test
    void are_told_the_time() {
      var then =
          rules
              .given(Instant.parse("2030-01-01T00:00:00Z"))
              .timePasses(Duration.ofDays(1))
              .when()
              .command("hi")
              .then();
      assertThatNoException().isThrownBy(() -> then.expectEvents("hi at 2030-01-02T00:00:00Z"));
    }

    @Test
    void start_again_each_time() {
      rules.given().command("ask mo");
      var then = rules.given().when().command("hi").then();
      assertThatNoException().isThrownBy(() -> then.expectEvents("hi" + NINE).expectTasks());
    }

    @Test
    void have_nothing_to_perform_their_tasks() {
      var given = rules.given().command("ask mo");
      assertThatExceptionOfType(AssertionError.class)
          .isThrownBy(() -> given.timePasses(Duration.ZERO))
          .withMessageContaining("test it with running");
    }
  }

  @Nested
  class A_whole_state_machine {

    @Test
    void performs_nothing_until_time_passes() {
      var told = surveys.given().when().command("ask mo").then().expectTasks(new Ask("mo"));
      assertThat(asked).isEmpty();
      told.and().timePasses(Duration.ZERO);
      assertThat(asked).containsExactly("mo");
    }

    @Test
    void is_given_a_reply() {
      var then =
          surveys.given().command("ask mo").timePasses(Duration.ZERO).when().reply("fine").then();
      assertThatNoException().isThrownBy(() -> then.expectEvents("fine" + NINE).expectTasks());
    }

    @Test
    void carries_on_after_a_reply() {
      var then =
          surveys
              .given()
              .command("ask mo")
              .timePasses(Duration.ZERO)
              .reply("fine")
              .when()
              .timePasses(Duration.ofDays(2))
              .then();
      assertThatNoException().isThrownBy(then::expectIgnored);
    }

    @Test
    void gives_up_in_no_time() {
      var then = surveys.given().command("ask mo").when().timePasses(Duration.ofDays(1)).then();
      assertThatNoException()
          .isThrownBy(() -> then.expectEvents("silence at 2026-01-06T09:00:00Z").expectTasks());
    }

    @Test
    void is_asked_which_task_a_reply_is_for() {
      var given =
          surveys.given().command("ask mo").command("ask di").timePasses(Duration.ZERO).when();
      assertThatExceptionOfType(AssertionError.class)
          .isThrownBy(() -> given.reply("fine"))
          .withMessageContaining("[Ask[who=mo], Ask[who=di]]");
      Ask nobody = new Ask("nobody");
      assertThatExceptionOfType(AssertionError.class)
          .isThrownBy(() -> given.reply(nobody, "fine"))
          .withMessageStartingWith("Ask[who=nobody] is not waiting for a reply");
      given.reply(new Ask("di"), "fine").then().expectTasks(new Ask("mo"));
    }

    @Test
    void must_be_built_from_the_pawl_it_is_given() {
      var astray = PawlFixture.with(JSON).running(_ -> surveys(Pawl.on(new MemoryBackend(), JSON)));
      assertThatIllegalArgumentException()
          .isThrownBy(astray::given)
          .withMessage("only a testable Pawl builds one that can be tested");
    }
  }

  @Nested
  class Fails_when {

    private final PawlFixture.Then<Survey, String, String> then =
        rules.given().when().command("ask mo").then();

    @Test
    void other_events_happened() {
      assertThatExceptionOfType(AssertionError.class)
          .isThrownBy(then::expectIgnored)
          .withMessageContaining("[events]");
    }

    @Test
    void there_are_other_tasks() {
      assertThatExceptionOfType(AssertionError.class)
          .isThrownBy(then::expectTasks)
          .withMessageContaining("[tasks]");
    }

    @Test
    void it_is_in_another_state() {
      assertThatExceptionOfType(AssertionError.class)
          .isThrownBy(() -> then.expectState(BLANK))
          .withMessageContaining("[state]");
    }

    @Test
    void what_was_given_was_ignored() {
      var given = rules.given();
      assertThatExceptionOfType(AssertionError.class)
          .isThrownBy(() -> given.command(""))
          .withMessageStartingWith("this was ignored");
    }
  }

  /** Counts for itself, apart from what it is asked. */
  private static final class Counting implements Decider<Integer, String, String, Ask> {
    @Override
    public Decision<String, Ask> decide(Integer state, String command, Instant now) {
      return happened(command);
    }
  }

  @Test
  void tests_rules_that_are_kept_apart_from_the_states() {
    var then =
        PawlFixture.with(JSON)
            .of(
                Integer.class,
                String.class,
                Ask.class,
                Projection.of(String::length, (count, _) -> count + 1),
                new Counting())
            .given()
            .event("one")
            .when()
            .command("two")
            .then();
    assertThatNoException()
        .as("four letters in its id, and two events")
        .isThrownBy(() -> then.expectEvents("two").expectState(6));
  }

  /** Forgets who said it once saved. */
  record Remark(String text, @JsonIgnore String who) {}

  record Remarks(int count) implements SmartState<Remarks, String, Remark, Ask> {
    @Override
    public Decision<Remark, Ask> decide(String command, Instant now) {
      return happened(new Remark(command, "mo"));
    }

    @Override
    public Remarks apply(Remark event) {
      return new Remarks(count + 1);
    }
  }

  /** Though the test asks about something else entirely. */
  @Test
  void notices_what_is_lost_when_saved() {
    var when = PawlFixture.with(JSON).of(Remarks.class, _ -> new Remarks(0)).given().when();
    assertThatExceptionOfType(AssertionError.class)
        .isThrownBy(() -> when.command("hi"))
        .withMessageStartingWith("events are saved as Remark[text=hi, who=mo] but read back as");
  }

  /** With jitter, a test that waits for a retry would pass on some days and not on others. */
  @RepeatedTest(20)
  void pauses_exactly_as_long_as_the_policy_says() {
    var failing =
        new TaskHandler<Ask, String>() {
          @Override
          public TaskPolicy policyFor(Ask task) {
            return TaskPolicy.retrying(2).backoff(Backoff.fixed(Duration.ofSeconds(10)));
          }

          @Override
          public TaskOutcome<String> perform(Ask task, TaskContext context) throws IOException {
            asked.add(task.who());
            throw new IOException("down");
          }

          @Override
          public Optional<String> onAbandoned(AbandonedTask<Ask> abandoned, TaskContext context) {
            return Optional.empty();
          }
        };
    var when =
        PawlFixture.with(JSON)
            .running(pawl ->
                pawl.stateMachine("surveys")
                    .smartStates(Survey.class, _ -> BLANK)
                    .tasks(failing)
                    .build())
            .given()
            .command("ask mo")
            .when();
    var early = when.timePasses(Duration.ofMillis(9_999)).then();
    assertThat(asked).containsExactly("mo");
    early.and().timePasses(Duration.ofMillis(1));
    assertThat(asked).containsExactly("mo", "mo");
  }

  @Test
  void saves_everything_as_the_application_does() {
    List<TypeRef<?>> types = new ArrayList<>();
    var codecs =
        new CodecFactory() {
          @Override
          public <X> Codec<X> create(TypeRef<X> type) {
            types.add(type);
            return JSON.create(type);
          }
        };
    PawlFixture.with(codecs)
        .of(Survey.class, _ -> BLANK)
        .given()
        .when()
        .command("hi")
        .then()
        .expectEvents("hi" + NINE);
    assertThat(types).hasSize(3);
  }

  @Test
  void types_may_be_generic() {
    var then =
        PawlFixture.with(JSON)
            .of(
                new TypeRef<List<Ask>>() {},
                new TypeRef<List<Ask>>() {},
                new TypeRef<List<Ask>>() {},
                Projection.<List<Ask>, List<Ask>>of(_ -> List.of(), (_, event) -> event),
                (List<Ask> _, String command, Instant _) ->
                    Decision.happened(List.of(new Ask(command))))
            .given()
            .when()
            .command("mo")
            .then();
    assertThatNoException().isThrownBy(() -> then.expectState(List.of(new Ask("mo"))));
  }
}
