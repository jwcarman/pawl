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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.jwcarman.pawl.Outcome.parked;
import static org.jwcarman.pawl.Outcome.retry;
import static org.jwcarman.pawl.Outcome.tell;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

/** What an attempt may come to, how policies are chosen, and when work is done. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class AttemptTest {

  private static final Instant START = Instant.parse("2026-01-05T09:00:00Z");

  /** Writes down whatever it is told, and when. */
  record Diary(List<String> heard, Instant last) {}

  /** One kind of effect, and no sealed interface to wrap it in. */
  record Errand(String name) {}

  private static final class Listening implements Flow<Diary, String, Errand> {
    @Override
    public Diary initial() {
      return new Diary(List.of(), Instant.EPOCH);
    }

    @Override
    public Decision<Diary, Errand> decide(Diary diary, String command, Instant now) {
      List<String> heard = new ArrayList<>(diary.heard());
      heard.add(command);
      var written = become(new Diary(heard, now));
      return switch (command) {
        case "go" -> written.perform(new Errand("run"));
        case "both" -> written.perform(new Errand("short")).perform(new Errand("long"));
        case "stop" -> written.withdraw(new Errand("run"));
        case "tomorrow" -> written.performAt(now.plus(Duration.ofDays(1)), new Errand("run"));
        case "yesterday" -> written.performAt(now.minus(Duration.ofDays(1)), new Errand("run"));
        default -> written;
      };
    }
  }

  private final VirtualTime time = new VirtualTime(START);
  private final List<EffectExecution.Context> attempts = new ArrayList<>();
  private Function<Errand, EffectPolicy> policy =
      errand ->
          EffectPolicy.retrying(3, Duration.ofMinutes(1), Duration.ZERO, Duration.ofMinutes(10));
  private EffectExecution.Work<String> work = context -> tell("ok");
  private Outcome<String> givingUp = tell("gave up");

  private Engine<Diary, String, Diary, Errand> engine(Backing backing) {
    EffectExecutor<Errand, String> executor =
        new EffectExecutor<>() {
          @Override
          public EffectExecution<String> prepare(Errand errand) {
            return execution(
                policy.apply(errand),
                context -> {
                  attempts.add(context);
                  return work.attempt(context);
                });
          }

          @Override
          public Outcome<String> gaveUp(Errand errand, GaveUp why) {
            return givingUp;
          }
        };
    return Engine.of(
            new Listening(), executor, backing.store(Diary.class, Diary.class, Errand.class), time)
        .build();
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void each_effect_may_have_limits_of_its_own(Backing backing) {
    policy = errand -> EffectPolicy.once(Duration.ofMinutes(errand.name().equals("long") ? 60 : 1));
    var engine = engine(backing);
    engine.tell("a", "both");
    engine.runDue();
    assertThat(attempts)
        .extracting(EffectExecution.Context::deadline)
        .containsExactly(START.plus(Duration.ofMinutes(1)), START.plus(Duration.ofMinutes(60)));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void once_means_once(Backing backing) {
    policy = errand -> EffectPolicy.ONCE;
    work =
        context -> {
          throw new IOException("down");
        };
    var engine = engine(backing);
    engine.tell("a", "go");
    time.elapse(Duration.ofDays(1), engine);
    assertThat(attempts).hasSize(1);
    assertThat(engine.state("a").heard()).containsExactly("go", "gave up");
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_failed_attempt_can_say_what_it_learned(Backing backing) {
    work =
        context ->
            context.attempt() < 3
                ? retry("busy " + context.attempt(), new IOException("busy"))
                : tell("ok");
    var engine = engine(backing);
    engine.tell("a", "go");
    engine.runDue();
    assertThat(engine.state("a").heard()).containsExactly("go", "busy 1", "busy 2", "ok");
    assertThat(engine.owed("a")).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void the_last_failed_attempt_is_heard_before_giving_up(Backing backing) {
    work = context -> retry("busy " + context.attempt(), new IOException("busy"));
    var engine = engine(backing);
    engine.tell("a", "go");
    engine.runDue();
    assertThat(engine.state("a").heard())
        .containsExactly("go", "busy 1", "busy 2", "busy 3", "gave up");
    assertThat(engine.owed("a")).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_machine_can_call_off_the_next_attempt(Backing backing) {
    work = context -> retry("stop", new IOException("busy"));
    var engine = engine(backing);
    engine.tell("a", "go");
    engine.runDue();
    assertThat(engine.state("a").heard()).containsExactly("go", "stop");
    assertThat(attempts).hasSize(1);
    assertThat(engine.owed("a")).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_parked_effect_can_say_something_meanwhile(Backing backing) {
    work = context -> parked("asked dana");
    var engine = engine(backing);
    engine.tell("a", "go");
    engine.runDue();
    assertThat(engine.state("a").heard()).containsExactly("go", "asked dana");
    assertThat(engine.owed("a")).hasSize(1);
    assertThat(engine.reply(attempts.getFirst().key(), "yes")).isTrue();
    assertThat(engine.state("a").heard()).containsExactly("go", "asked dana", "yes");
    assertThat(engine.owed("a")).isEmpty();
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void giving_up_is_the_end(Backing backing) {
    policy = errand -> EffectPolicy.once(Duration.ofMinutes(1));
    work =
        context -> {
          throw new IOException("down");
        };
    givingUp = parked();
    var engine = engine(backing);
    engine.tell("a", "go");
    assertThatThrownBy(engine::runDue).isInstanceOf(IllegalStateException.class);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void work_can_wait_for_a_moment(Backing backing) {
    var engine = engine(backing);
    engine.tell("a", "tomorrow");
    time.elapse(Duration.ofHours(23), engine);
    assertThat(attempts).isEmpty();
    time.elapse(Duration.ofHours(1), engine);
    assertThat(attempts)
        .singleElement()
        .extracting(EffectExecution.Context::now)
        .isEqualTo(START.plus(Duration.ofDays(1)));
    assertThat(engine.state("a").last()).isEqualTo(START.plus(Duration.ofDays(1)));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_moment_that_has_gone_means_now(Backing backing) {
    var engine = engine(backing);
    engine.tell("a", "yesterday");
    engine.runDue();
    assertThat(engine.state("a").heard()).containsExactly("yesterday", "ok");
  }
}
