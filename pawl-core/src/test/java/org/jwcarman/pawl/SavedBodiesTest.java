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

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.jwcarman.pawl.store.SavedTask;

/** Records that hold bytes: equal when the bytes are, and never quoting them. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class SavedBodiesTest {

  private static final RuntimeException CAUSE = new IllegalStateException("unreadable");
  private static final Instant LATER = Instant.EPOCH.plusSeconds(1);
  private static final UUID ID = UUID.randomUUID();

  private static SavedTask task(byte[] body) {
    return new SavedTask(
        ID,
        "a",
        0,
        body,
        new SavedTask.Limits(1, Duration.ofMinutes(1), Backoff.fixed(Duration.ofSeconds(1))),
        Instant.EPOCH,
        Instant.EPOCH,
        Instant.EPOCH,
        Optional.empty(),
        new SavedTask.Progress(SavedTask.Status.PENDING, 0, Instant.EPOCH));
  }

  static Stream<Function<byte[], Object>> holders() {
    return Stream.of(
        SavedBodiesTest::task,
        body -> new AbandonedTask.Unreadable<String>(body, CAUSE),
        body -> new Task.Content.Unreadable<String>(body, CAUSE));
  }

  private static byte[] bytes(String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }

  @ParameterizedTest
  @MethodSource("holders")
  void are_equal_when_their_bytes_are(Function<byte[], Object> holding) {
    Object one = holding.apply(bytes("secret"));
    assertThat(one)
        .isEqualTo(holding.apply(bytes("secret")))
        .hasSameHashCodeAs(holding.apply(bytes("secret")))
        .isNotEqualTo(holding.apply(bytes("public")))
        .isNotEqualTo("secret");
    assertThat(one.hashCode()).isNotEqualTo(holding.apply(bytes("public")).hashCode());
  }

  private static SavedTask task(int position, int maxAttempts, Instant created, Instant deadline) {
    return new SavedTask(
        ID,
        "a",
        position,
        new byte[0],
        new SavedTask.Limits(
            maxAttempts, Duration.ofMinutes(1), Backoff.fixed(Duration.ofSeconds(1))),
        created,
        Instant.EPOCH,
        deadline,
        Optional.empty(),
        new SavedTask.Progress(SavedTask.Status.PENDING, 0, Instant.EPOCH));
  }

  private static SavedTask traced(SavedTask task) {
    return new SavedTask(
        task.id(),
        task.instanceId(),
        task.position(),
        task.body(),
        task.limits(),
        task.createdAt(),
        task.firstDue(),
        task.deadline(),
        Optional.of("a trace"),
        task.progress());
  }

  private static SavedTask elsewhere(SavedTask task) {
    return new SavedTask(
        task.id(),
        "b",
        task.position(),
        task.body(),
        task.limits(),
        task.createdAt(),
        task.firstDue(),
        task.deadline(),
        task.traceContext(),
        task.progress());
  }

  private static SavedTask putOff(SavedTask task, Instant firstDue) {
    return new SavedTask(
        task.id(),
        task.instanceId(),
        task.position(),
        task.body(),
        task.limits(),
        task.createdAt(),
        firstDue,
        task.deadline(),
        task.traceContext(),
        task.progress());
  }

  /** Each differs from the first in one thing, and not in its bytes. */
  static Stream<List<Object>> families() {
    byte[] body = new byte[0];
    return Stream.of(
        List.of(
            new AbandonedTask.Unreadable<String>(body, CAUSE),
            new AbandonedTask.Unreadable<String>(body, new IllegalStateException("other"))),
        List.of(
            task(0, 1, Instant.EPOCH, Instant.EPOCH),
            task(1, 1, Instant.EPOCH, Instant.EPOCH),
            task(0, 2, Instant.EPOCH, Instant.EPOCH),
            task(0, 1, LATER, Instant.EPOCH),
            task(0, 1, Instant.EPOCH, LATER),
            elsewhere(task(0, 1, Instant.EPOCH, Instant.EPOCH)),
            putOff(task(0, 1, Instant.EPOCH, Instant.EPOCH), LATER),
            traced(task(0, 1, Instant.EPOCH, Instant.EPOCH))));
  }

  @ParameterizedTest
  @MethodSource("families")
  void are_not_equal_when_anything_else_differs(List<Object> family) {
    assertThat(family).doesNotHaveDuplicates();
  }

  @Test
  void leave_nothing_of_a_task_that_is_over_but_how_it_ended() {
    SavedTask over = traced(task(bytes("secret"))).over(SavedTask.Status.ANSWERED, LATER);
    assertThat(over.body()).isEmpty();
    assertThat(over.traceContext()).isEmpty();
    assertThat(over.deadline()).isEqualTo(LATER);
    assertThat(over.progress())
        .isEqualTo(new SavedTask.Progress(SavedTask.Status.ANSWERED, 0, LATER));
  }

  @Test
  void cannot_be_over_while_they_are_running() {
    SavedTask task = task(new byte[0]);
    assertThatIllegalArgumentException()
        .isThrownBy(() -> task.over(SavedTask.Status.RUNNING, LATER));
  }

  @ParameterizedTest
  @MethodSource("holders")
  void do_not_say_what_is_in_them(Function<byte[], Object> holding) {
    assertThat(holding.apply(bytes("secret")))
        .asString()
        .contains("body=6 bytes")
        .doesNotContain("secret");
  }
}
