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

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.jwcarman.pawl.store.SavedEvent;
import org.jwcarman.pawl.store.SavedState;
import org.jwcarman.pawl.store.SavedTask;

/** Records that hold bytes: equal when the bytes are, and never quoting them. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class SavedBodiesTest {

  private static final Exception CAUSE = new IllegalStateException("unreadable");
  private static final UUID ID = UUID.randomUUID();

  private static SavedTask task(byte[] body) {
    return new SavedTask(
        ID,
        0,
        body,
        new SavedTask.Limits(1, Duration.ofMinutes(1), Backoff.fixed(Duration.ofSeconds(1))),
        Instant.EPOCH,
        Instant.EPOCH,
        new SavedTask.Progress(SavedTask.Status.PENDING, 0, Instant.EPOCH));
  }

  static Stream<Function<byte[], Object>> holders() {
    return Stream.of(
        body -> new SavedEvent(Instant.EPOCH, body),
        body -> new SavedState(1, 2, body),
        SavedBodiesTest::task,
        body -> new AbandonedTask.Unreadable<String>("a", body, CAUSE),
        body -> new OpenTask.Content.Unreadable<String>(body, CAUSE));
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
