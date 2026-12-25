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
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.random.RandomGenerator;
import java.util.stream.Stream;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.codec.TransientCodecException;
import org.jwcarman.codec.crypto.EnvelopeCodec;
import org.jwcarman.codec.crypto.JceDataKeyProvider;
import org.jwcarman.codec.transform.compress.GzipCodec;
import org.jwcarman.codec.versioned.VersionedCodec;
import org.jwcarman.pawl.Notebook.Jobs;
import org.jwcarman.pawl.store.SavedEvent;
import org.jwcarman.pawl.store.SavedInstance;
import org.jwcarman.pawl.store.SavedState;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.Store;

/** What an application may do to the bytes of everything saved. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class TransformTest {

  private static final Instant START = Instant.parse("2026-01-05T09:00:00Z");

  private final VirtualTime time = new VirtualTime(START);
  private final Shelf shelf = new Shelf();
  private final Jobs jobs =
      new Jobs(TaskPolicy.retrying(3), (job, context) -> TaskOutcome.tell("done " + job.name()));

  private static SecretKey newKey() {
    byte[] key = new byte[32];
    new SecureRandom().nextBytes(key);
    return new SecretKeySpec(key, "AES");
  }

  private static Codec<byte[]> encryption() {
    return EnvelopeCodec.builder(new JceDataKeyProvider("one", Map.of("one", newKey()))).build();
  }

  private TestableStateMachine<Notebook, String, String> notebooks(Pawl pawl) {
    return pawl.clock(time).stateMachine("test", new Notebook()).taskHandler(jobs).engine();
  }

  private TestableStateMachine<Notebook, String, String> notebooks(Codec<byte[]> transform) {
    return notebooks(Pawl.on(shelf, Shelf.JSON.andThen(transform)));
  }

  /** The state, the events and the tasks of one instance, as they were given to the storage. */
  private List<byte[]> saved(String instanceId) {
    Store store = shelf.open("test");
    SavedInstance instance = store.load(instanceId);
    List<byte[]> bodies =
        Stream.of(
                instance.state().stream().map(SavedState::body),
                store.events(instanceId, 0).stream().map(SavedEvent::body),
                store.tasks(instanceId).stream().map(SavedTask::body))
            .flatMap(body -> body)
            .toList();
    assertThat(bodies).as("a state, an event and a task").hasSize(3);
    return bodies;
  }

  private static String text(byte[] bytes) {
    return new String(bytes, StandardCharsets.ISO_8859_1);
  }

  @Nested
  class Saving {

    @Test
    void leaves_json_alone_unless_asked() {
      notebooks(Pawl.on(shelf, Shelf.JSON)).tell("a", "do ship");
      assertThat(saved("a")).allSatisfy(body -> assertThat(text(body)).contains("ship"));
    }

    @Test
    void transforms_states_events_and_tasks() {
      var gzip = new GzipCodec();
      notebooks(gzip).tell("a", "do ship");
      assertThat(saved("a"))
          .allSatisfy(body -> assertThat(text(gzip.decode(body))).contains("ship"));
    }

    @Test
    void encrypts_whatever_it_is_given_last() {
      notebooks(new GzipCodec().andThen(encryption())).tell("a", "do ship");
      assertThat(saved("a")).allSatisfy(body -> assertThat(text(body)).doesNotContain("ship"));
    }

    @Test
    void does_one_after_another_in_the_order_they_were_added() {
      var gzip = new GzipCodec();
      var encryption = encryption();
      var pawl = Pawl.on(shelf, Shelf.JSON.andThen(gzip).andThen(encryption));
      notebooks(pawl).tell("a", "do ship");
      assertThat(saved("a"))
          .allSatisfy(
              body -> assertThat(text(gzip.decode(encryption.decode(body)))).contains("ship"));
      assertThat(notebooks(pawl).state("a").notes()).containsExactly("do ship");
    }

    @Test
    void is_not_undone_by_the_settings_after_it() {
      var gzip = new GzipCodec();
      var pawl =
          Pawl.on(shelf, Shelf.JSON.andThen(gzip))
              .random(RandomGenerator.getDefault())
              .pollEvery(Duration.ofSeconds(2));
      notebooks(pawl).tell("a", "do ship");
      assertThat(saved("a"))
          .allSatisfy(body -> assertThat(text(gzip.decode(body))).contains("ship"));
    }
  }

  @Nested
  class Reading {

    @Test
    void carries_on_after_a_restart() {
      var transform = new GzipCodec().andThen(encryption());
      notebooks(transform).tell("a", "do ship");
      var restarted = notebooks(transform);
      restarted.runDue();
      assertThat(jobs.attempts).hasSize(1);
      assertThat(restarted.state("a").notes()).containsExactly("do ship", "done ship");
      assertThat(restarted.history("a"))
          .extracting(Recorded::event)
          .containsExactly("do ship", "done ship");
    }

    @Test
    void cannot_be_done_by_a_server_without_the_transform() {
      notebooks(encryption()).tell("a", "do ship");
      var without = notebooks(Pawl.on(shelf, Shelf.JSON));
      assertThatExceptionOfType(InvalidPayloadException.class)
          .isThrownBy(() -> without.history("a"));
      without.runDue();
      assertThat(jobs.attempts).isEmpty();
      assertThat(jobs.abandoned).isEmpty();
    }

    @Test
    void can_move_to_another_transform_if_each_value_says_which_it_had() {
      var gzip = new GzipCodec();
      var encryption = encryption();
      notebooks(VersionedCodec.<byte[]>builder().version(1, gzip).writing(1).build())
          .tell("a", "do ship");
      var moved =
          notebooks(
              VersionedCodec.<byte[]>builder()
                  .version(1, gzip)
                  .version(2, gzip.andThen(encryption))
                  .writing(2)
                  .build());
      moved.runDue();
      assertThat(moved.state("a").notes()).containsExactly("do ship", "done ship");
      assertThat(moved.history("a"))
          .extracting(Recorded::event)
          .containsExactly("do ship", "done ship");
    }
  }

  /** A codec may fail in any way. Only one that says it will pass is waited for. */
  @Test
  void a_task_that_cannot_be_read_for_any_other_reason_is_abandoned_at_its_deadline() {
    AtomicBoolean broken = new AtomicBoolean();
    var notebooks =
        notebooks(
            new Codec<>() {
              @Override
              public byte[] encode(byte[] bytes) {
                return bytes;
              }

              @Override
              public byte[] decode(byte[] bytes) {
                if (broken.get() && new String(bytes, StandardCharsets.UTF_8).contains("name")) {
                  throw new IllegalStateException("broken");
                }
                return bytes;
              }
            });
    notebooks.tell("a", "do ship");
    broken.set(true);
    time.advance(Duration.ofDays(7));
    notebooks.runDue();
    assertThat(jobs.abandoned).singleElement().isInstanceOf(AbandonedTask.Unreadable.class);
    assertThat(notebooks.openTasks("a")).isEmpty();
  }

  /** As when the keys are kept by a service, and it is away. */
  @Nested
  class A_transform_that_is_out_of_order {

    private final AtomicBoolean away = new AtomicBoolean();

    private final Codec<byte[]> keptElsewhere =
        new Codec<>() {
          private byte[] unlessAway(byte[] bytes) {
            if (away.get()) {
              throw new TransientCodecException("the key service is away");
            }
            return bytes;
          }

          @Override
          public byte[] encode(byte[] bytes) {
            return unlessAway(bytes);
          }

          @Override
          public byte[] decode(byte[] bytes) {
            return unlessAway(bytes);
          }
        };

    @Test
    void saves_nothing() {
      var notebooks = notebooks(keptElsewhere);
      away.set(true);
      assertThatExceptionOfType(TransientCodecException.class)
          .isThrownBy(() -> notebooks.tell("a", "do ship"));
      away.set(false);
      assertThat(notebooks.history("a")).isEmpty();
    }

    @Test
    void costs_a_task_no_attempts() {
      var notebooks = notebooks(keptElsewhere);
      notebooks.tell("a", "do ship");
      away.set(true);
      assertThatExceptionOfType(TransientCodecException.class).isThrownBy(notebooks::runDue);
      away.set(false);
      time.elapse(Duration.ofMinutes(2), notebooks);
      assertThat(jobs.attempts).extracting(TaskContext::attempt).containsExactly(1);
      assertThat(jobs.abandoned).isEmpty();
      assertThat(notebooks.state("a").notes()).containsExactly("do ship", "done ship");
    }

    @Test
    void does_not_pass_for_a_task_that_cannot_be_read() {
      var notebooks = notebooks(keptElsewhere);
      notebooks.tell("a", "do ship");
      time.advance(Duration.ofDays(7));
      away.set(true);
      notebooks.runDue();
      assertThat(jobs.abandoned).isEmpty();
      away.set(false);
      time.elapse(Duration.ofMinutes(1), notebooks);
      assertThat(jobs.abandoned).singleElement().isInstanceOf(AbandonedTask.Expired.class);
    }

    /** The work was done, but its answer could not be saved, so it has to be done again. */
    @Test
    void costs_an_attempt_if_it_goes_away_during_one() {
      AtomicBoolean first = new AtomicBoolean(true);
      Jobs interrupted =
          new Jobs(
              TaskPolicy.retrying(3),
              (job, context) -> {
                away.set(first.getAndSet(false));
                return TaskOutcome.tell("done " + job.name());
              });
      var notebooks =
          Pawl.on(shelf, Shelf.JSON.andThen(keptElsewhere))
              .clock(time)
              .stateMachine("test", new Notebook())
              .taskHandler(interrupted)
              .engine();
      notebooks.tell("a", "do ship");
      assertThatExceptionOfType(TransientCodecException.class).isThrownBy(notebooks::runDue);
      away.set(false);
      time.elapse(Duration.ofMinutes(10), notebooks);
      assertThat(interrupted.attempts).extracting(TaskContext::attempt).containsExactly(1, 2);
      assertThat(interrupted.abandoned).isEmpty();
      assertThat(notebooks.state("a").notes()).containsExactly("do ship", "done ship");
    }
  }
}
