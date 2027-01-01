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
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.jwcarman.bulla.Kind;
import org.jwcarman.bulla.test.TestBulla;
import org.jwcarman.codec.BoundCodecFactory;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.codec.bulla.BullaBoundCodecFactory;
import org.jwcarman.codec.crypto.EnvelopeCodec;
import org.jwcarman.codec.crypto.JceDataKeyProvider;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.Counter.Command;
import org.jwcarman.pawl.Counter.Event;
import org.jwcarman.pawl.Counter.Task;
import org.jwcarman.pawl.test.VirtualTime;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.json.JsonMapper;

/** What somebody who can write to the tables, but has no key, can and cannot do. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class EncryptionTest {

  enum Encryption {
    CODEC_CRYPTO {
      @Override
      BoundCodecFactory<Saved, byte[]> withNewKey() {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        var keys = new JceDataKeyProvider("one", Map.of("one", new SecretKeySpec(key, "AES")));
        return EnvelopeCodec.builder(keys).buildBoundFactory(Saved::toBytes);
      }
    },
    BULLA {
      @Override
      BoundCodecFactory<Saved, byte[]> withNewKey() {
        return BullaBoundCodecFactory.of(
            TestBulla.create().bulla(),
            Kind.ofBytes("acme.pawl", Saved.class)
                .context("saved", saved -> Base64.getEncoder().encodeToString(saved.toBytes()))
                .unsigned());
      }
    };

    abstract BoundCodecFactory<Saved, byte[]> withNewKey();
  }

  private static final class Reporting implements TaskHandler<Task, Command> {
    private final List<TaskContext> performed = new ArrayList<>();
    private final List<AbandonedTask<Task>> abandoned = new ArrayList<>();

    @Override
    public TaskPolicy policyFor(Task task) {
      return TaskPolicy.once().totalTimeout(Duration.ofDays(1));
    }

    @Override
    public TaskOutcome<Command> perform(Task task, TaskContext context) {
      performed.add(context);
      return TaskOutcome.done();
    }

    @Override
    public Optional<Command> onAbandoned(AbandonedTask<Task> task, TaskContext context) {
      abandoned.add(task);
      return Optional.empty();
    }
  }

  private final String name = "encrypted-" + UUID.randomUUID();
  private final JdbcClient tables = JdbcClient.create(Backing.dataSource());
  private final VirtualTime time = new VirtualTime(Instant.parse("2026-01-05T09:00:00Z"));
  private final Reporting reporting = new Reporting();

  private TestableStateMachine<Integer, Command, Event> counters(
      String stateMachine, BoundCodecFactory<Saved, byte[]> encryption) {
    Pawl pawl =
        Pawl.on(Backing.postgres(), new JacksonCodecFactory(JsonMapper.builder().build()))
            .encryption(encryption)
            .clock(time)
            .testable();
    return TestableStateMachine.of(
        pawl.stateMachine(stateMachine)
            .states(Integer.class, new Counter()::initial)
            .events(Event.class, new Counter()::apply)
            .tasks(Task.class, reporting)
            .decider(new Counter())
            .build());
  }

  private TestableStateMachine<Integer, Command, Event> counters(
      BoundCodecFactory<Saved, byte[]> encryption) {
    return counters(name, encryption);
  }

  private void change(String sql, Object... params) {
    assertThat(tables.sql(sql).params(params).update()).as("rows changed").isPositive();
  }

  private byte[] snapshot(String instanceId) {
    return tables
        .sql("SELECT state FROM pawl_instance WHERE state_machine = ? AND instance_id = ?")
        .params(name, instanceId)
        .query(byte[].class)
        .single();
  }

  private static void assertRefused(
      TestableStateMachine<Integer, Command, Event> counters, String instanceId) {
    assertThatExceptionOfType(InvalidPayloadException.class)
        .isThrownBy(() -> counters.history(instanceId));
  }

  @ParameterizedTest
  @EnumSource
  void everything_is_read_back_by_another_server(Encryption encryption) {
    var key = encryption.withNewKey();
    String longest = "é".repeat(200);
    counters(key).tell(longest, new Command.Add(5));
    counters(key).tell(longest, new Command.Add(6));
    var other = counters(key);
    other.runDue();
    other.verify(longest);
    assertThat(other.state(longest)).isEqualTo(11);
    assertThat(other.history(longest))
        .extracting(Recorded::event)
        .containsExactly(new Event.Added(5), new Event.Added(6));
    assertThat(reporting.performed).hasSize(2);
  }

  @ParameterizedTest
  @EnumSource
  void nothing_that_was_saved_can_be_read_without_the_key(Encryption encryption) {
    counters(encryption.withNewKey()).tell("a", new Command.Add(5));
    List<byte[]> bodies =
        tables
            .sql(
                """
                SELECT state FROM pawl_instance WHERE state_machine = :name
                UNION ALL SELECT body FROM pawl_event WHERE state_machine = :name
                UNION ALL SELECT body FROM pawl_task WHERE state_machine = :name
                """)
            .param("name", name)
            .query(byte[].class)
            .list();
    assertThat(bodies)
        .hasSize(3)
        .extracting(body -> new String(body, StandardCharsets.ISO_8859_1))
        .noneMatch(body -> body.equals("5") || body.contains("Added") || body.contains("Report"));
  }

  @ParameterizedTest
  @EnumSource
  void an_event_cannot_be_moved_to_another_instance(Encryption encryption) {
    var counters = counters(encryption.withNewKey());
    counters.tell("a", new Command.Add(5));
    counters.tell("b", new Command.Add(7));
    change(
        """
        UPDATE pawl_event b SET body = a.body FROM pawl_event a
        WHERE a.state_machine = ? AND a.instance_id = 'a'
          AND b.state_machine = a.state_machine AND b.instance_id = 'b'
        """,
        name);
    assertRefused(counters, "b");
  }

  @ParameterizedTest
  @EnumSource
  void events_cannot_change_places(Encryption encryption) {
    var counters = counters(encryption.withNewKey());
    counters.tell("a", new Command.Add(5));
    counters.tell("a", new Command.Add(7));
    change(
        """
        UPDATE pawl_event b SET body = a.body FROM pawl_event a
        WHERE a.state_machine = ? AND b.state_machine = a.state_machine AND b.seq = 1 - a.seq
        """,
        name);
    assertRefused(counters, "a");
  }

  @ParameterizedTest
  @EnumSource
  void an_event_cannot_be_moved_to_another_state_machine(Encryption encryption) {
    var key = encryption.withNewKey();
    counters(key).tell("a", new Command.Add(5));
    change("UPDATE pawl_event SET state_machine = ? WHERE state_machine = ?", name + "-2", name);
    assertRefused(counters(name + "-2", key), "a");
  }

  /** The events can still say what the state is, so nothing is lost. */
  @ParameterizedTest
  @EnumSource
  void a_state_from_elsewhere_is_not_believed(Encryption encryption) {
    var counters = counters(encryption.withNewKey());
    counters.tell("a", new Command.Add(5));
    counters.tell("b", new Command.Add(7));
    change(
        "UPDATE pawl_instance SET state = ? WHERE state_machine = ? AND instance_id = 'b'",
        snapshot("a"),
        name);
    assertThat(counters.state("b")).isEqualTo(7);
  }

  @ParameterizedTest
  @EnumSource
  void an_older_state_is_not_believed_to_be_the_latest(Encryption encryption) {
    var counters = counters(encryption.withNewKey());
    counters.tell("a", new Command.Add(5));
    byte[] older = snapshot("a");
    counters.tell("a", new Command.Add(7));
    change("UPDATE pawl_instance SET state = ? WHERE state_machine = ?", older, name);
    assertThat(counters.state("a")).isEqualTo(12);
  }

  @ParameterizedTest
  @EnumSource
  void a_task_cannot_be_given_what_another_was_to_do(Encryption encryption) {
    var counters = counters(encryption.withNewKey());
    counters.tell("a", new Command.Add(5));
    counters.tell("b", new Command.Add(7));
    change(
        """
        UPDATE pawl_task b SET body = a.body FROM pawl_task a
        WHERE a.state_machine = ? AND a.instance_id = 'a'
          AND b.state_machine = a.state_machine AND b.instance_id = 'b'
        """,
        name);
    counters.runDue();
    assertThat(reporting.performed).extracting(TaskContext::instanceId).containsExactly("a");
  }

  /** As after an old key was deleted too soon. */
  @ParameterizedTest
  @EnumSource
  void without_the_key_a_task_is_neither_performed_nor_given_up(Encryption encryption) {
    var key = encryption.withNewKey();
    counters(key).tell("a", new Command.Add(5));
    var without = counters(encryption.withNewKey());
    assertRefused(without, "a");
    without.runDue();
    assertThat(reporting.performed).isEmpty();
    assertThat(reporting.abandoned).isEmpty();
    time.advance(Duration.ofDays(1));
    without.runDue();
    assertThat(reporting.abandoned).isEmpty();
    time.elapse(Duration.ofMinutes(2), counters(key));
    assertThat(reporting.abandoned).singleElement().isInstanceOf(AbandonedTask.Expired.class);
  }
}
