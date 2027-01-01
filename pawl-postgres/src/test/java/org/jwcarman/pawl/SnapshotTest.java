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

import java.util.List;
import java.util.UUID;
import java.util.function.UnaryOperator;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.Counter.Command;
import org.jwcarman.pawl.Counter.Event;
import org.jwcarman.pawl.Counter.Task;
import org.jwcarman.pawl.postgres.PostgresBackend;
import org.jwcarman.pawl.snapshot.SnapshotStrategy;
import org.springframework.jdbc.core.simple.JdbcClient;
import tools.jackson.databind.json.JsonMapper;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class SnapshotTest {

  /** The same rules after somebody decided every number should count double. */
  private static final class Doubling extends Counter {
    @Override
    public Integer apply(Integer total, Event event) {
      return event instanceof Event.Added(int n) ? total + 2 * n : total;
    }
  }

  private static final byte[] RUBBISH = {'?'};

  private final String name = "snapshot-" + UUID.randomUUID();
  private final JdbcClient saved = JdbcClient.create(Backing.dataSource());

  private TestableMachine<Integer, Command, Event, Task> with(
      Counter rules, UnaryOperator<PostgresBackend> settings) {
    return Pawl.on(
            settings.apply(Backing.postgres()),
            new JacksonCodecFactory(JsonMapper.builder().build()))
        .stateMachine(name)
        .states(Integer.class, rules::initial)
        .events(Event.class, rules::apply)
        .tasks(Counter.Task.class, new Counter.Reporter(context -> {}))
        .decider(rules)
        .testable();
  }

  private TestableMachine<Integer, Command, Event, Task> saving(
      SnapshotStrategy<Integer> strategy) {
    return with(new Counter(), backend -> backend.snapshots(name, Integer.class, strategy));
  }

  private TestableMachine<Integer, Command, Event, Task> original() {
    return with(new Counter(), backend -> backend);
  }

  private TestableMachine<Integer, Command, Event, Task> doubling() {
    return with(new Doubling(), backend -> backend.revision(name, 2));
  }

  /** How many events led to the last state saved. */
  private int savedAt(String instanceId) {
    return saved
        .sql("SELECT state_events FROM pawl_instance WHERE state_machine = ? AND instance_id = ?")
        .params(name, instanceId)
        .query(Integer.class)
        .single();
  }

  private void spoilEvents(int oldest) {
    saved
        .sql("UPDATE pawl_event SET body = ? WHERE state_machine = ? AND seq < ?")
        .params(RUBBISH, name, oldest)
        .update();
  }

  @Test
  void a_new_revision_rebuilds_the_state_from_its_events() {
    original().tell("a", new Command.Add(5));
    var changed = doubling();
    assertThat(changed.state("a")).isEqualTo(10);
    changed.tell("a", new Command.Add(1));
    assertThat(changed.state("a")).isEqualTo(12);
    assertThat(changed.history("a")).hasSize(2);
  }

  @Test
  void claiming_work_does_not_pass_off_an_old_state_as_a_new_one() {
    original().tell("a", new Command.Add(5));
    var changed = doubling();
    assertThat(changed.runner().claim(1)).hasSize(1);
    assertThat(changed.state("a")).isEqualTo(10);
  }

  @Test
  void when_to_snapshot_changes_nothing_a_caller_can_see() {
    List<SnapshotStrategy<Integer>> strategies =
        List.of(
            SnapshotStrategy.everyStep(),
            SnapshotStrategy.every(3),
            SnapshotStrategy.when(total -> total % 2 == 0),
            SnapshotStrategy.when(total -> false));
    for (int i = 0; i < strategies.size(); i++) {
      var saving = saving(strategies.get(i));
      for (int n = 1; n <= 10; n++) {
        saving.tell("m" + i, new Command.Add(n));
        saving.runDue();
        assertThat(saving.state("m" + i)).isEqualTo(n * (n + 1) / 2);
      }
      assertThat(saving.openTasks("m" + i)).isEmpty();
    }
  }

  @Test
  void a_state_is_saved_when_the_strategy_says_so() {
    var saving = saving(SnapshotStrategy.when(total -> total % 2 == 0));
    saving.tell("a", new Command.Add(2));
    saving.tell("a", new Command.Add(1));
    assertThat(savedAt("a")).isEqualTo(1);
    saving.tell("a", new Command.Add(1));
    assertThat(savedAt("a")).isEqualTo(3);
  }

  @Test
  void a_strategy_can_be_changed_at_any_time() {
    saving(SnapshotStrategy.when(total -> false)).tell("a", new Command.Add(5));
    original().tell("a", new Command.Add(1));
    var last = with(new Counter(), backend -> backend.snapshots(name, SnapshotStrategy.every(100)));
    last.tell("a", new Command.Add(1));
    assertThat(last.state("a")).isEqualTo(7);
  }

  @Test
  void going_back_to_the_old_code_picks_up_where_its_snapshot_left_off() {
    original().tell("a", new Command.Add(5));
    with(
            new Doubling(),
            backend ->
                backend.revision(name, 2).snapshots(name, SnapshotStrategy.when(total -> false)))
        .tell("a", new Command.Add(1));
    assertThat(original().state("a")).isEqualTo(6);
  }

  @Test
  void a_setting_is_for_the_state_machine_it_names() {
    var elsewhere =
        with(
            new Counter(),
            backend -> backend.snapshots("another", SnapshotStrategy.when(total -> false)));
    elsewhere.tell("a", new Command.Add(1));
    assertThat(savedAt("a")).isEqualTo(1);
  }

  @Test
  void a_snapshot_needs_an_event() {
    assertThatNoException().isThrownBy(() -> SnapshotStrategy.every(1));
    assertThatIllegalArgumentException().isThrownBy(() -> SnapshotStrategy.every(0));
  }

  @Test
  void a_step_does_not_read_the_history() {
    original().tell("a", new Command.Add(5));
    spoilEvents(1);
    original().tell("a", new Command.Add(1));
    original().runDue();
    assertThat(original().state("a")).isEqualTo(6);
  }

  @Test
  void a_state_that_cannot_be_read_is_rebuilt() {
    original().tell("a", new Command.Add(5));
    saved
        .sql("UPDATE pawl_instance SET state = ? WHERE state_machine = ?")
        .params(RUBBISH, name)
        .update();
    assertThat(original().state("a")).isEqualTo(5);
    original().tell("a", new Command.Add(1));
    assertThat(original().state("a")).isEqualTo(6);
  }

  @Test
  void only_events_since_the_snapshot_are_read() {
    var saving = saving(SnapshotStrategy.every(3));
    for (int n = 0; n < 5; n++) {
      saving.tell("a", new Command.Add(1));
    }
    assertThat(savedAt("a")).isEqualTo(3);
    spoilEvents(3);
    saving.tell("a", new Command.Add(1));
    assertThat(saving.state("a")).isEqualTo(6);
    assertThat(savedAt("a")).isEqualTo(6);
  }
}
