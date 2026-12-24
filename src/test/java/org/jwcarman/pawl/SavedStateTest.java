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

import java.time.Clock;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.jwcarman.pawl.Counter.Command;
import org.jwcarman.pawl.Counter.Effect;
import org.jwcarman.pawl.Counter.Event;
import org.springframework.jdbc.core.simple.JdbcClient;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class SavedStateTest {

  /** The same machine after somebody decided every number should count double. */
  private static final class Doubling extends Counter {
    @Override
    public Integer apply(Integer total, Event event) {
      return event instanceof Event.Added(int n) ? total + 2 * n : total;
    }

    @Override
    public int revision() {
      return 2;
    }
  }

  private static Engine<Integer, Command, Event, Effect> engine(
      Counter machine, Store<Integer, Event, Effect> store) {
    return Counter.engine(machine, store, Clock.systemUTC(), context -> {});
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_new_revision_rebuilds_the_state_from_its_events(Backing backing) {
    var store = backing.store(Integer.class, Event.class, Effect.class);
    engine(new Counter(), store).tell("a", new Command.Add(5));
    var changed = engine(new Doubling(), store);
    assertThat(changed.state("a")).isEqualTo(10);
    changed.tell("a", new Command.Add(1));
    assertThat(changed.state("a")).isEqualTo(12);
    assertThat(changed.history("a")).hasSize(2);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void claiming_work_does_not_pass_off_an_old_state_as_a_new_one(Backing backing) {
    var store = backing.store(Integer.class, Event.class, Effect.class);
    engine(new Counter(), store).tell("a", new Command.Add(5));
    var changed = engine(new Doubling(), store);
    var claim = changed.claim(changed.due(0).getFirst());
    assertThat(claim.changed()).isTrue();
    assertThat(changed.state("a")).isEqualTo(10);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void when_to_snapshot_changes_nothing_a_caller_can_see(Backing backing) {
    List<Snapshots<Integer>> strategies =
        List.of(
            Snapshots.everyStep(),
            Snapshots.every(3),
            Snapshots.when(total -> total % 2 == 0),
            Snapshots.when(total -> false));
    var store = backing.store(Integer.class, Event.class, Effect.class);
    for (int i = 0; i < strategies.size(); i++) {
      var counters = saving(strategies.get(i), store);
      for (int n = 1; n <= 10; n++) {
        counters.tell("m" + i, new Command.Add(n));
        counters.runDue();
        assertThat(counters.state("m" + i)).isEqualTo(n * (n + 1) / 2);
      }
      assertThat(counters.owed("m" + i)).isEmpty();
    }
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_strategy_can_be_changed_at_any_time(Backing backing) {
    var store = backing.store(Integer.class, Event.class, Effect.class);
    saving(Snapshots.when(total -> false), store).tell("a", new Command.Add(5));
    saving(Snapshots.everyStep(), store).tell("a", new Command.Add(1));
    var last = saving(Snapshots.every(100), store);
    last.tell("a", new Command.Add(1));
    assertThat(last.state("a")).isEqualTo(7);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void going_back_to_the_old_code_picks_up_where_its_snapshot_left_off(Backing backing) {
    var store = backing.store(Integer.class, Event.class, Effect.class);
    engine(new Counter(), store).tell("a", new Command.Add(5));
    Counter.builder(new Doubling(), store, Clock.systemUTC(), context -> {})
        .snapshots(Snapshots.when(total -> false))
        .build()
        .tell("a", new Command.Add(1));
    assertThat(engine(new Counter(), store).state("a")).isEqualTo(6);
  }

  @Test
  void a_snapshot_needs_an_event() {
    assertThatThrownBy(() -> Snapshots.every(0)).isInstanceOf(IllegalArgumentException.class);
  }

  private static Engine<Integer, Command, Event, Effect> saving(
      Snapshots<Integer> when, Store<Integer, Event, Effect> store) {
    return Counter.builder(new Counter(), store, Clock.systemUTC(), context -> {})
        .snapshots(when)
        .build();
  }

  @Nested
  class In_Postgres {

    private final String type = "saved-" + UUID.randomUUID();
    private final Engine<Integer, Command, Event, Effect> counters =
        engine(new Counter(), Counter.store(type));
    private final JdbcClient jdbc = JdbcClient.create(Backing.dataSource());

    @Test
    void a_step_does_not_read_the_history() {
      counters.tell("a", new Command.Add(5));
      jdbc.sql("DELETE FROM pawl_event WHERE type = ?").param(type).update();
      counters.tell("a", new Command.Add(1));
      counters.runDue();
      assertThat(counters.state("a")).isEqualTo(6);
    }

    @Test
    void a_state_that_cannot_be_read_is_rebuilt() {
      counters.tell("a", new Command.Add(5));
      jdbc.sql("UPDATE pawl_machine SET state = 'rubbish'::bytea WHERE type = ?")
          .param(type)
          .update();
      assertThat(counters.state("a")).isEqualTo(5);
      counters.tell("a", new Command.Add(1));
      assertThat(counters.state("a")).isEqualTo(6);
    }

    @Test
    void only_events_since_the_snapshot_are_read() {
      var saving = saving(Snapshots.every(3), Counter.store(type));
      for (int n = 0; n < 5; n++) {
        saving.tell("a", new Command.Add(1));
      }
      assertThat(savedAt()).isEqualTo(3);
      jdbc.sql("DELETE FROM pawl_event WHERE type = ? AND seq < 3").param(type).update();
      saving.tell("a", new Command.Add(1));
      assertThat(saving.state("a")).isEqualTo(6);
      assertThat(savedAt()).isEqualTo(6);
    }

    private int savedAt() {
      return jdbc.sql("SELECT state_events FROM pawl_machine WHERE type = ?")
          .param(type)
          .query(Integer.class)
          .single();
    }
  }
}
