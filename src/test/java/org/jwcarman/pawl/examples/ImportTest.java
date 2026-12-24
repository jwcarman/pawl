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
package org.jwcarman.pawl.examples;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.jwcarman.pawl.Outcome.done;
import static org.jwcarman.pawl.Outcome.tell;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.jwcarman.pawl.Backing;
import org.jwcarman.pawl.EffectExecution;
import org.jwcarman.pawl.EffectExecutor;
import org.jwcarman.pawl.EffectPolicy;
import org.jwcarman.pawl.Engine;
import org.jwcarman.pawl.GaveUp;
import org.jwcarman.pawl.Outcome;
import org.jwcarman.pawl.VirtualTime;
import org.jwcarman.pawl.examples.ImportMachine.Command;
import org.jwcarman.pawl.examples.ImportMachine.Effect;
import org.jwcarman.pawl.examples.ImportMachine.Event;
import org.jwcarman.pawl.examples.ImportMachine.Job;
import org.jwcarman.pawl.examples.ImportMachine.State;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ImportTest {

  private final VirtualTime time = new VirtualTime(Instant.parse("2026-01-05T09:00:00Z"));
  private final List<Integer> imported = Collections.synchronizedList(new ArrayList<>());
  private final List<Effect.SendReport> reports = Collections.synchronizedList(new ArrayList<>());
  private Runnable duringChunkTwo = () -> {};
  private int badChunk = -1;

  private Engine<State, Command, Event, Effect> engine(Backing backing) {
    return Engine.of(
            new ImportMachine(),
            new Effects(),
            backing.store(State.class, Event.class, Effect.class),
            time)
        .build();
  }

  private final class Effects implements EffectExecutor<Effect, Command> {

    @Override
    public EffectExecution<Command> prepare(Effect effect) {
      return switch (effect) {
        case Effect.ImportChunk work ->
            execution(
                EffectPolicy.retrying(
                    2, Duration.ofMinutes(5), Duration.ofSeconds(1), Duration.ofHours(1)),
                context -> importChunk(work.chunk()));
        case Effect.SendReport report ->
            execution(
                EffectPolicy.once(Duration.ofMinutes(1)),
                context -> {
                  reports.add(report);
                  return done();
                });
      };
    }

    @Override
    public Outcome<Command> gaveUp(Effect effect, GaveUp why) {
      return switch (effect) {
        case Effect.ImportChunk work -> tell(new Command.ChunkFailed(work.chunk()));
        case Effect.SendReport _ -> done();
      };
    }
  }

  private Outcome<Command> importChunk(int chunk) {
    if (chunk == badChunk) {
      throw new IllegalArgumentException("malformed row");
    }
    if (chunk == 2) {
      duringChunkTwo.run();
    }
    imported.add(chunk);
    return tell(new Command.ChunkDone(chunk, 100));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void hands_out_no_more_than_the_limit(Backing backing) {
    var imports = engine(backing);
    imports.tell("i-1", new Command.Start(new Job("people.csv", 10, 3)));
    assertEquals(3, imports.owed("i-1").size());
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_bad_chunk_costs_only_itself(Backing backing) {
    badChunk = 4;
    var imports = engine(backing);
    Job job = new Job("people.csv", 10, 3);
    imports.tell("i-1", new Command.Start(job));
    time.elapse(Duration.ofMinutes(1), imports);
    assertEquals(new State.Finished(job, 900, List.of(4), false), imports.state("i-1"));
    assertEquals(List.of(new Effect.SendReport("people.csv", 900, List.of(4), false)), reports);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void cancelling_finishes_what_was_handed_out_and_counts_it_truthfully(Backing backing) {
    var imports = engine(backing);
    Job job = new Job("people.csv", 10, 3);
    // From inside a running chunk, so the machine changes underneath the attempt.
    duringChunkTwo = () -> assertTrue(imports.tell("i-1", new Command.Cancel()));
    imports.tell("i-1", new Command.Start(job));
    imports.runDue();
    State.Finished finished = assertInstanceOf(State.Finished.class, imports.state("i-1"));
    assertTrue(finished.cancelled());
    assertEquals(imported.size() * 100, finished.rows());
    assertTrue(imported.size() < 10);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void many_workers_over_one_machine_do_each_chunk_once(Backing backing) throws Exception {
    var imports = engine(backing);
    imports.tell("i-1", new Command.Start(new Job("people.csv", 60, 12)));
    Callable<Void> worker =
        () -> {
          while (!(imports.state("i-1") instanceof State.Finished)) {
            imports.runDue();
          }
          imports.runDue();
          return null;
        };
    try (var threads = Executors.newFixedThreadPool(8)) {
      for (var result : threads.invokeAll(Collections.nCopies(8, worker))) {
        result.get();
      }
    }
    assertEquals(IntStream.range(0, 60).boxed().toList(), imported.stream().sorted().toList());
    assertEquals(1, reports.size());
    assertEquals(6000, reports.getFirst().rows());
  }
}
