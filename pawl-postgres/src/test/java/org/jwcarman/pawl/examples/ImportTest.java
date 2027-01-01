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
import static org.jwcarman.pawl.TaskOutcome.done;
import static org.jwcarman.pawl.TaskOutcome.tell;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Backing;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.jwcarman.pawl.TellOutcome;
import org.jwcarman.pawl.TestableStateMachine;
import org.jwcarman.pawl.examples.ImportMachine.Command;
import org.jwcarman.pawl.examples.ImportMachine.Event;
import org.jwcarman.pawl.examples.ImportMachine.Job;
import org.jwcarman.pawl.examples.ImportMachine.State;
import org.jwcarman.pawl.examples.ImportMachine.Task;
import org.jwcarman.pawl.test.VirtualTime;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ImportTest {

  private final VirtualTime time = new VirtualTime(Instant.parse("2026-01-05T09:00:00Z"));
  private final List<Integer> imported = Collections.synchronizedList(new ArrayList<>());
  private final List<Task.SendReport> reports = Collections.synchronizedList(new ArrayList<>());
  private Runnable duringChunkTwo = () -> {};
  private int badChunk = -1;

  private TestableStateMachine<State, Command, Event> imports(Backing backing) {
    return Backing.testable(
        backing
            .servers(
                time,
                State.class,
                Event.class,
                Task.class,
                new ImportMachine(),
                new ImportMachine())
            .get()
            .tasks(new ImportTasks()));
  }

  private final class ImportTasks implements TaskHandler<Task, Command> {

    @Override
    public TaskPolicy policyFor(Task task) {
      return switch (task) {
        case Task.ImportChunk _ -> TaskPolicy.retrying(2).attemptTimeout(Duration.ofMinutes(5));
        case Task.SendReport _ -> TaskPolicy.once();
      };
    }

    @Override
    public TaskOutcome<Command> perform(Task task, TaskContext context) {
      return switch (task) {
        case Task.ImportChunk work -> importChunk(work.chunk());
        case Task.SendReport report -> {
          reports.add(report);
          yield done();
        }
      };
    }

    @Override
    public Optional<Command> onAbandoned(AbandonedTask<Task> abandoned, TaskContext context) {
      // A chunk that cannot be read cannot be counted, so that import is left for a person to see.
      return abandoned instanceof AbandonedTask.Known<Task> known
              && known.task() instanceof Task.ImportChunk(_, int chunk)
          ? Optional.of(new Command.RecordLostChunk(chunk))
          : Optional.empty();
    }
  }

  private TaskOutcome<Command> importChunk(int chunk) {
    if (chunk == badChunk) {
      throw new IllegalArgumentException("malformed row");
    }
    if (chunk == 2) {
      duringChunkTwo.run();
    }
    imported.add(chunk);
    return tell(new Command.RecordChunk(chunk, 100));
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void hands_out_no_more_than_the_limit(Backing backing) {
    var imports = imports(backing);
    imports.tell("i-1", new Command.StartImport(new Job("people.csv", 10, 3)));
    assertEquals(3, imports.openTasks("i-1").size());
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void a_bad_chunk_costs_only_itself(Backing backing) {
    badChunk = 4;
    var imports = imports(backing);
    Job job = new Job("people.csv", 10, 3);
    imports.tell("i-1", new Command.StartImport(job));
    time.elapse(Duration.ofMinutes(1), imports);
    assertEquals(new State.Finished(job, 900, List.of(4), false), imports.state("i-1"));
    imports.verify("i-1");
    assertEquals(List.of(new Task.SendReport("people.csv", 900, List.of(4), false)), reports);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void cancelling_finishes_what_was_handed_out_and_counts_it_truthfully(Backing backing) {
    var imports = imports(backing);
    Job job = new Job("people.csv", 10, 3);
    // From inside a running chunk, so the machine changes underneath the attempt.
    duringChunkTwo =
        () ->
            assertInstanceOf(
                TellOutcome.Accepted.class, imports.tell("i-1", new Command.CancelImport()));
    imports.tell("i-1", new Command.StartImport(job));
    imports.runDue();
    State.Finished finished = assertInstanceOf(State.Finished.class, imports.state("i-1"));
    assertTrue(finished.cancelled());
    assertEquals(imported.size() * 100, finished.rows());
    assertTrue(imported.size() < 10);
  }

  @ParameterizedTest
  @EnumSource(Backing.class)
  void many_workers_over_one_machine_do_each_chunk_once(Backing backing) throws Exception {
    var imports = imports(backing);
    imports.tell("i-1", new Command.StartImport(new Job("people.csv", 60, 12)));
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
