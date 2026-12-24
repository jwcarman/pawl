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

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.jwcarman.pawl.Decider;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.examples.ImportMachine.Command;
import org.jwcarman.pawl.examples.ImportMachine.Event;
import org.jwcarman.pawl.examples.ImportMachine.State;
import org.jwcarman.pawl.examples.ImportMachine.Task;

/**
 * Fan-out and fan-in: split a file into chunks, import a few at a time, and report at the end.
 *
 * <p>The limit on how many run at once is part of the state, so it holds across restarts. A bad
 * chunk costs that chunk and not the job. Cancelling stops new chunks and waits for the ones
 * already handed out, so the final count is true.
 */
public final class ImportMachine implements Decider<State, Command, Event, Task> {

  public record Job(String file, int chunks, int atOnce) {}

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  public sealed interface State {
    record Empty() implements State {}

    /** {@code next} is the first chunk not yet handed out. */
    record Importing(
        Job job, int next, Set<Integer> running, int rows, List<Integer> failed, boolean cancelling)
        implements State {
      public Importing {
        running = Set.copyOf(running);
        failed = List.copyOf(failed);
      }

      public int percentDone() {
        return 100 * (next - running.size()) / job.chunks();
      }
    }

    record Finished(Job job, int rows, List<Integer> failed, boolean cancelled) implements State {}
  }

  public sealed interface Command {
    record StartImport(Job job) implements Command {}

    record CancelImport() implements Command {}

    record RecordChunk(int chunk, int rows) implements Command {}

    record RecordLostChunk(int chunk) implements Command {}
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  public sealed interface Event {
    record Started(Job job) implements Event {}

    record ChunkHandedOut(int chunk) implements Event {}

    record ChunkImported(int chunk, int rows) implements Event {}

    record ChunkLost(int chunk) implements Event {}

    record CancelRequested() implements Event {}

    record ImportFinished() implements Event {}
  }

  @JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
  public sealed interface Task {
    record ImportChunk(String file, int chunk) implements Task {}

    record SendReport(String file, int rows, List<Integer> failed, boolean cancelled)
        implements Task {}
  }

  @Override
  public State initial() {
    return new State.Empty();
  }

  @Override
  public Decision<Event, Task> decide(State state, Command command, Instant now) {
    return switch (state) {
      case State.Empty() ->
          command instanceof Command.StartImport(Job job)
              ? carryOn(state, new Event.Started(job))
              : ignore();
      case State.Importing importing ->
          switch (command) {
            case Command.RecordChunk(int chunk, int rows)
                when importing.running().contains(chunk) ->
                carryOn(state, new Event.ChunkImported(chunk, rows));
            case Command.RecordLostChunk(int chunk) when importing.running().contains(chunk) ->
                carryOn(state, new Event.ChunkLost(chunk));
            case Command.CancelImport() when !importing.cancelling() ->
                carryOn(state, new Event.CancelRequested());
            default -> ignore();
          };
      case State.Finished _ -> ignore();
    };
  }

  /** Records what happened, then either tops up the running chunks or finishes. */
  private Decision<Event, Task> carryOn(State before, Event event) {
    Decision<Event, Task> decision = happened(event);
    State.Importing now = (State.Importing) apply(before, event);
    while (!now.cancelling()
        && now.next() < now.job().chunks()
        && now.running().size() < now.job().atOnce()) {
      Event handedOut = new Event.ChunkHandedOut(now.next());
      decision =
          decision.and(handedOut).perform(new Task.ImportChunk(now.job().file(), now.next()));
      now = (State.Importing) apply(now, handedOut);
    }
    if (now.running().isEmpty()) {
      decision =
          decision
              .and(new Event.ImportFinished())
              .perform(
                  new Task.SendReport(
                      now.job().file(), now.rows(), now.failed(), now.cancelling()));
    }
    return decision;
  }

  @Override
  public State apply(State state, Event event) {
    if (event instanceof Event.Started(Job job)) {
      return new State.Importing(job, 0, Set.of(), 0, List.of(), false);
    }
    State.Importing s = (State.Importing) state;
    return switch (event) {
      case Event.Started _ -> throw new IllegalStateException("handled above");
      case Event.ChunkHandedOut(int chunk) -> {
        Set<Integer> running = new HashSet<>(s.running());
        running.add(chunk);
        yield new State.Importing(
            s.job(), chunk + 1, running, s.rows(), s.failed(), s.cancelling());
      }
      case Event.ChunkImported(int chunk, int rows) ->
          new State.Importing(
              s.job(), s.next(), without(s, chunk), s.rows() + rows, s.failed(), s.cancelling());
      case Event.ChunkLost(int chunk) -> {
        List<Integer> failed = new ArrayList<>(s.failed());
        failed.add(chunk);
        yield new State.Importing(
            s.job(), s.next(), without(s, chunk), s.rows(), failed, s.cancelling());
      }
      case Event.CancelRequested() ->
          new State.Importing(s.job(), s.next(), s.running(), s.rows(), s.failed(), true);
      case Event.ImportFinished() ->
          new State.Finished(s.job(), s.rows(), s.failed(), s.cancelling());
    };
  }

  private static Set<Integer> without(State.Importing state, int chunk) {
    Set<Integer> running = new HashSet<>(state.running());
    running.remove(chunk);
    return running;
  }
}
