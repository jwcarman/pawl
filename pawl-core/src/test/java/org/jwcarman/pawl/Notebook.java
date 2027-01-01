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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * A state machine that writes down whatever it is told, except nonsense, and asks for a task by any
 * command that starts with "do ". One that starts with "tomorrow " asks for it a day later.
 */
record Notebook(List<String> notes) implements SmartState<Notebook, String, String, Notebook.Job> {

  record Job(String name) {}

  Notebook() {
    this(List.of());
  }

  @Override
  public Decision<String, Job> decide(String command, Instant now) {
    if (command.equals("nonsense")) {
      return ignore();
    }
    if (command.startsWith("tomorrow ")) {
      return happened(command).performAfter(Duration.ofDays(1), new Job(command.substring(9)));
    }
    return command.startsWith("do ")
        ? happened(command).perform(new Job(command.substring(3)))
        : happened(command);
  }

  @Override
  public Notebook apply(String event) {
    List<String> longer = new ArrayList<>(notes);
    longer.add(event);
    return new Notebook(longer);
  }

  static Supplier<StateMachineBuilder.NeedsTaskHandler<Notebook, String, String, Job>> servers(
      Clock clock) {
    return servers(new Shelf(), clock);
  }

  static Supplier<StateMachineBuilder.NeedsTaskHandler<Notebook, String, String, Job>> servers(
      Shelf shelf, Clock clock) {
    Pawl pawl = Pawl.on(shelf, Shelf.JSON).clock(clock);
    return () -> pawl.stateMachine("test").smartStates(Notebook.class, _ -> new Notebook());
  }

  @FunctionalInterface
  interface Work {
    TaskOutcome<String> perform(Job job, TaskContext context) throws Exception;
  }

  /** Remembers every attempt, and everything abandoned. */
  static final class Jobs implements TaskHandler<Job, String> {
    final List<TaskContext> attempts = new ArrayList<>();
    final List<AbandonedTask<Job>> abandoned = new ArrayList<>();
    final List<TaskContext> abandonedIn = new ArrayList<>();
    private final TaskPolicy policy;
    private final Work work;

    Jobs(TaskPolicy policy, Work work) {
      this.policy = policy;
      this.work = work;
    }

    static Jobs awaitingReplies() {
      return new Jobs(
          TaskPolicy.once().totalTimeout(Duration.ofDays(1)),
          (job, context) -> TaskOutcome.awaitReply());
    }

    @Override
    public TaskPolicy policyFor(Job job) {
      return policy;
    }

    @Override
    public TaskOutcome<String> perform(Job job, TaskContext context) throws Exception {
      attempts.add(context);
      return work.perform(job, context);
    }

    @Override
    public Optional<String> onAbandoned(AbandonedTask<Job> task, TaskContext context) {
      abandoned.add(task);
      abandonedIn.add(context);
      return Optional.of("abandoned");
    }
  }
}
