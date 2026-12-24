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

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * What a command came to: events to record, tasks to perform, and tasks to call off. All of it is
 * saved together or not at all.
 */
public record Decision<E, T>(List<E> events, List<Planned<T>> tasks, List<T> cancelled) {

  /** A task, and the soonest it may be performed. */
  public record Planned<T>(T task, When when) {}

  public sealed interface When {
    record Immediate() implements When {}

    record After(Duration delay) implements When {}

    /** Straight away, if that moment has gone. */
    record At(Instant moment) implements When {}
  }

  public Decision {
    events = List.copyOf(events);
    tasks = List.copyOf(tasks);
    cancelled = List.copyOf(cancelled);
    if (events.isEmpty() && !(tasks.isEmpty() && cancelled.isEmpty())) {
      throw new IllegalArgumentException("a task must be explained by an event");
    }
  }

  static <E, T> Decision<E, T> of(E event) {
    return new Decision<>(List.of(event), List.of(), List.of());
  }

  static <E, T> Decision<E, T> nothing() {
    return new Decision<>(List.of(), List.of(), List.of());
  }

  public boolean ignored() {
    return events.isEmpty();
  }

  public Decision<E, T> and(E event) {
    return new Decision<>(plus(events, event), tasks, cancelled);
  }

  public Decision<E, T> perform(T task) {
    return plan(task, new When.Immediate());
  }

  public Decision<E, T> performAll(List<? extends T> several) {
    Decision<E, T> decision = this;
    for (T task : several) {
      decision = decision.perform(task);
    }
    return decision;
  }

  /** A durable timer is just a task that is not due yet. */
  public Decision<E, T> performAfter(Duration delay, T task) {
    return plan(task, delay.isPositive() ? new When.After(delay) : new When.Immediate());
  }

  /** The same, for a moment rather than a delay. One that has gone means straight away. */
  public Decision<E, T> performAt(Instant moment, T task) {
    return plan(task, new When.At(moment));
  }

  /**
   * Calls off an equal task that is not running: one not yet started, or one waiting for a reply.
   * Best effort. A task already running cannot be recalled, so its answer may still arrive.
   */
  public Decision<E, T> cancel(T task) {
    return new Decision<>(events, tasks, plus(cancelled, task));
  }

  private Decision<E, T> plan(T task, When when) {
    return new Decision<>(events, plus(tasks, new Planned<>(task, when)), cancelled);
  }

  private static <X> List<X> plus(List<X> list, X item) {
    List<X> longer = new ArrayList<>(list);
    longer.add(item);
    return longer;
  }
}
