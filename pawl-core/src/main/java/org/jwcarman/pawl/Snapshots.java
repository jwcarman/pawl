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

import java.util.function.Predicate;

/**
 * When to save the state, so that later steps need not replay the events before it. This changes
 * how fast a state machine is and never what it does.
 */
public final class Snapshots<S> {

  @FunctionalInterface
  private interface Rule<S> {
    boolean save(S state, int unsaved);
  }

  private final Rule<S> rule;
  private final int revision;

  private Snapshots(Rule<S> rule, int revision) {
    this.rule = rule;
    this.revision = revision;
  }

  /** The default: a step never replays anything. */
  public static <S> Snapshots<S> everyStep() {
    return new Snapshots<>((state, unsaved) -> true, 1);
  }

  /** For a state that is large beside its events. A step replays fewer than this many. */
  public static <S> Snapshots<S> every(int events) {
    if (events < 1) {
      throw new IllegalArgumentException("a snapshot needs at least one event");
    }
    return new Snapshots<>((state, unsaved) -> unsaved >= events, 1);
  }

  /** For instances that keep coming back to rest. One that does not will slow down as it ages. */
  public static <S> Snapshots<S> when(Predicate<? super S> state) {
    return new Snapshots<>((reached, unsaved) -> state.test(reached), 1);
  }

  /**
   * Raise this when {@code apply} or the shape of the state changes, so states saved by the old
   * code are rebuilt from their events rather than believed. It starts at 1.
   */
  public Snapshots<S> revision(int number) {
    return new Snapshots<>(rule, number);
  }

  int revision() {
    return revision;
  }

  /**
   * @param state the state a step has just led to
   * @param unsaved how many events there have been since the last snapshot
   */
  boolean save(S state, int unsaved) {
    return rule.save(state, unsaved);
  }
}
