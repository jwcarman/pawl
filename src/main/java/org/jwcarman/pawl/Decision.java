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
 * What a command came to: facts to record, work to owe, and owed work to withdraw. All of it
 * commits together or not at all.
 */
public record Decision<E, F>(List<E> events, List<Owed<F>> owed, List<F> withdrawn) {

  /** Work to do, and the soonest it may be done. */
  public record Owed<F>(F effect, When when) {}

  public sealed interface When {
    record After(Duration delay) implements When {}

    /** Straight away, if that moment has gone. */
    record At(Instant moment) implements When {}
  }

  public Decision {
    events = List.copyOf(events);
    owed = List.copyOf(owed);
    withdrawn = List.copyOf(withdrawn);
    if (events.isEmpty() && !(owed.isEmpty() && withdrawn.isEmpty())) {
      throw new IllegalArgumentException("work must be explained by an event");
    }
  }

  public boolean ignored() {
    return events.isEmpty();
  }

  public Decision<E, F> and(E event) {
    return new Decision<>(plus(events, event), owed, withdrawn);
  }

  public Decision<E, F> perform(F effect) {
    return performAfter(Duration.ZERO, effect);
  }

  public Decision<E, F> performAll(List<? extends F> effects) {
    Decision<E, F> decision = this;
    for (F effect : effects) {
      decision = decision.perform(effect);
    }
    return decision;
  }

  /** A durable timer is just work that is not due yet. */
  public Decision<E, F> performAfter(Duration delay, F effect) {
    return new Decision<>(events, plus(owed, new Owed<>(effect, new When.After(delay))), withdrawn);
  }

  /** The same, for a moment rather than a delay. One that has gone means straight away. */
  public Decision<E, F> performAt(Instant moment, F effect) {
    return new Decision<>(events, plus(owed, new Owed<>(effect, new When.At(moment))), withdrawn);
  }

  /**
   * Takes back an equal effect that is not running: one not yet started, or one parked on an
   * answer. Best effort. Work already running cannot be recalled, so its answer may still arrive.
   */
  public Decision<E, F> withdraw(F effect) {
    return new Decision<>(events, owed, plus(withdrawn, effect));
  }

  private static <T> List<T> plus(List<T> list, T item) {
    List<T> longer = new ArrayList<>(list);
    longer.add(item);
    return longer;
  }
}
