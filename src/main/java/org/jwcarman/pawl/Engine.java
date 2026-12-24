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
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Function;
import org.jwcarman.pawl.Row.Status;

/**
 * Runs a {@link Machine}: commits what it decides, then performs what it owes, at least once.
 *
 * <p>Owns no threads. Something calls {@link #runDue}; several threads or processes may, over one
 * store.
 */
public final class Engine<S, C, E, F> {

  static final int PAGE = 100;

  private final Machine<S, C, E, F> machine;
  private final Store<S, E, F> store;
  private final Clock clock;
  private final Snapshots<S> snapshots;
  private final EffectExecutor<F, C> executor;
  private final List<Runnable> listeners = new CopyOnWriteArrayList<>();

  private Engine(Builder<S, C, E, F> builder) {
    this.machine = builder.machine;
    this.store = builder.store;
    this.clock = builder.clock;
    this.snapshots = builder.snapshots;
    this.executor = builder.executor;
  }

  /**
   * Sends a command from outside. False when the machine ignored it.
   *
   * <p>Joins the caller's transaction if there is one, so nothing it owes is performed until the
   * caller commits, and never if the caller does not.
   */
  public boolean tell(String machineId, C command) {
    return atomically(machineId, draft -> draft.step(command));
  }

  /**
   * Answers a parked effect. False when nobody is waiting on that key, or the machine ignored it.
   */
  public boolean reply(String key, C command) {
    return atomically(
        Row.machineIdOf(key),
        draft -> {
          Row<F> row = draft.rows.get(key);
          // A running row counts: an answer can beat the handler that asked for it back here.
          if (row == null
              || row.status() == Status.PENDING
              || !draft.now.isBefore(row.deadline())) {
            return false;
          }
          draft.rows.remove(key);
          return draft.step(command);
        });
  }

  public S state(String machineId) {
    return stateOf(store.load(machineId, machine.revision()));
  }

  /** The last state saved, brought up to date with whatever has happened since. */
  private S stateOf(Snapshot<S, F> snapshot) {
    S state = snapshot.saved().map(Snapshot.Saved::state).orElseGet(machine::initial);
    int skip = savedEvents(snapshot);
    if (skip == snapshot.events()) {
      return state;
    }
    for (Written<E> written : store.history(snapshot.machineId(), skip)) {
      state = machine.apply(state, written.event());
    }
    return state;
  }

  private int savedEvents(Snapshot<S, F> snapshot) {
    return snapshot.saved().map(Snapshot.Saved::events).orElse(0);
  }

  public List<Written<E>> history(String machineId) {
    return store.history(machineId, 0);
  }

  /** Everything still owed, whether queued, running or waiting on an answer. */
  public List<F> owed(String machineId) {
    return store.load(machineId, machine.revision()).rows().values().stream()
        .map(Row::effect)
        .toList();
  }

  /**
   * Performs everything due now, including whatever that leads to. Any number may run at once.
   *
   * <p>A machine somebody else is changing is passed over, to be found next time. One that fails
   * does not hold up the rest: the first failure is thrown when there is nothing left to do.
   */
  public void runDue() {
    List<RuntimeException> failures = new ArrayList<>();
    int skip = 0;
    while (true) {
      List<Store.Due> page = due(skip);
      boolean progress = false;
      for (Store.Due due : page) {
        try {
          Claim<F> claim = claim(due);
          if (claim.row() != null) {
            perform(claim.row());
          }
          progress |= claim.changed();
        } catch (RuntimeException e) {
          failures.add(e);
        }
      }
      if (progress) {
        skip = 0;
      } else if (page.size() == PAGE) {
        skip += PAGE;
      } else {
        break;
      }
    }
    if (!failures.isEmpty()) {
      RuntimeException first = failures.getFirst();
      failures.stream().skip(1).filter(e -> e != first).forEach(first::addSuppressed);
      throw first;
    }
  }

  /** A page of committed work that may be due. */
  List<Store.Due> due(int skip) {
    return store.due(clock.instant(), skip, PAGE);
  }

  /** Takes due work for the caller to {@link #perform}. A machine that is busy yields nothing. */
  Claim<F> claim(Store.Due due) {
    return store
        .tryUpdate(due.machineId(), machine.revision(), changing(draft -> draft.claim(due.key())))
        .orElseGet(() -> new Claim<>(false, null));
  }

  /** Has {@code listener} told whenever a commit may have left work to do. */
  void onWork(Runnable listener) {
    listeners.add(listener);
  }

  void offWork(Runnable listener) {
    listeners.remove(listener);
  }

  Optional<Instant> nextDue() {
    return store.nextDue(clock.instant());
  }

  /** What looking for due work came to: a row to perform, one given up on, or nothing there. */
  record Claim<F>(boolean changed, Row<F> row) {}

  private <T> T atomically(String machineId, Function<Draft, T> change) {
    T result = store.update(machineId, machine.revision(), changing(change));
    if (!listeners.isEmpty()) {
      store.afterCommit(() -> listeners.forEach(Runnable::run));
    }
    return result;
  }

  private <T> Function<Snapshot<S, F>, Store.Change<S, E, F, T>> changing(
      Function<Draft, T> change) {
    return before -> {
      Draft draft = new Draft(before);
      T result = change.apply(draft);
      return new Store.Change<>(result, draft.changed() ? draft.after() : before, draft.happened);
    };
  }

  void perform(Row<F> row) {
    Outcome<C> outcome;
    try {
      outcome =
          Objects.requireNonNull(
              executor
                  .prepare(row.effect())
                  .work()
                  .attempt(
                      new EffectExecution.Context(
                          row.machineId(),
                          row.key(),
                          row.attempts(),
                          clock.instant(),
                          row.deadline())),
              "an attempt must come to something");
    } catch (Exception e) {
      atomically(row.machineId(), draft -> draft.failed(row, e));
      return;
    }
    atomically(row.machineId(), draft -> draft.finished(row, outcome));
  }

  /** One change being worked out. Thrown away if the machine moves on before it commits. */
  private final class Draft {
    private final Snapshot<S, F> before;
    // Milliseconds, because that is all some databases keep.
    private final Instant now = clock.instant().truncatedTo(ChronoUnit.MILLIS);
    private final List<Written<E>> happened = new ArrayList<>();
    private final Map<String, Row<F>> rows;
    private Optional<Snapshot.Saved<S>> saved;
    private int created;
    private S current;

    Draft(Snapshot<S, F> before) {
      this.before = before;
      this.saved = before.saved();
      this.rows = new LinkedHashMap<>(before.rows());
    }

    boolean changed() {
      return !happened.isEmpty() || !rows.equals(before.rows());
    }

    Snapshot<S, F> after() {
      return new Snapshot<>(
          before.machineId(), before.version() + 1, before.events() + happened.size(), saved, rows);
    }

    boolean step(C command) {
      S latest = current == null ? stateOf(before) : current;
      Decision<E, F> decision = machine.decide(latest, command, now);
      // Applied before writing: an event the state cannot take fails this step, not every later
      // read.
      for (E event : decision.events()) {
        latest = machine.apply(latest, event);
        happened.add(new Written<>(now, event));
      }
      current = latest;
      int events = before.events() + happened.size();
      if (!decision.ignored()
          && snapshots.save(latest, events - saved.map(Snapshot.Saved::events).orElse(0))) {
        saved = Optional.of(new Snapshot.Saved<>(latest, events));
      }
      for (F effect : decision.withdrawn()) {
        rows.values()
            .removeIf(row -> row.status() != Status.RUNNING && row.effect().equals(effect));
      }
      for (Decision.Owed<F> owed : decision.owed()) {
        Instant due =
            switch (owed.when()) {
              case Decision.When.After(Duration delay) -> now.plus(delay);
              case Decision.When.At(Instant moment) ->
                  moment.isBefore(now) ? now : moment.truncatedTo(ChronoUnit.MILLIS);
            };
        Instant deadline = due.plus(policyFor(owed.effect()).deadline());
        put(
            new Row<>(
                before.machineId(),
                before.version() + 1,
                created++,
                owed.effect(),
                Status.PENDING,
                0,
                due,
                deadline));
      }
      return !decision.ignored();
    }

    /** Marks a row running before it is performed, so a crash leaves something to find. */
    Claim<F> claim(String key) {
      Row<F> row = rows.get(key);
      if (row == null || row.actionableAt().isAfter(now)) {
        return new Claim<>(false, null);
      }
      EffectPolicy policy = policyFor(row.effect());
      if (!now.isBefore(row.deadline())) {
        giveUp(row, new GaveUp.Expired());
        return new Claim<>(true, null);
      }
      if (row.attempts() >= policy.maxAttempts()) {
        giveUp(row, new GaveUp.Lost());
        return new Claim<>(true, null);
      }
      Instant silentUntil = now.plus(policy.timeout());
      Row<F> claimed =
          row.now(
              Status.RUNNING,
              row.attempts() + 1,
              silentUntil.isBefore(row.deadline()) ? silentUntil : row.deadline());
      put(claimed);
      return new Claim<>(true, claimed);
    }

    boolean finished(Row<F> row, Outcome<C> outcome) {
      if (!stillOurs(row)) {
        return false;
      }
      // The row is dealt with first, so the command may owe the same again, or withdraw it.
      switch (outcome) {
        case Outcome.Finished<C>(Optional<C> command) -> {
          rows.remove(row.key());
          command.ifPresent(this::step);
        }
        case Outcome.Parked<C>(Optional<C> command) -> {
          put(row.now(Status.PARKED, row.attempts(), row.deadline()));
          command.ifPresent(this::step);
        }
        case Outcome.Retry<C>(C command, Exception cause) -> {
          boolean again = again(row);
          step(command);
          if (!again) {
            giveUp(row, new GaveUp.Failed(cause));
          }
        }
      }
      return true;
    }

    boolean failed(Row<F> row, Exception cause) {
      if (!stillOurs(row)) {
        return false;
      }
      if (!again(row)) {
        giveUp(row, new GaveUp.Failed(cause));
      }
      return true;
    }

    /** Queues another attempt. False when there are none left, or no time for one. */
    private boolean again(Row<F> row) {
      EffectPolicy policy = policyFor(row.effect());
      Instant next = now.plus(policy.backoffAfter(row.attempts()));
      if (row.attempts() >= policy.maxAttempts() || !next.isBefore(row.deadline())) {
        return false;
      }
      put(row.now(Status.PENDING, row.attempts(), next));
      return true;
    }

    private void giveUp(Row<F> row, GaveUp why) {
      if (!(executor.gaveUp(row.effect(), why) instanceof Outcome.Finished<C>(var command))) {
        throw new IllegalStateException("giving up is the end: it cannot wait or try again");
      }
      rows.remove(row.key());
      command.ifPresent(this::step);
    }

    private void put(Row<F> row) {
      rows.put(row.key(), row);
    }

    /** False when the attempt outlived its timeout and somebody else has the row, or it is gone. */
    private boolean stillOurs(Row<F> row) {
      Row<F> latest = rows.get(row.key());
      return latest != null
          && latest.status() == Status.RUNNING
          && latest.attempts() == row.attempts();
    }
  }

  private EffectPolicy policyFor(F effect) {
    return executor.prepare(effect).policy();
  }

  public static <S, C, E, F> Builder<S, C, E, F> of(
      Machine<S, C, E, F> machine,
      EffectExecutor<F, C> executor,
      Store<S, E, F> store,
      Clock clock) {
    return new Builder<>(machine, executor, store, clock);
  }

  public static final class Builder<S, C, E, F> {
    private final Machine<S, C, E, F> machine;
    private final EffectExecutor<F, C> executor;
    private final Store<S, E, F> store;
    private final Clock clock;
    private Snapshots<S> snapshots = Snapshots.everyStep();

    private Builder(
        Machine<S, C, E, F> machine,
        EffectExecutor<F, C> executor,
        Store<S, E, F> store,
        Clock clock) {
      this.machine = Objects.requireNonNull(machine);
      this.executor = Objects.requireNonNull(executor);
      this.store = Objects.requireNonNull(store);
      this.clock = Objects.requireNonNull(clock);
    }

    /** When to save the state. After every step, unless told otherwise. */
    public Builder<S, C, E, F> snapshots(Snapshots<S> when) {
      this.snapshots = Objects.requireNonNull(when);
      return this;
    }

    public Engine<S, C, E, F> build() {
      return new Engine<>(this);
    }
  }
}
