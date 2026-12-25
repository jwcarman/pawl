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

import io.micrometer.observation.Observation;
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
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.random.RandomGenerator;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.codec.UnsupportedFormatException;
import org.jwcarman.pawl.OpenTask.Content;
import org.jwcarman.pawl.store.SavedTask.Status;
import org.jwcarman.pawl.store.Store;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Follows a {@link Decider}: commits what it decides, then performs the tasks, at least once each.
 *
 * <p>Owns no threads. Several threads or processes may call {@link #runDue} over one store.
 */
final class Engine<S, C, E, T> implements TestableStateMachine<S, C, E> {

  static final int PAGE = 100;

  /** Long enough for a newer version of the application to be deployed and take the task. */
  private static final Duration LOOK_AGAIN = Duration.ofMinutes(1);

  private static final Logger LOG = LoggerFactory.getLogger(Engine.class);

  private final String name;
  private final Decider<S, C, E, T> decider;
  private final TaskHandler<T, C> handler;
  private final Instances<S, E, T> instances;
  private final Snapshots<S> snapshots;
  private final Clock clock;
  private final RandomGenerator random;
  private final Observations observations;
  private final List<Runnable> listeners = new CopyOnWriteArrayList<>();

  Engine(
      String name,
      Decider<S, C, E, T> decider,
      TaskHandler<T, C> handler,
      Instances<S, E, T> instances,
      Snapshots<S> snapshots,
      Surroundings surroundings) {
    this.name = name;
    this.decider = decider;
    this.handler = handler;
    this.instances = instances;
    this.snapshots = snapshots;
    this.clock = surroundings.clock();
    this.random = surroundings.random();
    this.observations = new Observations(surroundings.observations(), name);
  }

  @Override
  public Receipt tell(String instanceId, C command) {
    Ids.requireValid("an instance's id", instanceId);
    return observations.tell(
        instanceId, trace -> atomically(instanceId, draft -> draft.tracedBy(trace).step(command)));
  }

  @Override
  public Receipt reply(String instanceId, String taskId, C command) {
    return Ids.isValid(instanceId)
        ? parsed(taskId)
            .map(id ->
                observations.reply(
                    instanceId,
                    id,
                    () -> traceOf(instanceId, id),
                    trace ->
                        atomically(instanceId, draft -> draft.tracedBy(trace).reply(id, command))))
            .orElse(Receipt.IGNORED)
        : Receipt.IGNORED;
  }

  /** The trace that asked for a task, if it is still open. */
  private Optional<String> traceOf(String instanceId, UUID taskId) {
    return Optional.ofNullable(instances.load(instanceId).tasks().get(taskId))
        .flatMap(OpenTask::traceContext);
  }

  /** Empty for anything that is not an id, because it may have come from anybody. */
  private static Optional<UUID> parsed(String taskId) {
    try {
      return Optional.of(UUID.fromString(taskId));
    } catch (IllegalArgumentException _) {
      return Optional.empty();
    }
  }

  @Override
  public S state(String instanceId) {
    return stateOf(instances.load(instanceId));
  }

  /** The last state saved, brought up to date with whatever has happened since. */
  private S stateOf(Snapshot<S, T> snapshot) {
    S state = snapshot.saved().map(Snapshot.Saved::state).orElseGet(decider::initial);
    int skip = snapshot.saved().map(Snapshot.Saved::events).orElse(0);
    if (skip == snapshot.events()) {
      return state;
    }
    for (Recorded<E> recorded : instances.history(snapshot.instanceId(), skip)) {
      state = decider.apply(state, recorded.event());
    }
    return state;
  }

  @Override
  public List<Recorded<E>> history(String instanceId) {
    return instances.history(instanceId, 0);
  }

  @Override
  public List<Object> openTasks(String instanceId) {
    return instances.load(instanceId).tasks().values().stream()
        .<Object>flatMap(open -> open.task().stream())
        .toList();
  }

  @Override
  public Map<String, Object> awaitingReply(String instanceId) {
    Map<String, Object> waiting = new LinkedHashMap<>();
    for (OpenTask<T> open : instances.load(instanceId).tasks().values()) {
      if (open.progress().status() == Status.AWAITING_REPLY) {
        open.task().ifPresent(task -> waiting.put(open.id().toString(), task));
      }
    }
    return waiting;
  }

  @Override
  public void recordEvents(String instanceId, List<? extends E> events) {
    Ids.requireValid("an instance's id", instanceId);
    atomically(instanceId, draft -> draft.happen(draft.latest(), events));
  }

  @Override
  public void verify(String instanceId) {
    Codec<S> states = new CheckedCodec<>("states", instances.codecs().states());
    S replayed = decider.initial();
    states.encode(replayed);
    for (Recorded<E> recorded : history(instanceId)) {
      replayed = decider.apply(replayed, recorded.event());
      states.encode(replayed);
    }
    S state = state(instanceId);
    if (!replayed.equals(state)) {
      throw new AssertionError(
          "applying the events again leads to " + replayed + ", but the state is " + state);
    }
  }

  @Override
  public void runDue() {
    List<RuntimeException> failures = new ArrayList<>();
    int skip = 0;
    while (true) {
      List<Store.Due> page = due(skip);
      boolean progress = false;
      for (Store.Due due : page) {
        try {
          Claim<T> claim = claim(due);
          claim.task().ifPresent(this::perform);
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

  @Override
  public Optional<Instant> nextDue() {
    return instances.nextDue(clock.instant());
  }

  @Override
  public void close() {
    // Owns no threads, and the database is the application's.
  }

  /** A page of committed tasks that may be due. */
  List<Store.Due> due(int skip) {
    return instances.due(clock.instant(), skip, PAGE);
  }

  /** Takes a due task for the caller to {@link #perform}. A busy instance yields nothing. */
  Claim<T> claim(Store.Due due) {
    return committed(
        instances.tryUpdate(due.instanceId(), changing(draft -> draft.claim(due.taskId()))),
        Claim.nothing());
  }

  /** As {@link #claim}, but one that fails is left for a minute, not tried again at once. */
  Claim<T> claimOrPutOff(Store.Due due) {
    return committed(
        instances.tryUpdate(
            due.instanceId(),
            changing(draft -> draft.claim(due.taskId())),
            e -> puttingOff(due, e, new Claim<>(true, Optional.empty()))),
        Claim.nothing());
  }

  /** A page of committed tasks with no attempt left to make. */
  List<Store.Due> spent(int skip) {
    return instances.spent(clock.instant(), skip, PAGE);
  }

  /** Deals with a {@link #spent} task. Says whether anything was written. */
  boolean settleOrPutOff(Store.Due due) {
    return committed(
        instances.tryUpdate(
            due.instanceId(),
            changing(draft -> draft.settle(due.taskId())),
            e -> puttingOff(due, e, true)),
        false);
  }

  private <R> R committed(Optional<Noted<R>> made, R otherwise) {
    made.ifPresent(noted -> instances.afterCommit(noted::log));
    return made.map(Noted::result).orElse(otherwise);
  }

  /** Or whatever fails would be tried on every pass, by every server, for as long as it fails. */
  private <R> Function<Snapshot<S, T>, Instances.Made<S, E, T, Noted<R>>> puttingOff(
      Store.Due due, Exception e, R result) {
    // Now, because if it was the database that failed there will be no commit to wait for.
    Trouble.report(LOG, "deal with", due.taskId(), "leaving it for " + LOOK_AGAIN, e);
    return changing(draft -> {
      draft.putOff(due.taskId());
      return result;
    });
  }

  /** How long a claimed task has before it is presumed lost. */
  Duration timeLeft(OpenTask<T> claimed) {
    return Duration.between(clock.instant(), claimed.actionableAt());
  }

  /** Has {@code listener} told whenever a commit may have left something to do. */
  void onWork(Runnable listener) {
    listeners.add(listener);
  }

  void offWork(Runnable listener) {
    listeners.remove(listener);
  }

  /**
   * What looking at a due task came to.
   *
   * @param changed whether anything was written, so it is worth looking again
   * @param task the task to perform, unless it was abandoned or already taken
   */
  record Claim<T>(boolean changed, Optional<OpenTask<T>> task) {
    static <T> Claim<T> nothing() {
      return new Claim<>(false, Optional.empty());
    }
  }

  /** A result, and what to log about it once it is committed. */
  private record Noted<R>(R result, List<Runnable> notes) {
    void log() {
      notes.forEach(Runnable::run);
    }
  }

  private <R> R atomically(String instanceId, Function<Draft, R> change) {
    Noted<R> made = instances.update(instanceId, changing(change));
    instances.afterCommit(() -> {
      made.log();
      listeners.forEach(Runnable::run);
    });
    return made.result();
  }

  private <R> Function<Snapshot<S, T>, Instances.Made<S, E, T, Noted<R>>> changing(
      Function<Draft, R> change) {
    return before -> {
      Draft draft = new Draft(before);
      R result = change.apply(draft);
      return new Instances.Made<>(
          new Noted<>(result, draft.notes),
          draft.changed() ? draft.after() : before,
          draft.happened);
    };
  }

  /** One attempt at a claimed task. */
  void perform(OpenTask<T> open) {
    observe(open, attempt -> attempt(open, attempt).run());
  }

  /** Observes {@code work}, which is to make an attempt and to save what it came to. */
  void observe(OpenTask<T> open, Consumer<Observation> work) {
    observations.attempt(open, work);
  }

  /**
   * Makes one attempt at a claimed task. What it came to is saved when the result is run.
   *
   * @param observation told what it came to
   */
  Runnable attempt(OpenTask<T> open, Observation observation) {
    TaskOutcome<C> outcome;
    try {
      outcome =
          Objects.requireNonNull(
              handler.perform(open.task().orElseThrow(), contextOf(open)),
              "an attempt must come to something");
    } catch (Exception e) {
      Observations.failed(observation, e);
      return () -> failed(open, e);
    }
    Observations.cameTo(observation, outcome);
    return () -> record(open, outcome);
  }

  /**
   * Records what an attempt came to. A command it has for the state machine is observed like any
   * other, so that what the command asks for is seen to come from it.
   */
  private void record(OpenTask<T> open, TaskOutcome<C> outcome) {
    if (hasCommand(outcome)) {
      observations.tell(
          open.instanceId(),
          trace ->
              atomically(
                  open.instanceId(), draft -> draft.tracedBy(trace).finished(open, outcome)));
    } else {
      atomically(open.instanceId(), draft -> draft.finished(open, outcome));
    }
  }

  private static boolean hasCommand(TaskOutcome<?> outcome) {
    return switch (outcome) {
      case TaskOutcome.Finished<?>(Optional<?> command) -> command.isPresent();
      case TaskOutcome.AwaitingReply<?>(Optional<?> command) -> command.isPresent();
      case TaskOutcome.Failed<?> _ -> true;
    };
  }

  private static TaskContext contextOf(OpenTask<?> open) {
    return new TaskContext(
        open.instanceId(), open.id().toString(), open.attemptsMade(), open.deadline());
  }

  /** Records an attempt that had no answer. */
  void failed(OpenTask<T> open, Exception cause) {
    atomically(open.instanceId(), draft -> draft.failed(open, cause));
  }

  /** One change being worked out. Thrown away if the instance moves on before it commits. */
  private final class Draft {
    private final Snapshot<S, T> before;
    // Milliseconds, because that is all some databases keep.
    private final Instant now = clock.instant().truncatedTo(ChronoUnit.MILLIS);
    private final List<Recorded<E>> happened = new ArrayList<>();
    private final List<Runnable> notes = new ArrayList<>();
    private final Map<UUID, OpenTask<T>> tasks;
    private Optional<Snapshot.Saved<S>> saved;
    private int created;
    private S current;
    private Optional<String> trace = Optional.empty();

    Draft(Snapshot<S, T> before) {
      this.before = before;
      this.saved = before.saved();
      this.tasks = new LinkedHashMap<>(before.tasks());
    }

    /** Says which trace any task created from now on belongs to. */
    Draft tracedBy(Optional<String> traceContext) {
      trace = traceContext;
      return this;
    }

    boolean changed() {
      return !happened.isEmpty() || !tasks.equals(before.tasks());
    }

    Snapshot<S, T> after() {
      return new Snapshot<>(before.instanceId(), before.events() + happened.size(), saved, tasks);
    }

    S latest() {
      return current == null ? stateOf(before) : current;
    }

    /** Applied before writing: an event the state cannot take fails this, not every later read. */
    Receipt happen(S latest, List<? extends E> several) {
      S state = latest;
      for (E event : several) {
        state = decider.apply(state, event);
        happened.add(new Recorded<>(now, event));
      }
      current = state;
      int events = before.events() + happened.size();
      if (snapshots.save(state, events - saved.map(Snapshot.Saved::events).orElse(0))) {
        saved = Optional.of(new Snapshot.Saved<>(state, events));
      }
      return Receipt.ACCEPTED;
    }

    Receipt step(C command) {
      S latest = latest();
      Decision<E, T> decision = decider.decide(latest, command, now);
      if (decision.ignored()) {
        current = latest;
        return Receipt.IGNORED;
      }
      happen(latest, decision.events());
      for (T cancelled : decision.cancelled()) {
        tasks
            .values()
            .removeIf(
                open -> !isUnderWay(open) && open.task().filter(cancelled::equals).isPresent());
        // One that is under way may still have an answer, but gets no other chance.
        tasks.replaceAll((id, open) ->
            open.task().filter(cancelled::equals).isPresent()
                ? open.now(Status.CANCELLED, open.attemptsMade(), open.actionableAt())
                : open);
      }
      for (Decision.Planned<T> planned : decision.tasks()) {
        create(planned);
      }
      return Receipt.ACCEPTED;
    }

    private void create(Decision.Planned<T> planned) {
      Instant due =
          switch (planned.when()) {
            case Decision.When.Immediate() -> now;
            case Decision.When.After(Duration delay) ->
                now.plus(delay).truncatedTo(ChronoUnit.MILLIS);
            case Decision.When.At(Instant moment) ->
                moment.isBefore(now) ? now : moment.truncatedTo(ChronoUnit.MILLIS);
          };
      put(
          OpenTask.create(
              before.instanceId(),
              created++,
              planned.task(),
              handler.policyFor(planned.task()),
              now,
              due,
              trace));
    }

    Receipt reply(UUID taskId, C command) {
      OpenTask<T> open = tasks.get(taskId);
      // Any attempt may have asked the question, whether it is still running or has since failed.
      if (open == null || open.attemptsMade() == 0 || !now.isBefore(open.deadline())) {
        return Receipt.IGNORED;
      }
      // Gone before the step, so the command may ask for the same task again, or cancel it.
      tasks.remove(open.id());
      Receipt receipt = step(command);
      if (receipt == Receipt.IGNORED) {
        put(open);
      }
      return receipt;
    }

    /** Marks a task running before it is performed, so a crash leaves something to find. */
    Claim<T> claim(UUID taskId) {
      OpenTask<T> open = tasks.get(taskId);
      if (!isDue(open)) {
        return Claim.nothing();
      }
      if (settled(open)) {
        return new Claim<>(true, Optional.empty());
      }
      OpenTask<T> claimed =
          open.now(
              Status.RUNNING,
              open.attemptsMade() + 1,
              beforeDeadline(open, open.policy().attemptTimeout()));
      put(claimed);
      return new Claim<>(true, Optional.of(claimed));
    }

    /** Whether there was anything to do about a due task short of performing it. */
    boolean settle(UUID taskId) {
      OpenTask<T> open = tasks.get(taskId);
      return isDue(open) && settled(open);
    }

    private boolean isDue(OpenTask<T> open) {
      return open != null && !open.actionableAt().isAfter(now);
    }

    private boolean settled(OpenTask<T> open) {
      if (open.status() == Status.CANCELLED) {
        callOff(open);
        return true;
      }
      boolean expired = !now.isBefore(open.deadline());
      if (!expired && open.content() instanceof Content.Unreadable<T>(var _, Exception cause)) {
        lookAgain(open, "it", cause);
        return true;
      }
      // Before the work and not after it, when it would be too late to leave it to somebody else.
      try {
        current = stateOf(before);
      } catch (InvalidPayloadException | UnsupportedFormatException e) {
        lookAgain(open, "what has happened to its instance", e);
        return true;
      }
      if (expired) {
        abandon(open, expired(open));
        return true;
      }
      if (open.attemptsMade() >= open.policy().maxAttempts()) {
        abandon(open, new AbandonedTask.Lost<>(open.task().orElseThrow()));
        return true;
      }
      return false;
    }

    /** Leaves a task for a version of the application that can read what this one cannot. */
    private void lookAgain(OpenTask<T> open, String what, Exception cause) {
      Instant next =
          now.isBefore(open.deadline()) ? beforeDeadline(open, LOOK_AGAIN) : now.plus(LOOK_AGAIN);
      put(open.now(open.status(), open.attemptsMade(), next));
      notes.add(() ->
          LOG.error(
              "leaving task {} of {}/{} alone, because {} cannot be read; looking again at {}: {}",
              open.id(),
              name,
              open.instanceId(),
              what,
              next,
              cause.getMessage()));
    }

    void putOff(UUID taskId) {
      tasks.computeIfPresent(
          taskId, (id, open) -> open.now(open.status(), open.attemptsMade(), now.plus(LOOK_AGAIN)));
    }

    private Instant beforeDeadline(OpenTask<T> open, Duration wait) {
      Instant then = now.plus(wait);
      return then.isBefore(open.deadline()) ? then : open.deadline();
    }

    private AbandonedTask<T> expired(OpenTask<T> open) {
      return switch (open.content()) {
        case Content.Readable<T>(T task) -> new AbandonedTask.Expired<>(task);
        case Content.Unreadable<T>(byte[] body, Exception cause) ->
            new AbandonedTask.Unreadable<>(body, cause);
      };
    }

    /** Says what became of the command, if there was one. */
    Receipt finished(OpenTask<T> open, TaskOutcome<C> outcome) {
      return switch (outcome) {
        case TaskOutcome.Finished<C>(Optional<C> command) -> answered(open, command);
        case TaskOutcome.AwaitingReply<C>(Optional<C> command) when stillOurs(open) -> {
          // The task is dealt with first, so the command may cancel it.
          if (isCancelled(open)) {
            callOff(open);
          } else {
            put(open.now(Status.AWAITING_REPLY, open.attemptsMade(), open.deadline()));
          }
          yield command.map(this::step).orElse(Receipt.ACCEPTED);
        }
        case TaskOutcome.Failed<C>(C command, Exception cause) when stillOurs(open) -> {
          boolean over = !again(open, cause);
          Receipt receipt = step(command);
          if (over) {
            giveUp(open, cause);
          }
          yield receipt;
        }
        case TaskOutcome.AwaitingReply<C> _, TaskOutcome.Failed<C> _ -> Receipt.IGNORED;
      };
    }

    /**
     * The first answer wins, whichever attempt it comes from: it is known, and a later attempt may
     * never have one.
     */
    private Receipt answered(OpenTask<T> open, Optional<C> command) {
      // Gone before the step, so the command may ask for the same task again.
      if (tasks.remove(open.id()) == null) {
        notes.add(() ->
            LOG.warn(
                "attempt {} at {} of {}/{} finished after the task was over, so its answer was"
                    + " not used; the work may have been done twice",
                open.attemptsMade(),
                open.describe(),
                name,
                open.instanceId()));
        return Receipt.IGNORED;
      }
      return command.map(this::step).orElse(Receipt.ACCEPTED);
    }

    Receipt failed(OpenTask<T> open, Exception cause) {
      if (!stillOurs(open)) {
        return Receipt.IGNORED;
      }
      if (!again(open, cause)) {
        giveUp(open, cause);
      }
      return Receipt.ACCEPTED;
    }

    /** The last attempt has failed, which only matters if somebody still wants the task. */
    private void giveUp(OpenTask<T> open, Exception cause) {
      if (isCancelled(open)) {
        callOff(open);
      } else {
        abandon(open, new AbandonedTask.Failed<>(open.task().orElseThrow(), cause));
      }
    }

    /** The rules cancelled it, so there is nothing to tell them. */
    private void callOff(OpenTask<T> open) {
      tasks.remove(open.id());
      notes.add(() ->
          LOG.info(
              "{} of {}/{} was cancelled after {} attempts, the last with no answer",
              open.describe(),
              name,
              open.instanceId(),
              open.attemptsMade()));
    }

    /**
     * Queues another attempt. False when there are none left, no time for one, or it is cancelled.
     */
    private boolean again(OpenTask<T> open, Exception cause) {
      if (isCancelled(open)) {
        return false;
      }
      Instant next = now.plus(open.policy().backoff().pauseAfter(open.attemptsMade(), random));
      if (open.attemptsMade() >= open.policy().maxAttempts() || !next.isBefore(open.deadline())) {
        return false;
      }
      put(open.now(Status.PENDING, open.attemptsMade(), next));
      notes.add(() ->
          LOG.warn(
              "attempt {} of {} at {} failed for {}/{}; trying again at {}",
              open.attemptsMade(),
              open.policy().maxAttempts(),
              open.describe(),
              name,
              open.instanceId(),
              next,
              Trouble.loggable(cause)));
      return true;
    }

    private void abandon(OpenTask<T> open, AbandonedTask<T> abandoned) {
      tracedBy(open.traceContext());
      tasks.remove(open.id());
      notes.add(() -> observations.abandoned(open, abandoned));
      notes.add(() ->
          LOG.warn(
              "abandoned {} of {}/{} after {} attempts: {}",
              open.describe(),
              name,
              open.instanceId(),
              open.attemptsMade(),
              abandoned.getClass().getSimpleName(),
              abandoned instanceof AbandonedTask.Failed<T> failed
                  ? Trouble.loggable(failed.cause())
                  : null));
      handler.onAbandoned(abandoned, contextOf(open)).ifPresent(this::step);
    }

    private void put(OpenTask<T> open) {
      tasks.put(open.id(), open);
    }

    /** False when the attempt outlived its timeout and another has the task, or it is over. */
    private boolean stillOurs(OpenTask<T> open) {
      OpenTask<T> latest = tasks.get(open.id());
      return latest != null && isUnderWay(latest) && latest.attemptsMade() == open.attemptsMade();
    }

    private boolean isUnderWay(OpenTask<T> open) {
      return open.status() == Status.RUNNING || open.status() == Status.CANCELLED;
    }

    /** Whether it was cancelled since {@code open} was claimed. */
    private boolean isCancelled(OpenTask<T> open) {
      return tasks.get(open.id()).status() == Status.CANCELLED;
    }
  }
}
