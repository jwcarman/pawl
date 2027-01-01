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
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.random.RandomGenerator;
import java.util.stream.Stream;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.codec.TransientCodecException;
import org.jwcarman.codec.UnsupportedFormatException;
import org.jwcarman.pawl.OpenTask.Content;
import org.jwcarman.pawl.store.Change;
import org.jwcarman.pawl.store.Ending;
import org.jwcarman.pawl.store.SavedInstance;
import org.jwcarman.pawl.store.SavedTask.Status;
import org.jwcarman.pawl.store.Store;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Follows a {@link Decider}: commits what it decides, then performs the tasks, at least once each.
 *
 * <p>Owns no threads. Several engines, here and on other servers, may work from one store.
 */
final class Engine<S, C, E, T> implements TestableStateMachine<S, C, E> {

  static final int PAGE = 100;

  /** Enough to keep up, and few enough that no one statement is long. */
  private static final int FORGOTTEN_AT_ONCE = 1_000;

  /** Long enough for a newer version of the application to be deployed and take the task. */
  private static final Duration LOOK_AGAIN = Duration.ofMinutes(1);

  private static final Logger LOG = LoggerFactory.getLogger(Engine.class);

  private final String name;
  private final Decider<S, C, E, T> decider;
  private final TaskHandler<T, C> handler;
  private final Instances<S, E, T> instances;
  private final Snapshots<S> snapshots;
  private final Duration remembering;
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
      Duration remembering,
      Surroundings surroundings) {
    this.name = name;
    this.decider = decider;
    this.handler = handler;
    this.instances = instances;
    this.snapshots = snapshots;
    this.remembering = remembering;
    this.clock = surroundings.clock();
    this.random = surroundings.random();
    this.observations = new Observations(surroundings.observations(), name);
  }

  @Override
  public TellOutcome<S, E> tell(String instanceId, C command) {
    Ids.requireValid("an instance's id", instanceId);
    return observations.tell(
        instanceId,
        trace -> atomically(instanceId, draft -> draft.tracedBy(trace).tell(command)),
        TellOutcome.Accepted.class::isInstance);
  }

  @Override
  public ReplyOutcome<S, E> reply(String instanceId, String taskId, C command) {
    // The database may not even take an instance id that is not valid.
    return parsed(taskId)
        .filter(_ -> Ids.isValid(instanceId))
        .map(id -> reply(instanceId, id, command))
        .orElseGet(ReplyOutcome.NotWaiting::new);
  }

  private ReplyOutcome<S, E> reply(String instanceId, UUID taskId, C command) {
    return observations.reply(
        instanceId,
        taskId,
        () -> instances.traceOf(instanceId, taskId),
        trace ->
            atomically(instanceId, taskId, draft -> draft.tracedBy(trace).reply(taskId, command)),
        ReplyOutcome.Accepted.class::isInstance);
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
  private S stateOf(Snapshot<S> snapshot) {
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
    return instances.tasks(instanceId).stream()
        .<Object>flatMap(open -> open.task().stream())
        .toList();
  }

  @Override
  public Map<String, Object> awaitingReply(String instanceId) {
    Map<String, Object> waiting = new LinkedHashMap<>();
    for (OpenTask<T> open : instances.tasks(instanceId)) {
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
    boolean progress = true;
    while (progress) {
      progress =
          eachSpent(
              () -> false, spent -> succeeds(() -> settle(spent, Optional.empty()), failures));
      // All of them first, so that what one leads to waits its turn behind the others.
      for (OpenTask<T> open : claim(PAGE)) {
        succeeds(() -> performOrFail(open), failures);
        progress = true;
      }
    }
    try {
      forget(() -> false);
    } catch (RuntimeException e) {
      failures.add(e);
    }
    if (!failures.isEmpty()) {
      RuntimeException first = failures.getFirst();
      failures.stream().skip(1).filter(e -> e != first).forEach(first::addSuppressed);
      throw first;
    }
  }

  /** Does {@code work}, which says whether it changed anything. A failure is kept for later. */
  private static boolean succeeds(BooleanSupplier work, List<RuntimeException> failures) {
    try {
      return work.getAsBoolean();
    } catch (RuntimeException e) {
      failures.add(e);
      return false;
    }
  }

  private boolean performOrFail(OpenTask<T> open) {
    Optional<RuntimeException> obstacle = obstacleTo(open);
    if (obstacle.isPresent()) {
      handBack(open, obstacle.get());
      // To be expected while a newer version is being deployed. Anything else is worth hearing of.
      if (!Trouble.isUnreadable(obstacle.get())) {
        throw obstacle.get();
      }
    } else {
      perform(open);
    }
    return true;
  }

  @Override
  public Optional<Instant> nextDue() {
    return instances.nextDue(clock.instant());
  }

  @Override
  public void close() {
    // Owns no threads, and the database is the application's.
  }

  /**
   * Takes due tasks for the caller to {@link #perform}, unless there is an {@link #obstacleTo} it.
   */
  List<OpenTask<T>> claim(int limit) {
    return instances.claim(now(), Math.min(limit, PAGE));
  }

  /** Milliseconds, because that is all some databases keep. */
  private Instant now() {
    return clock.instant().truncatedTo(ChronoUnit.MILLIS);
  }

  /**
   * What stops this server from performing a claimed task, if anything does. Asked before the work
   * and not after it, when it would be too late to leave it to somebody else.
   */
  Optional<RuntimeException> obstacleTo(OpenTask<T> open) {
    if (open.content() instanceof Content.Unreadable<T>(_, RuntimeException cause)) {
      return Optional.of(cause);
    }
    try {
      Trouble.contain(() -> state(open.instanceId()));
      return Optional.empty();
    } catch (RuntimeException e) {
      return Optional.of(e);
    }
  }

  /** Leaves a claimed task for a server that can perform it, as if it had not been claimed. */
  void handBack(OpenTask<T> open, RuntimeException obstacle) {
    atomically(open.instanceId(), open.id(), draft -> draft.handBack(open, obstacle));
  }

  /**
   * Forgets how tasks ended, where that has been remembered for long enough. Even if this state
   * machine remembers nothing now, because it may have once.
   *
   * @param enough asked between one lot and the next. Stops when it says so.
   */
  void forget(BooleanSupplier enough) {
    while (instances.forget(now(), FORGOTTEN_AT_ONCE) == FORGOTTEN_AT_ONCE) {
      if (enough.getAsBoolean()) {
        return;
      }
    }
  }

  /** A page of committed tasks with no attempt left to make. */
  List<Store.Spent> spent(int skip) {
    return instances.spent(now(), skip, PAGE);
  }

  /**
   * Finds tasks with no attempt left to make, for as long as dealing with them changes anything.
   *
   * @param enough asked before each one. Stops for good when it says so.
   * @param settle says whether anything changed, so that what is found has moved up
   * @return whether anything did
   */
  boolean eachSpent(BooleanSupplier enough, Predicate<Store.Spent> settle) {
    boolean ever = false;
    int skip = 0;
    while (true) {
      List<Store.Spent> page = spent(skip);
      boolean progress = false;
      for (Store.Spent spent : page) {
        if (enough.getAsBoolean()) {
          return ever;
        }
        progress |= settle.test(spent);
      }
      ever |= progress;
      if (progress) {
        skip = 0;
      } else if (page.size() == PAGE) {
        skip += PAGE;
      } else {
        return ever;
      }
    }
  }

  /**
   * Deals with a {@link #spent} task, and leaves it for a minute if that fails. Says whether
   * anything was written.
   */
  boolean settleOrPutOff(Store.Spent spent) {
    return settle(spent, Optional.of(e -> puttingOff(spent, e)));
  }

  private boolean settle(
      Store.Spent spent,
      Optional<Function<Exception, Instances.Step<S, E, T, Noted<Boolean>>>> or) {
    Instances.Step<S, E, T, Noted<Boolean>> settling = changing(Draft::settle);
    Optional<Noted<Boolean>> made =
        or.isPresent()
            ? instances.tryUpdate(spent.instanceId(), spent.taskId(), settling, or.get())
            : instances.tryUpdate(spent.instanceId(), spent.taskId(), settling);
    made.ifPresent(noted -> instances.afterCommit(noted::log));
    return made.map(Noted::result).orElse(false);
  }

  /** Or whatever fails would be tried on every pass, by every server, for as long as it fails. */
  private Instances.Step<S, E, T, Noted<Boolean>> puttingOff(Store.Spent spent, Exception e) {
    // Now, because if it was the database that failed there will be no commit to wait for.
    Trouble.report(LOG, "deal with", spent.taskId(), "leaving it for " + LOOK_AGAIN, e);
    return changing(Draft::putOff);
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
   * A result, and what to log about it once it is committed.
   *
   * @param due when the first of the tasks the change left can be acted on, if it left any
   */
  private record Noted<R>(R result, List<Runnable> notes, Optional<Instant> due) {
    void log() {
      notes.forEach(Runnable::run);
    }
  }

  private <R> R atomically(String instanceId, Function<Draft, R> change) {
    return announced(instances.update(instanceId, changing(change)));
  }

  /** As {@link #atomically(String, Function)}, for a change that is about one task. */
  private <R> R atomically(String instanceId, UUID taskId, Function<Draft, R> change) {
    return announced(instances.update(instanceId, taskId, changing(change)));
  }

  private <R> R announced(Noted<R> made) {
    instances.afterCommit(() -> {
      made.log();
      // Asked now, not when the change was worked out: a caller may take its time to commit.
      if (made.due().filter(due -> !due.isAfter(now())).isPresent()) {
        listeners.forEach(Runnable::run);
      }
    });
    return made.result();
  }

  private <R> Instances.Step<S, E, T, Noted<R>> changing(Function<Draft, R> change) {
    return (instanceId, before, task) -> {
      Draft draft = new Draft(instanceId, before, task);
      R result = change.apply(draft);
      return draft.made(new Noted<>(result, draft.notes, draft.due()));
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
    return () -> save(open, outcome);
  }

  /**
   * Records what an attempt came to. A command it has for the state machine is observed like any
   * other, so that what the command asks for is seen to come from it.
   */
  private void save(OpenTask<T> open, TaskOutcome<C> outcome) {
    if (outcome.command().isPresent()) {
      observations.tell(
          open.instanceId(),
          trace ->
              atomically(
                  open.instanceId(),
                  open.id(),
                  draft -> draft.tracedBy(trace).finished(open, outcome)),
          Boolean::booleanValue);
    } else {
      atomically(open.instanceId(), open.id(), draft -> draft.finished(open, outcome));
    }
  }

  private static TaskContext contextOf(OpenTask<?> open) {
    return new TaskContext(
        open.instanceId(), open.id().toString(), open.attemptsMade(), open.deadline());
  }

  /** Records an attempt that had no answer. */
  void failed(OpenTask<T> open, Exception cause) {
    atomically(open.instanceId(), open.id(), draft -> draft.failed(open, cause));
  }

  /** One change being worked out. Thrown away if the instance moves on before it commits. */
  private final class Draft {
    private final String instanceId;
    private final SavedInstance before;
    private final Instant now = now();
    private final List<Recorded<E>> happened = new ArrayList<>();
    private final List<OpenTask<T>> created = new ArrayList<>();
    private final List<Runnable> notes = new ArrayList<>();
    // The one task the change is about. No other is read, and none but new ones are written.
    private Optional<OpenTask<T>> task;
    private Optional<Change.Fate.Remembered> memory = Optional.empty();
    private Optional<Snapshot.Saved<S>> toSave = Optional.empty();
    // Both are worked out by latest(), which not every change needs.
    private S current;
    private int savedAt;
    private Optional<String> trace = Optional.empty();

    Draft(String instanceId, SavedInstance before, Optional<OpenTask<T>> task) {
      this.instanceId = instanceId;
      this.before = before;
      this.task = task;
    }

    /** Says which trace any task created from now on belongs to. */
    Draft tracedBy(Optional<String> traceContext) {
      trace = traceContext;
      return this;
    }

    <R> Instances.Made<S, E, T, R> made(R result) {
      return new Instances.Made<>(result, happened, toSave, created, task, memory);
    }

    /** The tasks a claim could find because of this: the new ones, and the one it was about. */
    Optional<Instant> due() {
      return Stream.concat(created.stream(), task.stream())
          .map(OpenTask::actionableAt)
          .min(Comparator.naturalOrder());
    }

    S latest() {
      if (current == null) {
        Snapshot<S> snapshot = instances.snapshot(instanceId, before);
        current = stateOf(snapshot);
        savedAt = snapshot.saved().map(Snapshot.Saved::events).orElse(0);
      }
      return current;
    }

    /** Applied before writing: an event the state cannot take fails this, not every later read. */
    boolean happen(S latest, List<? extends E> several) {
      S state = latest;
      for (E event : several) {
        state = decider.apply(state, event);
        happened.add(new Recorded<>(now, event));
      }
      current = state;
      int events = before.events() + happened.size();
      if (snapshots.save(state, events - savedAt)) {
        savedAt = events;
        toSave = Optional.of(new Snapshot.Saved<>(state, events));
      }
      return true;
    }

    /** Says whether anything came of the command. */
    boolean step(C command) {
      S latest = latest();
      Decision<E, T> decision = decider.decide(latest, command, now);
      if (decision.ignored()) {
        return false;
      }
      happen(latest, decision.events());
      decision.tasks().forEach(this::create);
      return true;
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
      created.add(
          OpenTask.create(
              instanceId,
              created.size(),
              planned.task(),
              handler.policyFor(planned.task()),
              now,
              due,
              trace));
    }

    TellOutcome<S, E> tell(C command) {
      return step(command)
          ? new TellOutcome.Accepted<>(latest(), happened)
          : new TellOutcome.Ignored<>(latest());
    }

    ReplyOutcome<S, E> reply(UUID taskId, C command) {
      if (task.isEmpty()) {
        return tooLate(instances.ending(instanceId, taskId, now));
      }
      // Any attempt may have asked the question, whether it is still running or has since failed.
      if (task.filter(open -> open.attemptsMade() > 0).isEmpty()) {
        return new ReplyOutcome.NotWaiting<>();
      }
      if (task.filter(this::isExpired).isPresent()) {
        return tooLate(Optional.of(Ending.EXPIRED).filter(_ -> remembering.isPositive()));
      }
      if (!step(command)) {
        return new ReplyOutcome.Ignored<>(latest());
      }
      task = Optional.empty();
      remember(Ending.ANSWERED);
      return new ReplyOutcome.Accepted<>(latest(), happened);
    }

    private ReplyOutcome<S, E> tooLate(Optional<Ending> ending) {
      // Without one there is no need to read the instance, whose id may be anybody's guess.
      return ending
          .<ReplyOutcome<S, E>>map(how ->
              switch (how) {
                case ANSWERED -> new ReplyOutcome.AlreadyAnswered<>(latest());
                case EXPIRED -> new ReplyOutcome.Expired<>(latest());
              })
          .orElseGet(ReplyOutcome.NotWaiting::new);
    }

    /** For whoever replies after this. */
    private void remember(Ending ending) {
      if (remembering.isPositive()) {
        memory = Optional.of(new Change.Fate.Remembered(ending, now.plus(remembering)));
      }
    }

    /** Says whether there was anything to do about a task with no attempt left to make. */
    boolean settle() {
      Optional<OpenTask<T>> spent =
          task.filter(open -> !open.actionableAt().isAfter(now))
              .filter(open -> isExpired(open) || open.attemptsMade() >= maxAttempts(open));
      spent.ifPresent(this::settle);
      return spent.isPresent();
    }

    private void settle(OpenTask<T> open) {
      if (open.content() instanceof Content.Unreadable<T>(_, var cause)
          && (!isExpired(open) || cause instanceof TransientCodecException)) {
        lookAgain(open, cause);
        return;
      }
      // Before saying it is abandoned, or there would be nobody who could be told.
      try {
        latest();
      } catch (InvalidPayloadException | UnsupportedFormatException e) {
        lookAgain(open, e);
        return;
      }
      abandon(
          open,
          isExpired(open) ? expired(open) : new AbandonedTask.Lost<>(open.task().orElseThrow()));
      if (open.status() == Status.AWAITING_REPLY) {
        remember(Ending.EXPIRED);
      }
    }

    private boolean isExpired(OpenTask<T> open) {
      return !now.isBefore(open.deadline());
    }

    private int maxAttempts(OpenTask<T> open) {
      return open.policy().maxAttempts();
    }

    boolean handBack(OpenTask<T> open, RuntimeException obstacle) {
      if (!stillOurs(open)) {
        return false;
      }
      lookAgain(open.now(Status.PENDING, open.attemptsMade() - 1, now), obstacle);
      return true;
    }

    /** Leaves a task for a version of the application that can do what this one cannot. */
    private void lookAgain(OpenTask<T> open, RuntimeException obstacle) {
      Instant soon = now.plus(LOOK_AGAIN);
      Instant next = isExpired(open) || soon.isBefore(open.deadline()) ? soon : open.deadline();
      task = Optional.of(open.now(open.status(), open.attemptsMade(), next));
      notes.add(() ->
          LOG.error(
              "leaving task {} of {}/{} alone, because this server could not read it or its"
                  + " instance; looking again at {}",
              open.id(),
              name,
              open.instanceId(),
              next,
              Trouble.loggable(obstacle)));
    }

    boolean putOff() {
      task = task.map(open -> open.now(open.status(), open.attemptsMade(), now.plus(LOOK_AGAIN)));
      return true;
    }

    private AbandonedTask<T> expired(OpenTask<T> open) {
      return switch (open.content()) {
        case Content.Readable<T>(T readable) -> new AbandonedTask.Expired<>(readable);
        case Content.Unreadable<T>(byte[] body, RuntimeException cause) ->
            new AbandonedTask.Unreadable<>(body, cause);
      };
    }

    /** Says what became of the command, if there was one. */
    boolean finished(OpenTask<T> open, TaskOutcome<C> outcome) {
      return switch (outcome) {
        case TaskOutcome.Finished<C>(Optional<C> command) -> answered(open, command);
        case TaskOutcome.AwaitingReply<C>(Optional<C> command) when stillOurs(open) -> {
          task = Optional.of(open.now(Status.AWAITING_REPLY, open.attemptsMade(), open.deadline()));
          yield command.map(this::step).orElse(true);
        }
        case TaskOutcome.AwaitingReply<C> _ -> false;
      };
    }

    /**
     * The first answer wins, whichever attempt it comes from: it is known, and a later attempt may
     * never have one.
     */
    private boolean answered(OpenTask<T> open, Optional<C> command) {
      if (task.isEmpty()) {
        notes.add(() ->
            LOG.warn(
                "attempt {} at {} of {}/{} finished after the task was over, so its answer was"
                    + " not used; the work may have been done twice",
                open.attemptsMade(),
                open.describe(),
                name,
                open.instanceId()));
        return false;
      }
      task = Optional.empty();
      return command.map(this::step).orElse(true);
    }

    boolean failed(OpenTask<T> open, Exception cause) {
      if (!stillOurs(open)) {
        return false;
      }
      tryAgainOrAbandon(open, cause);
      return true;
    }

    private void tryAgainOrAbandon(OpenTask<T> open, Exception cause) {
      Instant next = now.plus(open.policy().backoff().pauseAfter(open.attemptsMade(), random));
      if (open.attemptsMade() >= maxAttempts(open) || !next.isBefore(open.deadline())) {
        abandon(open, new AbandonedTask.Failed<>(open.task().orElseThrow(), cause));
        return;
      }
      task = Optional.of(open.now(Status.PENDING, open.attemptsMade(), next));
      notes.add(() ->
          LOG.warn(
              "attempt {} of {} at {} failed for {}/{}; trying again at {}",
              open.attemptsMade(),
              maxAttempts(open),
              open.describe(),
              name,
              open.instanceId(),
              next,
              Trouble.loggable(cause)));
    }

    private void abandon(OpenTask<T> open, AbandonedTask<T> abandoned) {
      tracedBy(open.traceContext());
      task = Optional.empty();
      notes.add(() -> observations.abandoned(open, abandoned));
      notes.add(() ->
          LOG.atWarn()
              .setCause(
                  abandoned instanceof AbandonedTask.Failed<T> failed
                      ? Trouble.loggable(failed.cause())
                      : null)
              .log(
                  "abandoned {} of {}/{} after {} attempts: {}",
                  open.describe(),
                  name,
                  open.instanceId(),
                  open.attemptsMade(),
                  abandoned.getClass().getSimpleName()));
      handler.onAbandoned(abandoned, contextOf(open)).ifPresent(this::step);
    }

    /** False when the attempt outlived its timeout and another has the task, or it is over. */
    private boolean stillOurs(OpenTask<T> open) {
      return task.filter(latest -> latest.status() == Status.RUNNING)
          .filter(latest -> latest.attemptsMade() == open.attemptsMade())
          .isPresent();
    }
  }
}
