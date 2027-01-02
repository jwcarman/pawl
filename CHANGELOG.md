# Changelog

All notable changes to Pawl are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and Pawl uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.5.0] - 2027-01-01

The tables are as they were in 0.4.0, and without encryption so is what is saved in them. Servers on 0.4.0 and on 0.5.0
can share a database while you deploy, as long as you turn on encryption for neither.

### Breaking changes

- Only for a `Backend` of your own: `eventStore` is given a `BoundCodecFactory` for states and one for events, in place of
  a `Codec` for each. Ask it for the codec of the one thing that is saved or read:
  `events.create(new Saved.Event(stateMachine, instanceId, version))`. What is saved stays the same without encryption.

### Added

- `pawl.stop()` takes no more tasks and returns at once, for an application that must shut down within a limit. What is
  running carries on, and `pawl.close()` still waits for it. Calling `start()` while a `close()` is waiting now throws
  `IllegalStateException`, where it used to wait as well. With several `Pawl`s, the Spring Boot starter stops them all
  before it waits for any.
- `Pawl.encryption(…)` encrypts every event, state and task for the one place it belongs, so that one moved to another
  instance or version is refused: `.encryption(EnvelopeCodec.builder(keys).buildBoundFactory(Saved::toBytes))`. In
  Spring, declare a `BoundCodecFactory<Saved, byte[]>` bean. What was saved without it cannot be read with it, so an
  application that already encrypts with `codecs.andThen(…)` should carry on doing that. This needs Codec 0.13.0.

### Fixed

- If a thread waiting in `pawl.close()` was interrupted, the next `close()` returned without waiting for the tasks still
  running, and `start()` could start a second worker beside them. Now the next `close()` waits for them.

### Documentation

- `close()` must not be called from a task handler, and under Spring Boot the wait for running tasks can outlast Spring's
  own shutdown limit.

## [0.4.0] - 2027-01-01

The tables are as they were in 0.3.0, so existing data carries on, and servers on 0.3.0 and on 0.4.0 can share a database
while you deploy.

### Breaking changes

- A state machine is made a step at a time, and each step offers only the next. For smart states,
  `stateMachine("purchases", new State.New()).taskHandler(tasks)` becomes
  `stateMachine("purchases").smartStates(State.class, id -> new State.New()).tasks(tasks)`. The initial state is made by a
  function of the instance's id. `PawlFixture.of(new State.New())` becomes
  `PawlFixture.of(State.class, id -> new State.New())`, and with rules apart
  `PawlFixture.of(State.class, Event.class, Task.class, projection, decider)`.
- `Decider.startingAt` is gone, because the initial state is no longer the decider's.
- `Decider` only decides, and can be a lambda. For rules apart from the states, `stateMachine("purchases", decider)` becomes
  `stateMachine("purchases").states(State.class, id -> new State.New()).events(Event.class, rules::apply)
  .tasks(Task.class, tasks).decider(rules)`. Pawl saves what those classes say, and no longer works it out from the
  decider's. For a generic type, give a `TypeRef` in place of the class: `.events(new TypeRef<List<Line>>() {}, …)`.
- `start()` on the builder is now `build()`, and `pawl.start()` starts all of a `Pawl`'s state machines at once.
  `pawl.close()` stops them, and `StateMachine` has no `close()` any more. The Spring Boot starter calls both for you.
- `PostgresStorage` and `MemoryStorage` are now `PostgresBackend` and `MemoryBackend`. In Spring, a `Storage` bean of your
  own becomes a `Backend`, and the one the starter makes is called `pawlBackend`.
- `Snapshots` on the builder is now a `SnapshotStrategy` on `PostgresBackend`, as is the revision:
  `new PostgresBackend(…).snapshots("purchases", SnapshotStrategy.every(20)).revision("purchases", 2)`.
  If you had set a revision, carry its number over: without it the backend goes back to 1, and may believe states that older
  rules led to.
- `Recorded` has the version the event took the instance to, counting from 1, as its first component.
- One `Pawl` refuses two state machines of the same name.
- A store of your own has to be written again, as a `Backend` with an `EventStore` and a `TaskStore`. `StoreContract` is now
  `BackendContract`.

### Added

- `pawl.perform-tasks=false` in Spring Boot, for a server that takes commands and leaves the tasks to others. Without Spring
  Boot, do not call `pawl.start()`.
- A `SnapshotStrategy` can be one of your own.
- A warning when a `Pawl` starts if `PostgresBackend` has settings for a state machine that is not there, because its name
  may be mistyped.

### Changed

- With Spring Boot, tasks are performed only once every bean is in place, and no longer once it begins to stop.
- A reply that no task is waiting for no longer locks the instance.
- An attempt at a task that has nothing to tell the state machine, because it is done, waits for a reply or is to be tried
  again, no longer waits for a transaction that is changing the same instance.

## [0.3.0] - 2027-01-01

The tables are as they were in 0.2.0, so existing data carries on.

### Breaking changes

- `ReplyOutcome` has two more cases, `AlreadyAnswered` and `Expired`, so a `switch` over it needs them.
  They are returned only if you turn on `rememberReplies`, below.
- `Store` has two new methods, `ending` and `forget`, and `Change.Fate` a new case, `Remembered`. This matters only
  if you have written a store.

### Added

- `rememberReplies(Duration)` on the builder: how long to remember that a task was answered, or that nobody
  answered it in time. Until then a late or repeated reply is told so, with `AlreadyAnswered` or `Expired`. Off
  unless you set it. Upgrade every server before you turn it on, because 0.2.0 does not understand the rows it
  leaves in `pawl_task`.

### Changed

- `PostgresStorage` refuses a database that only looks like Postgres, such as CockroachDB or YugabyteDB, with an
  `IllegalStateException` the first time it is used. Some of their versions accept the locks Pawl relies on without
  taking them.

### Requirements

- Postgres 15 or later. The tests now run on 15 as well as 18.

## [0.2.0] - 2026-12-25

The tables are as they were in 0.1.0, so existing data carries on.

### Breaking changes

- `Receipt` is gone. `tell` returns a sealed `TellOutcome<S, E>`, `Accepted` or `Ignored`, and `reply` a sealed
  `ReplyOutcome<S, E>`, `Accepted`, `Ignored` or `NotWaiting`. They have the state the command led to and the events
  it added, so there is no need to read them back. Replace `receipt == Receipt.ACCEPTED` with
  `outcome instanceof TellOutcome.Accepted`, or with a `switch`. What `reply` called `IGNORED` is now `Ignored` if
  the state machine had no use for the reply and the task still waits, and `NotWaiting` otherwise.

### Changed

- Fewer round trips to Postgres: an instance and its first new event are saved in one statement, and the
  worker looks for tasks only after a change that leaves one to perform.

## [0.1.0] - 2026-12-25

The first release. Until 1.0, a new minor version may change the API and the tables, and may not carry
existing data along. This file says when.

### Added

- **State machines written as plain rules.** `decide` says what happened and what needs doing, and
  `apply` says which state that leads to. Write them on the states themselves (`SmartState`) or in one
  place (`Decider`).
- **Durable tasks.** Each step's events and tasks are saved together, then the tasks are performed at
  least once each, with retries, backoff, timeouts and delays. A task that runs out of attempts or time
  goes to `onAbandoned`, with the ids of the instance and the task. Unless told otherwise a task is worth
  pursuing for a week, so one that comes due while every server is down is still performed.
- **Replies that arrive later**, by instance id and task id. The first answer wins.
- **`pawl-postgres`** keeps state machines beside the application's own tables and joins its
  transactions. It is made of three tables, created by a Liquibase changelog in the jar.
- **Compression and encryption** of saved states, events and tasks, by adding them to the `CodecFactory`.
- **Any format**: states, events and tasks are saved with the `CodecFactory` you give `Pawl`.
- **Metrics and traces** through Micrometer, for every command, reply, attempt at a task and abandoned task. A
  task is performed as part of the trace that asked for it, even after a restart or on another server. One that was
  put off, and a reply, have a trace of their own with a link to where they came from.
- **`PawlFixture`**, in `pawl-test`: given, when, then for state machines, with no database and no waiting. It
  also checks that every event, state and task can be read back, and that replay leads to the same state.
- **Native images**: the Spring Boot starter registers the states, events and tasks that your state machines save.
- **`pawl-spring-boot-starter`** gives a Spring Boot application a `Pawl` on its own database.
- **`pawl-test`** has an in-memory store, a clock that moves when told to, and a contract test for new
  stores.
- **`pawl-bom`** gives every module one version.
- **`pawl-example`**, a purchase approval to run, and to kill half way through. It is not published.

### Requirements

- Java 25, and Postgres to keep state machines in.
- Sealed types that are saved as JSON need Jackson's `@JsonTypeInfo`.

[Unreleased]: https://github.com/jwcarman/pawl/compare/0.5.0...main
[0.5.0]: https://github.com/jwcarman/pawl/releases/tag/0.5.0
[0.4.0]: https://github.com/jwcarman/pawl/releases/tag/0.4.0
[0.3.0]: https://github.com/jwcarman/pawl/releases/tag/0.3.0
[0.2.0]: https://github.com/jwcarman/pawl/releases/tag/0.2.0
[0.1.0]: https://github.com/jwcarman/pawl/releases/tag/0.1.0
