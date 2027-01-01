# Changelog

All notable changes to Pawl are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and Pawl uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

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

[Unreleased]: https://github.com/jwcarman/pawl/compare/0.3.0...main
[0.3.0]: https://github.com/jwcarman/pawl/releases/tag/0.3.0
[0.2.0]: https://github.com/jwcarman/pawl/releases/tag/0.2.0
[0.1.0]: https://github.com/jwcarman/pawl/releases/tag/0.1.0
