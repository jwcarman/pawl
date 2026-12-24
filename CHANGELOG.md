# Changelog

All notable changes to Pawl are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and Pawl uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

Nothing has been released yet. This is what the first release would hold.

### Added

- **State machines written as plain rules.** `decide` says what happened and what needs doing, and
  `apply` says which state that leads to. Write them on the states themselves (`SmartState`) or in one
  place (`Decider`).
- **Durable tasks.** Each step's events and tasks are saved together, then the tasks are performed at
  least once each, with retries, backoff, timeouts and timers. A task that runs out of attempts or time
  goes to `onAbandoned`.
- **Replies that arrive later**, by instance id and task id. The first answer wins.
- **`pawl-postgres`** keeps state machines beside the application's own tables and joins its
  transactions.
- **`pawl-spring-boot-starter`** gives a Spring Boot application a `Pawl` on its own database.
- **`pawl-test`** has an in-memory store, a clock that moves when told to, and a contract test for new
  stores.

[Unreleased]: https://github.com/jwcarman/pawl/commits/main
