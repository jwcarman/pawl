# Pawl

[![CI](https://github.com/jwcarman/pawl/actions/workflows/maven.yml/badge.svg)](https://github.com/jwcarman/pawl/actions/workflows/maven.yml)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=jwcarman_pawl&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=jwcarman_pawl)
[![Coverage](https://sonarcloud.io/api/project_badges/measure?project=jwcarman_pawl&metric=coverage)](https://sonarcloud.io/summary/new_code?id=jwcarman_pawl)

Durable state machines in the database your application already has.

You write the rules as plain functions: given a state and a command, what happened, and what needs
doing next. Pawl saves both together, then performs the tasks at least once each, through crashes,
retries, timers and people who take days to answer.

```java
var pawl = Pawl.on(new PostgresStorage(dataSource, transactionManager));

var orders =
    pawl.stateMachine("orders", new State.Empty())
        .performing(new OrderTasks())
        .start();

orders.tell("o-1", new Command.PlaceOrder(order));
```

[OrderMachine](pawl-postgres/src/test/java/org/jwcarman/pawl/examples/OrderMachine.java) is that
example in full.

> **This is an early exploration.** Nothing has been released, the name is a working title, and the
> API and the tables will change without notice.

| Module | What it is for |
|---|---|
| `pawl-core` | Writing and running state machines |
| `pawl-postgres` | Keeping them in Postgres |
| `pawl-test` | Testing them without a database, and testing new stores |

Building it needs JDK 25, and Docker for the Postgres tests: `./mvnw verify`.

## License

[Apache License 2.0](LICENSE)
