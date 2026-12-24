---
description: Pawl's Postgres tables, how it joins your transactions, snapshots, and writing another store.
---
# Storage

`pawl-postgres` keeps state machines in Postgres, beside your own tables.

```java
var pawl = Pawl.on(new PostgresStorage(dataSource, transactionManager));

var purchases =
    pawl.stateMachine("purchases", new State.New())
        .performing(new PurchaseTasks(mail, supplier))
        .start();
```

Pass the transaction manager your application already uses for that `DataSource`. One that belongs to
another is refused the first time something is saved. Pawl uses Spring's
`JdbcClient` and transactions, and needs nothing else of Spring.

## The tables

| Table | Holds |
|---|---|
| `pawl_instance` | a row for each instance, with the last state saved |
| `pawl_event` | everything that has happened, in order |
| `pawl_task` | the tasks that are not over |

They are created by a Liquibase changelog in the jar. There are two ways to run it:

- With the [Spring Boot starter](spring-boot.md), or [Migratory](https://jwcarman.org/migratory/) in your application, it runs at startup. There is
  nothing to configure.
- Otherwise, include it in your own changelog:

```xml
<include file="org/jwcarman/pawl/postgres/db/changelog.xml"/>
```

Instances are kept after they finish. Pawl does not delete them for you yet, but `created_at` and
`updated_at` on `pawl_instance` say how old each one is, by the database's clock.

## Your transactions

`tell` and `reply` join the caller's transaction if there is one:

```java
transactions.executeWithoutResult(status -> {
  requests.save("p-1", item);
  purchases.tell("p-1", new Command.RequestPurchase(item));
});
```

Either both are saved or neither is, and no task starts until you commit. Tasks themselves are
performed outside any transaction, so a slow one holds no locks.

Two commands for the same instance take turns. Different instances do not wait for each other.

## Several servers

Run as many copies as you like against one database. Each performs up to ten tasks at once for each
state machine, or what you give `tasksAtOnce`. A server starts the tasks it saves straight away, and
looks once a second for timers, retries and work other servers left behind. Change that with
`Pawl.pollEvery`.

Deadlines and timers are compared with each server's own clock, so keep the clocks in step.

## Snapshots

The state is saved after every step, so a step never replays old events. For a state that is large beside
its events, save it less often: `Snapshots.every(20)`, or `Snapshots.when(state -> …)`. This changes how
fast a state machine is, and never what it does.

## Another database

Implement `Storage` and `Store` from `org.jwcarman.pawl.store`. The heart of it is one operation: work out
a change against the latest instance, and write all of it or none. A store deals only in bytes and knows
nothing of states or events.

Extend `StoreContract` from `pawl-test` to check it. It cannot check how the store joins a caller's
transaction, so that needs tests of its own.
