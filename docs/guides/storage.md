---
description: Pawl's tables in Postgres or MySQL, how it joins your transactions, snapshots, compression and encryption, other formats, and writing another store.
---
# Storage

`pawl-postgres` keeps state machines in Postgres, beside your own tables. [`pawl-mysql`](#mysql) does the same in
MySQL.

```java
var pawl =
    Pawl.on(
        new PostgresStorage(dataSource, transactionManager),
        new JacksonCodecFactory(new JsonMapper()));

var purchases =
    pawl.stateMachine("purchases", new State.New())
        .taskHandler(new PurchaseTasks(mail, supplier))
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

Two commands for the same instance take turns. Different instances do not wait for each other. The answer
to a task waits its turn too, so keep a transaction that calls `tell` or `reply` short.

## MySQL

!!! note "From 0.2.0"

    `pawl-mysql` is not in 0.1.0.

Use `pawl-mysql` and `MySqlStorage` in place of `pawl-postgres` and `PostgresStorage`, and include
`org/jwcarman/pawl/mysql/db/changelog.xml` if you run the changelog yourself. Everything else on this page is the
same. Add one of the two modules, not both.

- It needs MySQL 8.4 or later. MariaDB is a different database, and is not supported.
- Names of state machines and ids of instances can have up to 200 characters. They are compared exactly, so `a` and
  `A` are two instances.
- Times are saved in UTC, whatever the time zones of the server and the driver.
- Your transactions can use MySQL's default isolation, `REPEATABLE READ`. If your transaction has already read
  something, `tell` still works from the latest state. `READ COMMITTED` holds fewer locks, so prefer it if many
  of your transactions call `tell` or `reply`. At `REPEATABLE READ`, a reply to a task that is over can also
  make others wait to save new tasks until you commit.
- A command that waits more than `innodb_lock_wait_timeout` for its turn, 50 seconds unless you change it, fails
  and saves nothing.

## Several servers

Run as many copies as you like against one database. Each performs up to ten tasks at once for each
state machine, or what you give `tasksAtOnce`. A server starts the tasks it saves straight away, and
looks once a second for tasks that have come due, retries and work other servers left behind. Change that with
`Pawl.pollEvery`.

A server takes as many due tasks as it has room for in one statement, and passes over any that somebody else
is taking or answering. So servers share a backlog without waiting for each other.

Deadlines and due times are compared with each server's own clock, so keep the clocks in step.

## Snapshots

The state is saved after every step, so a step never replays old events. For a state that is large beside
its events, save it less often: `Snapshots.every(20)`, or `Snapshots.when(state -> …)`. This changes how
fast a state machine is, and never what it does.

## Compressing and encrypting

Saved as JSON, states, events and tasks are text that anyone with access to the database can read. Add
compression and encryption to the `CodecFactory` you give `Pawl`. They come from
[Codec](https://jwcarman.org/codec/), which has several to choose from. These two are in `codec-transforms`
and `codec-crypto`:

```java
var keys = new JceDataKeyProvider("2026", Map.of("2026", key));
var encryption = EnvelopeCodec.builder(keys).build();

var pawl =
    Pawl.on(
        storage,
        codecs.andThen(new GzipCodec()).andThen(encryption));
```

Add compression first and encryption last. Encrypted bytes do not get any smaller. With Spring Boot, do this
with [a customizer](spring-boot.md#compressing-and-encrypting).

Everything else stays readable, because work is found by it: the names of state machines, instance and task
ids, times, attempts and retry policies. So keep private data out of instance ids. If you use tracing,
[the trace's headers](observability.md#traces-that-outlive-a-request) are readable too.

Every server needs the same transform. One that cannot read a task leaves it alone and logs an error, as
it does with [a task from a newer version](changing.md#tasks-that-cannot-be-read).

If your transform calls a key service, an outage there is like losing the database. `tell` and `reply` throw
and save nothing, and tasks wait until it is back. A task that was being performed at the time cannot
save its answer, so that attempt is lost and the task may be performed again.

### Changing it later

A saved value does not say how it was transformed, so what is already saved cannot be read after a change of
transform. If you may ever change it, start with `VersionedCodec` from `codec-versioned`, even with a single version. It marks
each value with the version that wrote it:

```java
Codec<byte[]> transform =
    VersionedCodec.<byte[]>builder()
        .version(1, new GzipCodec())
        .version(2, new GzipCodec().andThen(encryption))
        .writing(2)
        .build();
```

Deploy a new version in two steps. First add it on every server, still `writing` the old one. Then change
`writing`. Keep the old versions for as long as anything saved with them remains.

`EnvelopeCodec` notes which key it used, so a new key does not need a new version. Codec's guide to
[encryption](https://jwcarman.org/codec/guides/encryption/) shows how to change one.

## Something other than JSON

State machines are saved with whatever `CodecFactory` you give `Pawl`. Codec has modules for several formats. This one uses [Apache Fory](https://jwcarman.org/codec/guides/fory/), from `codec-fory`:

```java
// every record that is saved, or is part of one
var fory =
    ForyCodecFactory.of(
        Item.class,
        State.New.class /* … */);

var pawl = Pawl.on(storage, fory);
```

!!! danger "Fory: only ever add classes at the end"

    Fory numbers classes in the order you register them, and saves the number. Reorder them, or remove one,
    and what is already saved is read back as the wrong class, without an error. `ForyCodecFactory.of`
    numbers them this way.

Compression and encryption are added to these just as to JSON. As with those, choose before anything is saved.

Pawl cannot tell whether a format can read back what it writes, so [test that it can](testing.md#what-is-saved),
with the same factory you use in production.

Your format also decides which [changes to your types](changing.md) are safe. The messages of its exceptions are
logged, so they should not quote the data.

## Another database

Implement `Storage` and `Store` from `org.jwcarman.pawl.store`. The heart of it is one operation: work out
a change against the latest instance, and write all of it or none. A store deals only in bytes and knows
nothing of states or events.

This interface may change in any release before 1.0, so expect to change your store with it.

Extend `StoreContract` from `pawl-test` to check it. It cannot check how the store joins a caller's
transaction, so that needs tests of its own.
