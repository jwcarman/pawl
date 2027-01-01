---
description: Pawl's Postgres tables, how it joins your transactions, snapshots, compression and encryption, other formats, and writing another backend.
---
# Storage

`pawl-postgres` keeps state machines in Postgres 15 or later, beside your own tables.

```java
var pawl =
    Pawl.on(
        new PostgresBackend(dataSource, transactionManager),
        new JacksonCodecFactory(new JsonMapper()));

var purchases =
    pawl.stateMachine("purchases")
        .smartStates(State.class, id -> new State.New())
        .tasks(new PurchaseTasks(mail, supplier))
        .build();
```

Pass the transaction manager your application already uses for that `DataSource`. One that belongs to
another is refused the first time something is saved. Pawl uses Spring's
`JdbcClient` and transactions, and needs nothing else of Spring.

## Only Postgres

Pawl has no backend for MySQL, MariaDB, Oracle, SQL Server or H2, so an application on one of those needs a Postgres
database for Pawl, and cannot save its own tables in the same transaction. Tests need no database at all:
[`PawlFixture`](testing.md) keeps everything in memory.

It has to be Postgres itself. CockroachDB and YugabyteDB speak its language, but some of their versions accept
the locks Pawl relies on without taking them. `PostgresBackend` refuses both, with an
`IllegalStateException` the first time it is used.

## The tables

| Table | Holds |
|---|---|
| `pawl_instance` | a row for each instance, with the last state saved |
| `pawl_event` | everything that has happened, in order |
| `pawl_task` | the tasks that are not over, and how others ended if you [remember replies](replies.md#late-and-repeated-answers) |

They are created by a Liquibase changelog in the jar. There are two ways to run it:

- With the [Spring Boot starter](spring-boot.md), or [Migratory](https://jwcarman.org/migratory/) in your application, it runs at startup. There is
  nothing to configure.
- Otherwise, include it in your own changelog:

```xml
<include file="org/jwcarman/pawl/postgres/db/changelog.xml"/>
```

Instances are kept until [you delete them](#deleting-old-instances). Tasks are deleted when they are over, or,
if you remember replies, once they have been remembered for long enough. Each server checks for those when it
looks for work, and deletes up to a thousand at a time.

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

With JPA, it works the same way in a `@Transactional` method:

```java
@Transactional
public void request(String id, Item item) {
  requests.save(new PurchaseRequest(id, item.name())); // a JPA repository
  purchases.tell(id, new Command.RequestPurchase(item));
}
```

The transaction manager is then your `JpaTransactionManager`. With Spring Boot there is nothing to configure: the starter
uses the one your application has. Without it, give that one to `PostgresBackend`.

Two commands for the same instance take turns. Different instances do not wait for each other. The answer
to a task waits its turn too, so keep a transaction that calls `tell` or `reply` short.

Use Postgres's usual isolation level, read committed, unless you need another. Under repeatable read or
serializable, a transaction that began before somebody else changed the instance cannot see that change. `tell`
and `reply` then throw a `ConcurrencyFailureException` rather than overwrite it, and the whole transaction
has to be tried again.

## Several servers

Run as many copies as you like against one database. Each performs up to ten tasks at once for each
state machine, or what you give `tasksAtOnce`. A server starts the tasks it saves straight away, and
looks once a second for tasks that have come due, retries and work other servers left behind. Change that with
`Pawl.pollEvery`.

A server that never calls `pawl.start()` takes commands and replies, and leaves every task to those that do. Use that to
keep the work off your web servers, say. With Spring Boot, set `pawl.perform-tasks=false` on them.

A server takes as many due tasks as it has room for in one statement, and passes over any that somebody else
is taking or answering. So servers share a backlog without waiting for each other.

### How many connections

A task uses a connection for a moment before its work and a moment after, and none while your handler is busy.
Looking for work uses one too. So a state machine never needs more than about `tasksAtOnce` plus one at a
time, and usually far fewer. Your own requests share the pool, as does every other state machine. If there are
too few, tasks and requests wait for one another, so allow for both when you raise `tasksAtOnce`.

### Keep the clocks in step

Deadlines and due times are compared with each server's own clock.

## Finding instances

Pawl looks an instance up by its id, and has no call that lists or searches them. Keep what you search by in a
table of your own, saved [in the same transaction](#your-transactions) as the first command. Find the ids there,
and ask `state(id)` about each.

For an occasional look at which are in a given state, ask the database. This lists the purchases that wait for
their manager:

```sql
SELECT instance_id, updated_at FROM pawl_instance
WHERE state_machine = 'purchases'
  AND convert_from(state, 'UTF8')::jsonb ->> '@type' = 'Waiting';
```

It reads every purchase, so do not build a page on it. It works only if states are saved as plain JSON, without
compression or encryption, and after every step, which is how Pawl does it [unless told otherwise](#snapshots). A new version of Pawl may change
the tables.

## Deleting old instances

Pawl never deletes an instance, because only you know when one is finished with. This deletes the purchases
that nothing has happened to for a year and that have no task left:

```sql
WITH gone AS (
  DELETE FROM pawl_instance i
  WHERE state_machine = 'purchases'
    AND updated_at < now() - INTERVAL '1 year'
    AND NOT EXISTS (
      SELECT 1 FROM pawl_task t
      WHERE t.state_machine = i.state_machine
        AND t.instance_id = i.instance_id)
  RETURNING state_machine, instance_id)
DELETE FROM pawl_event e USING gone
WHERE e.state_machine = gone.state_machine
  AND e.instance_id = gone.instance_id;
```

Its history goes too, so copy that first if you must keep it. Always delete from both tables in one statement
or transaction, because nothing in the database ties them together. An instance with no tasks may still be
waiting for a command from you, so choose an age that rules that out. One with a reply that is still remembered
is left until that is forgotten. An id that has been deleted
[begins again](writing-rules.md#where-an-instance-begins) if it is used again.

## Snapshots

What is kept is the events. The state is saved beside them after every step, only so that a step need not apply the old
ones again. For a state that is large beside its events, save it less often. This is a setting of the backend, by the name
of the state machine:

```java
import org.jwcarman.pawl.snapshot.SnapshotStrategy;

var backend =
    new PostgresBackend(dataSource, transactionManager)
        .snapshots("purchases", SnapshotStrategy.every(20))
        .snapshots(
            "expenses",
            Expense.class,
            SnapshotStrategy.when(Expense::isSettled));
```

Or write a `SnapshotStrategy` of your own. It changes how fast a state machine is, and never what it does.

## Compressing and encrypting

Saved as JSON, states, events and tasks are text that anyone with access to the database can read. Compression
goes on the `CodecFactory` you give `Pawl`, and encryption on the `Pawl`. Both come from
[Codec](https://jwcarman.org/codec/), here from `codec-transforms` and `codec-crypto`:

```java
import org.jwcarman.codec.crypto.EnvelopeCodec;
import org.jwcarman.codec.crypto.JceDataKeyProvider;
import org.jwcarman.codec.transform.compress.GzipCodec;
import org.jwcarman.pawl.Saved;

var keys = new JceDataKeyProvider("2026", Map.of("2026", key));

var pawl =
    Pawl.on(backend, codecs.andThen(new GzipCodec()))
        .encryption(
            EnvelopeCodec.builder(keys)
                .buildBoundFactory(Saved::toBytes));
```

Encryption always comes last, because encrypted bytes do not get any smaller. With Spring Boot,
[declare it as a bean](spring-boot.md#compressing-and-encrypting).

Every event, state and task is encrypted for the one place it belongs. `Saved` says which: the state machine, the
instance, and the version or the task's id. Somebody who can write to your tables but has no key cannot move an event
to another instance, put events in another order, pass off an old state as the latest, or give one task the work of
another. Pawl refuses what was moved, and works a state out from its events again. They can still delete rows, and
Pawl cannot tell if the newest events of an instance are gone.

Everything else stays readable, because work is found by it: the names of state machines, instance and task
ids, times, attempts and retry policies. So keep private data out of instance ids. If you use tracing,
[the trace's headers](observability.md#traces-that-outlive-a-request) are readable too.

Every server needs the same transform and the same keys. One that cannot read a task leaves it alone and logs an
error, as it does with [a task from a newer version](changing.md#tasks-that-cannot-be-read).

### A key service

A remote key service is slow beside the database, and Pawl needs a key while it has an instance locked. Have your
`DataKeyProvider` and its strategy reuse keys, for writing **and** for reading. This is how long things took with a
key service that answers in 5 ms:

| | One `tell` | The state from 50 events, without a snapshot |
|---|---|---|
| Not encrypted | 0.6 ms | 0.3 ms |
| A local key | 0.7 ms | 0.8 ms |
| A key service asked every time, as it is unless told otherwise | 27 ms | 310 ms |
| With `BoundedDataKeyStrategy`, which reuses keys for writing | 8 ms | 310 ms |
| And a `DataKeyProvider` that also remembers what it unwrapped | 0.6 ms | 0.4 ms |

```java
EnvelopeCodec.builder(keys)
    .strategy(
        new BoundedDataKeyStrategy(1 << 20, Duration.ofMinutes(5)))
    .buildBoundFactory(Saved::toBytes);
```

Codec says [what such a provider must see to](https://jwcarman.org/codec/guides/encryption/#implementing-datakeyprovider-against-a-kms),
and when not to reuse keys. While a server remembers a key, it can go on reading after the key service would refuse it,
and the service's log does not show each read. So remember keys for minutes, not for good.

An outage of the key service is like losing the database. `tell` and `reply` throw and save nothing, and tasks wait
until it is back. A task that was being performed at the time cannot save its answer, so that attempt is lost and the
task may be performed again.

### Changing keys

`EnvelopeCodec` notes which key it used, so new values can use a new key while old ones are read with theirs. Codec's
guide to [encryption](https://jwcarman.org/codec/guides/encryption/#key-rotation-via-keyids) shows how.

**Keep an old key for as long as anything encrypted with it is in the database.** Pawl never rewrites an event, so that
is as long as the instance. Without the key its history cannot be read, and its tasks wait, with an error in the log
each minute.

### Bulla

[Bulla](https://jwcarman.org/bulla/) has key services built in, with `BullaBoundCodecFactory` from `codec-bulla`. It is
experimental until it has had an outside review. It never remembers a key, so a remote key service is asked every time.
Use it with local keys, or where a `tell` may take as long as in the third row above.

```java
import org.jwcarman.bulla.Kind;
import org.jwcarman.codec.bulla.BullaBoundCodecFactory;

var kind =
    Kind.ofBytes("acme.pawl", Saved.class)
        .context(
            "saved",
            saved ->
                Base64.getEncoder()
                    .encodeToString(saved.toBytes()))
        .unsigned();

var pawl =
    Pawl.on(backend, codecs)
        .encryption(BullaBoundCodecFactory.of(bulla, kind));
```

### Changing it later

A saved value does not say how it was transformed, so what is already saved cannot be read after a change of
transform. That includes starting to encrypt. If you may ever change it, start with `VersionedCodec` from
`codec-versioned`, even with a single version. It marks each value with the version that wrote it:

```java
BoundCodecFactory<Saved, byte[]> encryption =
    EnvelopeCodec.builder(keys).buildBoundFactory(Saved::toBytes);

var pawl =
    Pawl.on(backend, codecs)
        .encryption(
            saved ->
                VersionedCodec.<byte[]>builder()
                    .version(1, new GzipCodec())
                    .version(
                        2,
                        new GzipCodec().andThen(encryption.create(saved)))
                    .writing(2)
                    .build());
```

While version 1 can still be read, somebody who can write to your tables can add values that are not encrypted.

Deploy a new version in two steps. First add it on every server, still `writing` the old one. Then change
`writing`. Keep the old versions for as long as anything saved with them remains.

## Something other than JSON

State machines are saved with whatever `CodecFactory` you give `Pawl`. Codec has modules for several formats. This one uses [Apache Fory](https://jwcarman.org/codec/guides/fory/), from `codec-fory`:

```java
// every record that is saved, or is part of one
var fory =
    ForyCodecFactory.of(
        Item.class,
        State.New.class /* … */);

var pawl = Pawl.on(backend, fory);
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

Implement `Backend` from `org.jwcarman.pawl.store`. It gives each state machine two stores, and lets both take part in one
transaction:

| | Keeps | Must be able to |
|---|---|---|
| `EventStore` | what has happened to each instance | say what state that leads to, and lock one instance |
| `TaskStore` | the tasks, as bytes | find those that are due, and give each to one server only |

An `EventStore` is given your `Projection`, so how it gets to the current state is its own affair. All decisions, such as
when to retry or give up, are made in `pawl-core`.

These interfaces may change in any release before 1.0, so expect to change yours with them.

Extend `BackendContract` from `pawl-test` to check it. It cannot check how the backend joins a caller's
transaction, so that needs tests of its own.
