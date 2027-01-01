---
description: How to rename types, change rules and deploy new versions while instances are part way through.
---
# Changing a Running State Machine

Instances outlive deployments. A purchase that is waiting for its manager will be finished by code that
was not written when it started.

## What is saved

With `codec-jackson`, states, events and tasks are saved as JSON. A sealed type needs Jackson's annotation, so that
each value is saved with the name of its class:

```java
@JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
public sealed interface Event {
```

Without it, a value is saved and can never be read again. The same goes for a sealed type that is only used in
a field, for an interface or abstract class that is not sealed, and for two kinds with the same simple name.
Pawl does not check for any of these, but [a test can](testing.md#what-is-saved).

| Change | Safe? |
|---|---|
| move a record to another package | yes |
| rename a record | no, unless you give it its old name with `@JsonTypeName` |
| rename the state machine | no, its name is part of every key |
| add a new command | yes, commands are not saved |

To change how anything is written, give the `JacksonCodecFactory` a mapper of your own, or use a factory for [something other than JSON](storage.md#something-other-than-json).

## Changing the rules

`decide` can change freely. It affects only what happens next.

`apply` runs again for old events, so it must keep giving the same answers for them. If you do change it,
the initial state, or the shape of a state, raise the revision. It is a setting of the backend, by the name of the state
machine:

```java
var backend =
    new PostgresBackend(dataSource, transactionManager)
        .revision("purchases", 2);
```

Mind the name. When a `Pawl` starts, it logs a warning if no state machine of that name has been made by then. A server
that performs no tasks is never started, and so never warns.

With Spring Boot, [declare that backend as a bean](spring-boot.md#changing-it).

States saved by the old code are then rebuilt from their events rather than believed. The revision starts
at 1.

An event that was once saved must stay readable, so keep old event types and handle them in `apply`.

## Tasks that cannot be read

During a deployment, an old server may find a task that only the new version understands. It leaves the
task alone, logs an error, and looks again every minute, so a newer server can take it.

If nobody can read it by its deadline, `onAbandoned` is told it was `Unreadable`. A codec that fails with
`TransientCodecException`, as when a key service is away, is waited for even then.

The same goes for a task the old server can read but whose instance has an event it cannot. It does not
start work whose answer it could not save, and does not abandon the task at its deadline either: that waits
for a server that can read the instance. An attempt that was already running when the new event was
saved is the exception: its answer cannot be recorded, so it is presumed lost.
