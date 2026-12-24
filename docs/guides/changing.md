---
description: How to rename types, change rules and deploy new versions while instances are part way through.
---
# Changing a Running State Machine

Instances outlive deployments. A purchase that is waiting for its manager will be finished by code that
was not written when it started.

## What is saved

States, events and tasks are saved as JSON. Each member of a sealed type is saved with its simple class
name, so no annotations are needed.

| Change | Safe? |
|---|---|
| move a record to another package | yes |
| rename a record | no, unless you give it its old name with Jackson's annotations |
| rename the state machine | no, its name is part of every key |
| add a new command | yes, commands are not saved |

Give `Pawl.json` a mapper of your own to change how anything is written.

## Changing the rules

`decide` can change freely. It affects only what happens next.

`apply` runs again for old events, so it must keep giving the same answers for them. If you do change it,
or change the shape of a state, raise the revision:

```java
var purchases =
    pawl.stateMachine("purchases", new State.New())
        .performing(new PurchaseTasks(mail, supplier))
        .snapshots(Snapshots.<State>everyStep().revision(2))
        .tasksAtOnce(25)
        .start();
```

States saved by the old code are then rebuilt from their events rather than believed. The revision starts
at 1.

An event that was once saved must stay readable, so keep old event types and handle them in `apply`.

## Tasks that cannot be read

During a deployment, an old server may find a task that only the new version understands. It leaves the
task alone, logs an error, and looks again every minute, so a newer server can take it.

If nobody can read it by its deadline, `onAbandoned` is told it was `Unreadable`.

The same goes for a task the old server can read but whose instance has an event it cannot. It does not
start work whose answer it could not save. An attempt that was already running when the new event was
saved is the exception: its answer cannot be recorded, so it is presumed lost.
