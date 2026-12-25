---
description: Retries, timeouts, idempotency keys and what happens when a task is abandoned.
---
# Tasks

A `TaskHandler` performs every kind of task a state machine can ask for. It has three methods: how
hard to try, how to do the work, and what to say when it will not be tried again.

## At least once

A task is saved before it is performed, so a crash cannot lose it. The price is that it may be
performed twice: a server can do the work and die before saying so.

Give `context.taskId()` to the other service as an idempotency key. It is the same on every attempt
and different for every task, so the other side can tell a repeat:

```java
@Override
public TaskOutcome<Command> perform(Task task, TaskContext context)
    throws IOException {
  return switch (task) {
    case Task.AskManager(Item item) -> {
      mail.askToApprove(
          item.manager(), item, context.instanceId(), context.taskId());
      yield TaskOutcome.awaitReply();
    }
    case Task.OrderItem(Item item) ->
        TaskOutcome.tell(
            new Command.RecordOrder(supplier.order(item, context.taskId())));
  };
}
```

For work that cannot be repeated safely, and whose other side cannot tell, use `TaskPolicy.once()`.
If that one attempt is lost, `onAbandoned` hears of it, and nobody tries again.

## What an attempt came to

| Return | Meaning |
|---|---|
| `tell(command)` | finished, and the state machine should hear about it |
| `done()` | finished, and it does not need to |
| `awaitReply()` | somebody has been asked, and [the answer comes later](replies.md) |
| `tellAndAwaitReply(command)` | the same, with something to say now |
| `failed(command, cause)` | this attempt failed, and the state machine should hear so now |
| throw anything | this attempt failed, and there is nothing to say |

"The card was declined" is an answer, so `tell` it. "The gateway did not respond" is not, so throw.

## How hard to try

```java
var policy =
    TaskPolicy.retrying(5)
        .attemptTimeout(Duration.ofSeconds(30))
        .backoff(
            Backoff.doubling(Duration.ofSeconds(2))
                .upTo(Duration.ofMinutes(5)))
        .within(Duration.ofHours(6));
```

| Setting | Means | Unless told otherwise |
|---|---|---|
| `retrying(n)` | attempts in total, counting the first and any lost in a crash or while the database was away | |
| `attemptTimeout` | how long one attempt may stay silent before it is presumed lost | a minute |
| `backoff` | the pause between attempts, each shortened by up to a fifth at random | a second, doubling up to a minute |
| `within` | how long the whole task is worth pursuing, from when it is first due | a week |

`within` covers everything: queueing, attempts, pauses, waiting for a reply, and time when every server
is down. Make it short only when late is worse than never. **A task that waits for
a person needs a longer one than the usual hour.**

The policy is saved with the task. Changing it in code affects new tasks and not those already
waiting.

Nothing stops an attempt that outlives its timeout. It may still be running when the next one starts,
and it no longer counts towards `tasksAtOnce`, so attempts that hang cannot hold up everything else.
Give the calls a handler makes timeouts of their own, or the hung ones will pile up.
The first answer wins, whichever attempt it comes from. Any later one is not used, and is logged as a
warning, because the work may have been done twice.

## Abandoned tasks

When a task will not be tried again, `onAbandoned` turns that into a command:

```java
@Override
public Optional<Command> onAbandoned(
    AbandonedTask<Task> abandoned, TaskContext context) {
  return Optional.of(
      switch (abandoned) {
        case AbandonedTask.Known<Task> known ->
            switch (known.task()) {
              case Task.AskManager _ -> new Command.RecordNoAnswer();
              case Task.OrderItem _ -> new Command.RecordNoOrder();
            };
        case AbandonedTask.Unreadable<Task> _ -> new Command.RecordNoOrder();
      });
}
```

| | |
|---|---|
| `Failed` | the last attempt failed, and here is why |
| `Lost` | the last attempt never reported back |
| `Expired` | the deadline passed first |
| `Unreadable` | the deadline passed and [the saved task could not be read](changing.md#tasks-that-cannot-be-read) |

The first three are `Known`: it is known which task it was, which is often all that matters. The context
has the instance and task ids, and the number of the last attempt, which is zero if there never was one.

**Abandoned does not mean not done.** The work may have happened and only the answer been lost. That is
why the example says `RecordNoOrder`, and leads to a state that asks a person to look.

If `onAbandoned` itself fails, or the rules fail on what it says, the task is kept and tried again every
minute, with an error in the log each time.

Return empty only when the state machine is not waiting for the task. One that is waiting and hears
nothing waits forever.
