---
description: How to write decide and apply, plan tasks and timers, and cancel work that no longer matters.
---
# Writing the Rules

A state machine has two rules:

| | Given | Gives | Runs |
|---|---|---|---|
| `decide` | a state, a command and the time | events and tasks | once for each command |
| `apply` | a state and an event | the next state | again, whenever the state is rebuilt |

Both must be pure: no I/O, no clocks and no randomness. `decide` may run twice for one command if two
arrive together, and `apply` runs again for events that are years old.

## Deciding

`decide` returns one of two things. `ignore()` says nothing happened. `happened(event)` says something
did, and any tasks are chained to it:

```java
record New() implements State {
  @Override
  public Decision<Event, Task> decide(Command command, Instant now) {
    return command instanceof Command.RequestPurchase(Item item)
        ? happened(new Event.PurchaseRequested(item))
            .perform(new Task.AskManager(item))
        : ignore();
  }

  @Override
  public State apply(Event event) {
    return event instanceof Event.PurchaseRequested(Item item)
        ? new Waiting(item)
        : unexpected(event);
  }
}
```

Ignoring is the right answer to a command that is late, repeated or makes no sense here. It is not an
error, so do not throw. The caller learns of it from the `Receipt`, which is `ACCEPTED` or `IGNORED`.

A decision can hold more:

| | |
|---|---|
| `.and(event)` | another event in the same step |
| `.perform(task)` | a task, as soon as this is saved |
| `.performAll(tasks)` | several |
| `.performAfter(delay, task)` | a task that is not due yet, which is all a durable timer is |
| `.performAt(moment, task)` | the same, for a moment rather than a delay |
| `.cancel(task)` | calls off an equal task |

A task must be explained by an event, so a decision with tasks and no event is refused.

A cancelled task is not attempted again, and `onAbandoned` is not told. An attempt that is already running
cannot be recalled, though, and its answer still counts: if the card was charged after all, the rules need
to know. Say what that means in the state the cancelling led to, or ignore it.

## Time

`now` is the only clock there is. Compare it, or keep it in an event:

```java
return now.isAfter(offer.expires())
    ? happened(new OfferLapsed(now))
    : ignore();
```

`apply` gets no time, because it must give the same state whenever it runs. If a state needs to know
when something happened, put the moment in the event.

## Smart states, or one decider

The examples here extend `SmartState`, so each state carries its own rules. To keep the rules in one
place, implement `Decider` and pass it instead:

```java
pawl.stateMachine("expenses", new ExpenseMachine())
```

It has the same `decide` and `apply`, with the state as the first argument, and an `initial()` state.
[ExpenseMachine](https://github.com/jwcarman/pawl/blob/main/pawl-postgres/src/test/java/org/jwcarman/pawl/examples/ExpenseMachine.java)
is written that way, with reminders and escalation.
[OrderMachine](https://github.com/jwcarman/pawl/blob/main/pawl-postgres/src/test/java/org/jwcarman/pawl/examples/OrderMachine.java)
uses smart states, and undoes earlier steps when a later one fails.

A generic class must say what it is made of, because Java forgets what a plain `new` was given. Fill the
types in with a subclass, such as `new Approvals<Receipt>() {}`. `stateMachine` refuses one that
leaves them out.
