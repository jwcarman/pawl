---
description: How to write decide and apply, plan tasks for now or for later, and deal with work that no longer matters.
---
# Writing the Rules

A state machine has two rules:

| | Given | Gives | Runs |
|---|---|---|---|
| `decide` | a state, a command and the time | events and tasks | when a command arrives |
| `apply` | a state and an event | the next state | again, whenever the state is rebuilt |

Both must be pure: no I/O, no clocks and no randomness. `apply` runs again for
events that are years old. `decide` runs once for each command on Postgres, and other commands for the same
instance wait meanwhile.

`decide` never says what the next state is. It says what happened, and Pawl works out the state with `apply`.

## Where an instance begins

There is nothing to create. Every id is in the initial state until something happens to it, so the first
command to be accepted is what saves an instance. You say what that state is when you make the state machine, with a
function that is given the id: `id -> new State.New()`, or `State.Draft::new` if the state wants to know it. It must be
as pure as `apply`, because it is called each time.

`state` therefore answers for an id nobody has used, and
`history` is empty for it.

The id is yours to choose: an order number, say, or a random one. It must be 1 to 200 characters, not blank,
and with no control characters, or `tell` throws an `IllegalArgumentException`. It only has to be unique
within one state machine. Ids appear in logs and are never encrypted, so keep private data out of them.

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
error, so do not throw. The caller learns of it [from the outcome](#what-the-caller-gets-back).

A decision can hold more:

| | |
|---|---|
| `.and(event)` | another event in the same step |
| `.perform(task)` | a task, as soon as this is saved |
| `.performAll(tasks)` | several |
| `.performAfter(delay, task)` | a task that is not due until then |
| `.performAt(moment, task)` | the same, for a moment rather than a delay |

A task must be explained by an event, so a decision with tasks and no event is refused.

## Doing something later

`performAfter` saves a task now and performs it when the time comes, even if every server has restarted since. This
asks the manager at once, and sends a reminder three days later if nobody has answered:

```java
// In New, when the purchase is requested:
happened(new Event.PurchaseRequested(item))
    .perform(new Task.AskManager(item))
    .performAfter(Duration.ofDays(3), new Task.RemindLater());

// In the TaskHandler, when those three days are up. It only asks:
case Task.RemindLater() -> TaskOutcome.tell(new Command.Remind());

// In Waiting. Every other state ignores Remind, so nobody is reminded in vain:
case Command.Remind() ->
    happened(new Event.ReminderDue()).perform(new Task.SendReminder(item));
```

`apply` leaves the state as it is for `ReminderDue`. To remind every three days, add another `performAfter` to that
last decision.

## Several tasks, then carry on

The tasks of one decision are performed side by side, up to `tasksAtOnce` of them on each server. Pawl has no call that waits for
all of them. Keep what is still missing in the state, and carry on when nothing is:

```java
record New() implements State {
  @Override
  public Decision<Event, Task> decide(Command command, Instant now) {
    return command instanceof Command.Compare(Set<String> suppliers)
            && !suppliers.isEmpty()
        ? happened(new Event.QuotesRequested(suppliers))
            .performAll(suppliers.stream().map(Task.GetQuote::new).toList())
        : ignore();
  }

  @Override
  public State apply(Event event) {
    return event instanceof Event.QuotesRequested(Set<String> suppliers)
        ? new Collecting(suppliers, Map.of())
        : unexpected(event);
  }
}

record Collecting(Set<String> missing, Map<String, Integer> quotes)
    implements State {

  @Override
  public Decision<Event, Task> decide(Command command, Instant now) {
    return switch (command) {
      case Command.RecordQuote(String supplier, int cents)
          when missing.contains(supplier) ->
          carryOn(new Event.QuoteReceived(supplier, cents), with(supplier, cents));
      case Command.RecordNoQuote(String supplier)
          when missing.contains(supplier) ->
          carryOn(new Event.QuoteMissed(supplier), quotes);
      default -> ignore();
    };
  }

  private Decision<Event, Task> carryOn(
      Event event, Map<String, Integer> received) {
    boolean last = missing.size() == 1;
    return last
        ? happened(event).perform(new Task.SendComparison(received))
        : happened(event);
  }

  @Override
  public State apply(Event event) {
    return switch (event) {
      case Event.QuoteReceived(String supplier, int cents) ->
          new Collecting(without(supplier), with(supplier, cents));
      case Event.QuoteMissed(String supplier) ->
          new Collecting(without(supplier), quotes);
      default -> unexpected(event);
    };
  }

  private Set<String> without(String supplier) {
    var others = new HashSet<>(missing);
    others.remove(supplier);
    return others;
  }

  private Map<String, Integer> with(String supplier, int cents) {
    var received = new HashMap<>(quotes);
    received.put(supplier, cents);
    return received;
  }
}
```

`decide` looks at the state as it is: if only one quote is missing, this is the last. Commands for one instance
take turns, so exactly one of them finds that. Have
`onAbandoned` return `RecordNoQuote`, or one supplier that never answers would hold up the rest forever.
[ImportMachine](https://github.com/jwcarman/pawl/blob/main/pawl-postgres/src/test/java/org/jwcarman/pawl/examples/ImportMachine.java)
does the same for the chunks of a file, a few at a time.

## What the caller gets back

`tell` returns a `TellOutcome`:

```java
TellOutcome<State, Event> outcome =
    purchases.tell("p-1", new Command.RequestPurchase(chair));
outcome.state();  // where the purchase is now
outcome.events(); // what this command made happen
```

It is `Accepted` if anything happened and `Ignored` if not. Both have the state, so there is no need to ask for
it again, and nobody else's command can come between. An ignored command has no events.

[`reply`](replies.md#answering) returns a `ReplyOutcome`, which can also say that nothing was waiting for the reply.

Inside your own transaction the outcome is ahead of everybody else: nothing in it is saved until you commit.

## Work that no longer matters

A task cannot be called off. It may already be running, or have charged the card and not said so yet. What
you can rely on is the state. Record that the order was cancelled, and let `decide` say what each answer
means from then on: a charge that went through after all needs a refund, and the rest can be ignored.

Do the same for a task that is due later. When its time comes, have it ask before it does anything that
cannot be undone, as [the reminder above](#doing-something-later) does.

## Time

`now` is the only clock there is. Compare it, or keep it in an event:

```java
return now.isAfter(offer.expires())
    ? happened(new OfferLapsed(now))
    : ignore();
```

`apply` gets no time, because it must give the same state whenever it runs. If a state needs to know
when something happened, put the moment in the event.

## Rules apart from the states

The examples here extend `SmartState`: a state that decides for itself. To keep your states as plain data, give the rules
as functions instead:

```java
pawl.stateMachine("purchases")
    .states(State.class, id -> new State.New())
    .events(Event.class, PurchaseRules::apply)
    .tasks(Task.class, new PurchaseTasks(mail, supplier))
    .decider(new PurchaseRules())
    .build();
```

| Step | Says | Is given |
|---|---|---|
| `states` | what an instance can be, and where it begins | its id |
| `events` | where each event leads | the state and the event |
| `tasks` | what is to be done, and what performs it | |
| `decider` | what a command means | the state, the command and `now` |

They come in this order, and each step offers only the next. The classes are what Pawl saves. Commands are not saved, and
what they are is clear from your task handler.

`decide` is easiest to write in a class that implements `Decider`, which gives it `happened` and `ignore`:

```java
final class PurchaseRules
    implements Decider<State, Command, Event, Task> {

  @Override
  public Decision<Event, Task> decide(
      State state, Command command, Instant now) {
    return state instanceof State.New
            && command instanceof Command.RequestPurchase(Item item)
        ? happened(new Event.PurchaseRequested(item))
            .perform(new Task.AskManager(item))
        : ignore();
  }

  static State apply(State state, Event event) {
    return switch (event) {
      case Event.PurchaseRequested(Item item) ->
          new State.Waiting(item);
      default -> state;
    };
  }
}
```

It can be a lambda or a method reference as well. Outside a `Decider`, start with
`Decision.<Event, Task>happened(event)`, because Java does not work those two types out if `perform` follows.

[ExpenseMachine](https://github.com/jwcarman/pawl/blob/main/pawl-postgres/src/test/java/org/jwcarman/pawl/examples/ExpenseMachine.java)
is both in one class, with reminders and escalation.
[OrderMachine](https://github.com/jwcarman/pawl/blob/main/pawl-postgres/src/test/java/org/jwcarman/pawl/examples/OrderMachine.java)
uses smart states, and undoes earlier steps when a later one fails.
