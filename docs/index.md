---
description: Durable state machines for Java, in the database your application already has.
---
<div class="jw-hero" markdown>

# <img class="jw-hero__mark" src="assets/logo/ratchet.svg#only-light" alt=""><img class="jw-hero__mark" src="assets/logo/ratchet-dark.svg#only-dark" alt="">pawl

<p class="jw-hero__tagline">Durable state machines in the database your application already has.</p>

</div>

A pawl is the little catch that stops a ratchet slipping backwards. This one does it for the
processes in your application: an order, an approval, an import. Each step is saved with the work
it calls for, and a crash never undoes it.

You write the rules as plain functions. Given a state and a command, they say what happened and
what needs doing next.

Here the rules live on the states. `State` is the application's own interface, which extends Pawl's
`SmartState`, and each state is a record:

```java
@JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
sealed interface State extends SmartState<State, Command, Event, Task> {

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

  // Waiting, Ordered and the rest follow, with what to do about an unexpected event.
}
```

Pawl saves the event and the task in one transaction, then performs the task: after a crash, after
a failure, or after somebody has taken a week to answer.

`SmartState` is optional. To keep your states as plain data, keep the
[rules apart from them](guides/writing-rules.md#rules-apart-from-the-states): one function for where each event leads, and
one for what each command means.

!!! warning "Pawl is young"
    Until 1.0, a new minor version may change the API and the tables, and may not carry existing data
    along. The [changelog](https://github.com/jwcarman/pawl/blob/main/CHANGELOG.md) says when.

## What you get

- **Nothing falls between two steps.** What happened and what to do about it are saved together, or
  not at all.
- **Tasks that finish.** Each is retried with pauses until it works, runs out of attempts or runs out
  of time. Your rules are told which.
- **Waiting that costs nothing.** A task due next month or an unanswered question is a row in a table, not a
  thread.
- **Rules you can test.** They take a state, a command and the time, so a ten-day wait is tested in
  milliseconds, without a database.
- **Nothing else to run.** No server, no broker, no scheduler. Any number of copies of your
  application can share the work.

## Modules

| Module | What it is for |
|---|---|
| `pawl-core` | writing and running state machines |
| `pawl-postgres` | keeping them in Postgres |
| `pawl-spring-boot-starter` | all of that, set up in a Spring Boot application |
| `pawl-test` | testing them without a database, and testing new backends |
| `pawl-bom` | one version for all of them |

Start with [Getting Started](guides/getting-started.md), or see [whether Pawl is a good fit](guides/choosing.md).
Every type is described in the [API documentation](https://jwcarman.org/pawl/api/latest/).
