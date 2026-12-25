---
description: Test the rules as plain functions, and whole processes without a database or any waiting.
---
# Testing

`PawlFixture`, from `pawl-test`, tests a state machine the way you would describe it: given what has
happened, when something else does, then this should come of it. It needs no database, and no waiting.

## The rules

Give it the codecs your application [saves with](#what-is-saved), and the state every instance starts in:

```java
private final PawlFixture<State, Command, Event> purchases =
    PawlFixture.with(new JacksonCodecFactory(new JsonMapper()))
        .of(new State.New());

@Test
void approving_orders_the_item() {
  purchases
      .given()
          .event(new Event.PurchaseRequested(CHAIR))
      .when()
          .command(new Command.Approve())
      .then()
          .expectEvents(new Event.PurchaseApproved())
          .expectTasks(new Task.OrderItem(CHAIR));
}
```

Nothing performs the tasks here, so there is nothing to fake. If your rules are in a `Decider`, give it that
instead.

## The whole process

To test what performs the tasks as well, give it what your application does to start the state machine. It
passes you a `Pawl` that keeps everything in memory and has a clock of its own:

```java
class PurchaseTest {

  private static final Item CHAIR = new Item("chair", "mo@example.com", 240_00);

  private int supplierFailures;

  private final PawlFixture<State, Command, Event> purchases =
      PawlFixture.with(new JacksonCodecFactory(new JsonMapper()))
          .running(pawl ->
              pawl.stateMachine("purchases", new State.New())
                  .taskHandler(
                      new PurchaseTasks(
                          (manager, item, purchaseId, taskId) -> {},
                          (item, idempotencyKey) -> order()))
                  .start());

  private String order() throws IOException {
    if (supplierFailures-- > 0) {
      throw new IOException("the supplier is down");
    }
    return "C-1";
  }

  @Test
  void an_approved_purchase_is_ordered() {
    purchases
        .given()
            .command(new Command.RequestPurchase(CHAIR))
            .timePasses(Duration.ofDays(3))
            .reply(new Command.Approve())
        .when()
            .timePasses(Duration.ZERO)
        .then()
            .expectState(new State.Ordered(CHAIR, "C-1"));
  }

  @Test
  void a_purchase_nobody_answers_is_denied() {
    purchases
        .given().command(new Command.RequestPurchase(CHAIR))
        .when().timePasses(Duration.ofDays(10))
        .then().expectState(new State.Denied(CHAIR, "nobody answered"));
  }

  @Test
  void an_order_is_retried() {
    supplierFailures = 2;
    purchases
        .given()
            .command(new Command.RequestPurchase(CHAIR))
            .timePasses(Duration.ZERO)
            .reply(new Command.Approve())
        .when()
            .timePasses(Duration.ofMinutes(1))
        .then()
            .expectState(new State.Ordered(CHAIR, "C-1"));
  }
}
```

In a Spring application that can be the very method that makes your bean:
`running(pawl -> configuration.purchases(pawl, mail, supplier))`.

Tasks are performed only while time passes, each at the moment it comes due. `timePasses(Duration.ZERO)`
performs just those that are due already.

| After `given()` | |
|---|---|
| `event(event)` | this event has happened. It leaves no tasks, because only a command asks for them |
| `command(command)` | it was told this |
| `timePasses(duration)` | this much time has passed |
| `reply(command)` | the task waiting for a reply was given this one |

| After `when()` | |
|---|---|
| `command(command)` | it is told this |
| `timePasses(duration)` | this much time passes |
| `reply(command)` | the task waiting for a reply is given this one |
| `reply(task, command)` | the same, when several are waiting |

| After `then()` | |
|---|---|
| `expectEvents(…)` | exactly these events happened, in this order |
| `expectIgnored()` | nothing happened |
| `expectTasks(…)` | exactly these tasks are not over: due, running later, or waiting for a reply |
| `expectState(state)` | it ended up in this state |
| `and()` | carry on from here, with more to be given |

Each `given()` starts again from nothing, on 5 January 2026. If your rules care what day it is, use
`given(instant)`.

## What is saved

Every test also checks, without being asked, that

- each event, state and task can be read back once saved, and is the same;
- applying the events again leads to the same state;
- every state on the way there can be saved, whenever your [snapshots](storage.md#snapshots) are taken.

These mistakes can otherwise stay hidden for a long time. A step only reads the events since the last
snapshot, so nobody may read the older ones until the day you
[raise the revision](changing.md#changing-the-rules). By then it is too late to save them properly.

Values are compared with `equals`, which records have, though one holding an array needs its own. Only what a
test makes happen is checked, so have a test for every kind of event and task.

So give `with` the same `CodecFactory` your application gives `Pawl`, or it will check the wrong thing. In a
Spring test, that is the `CodecFactory` bean.

## What it cannot do

It keeps everything in memory, which takes no part in your transactions, and no other server can see it.
Test those against the real database.
