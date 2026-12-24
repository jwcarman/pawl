---
description: Test the rules as plain functions, and whole processes without a database or any waiting.
---
# Testing

## The rules alone

They are functions, so call them:

```java
@Test
void approving_orders_the_item() {
  var chair = new Item("chair", "mo@example.com", 240_00);

  var decision =
      new State.Waiting(chair).decide(new Command.Approve(), Instant.now());

  assertThat(decision.events())
      .containsExactly(new Event.PurchaseApproved());
  assertThat(decision.tasks()).extracting(planned -> planned.task())
      .containsExactly(new Task.OrderItem(chair));
}
```

## The whole process

`pawl-test` has storage that lives in memory and a clock that moves only when told. End the builder with
`manual()` rather than `start()`, and nothing is performed until the test says so.

```java
class PurchaseTest {

  private static final Item CHAIR = new Item("chair", "mo@example.com", 240_00);

  private final VirtualTime time =
      new VirtualTime(Instant.parse("2026-01-05T09:00:00Z"));
  private final List<String> links = new ArrayList<>();
  private int supplierFailures;

  private final ManualStateMachine<State, Command, Event, Task> purchases =
      Pawl.on(new MemoryStorage())
          .clock(time)
          .stateMachine("purchases", new State.New())
          .performing(
              new PurchaseTasks(
                  (manager, item, purchaseId, taskId) -> links.add(taskId),
                  (item, idempotencyKey) -> order()))
          .manual();

  private String order() throws IOException {
    if (supplierFailures-- > 0) {
      throw new IOException("the supplier is down");
    }
    return "C-1";
  }

  @Test
  void an_approved_purchase_is_ordered() {
    purchases.tell("p-1", new Command.RequestPurchase(CHAIR));
    purchases.runDue();

    time.elapse(Duration.ofDays(3), purchases);
    purchases.reply("p-1", links.getFirst(), new Command.Approve());
    purchases.runDue();

    assertThat(purchases.state("p-1"))
        .isEqualTo(new State.Ordered(CHAIR, "C-1"));
  }

  @Test
  void a_purchase_nobody_answers_is_denied() {
    purchases.tell("p-1", new Command.RequestPurchase(CHAIR));
    time.elapse(Duration.ofDays(10), purchases);

    assertThat(purchases.state("p-1"))
        .isEqualTo(new State.Denied(CHAIR, "nobody answered"));
  }

  @Test
  void an_order_is_retried() {
    supplierFailures = 2;
    purchases.tell("p-1", new Command.RequestPurchase(CHAIR));
    purchases.runDue();
    purchases.reply("p-1", links.getFirst(), new Command.Approve());
    time.elapse(Duration.ofMinutes(1), purchases);

    assertThat(purchases.state("p-1"))
        .isEqualTo(new State.Ordered(CHAIR, "C-1"));
  }
}
```

| | |
|---|---|
| `purchases.runDue()` | performs everything due now, and whatever that leads to, on this thread |
| `purchases.nextDue()` | the next moment something is due |
| `purchases.openTasks(id)` | the tasks that are queued, running or waiting for a reply |
| `time.elapse(duration, purchases)` | lets time pass, stopping to perform each task as it comes due |
| `time.advance(duration)` | lets time pass with every server down |

To test a restart, build a second state machine with the same name over the same storage and carry on.

`MemoryStorage` is only for tests. It loses everything when the process ends, no other server can see
it, and it takes no part in your transactions. Test those against the real database.
