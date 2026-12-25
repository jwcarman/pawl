---
description: How to pass on an answer that arrives later, and how to check who is giving it.
---
# Replies

Some answers take a while: a manager approves on Thursday, or a payment provider calls back in an hour.
The task asks the question and returns `awaitReply()`. It then costs a row in a table and nothing more.

## Asking

Send two ids along with the question, so they come back with the answer:

- `context.instanceId()` says which purchase it is.
- `context.taskId()` says which question.

Carry them however suits: in a link, in a message's headers, or in a table of your own.

## Answering

```java
String approve(String signedInUser, String purchaseId, String taskId) {
  if (!requests.isManagerOf(signedInUser, purchaseId)) {
    throw new SecurityException("only the manager may approve this");
  }
  return switch (purchases.reply(
      purchaseId, taskId, new Command.Approve())) {
    case Receipt.Accepted(_, _) -> "Approved, thank you.";
    case Receipt.Ignored(_) -> "This was already settled.";
  };
}
```

In 0.1.0, compare the receipt with `Receipt.ACCEPTED` instead.

`reply` is safe to call with whatever comes in. A reply that is late, repeated, or for a task this
instance does not have changes nothing and returns `Receipt.Ignored`. If the rules ignore the command, the
task goes on waiting for an answer they can use.

## Check who is answering

!!! danger "The task id is not a secret"
    It may appear in logs, and it is given to other services as an idempotency key. Anybody who has it
    and can reach your endpoint could answer, so your endpoint must check who is asking.

For a person, have them sign in and check that the question was theirs, as above. For another service,
verify its signature on the callback. A link that must work without signing in needs a signature of
your own.

## When nobody answers

The task's own deadline limits the wait. When it passes, `onAbandoned` hears `Expired`, and the rules
decide what silence means. Set it with `totalTimeout`:

```java
@Override
public TaskPolicy policyFor(Task task) {
  return switch (task) {
    // Three tries at sending the mail, and ten days for somebody to answer it.
    case Task.AskManager _ ->
        TaskPolicy.retrying(3).totalTimeout(Duration.ofDays(10));
    case Task.OrderItem _ -> TaskPolicy.retrying(5);
  };
}
```

Asking can fail like anything else, and is retried. An answer to an earlier attempt still counts if it
arrives between attempts, because that attempt may have asked before it failed.

To send reminders meanwhile, use `performAfter` to ask for one when the question is asked. If the answer has
come by the time it is due, [ignore it](writing-rules.md#work-that-no-longer-matters).
