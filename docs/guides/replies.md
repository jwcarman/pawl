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
    case ReplyOutcome.Accepted(_, _) -> "Approved, thank you.";
    case ReplyOutcome.Ignored(_) -> "This no longer needs an answer.";
    case ReplyOutcome.AlreadyAnswered(_) -> "Somebody has answered this.";
    case ReplyOutcome.Expired(_) -> "The time to answer this has passed.";
    case ReplyOutcome.NotWaiting() -> "Nothing is waiting for this answer.";
  };
}
```

| `reply` returns | What happened | The task |
|---|---|---|
| `Accepted(state, events)` | something came of the answer | is over |
| `Ignored(state)` | the rules had no use for the answer | goes on waiting for one they can use |
| `AlreadyAnswered(state)` | another answer was accepted first | was over |
| `Expired(state)` | the time to answer had run out | is over, or about to be |
| `NotWaiting()` | the instance has no such task waiting, as far as Pawl remembers | was not waiting |

An answer can be ignored because it makes no sense, or because the state machine has moved on and the question no
longer matters. The state in `Ignored` says which, if the person who answered should be told.

`reply` is safe to call with whatever comes in.

## Late and repeated answers

Unless told otherwise, Pawl forgets a task as soon as it is over. A second click on the same link then gets
`NotWaiting`, just as a wrong link does. To tell them apart, say how long to remember:

```java
var purchases =
    pawl.stateMachine("purchases")
        .smartStates(State.class, id -> new State.New())
        .tasks(new PurchaseTasks(mail, supplier))
        .rememberReplies(Duration.ofDays(30)) // from when the wait ended
        .build();
```

For those 30 days, `reply` says `AlreadyAnswered` or `Expired`, with the state as it is now. After that it says
`NotWaiting` again. Only tasks that were answered, or ran out of time waiting for an answer, are remembered.
Each costs a small row, without the task's contents, [which Pawl deletes](storage.md#the-tables) when its time
is up.

!!! warning "Coming from 0.2.0"
    A server on 0.2.0 does not understand the rows this leaves. Have every server on 0.3.0 or later before you
    turn it on, and do not go back to 0.2.0 while any are left.

`NotWaiting` does not mean that it was settled: the link may have been wrong, or it may be too long ago. To say
where things stand instead, look at the state, once you have checked that they may see it:

```java
return switch (purchases.state(purchaseId)) {
  case State.Denied(_, String reason) -> "This was denied: " + reason;
  case State.Ordered _ -> "This has been ordered.";
  default -> "Nothing is waiting for this answer.";
};
```

An id nobody has used is [in the initial state](writing-rules.md#where-an-instance-begins), so leave that to the `default`.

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
