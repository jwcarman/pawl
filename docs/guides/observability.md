---
description: The metrics and traces Pawl reports through Micrometer, and how a trace carries on when a task runs later or on another server.
---
# Metrics and Traces

Pawl reports what it does to a [Micrometer](https://micrometer.io/) `ObservationRegistry`. With the Spring
Boot starter that is your application's own, and there is nothing to set up in Pawl. Anywhere else, say which:

```java
var pawl = Pawl.on(storage, codecs).observations(registry);
```

What becomes of it is up to the registry. With no registry, or an empty one, nothing is reported.

In Spring Boot, `spring-boot-starter-actuator` gives you metrics, and `spring-boot-starter-opentelemetry` adds
traces.

## What is reported

| Name | One for each | `pawl.outcome` |
|---|---|---|
| `pawl.tell` | command told | `accepted`, `ignored` or `failed` |
| `pawl.reply` | reply given | `accepted`, `ignored` or `failed` |
| `pawl.task` | attempt at a task | `finished`, `awaiting_reply` or `failed` |
| `pawl.task.abandoned` | task abandoned | `failed`, `lost`, `expired` or `unreadable` |

Each is a timer and a span. An abandoned task takes no time, so only its count means anything.

They are tagged with `pawl.state.machine`, the state machine's name. The last two also have
`pawl.task.type`, the simple name of the task's class.

Ids are on spans only, because in metrics each one would be a time series of its own. They are
`pawl.instance.id`, `pawl.task.id` and `pawl.task.attempt`, so you can search your traces for everything
one instance did.

Two worth an alert:

- **`pawl.task.abandoned`**: something was given up on, and a person may need to look.
- **`pawl.task` with the outcome `failed`**: a service your tasks depend on may be down, though they are
  still being retried.

An error is reported as it is logged. What a codec says went wrong is passed on, but not its cause, which
may quote the data.

## Traces that outlive a request

A task is performed after the request that asked for it, perhaps on another server or after a restart. So
the trace is saved with the task, and every attempt joins it:

```
POST /purchases/42/approve
  tell purchases
    perform OrderItem      failed, the supplier was down
    perform OrderItem      finished 30 s later, on another server
    perform TellRequester  asked for by the answer
```

An attempt that dies with its server is missing, because it never got to report anything. The next one shows
which attempt it was.

Attempts, and tasks that lead to other tasks, are shown side by side under the command that began it all.

A reply belongs to the request that brought it, and so do the tasks it leads to. To see both halves, search
for the instance id.

What is saved is a W3C `traceparent`, which holds nothing but ids. Micrometer Tracing uses that format
unless set up otherwise. If yours only writes another, such as B3, everything is still reported, but each
attempt has a trace of its own.

## Try it

[pawl-example](https://github.com/jwcarman/pawl/tree/main/pawl-example) starts Grafana along with its
database. Its README shows where to find a purchase's traces.

This is an approval there, with a supplier that failed twice before it took the order:

![A trace in Grafana: the approval request, the reply inside it, and three attempts at OrderItem one after another, the first two failed](../assets/trace.png)
