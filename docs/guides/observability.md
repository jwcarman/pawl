---
description: The metrics and traces Pawl reports through Micrometer, and how a trace carries on when a task runs later or on another server.
---
# Metrics and Traces

Pawl reports what it does to a [Micrometer](https://micrometer.io/) `ObservationRegistry`. With the Spring
Boot starter that is your application's own, and there is nothing to set up in Pawl. Anywhere else, say which:

```java
var pawl = Pawl.on(backend, codecs).observations(registry);
```

What becomes of it is up to the registry. With no registry, or an empty one, nothing is reported.

In Spring Boot, `spring-boot-starter-actuator` gives you metrics, and `spring-boot-starter-opentelemetry` adds
traces.

## What is reported

| Name | One for each | `pawl.outcome` |
|---|---|---|
| `pawl.tell` | command told, by the application or by a task | `accepted`, `ignored` or `failed` |
| `pawl.reply` | reply given | `accepted`, `ignored` or `failed` |
| `pawl.task` | attempt at a task | `finished`, `awaiting_reply` or `failed` |
| `pawl.task.abandoned` | task abandoned | `failed`, `lost`, `expired` or `unreadable` |

A reply that is late, repeated, or that nothing was waiting for counts as `ignored`.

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
    perform OrderItem          failed, the supplier was down
    perform OrderItem          finished 30 s later, on another server
      tell purchases           the answer
        perform TellRequester  asked for by the answer
```

What led to what is always the parent: a command to its tasks, and a task to the command it answers with.
When a task is abandoned, that and whatever it leads to are shown beside its attempts.

An attempt that dies with its server is missing, because it never got to report anything. The next one shows
which attempt it was.

### Separate traces, linked

Two things have a trace of their own:

- **A task that was put off**, with `performAfter` or `performAt`. Otherwise one that asks for itself again
  every day would have a trace that never ends. Each attempt at it has its own.
- **A reply**, which belongs to the request that brought it. So do the tasks it leads to.

Each has a link to the trace it came from. OpenTelemetry's
[conventions for messages](https://opentelemetry.io/docs/specs/semconv/messaging/messaging-spans/#trace-structure)
ask for such a link wherever work is handed over, so attempts that share a trace have one too.

Micrometer does not make links by itself. The Spring Boot starter sees to it. Anywhere else, put
`PawlTracing` ahead of Micrometer's own tracing handlers:

```java
registry.observationConfig().observationHandler(
    new FirstMatchingCompositeObservationHandler(
        new PawlTracing(tracer, propagator),
        new PropagatingSenderTracingObservationHandler<>(tracer, propagator),
        new PropagatingReceiverTracingObservationHandler<>(tracer, propagator),
        new DefaultTracingObservationHandler(tracer)));
```

Without it the traces are the same but for the links. You can still find everything one instance did by
searching for its id.

### What is saved

What is saved is whatever headers your tracer would send with a request: W3C Trace Context unless you set
up another format, with any baggage you have it pass along. They are saved as they are, and your
`CodecFactory` does not see them. So if you encrypt what Pawl saves, keep private values out of baggage.

Links need W3C Trace Context. With another format, such as B3, everything but the links works.

## Try it

[pawl-example](https://github.com/jwcarman/pawl/tree/main/pawl-example) starts Grafana along with its
database. Its README shows where to find a purchase's traces.

This is an approval there, with a supplier that failed once before it took the order. The chains are links:

![A trace in Grafana: the approval request, the reply inside it, and two attempts at OrderItem one after the other, the first failed and the second with its answer inside it](../assets/trace.png)
