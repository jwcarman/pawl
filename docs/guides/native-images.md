---
description: Building an application that uses Pawl as a GraalVM native image.
---
# Native Images

With the Spring Boot starter, an application that uses Pawl builds as a GraalVM native image like any other.
There is usually nothing to set up.

An image can only read and write types by reflection, as Jackson does, if it was told of them when it was
built. So while Spring prepares the build, the starter finds what your state machines save and registers it:
states, events and tasks, whatever is in them, and everything a sealed type permits.

## Say what your beans are

The starter goes by the types your beans are declared to be, because nothing is running yet:

```java
@Bean
StateMachine<State, Command, Event> purchases(Pawl pawl, PurchaseTasks tasks) {
```

| It needs | It finds them in |
|---|---|
| States and events | A `StateMachine<State, Command, Event>` bean, or a `Projection` or `Decider` bean |
| Tasks | The state, if it is a `SmartState`; or a `TaskHandler` or `Decider` bean |

So declare a bean as `StateMachine<State, Command, Event>` and not as `StateMachine<?, ?, ?>`, and give your
task handler's class its types, as in `class PurchaseTasks implements TaskHandler<Task, Command>`.

## What it cannot find

Register these yourself, with Spring's `@RegisterReflectionForBinding` on a configuration class:

- types that are saved but only named inside a method, because the state machine is not a bean, for one;
- the subtypes of an interface that is not sealed.

A type that was missed fails the first time it is saved or read. GraalVM's message names it: `Record
components not available for record class …`.

These are for formats that use reflection, as JSON with Jackson does. Another format may need something else.

## Settled when it is built

Spring decides which beans there are when the image is built. For Pawl that is whether there is a backend on
Postgres, and whether [traces are linked](observability.md#separate-traces-linked). `pawl.poll-interval` is
still read when the application starts.

The tables are made when it starts, as always. [Migratory](https://jwcarman.org/migratory/) puts their
changelog in the image.

## Starting fast

Set `spring.liquibase.analytics-enabled=false`. Liquibase otherwise contacts its maker's analytics service
at startup, and for an image that can be most of the time it takes: pawl-example started in 0.39 seconds with
it and in 0.11 without.

## How it is tested

Every week, [pawl-example](https://github.com/jwcarman/pawl/tree/main/pawl-example) is built as an image. A
test then buys a chair from it, and kills it while the chair is being ordered. To do the same, with GraalVM
for Java 25 and Docker:

```bash
./mvnw -Pnative -pl pawl-example -am verify -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false
```

The `native` profile in its `pom.xml` is one to copy.
