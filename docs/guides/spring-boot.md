---
description: The Pawl starter for Spring Boot, what it sets up, and how to declare a state machine as a bean.
---
# Spring Boot

Add the starter and your Postgres driver:

```xml
<dependency>
  <groupId>org.jwcarman.pawl</groupId>
  <artifactId>pawl-spring-boot-starter</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
<dependency>
  <groupId>org.postgresql</groupId>
  <artifactId>postgresql</artifactId>
  <scope>runtime</scope>
</dependency>
```

Then declare each state machine as a bean, made from the `Pawl` the starter provides:

```java
@Configuration
class PurchaseConfiguration {

  @Bean
  StateMachine<State, Command, Event> purchases(
      Pawl pawl, Mail mail, Supplier supplier) {
    return pawl.stateMachine("purchases", new State.New())
        .performing(new PurchaseTasks(mail, supplier))
        .start();
  }
}
```

Inject `StateMachine<State, Command, Event>` wherever you need to tell it something. Spring starts it with
the application and closes it before the database.

!!! warning "If you have no Liquibase changelog of your own"

    Set `spring.liquibase.enabled=false`. The starter brings Liquibase to create Pawl's tables, and
    Spring Boot will not start with Liquibase until it finds `db/changelog/db.changelog-master.yaml`.
    Pawl's tables are still created with it off.

## What you get

- A `Pawl` on your `DataSource` and transaction manager, so `tell` joins your `@Transactional` methods.
- [Its tables](storage.md#the-tables), created when the application starts, by
  [Migratory](https://jwcarman.org/migratory/).
- Your `Clock` bean, if you have one. Otherwise it is the system clock.

| Property | Default | What it is |
|---|---|---|
| `pawl.poll-interval` | `1s` | How late a timer, a retry, or a task left by another server may be noticed |

## Changing it

Declare your own `Storage` bean to keep state machines somewhere else, or your own `Pawl` to settle
everything yourself. The starter then leaves that one to you.

Your application's `JsonMapper` is not used. A setting changed for a web API would otherwise change how
saved states are read. If you want your own, declare a `Pawl` and give it `json(mapper)`.

The same goes for [compressing or encrypting](storage.md#compressing-and-encrypting) what is saved. Take the
starter's `Storage`, so that your `Pawl` still keeps everything in your database:

```java
@Bean
Pawl pawl(Storage storage, EnvelopeCodec encryption) {
  return Pawl.on(storage)
      .transform(new GzipCodec())
      .transform(encryption);
}
```

A `Pawl` of your own does not read `pawl.poll-interval` or your `Clock` bean. Give it `pollEvery` and
`clock` if you need them.
