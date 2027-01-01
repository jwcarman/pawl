---
description: The Pawl starter for Spring Boot, what it sets up, and how to declare a state machine as a bean.
---
# Spring Boot

Import the BOM, so that the version is given once:

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>org.jwcarman.pawl</groupId>
      <artifactId>pawl-bom</artifactId>
      <version>0.4.0</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>
```

Add the starter and your Postgres driver, and `pawl-test` for your tests:

```xml
<dependency>
  <groupId>org.jwcarman.pawl</groupId>
  <artifactId>pawl-spring-boot-starter</artifactId>
</dependency>
<dependency>
  <groupId>org.postgresql</groupId>
  <artifactId>postgresql</artifactId>
  <scope>runtime</scope>
</dependency>
<dependency>
  <groupId>org.jwcarman.pawl</groupId>
  <artifactId>pawl-test</artifactId>
  <scope>test</scope>
</dependency>
```

Then declare each state machine as a bean, made from the `Pawl` the starter provides:

```java
@Configuration
class PurchaseConfiguration {

  @Bean
  StateMachine<State, Command, Event> purchases(
      Pawl pawl, Mail mail, Supplier supplier) {
    return pawl.stateMachine("purchases")
        .smartStates(State.class, id -> new State.New())
        .tasks(new PurchaseTasks(mail, supplier))
        .build();
  }
}
```

Inject `StateMachine<State, Command, Event>` wherever you need to tell it something. Its tasks are performed from
when every bean is in place, which is before any `ApplicationRunner` runs, until the application begins to stop. Do not
call `pawl.start()` yourself.

!!! warning "If you have no Liquibase changelog of your own"

    Set `spring.liquibase.enabled=false`. The starter brings Liquibase to create Pawl's tables, and
    Spring Boot will not start with Liquibase until it finds `db/changelog/db.changelog-master.yaml`.
    Pawl's tables are still created with it off.

!!! tip "Turn off Liquibase's analytics"

    Unless told not to, Liquibase reports how it is used to its maker, and your application waits for that
    service whenever it starts. `spring.liquibase.analytics-enabled=false` turns it off, for Pawl's tables too.

## What you get

- A `Pawl` on your `DataSource` and transaction manager, so `tell` joins your `@Transactional` methods.
- [Its tables](storage.md#the-tables), created when the application starts, by
  [Migratory](https://jwcarman.org/migratory/).
- Your `CodecFactory` bean, to [save everything with](#how-it-is-saved).
- Your `Clock` bean, if you have one. Otherwise it is the system clock.
- Your `ObservationRegistry` bean, if you have one, for [metrics and traces](observability.md).

| Property | Default | What it is |
|---|---|---|
| `pawl.poll-interval` | `1s` | How late a delayed task, a retry, or a task left by another server may be noticed |
| `pawl.perform-tasks` | `true` | Whether this server performs tasks. One that does not only saves them, for [the others](storage.md#several-servers) |

## Changing it

Declare your own `Backend` bean for [snapshots](storage.md#snapshots) or [a new revision](changing.md#changing-the-rules):

```java
@Bean
@DependsOnDatabaseInitialization
PostgresBackend pawlBackend(
    DataSource dataSource, PlatformTransactionManager transactions) {
  return new PostgresBackend(dataSource, transactions)
      .revision("purchases", 2);
}
```

Or declare your own `Pawl` to settle everything yourself. The starter then leaves that one to you, except that it still
starts and closes it. You can have several, for two databases say: each is started. When the application stops,
they all stop taking tasks before the starter waits for any of them to finish.

That wait can be as long as the longest attempt timeout of a task that is running, and
`spring.lifecycle.timeout-per-shutdown-phase` does not shorten it. If whatever runs your application kills it after a
while, allow more than that. A task that is cut off is not lost: its attempt counts as failed, and it is
tried again if its policy allows another.

### How it is saved

Everything is saved with your application's `CodecFactory` bean. The starter brings
[Codec](https://jwcarman.org/codec/)'s own, which provides one that writes JSON with your application's
`JsonMapper`. Set Codec up for another format, or declare a `CodecFactory` of your own, and Pawl uses that.

!!! warning "Settle this before saving anything"

    What was saved with one factory may not be readable with another. Adding Fory for a cache, say, can change
    that bean for the whole application, and a setting changed for a web API changes its `JsonMapper`. To keep
    Pawl out of that, declare your own `Pawl` with a factory of its own.

### Compressing and encrypting

To encrypt what Pawl saves, declare a bean that does it:

```java
@Bean
BoundCodecFactory<Saved, byte[]> pawlEncryption(DataKeyProvider keys) {
  return EnvelopeCodec.builder(keys).buildBoundFactory(Saved::toBytes);
}
```

It has to take a `Saved`, so a `BoundCodecFactory<Object, byte[]>` does too. If you have such beans but none that can
encrypt for Pawl, that is logged as a warning when the application starts. If you have several that can, it does not
start, unless one is `@Primary`.

To compress, add a `CodecFactoryCustomizer`, which adjusts the `CodecFactory` that Codec provides:

```java
@Bean
CodecFactoryCustomizer compressed() {
  return codecs -> codecs.andThen(new GzipCodec());
}
```

That applies to everything using the `CodecFactory`, caches included. To compress only what Pawl saves, declare your
own `Pawl`. Take the starter's `Backend`, so that it still keeps everything in your database:

```java
@Bean
Pawl pawl(
    Backend backend,
    CodecFactory codecs,
    BoundCodecFactory<Saved, byte[]> encryption) {
  return Pawl.on(backend, codecs.andThen(new GzipCodec()))
      .encryption(encryption);
}
```

A `Pawl` of your own uses no beans but those you give it, and not `pawl.poll-interval`. Give it `pollEvery`, `clock` and
`observations` if you need them. [Storage](storage.md#compressing-and-encrypting) has more on what is and is not encrypted.
