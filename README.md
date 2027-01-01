<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo/lockup-dark.svg">
    <img alt="Pawl" src="docs/assets/logo/lockup.svg" width="300">
  </picture>
</h1>

[![CI](https://github.com/jwcarman/pawl/actions/workflows/maven.yml/badge.svg)](https://github.com/jwcarman/pawl/actions/workflows/maven.yml)
[![Maven Central](https://img.shields.io/maven-central/v/org.jwcarman.pawl/pawl-core)](https://central.sonatype.com/namespace/org.jwcarman.pawl)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)
[![Java](https://img.shields.io/badge/dynamic/xml?url=https://raw.githubusercontent.com/jwcarman/pawl/main/pom.xml&query=//*[local-name()='java.release']/text()&label=Java&color=orange)](https://github.com/jwcarman/pawl/blob/main/pom.xml)
[![CodeQL](https://github.com/jwcarman/pawl/actions/workflows/codeql.yml/badge.svg)](https://github.com/jwcarman/pawl/actions/workflows/codeql.yml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/jwcarman/pawl/badge)](https://scorecard.dev/viewer/?uri=github.com/jwcarman/pawl)

[![Maintainability Rating](https://sonarcloud.io/api/project_badges/measure?project=jwcarman_pawl&metric=sqale_rating)](https://sonarcloud.io/summary/new_code?id=jwcarman_pawl)
[![Reliability Rating](https://sonarcloud.io/api/project_badges/measure?project=jwcarman_pawl&metric=reliability_rating)](https://sonarcloud.io/summary/new_code?id=jwcarman_pawl)
[![Security Rating](https://sonarcloud.io/api/project_badges/measure?project=jwcarman_pawl&metric=security_rating)](https://sonarcloud.io/summary/new_code?id=jwcarman_pawl)
[![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=jwcarman_pawl&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=jwcarman_pawl)
[![Coverage](https://sonarcloud.io/api/project_badges/measure?project=jwcarman_pawl&metric=coverage)](https://sonarcloud.io/summary/new_code?id=jwcarman_pawl)

Durable state machines in the database your application already has.

You write the rules as plain functions: given a state and a command, what happened, and what needs
doing next. Pawl saves both together, then performs the tasks at least once each, through crashes,
retries, delays and people who take days to answer.

## Start

With Spring Boot, on Java 25 and Postgres 15 or later:

```xml
<dependency>
  <groupId>org.jwcarman.pawl</groupId>
  <artifactId>pawl-spring-boot-starter</artifactId>
  <version>0.4.0</version>
</dependency>
```

```java
@Bean
StateMachine<State, Command, Event> purchases(Pawl pawl, PurchaseTasks tasks) {
  return pawl.stateMachine("purchases")
      .smartStates(State.class, id -> new State.New())
      .tasks(tasks)
      .build();
}
```

```java
purchases.tell("p-1", new Command.RequestPurchase(chair));
```

If you have no Liquibase changelog of your own, set `spring.liquibase.enabled=false` as well. Pawl's tables are
still created.

[Getting Started](https://jwcarman.org/pawl/guides/getting-started/) builds that purchase approval from the
rules up, with and without Spring Boot. [pawl-example](pawl-example) is the same thing as an application you
can run, and kill.

- [Is Pawl a good fit?](https://jwcarman.org/pawl/guides/choosing/)
- [Documentation](https://jwcarman.org/pawl/)
- [API documentation](https://jwcarman.org/pawl/api/latest/)

> **Pawl is young.** Until 1.0, a new minor version may change the API and the tables, and may not
> carry existing data along. The [changelog](CHANGELOG.md) says when.

| Module | What it is for |
|---|---|
| `pawl-core` | Writing and running state machines |
| `pawl-postgres` | Keeping them in Postgres |
| `pawl-spring-boot-starter` | All of that, set up in a Spring Boot application |
| `pawl-test` | Testing them without a database, and testing new backends |
| `pawl-bom` | One version for all of them |
| `pawl-example` | An application to try it with, which is not published |

Building it needs JDK 25, and Docker for the Postgres tests: `./mvnw verify`.

## Acknowledgements

Mutation testing runs on [PIT](https://pitest.org) with [Arcmutate](https://www.arcmutate.com),
which reports surviving mutants on every pull request. Arcmutate provides Pawl's licence free
of charge. Thank you.

## License

[Apache License 2.0](LICENSE)
