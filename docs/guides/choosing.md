---
description: When Pawl is a good fit, when it is not, and how it differs from Temporal, DBOS, Spring Statemachine and job libraries.
---
# Is Pawl a Good Fit?

Pawl is for a process that has states you can name, lasts longer than a request, and does work in the outside
world on the way: an order, an approval, a subscription.

It suits you if

- you already have Postgres, and want nothing else to run;
- a step must be saved in the same transaction as your own tables;
- people or other systems answer in their own time;
- you want to see what happened to each one, and to test the rules without a database.

Look elsewhere if

- you are not on Java 25 and Postgres 15 or later;
- the process is one long list of steps, which reads better as ordinary code than as states;
- you need a dashboard, or workflows in several languages;
- all you need is to run a job later;
- you need an API that will not change. Pawl is young, and [says so](../index.md).

## Compared with others

This is how each project described itself in December 2026.

| | How you write a process | What runs it |
|---|---|---|
| **Pawl** | states, commands and events | a library, on your Postgres |
| [Temporal](https://docs.temporal.io/temporal) | ordinary code, replayed to recover | a separate service with its own database, or their cloud |
| [DBOS Transact](https://docs.dbos.dev/architecture) | ordinary code, each step's result saved | a library, on Postgres |
| [Spring Statemachine](https://github.com/spring-projects/spring-statemachine) | states, transitions and actions | a library, with several stores |
| [JobRunr](https://www.jobrunr.io/en/documentation/), [db-scheduler](https://github.com/kagkarlsson/db-scheduler) | single jobs | a library, on your database |

**Temporal** does much more than Pawl: several languages, a web interface, and signals and queries for running
workflows. In return there is a service to run or pay for, and your workflow's state is kept there and not
beside your own tables.

**DBOS Transact** is the closest in spirit, as a library that needs only Postgres. Choose between them by how you
think of the process: as code that runs from top to bottom, or as states that commands move between. When
several servers share the work, it recovers a lost server's workflows through its Conductor service or by
steps of your own. In Pawl, any server picks up what another left behind.

**Spring Statemachine** has a richer model, with nested states, regions and guards. It saves where a machine is,
but we found nothing in its documentation about retrying an action that a crash cut short. It is also
[no longer maintained as open source](https://spring.io/blog/2025/04/21/spring-cloud-data-flow-commercial):
4.0 was the last open version, and later ones are only for Tanzu Spring's paying customers.

**Job libraries** retry work and run it later, as Pawl's tasks do. If your process is one job, use one of them.
They leave what the job means to you: which state things are in, and what may happen next.
