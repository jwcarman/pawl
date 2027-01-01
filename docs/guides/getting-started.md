---
description: Build a durable purchase approval with Pawl, from the rules to a running state machine.
---
# Getting Started

This page builds a purchase approval. Somebody asks for a chair, their manager is asked, and if the
answer is yes the chair is ordered. The manager may take a week, and the server may restart twice in
the meantime.

## Add the modules

Pawl needs Java 25 or later, and Postgres 15 or later to keep state machines in. It does not run on Java 17 or 21, or on
[any other database](storage.md#only-postgres). Import the BOM, so that the version is given once:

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

### With Spring Boot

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

The starter saves everything as JSON, and creates Pawl's three tables when the application starts.

!!! warning "If you have no Liquibase changelog of your own"

    Set `spring.liquibase.enabled=false`, or the application will not start.
    [Spring Boot](spring-boot.md) says why. Pawl's tables are still created.

### Without Spring Boot

```xml
<dependency>
  <groupId>org.jwcarman.pawl</groupId>
  <artifactId>pawl-postgres</artifactId>
</dependency>
<dependency>
  <groupId>org.jwcarman.codec</groupId>
  <artifactId>codec-jackson</artifactId>
  <version>0.12.0</version>
</dependency>
<dependency>
  <groupId>org.jwcarman.pawl</groupId>
  <artifactId>pawl-test</artifactId>
  <scope>test</scope>
</dependency>
```

`codec-jackson` saves everything as JSON, and has a version of its own.
[Something else](storage.md#something-other-than-json) can take its place.

Add your Postgres driver if you do not have it already. Pawl has three tables of its own, and
[Storage](storage.md#the-tables) says how to create them.

## Say what can happen

Three kinds of message, each a sealed interface of records. Each public type goes in a file of its own:

```java
import com.fasterxml.jackson.annotation.JsonTypeInfo;

public record Item(String name, String manager, int cents) {}

public sealed interface Command {
  record RequestPurchase(Item item) implements Command {}
  record Approve() implements Command {}
  record Deny(String reason) implements Command {}
  record RecordNoAnswer() implements Command {}
  record RecordOrder(String confirmation) implements Command {}
  record ReportProblem() implements Command {}
}

@JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
public sealed interface Event {
  record PurchaseRequested(Item item) implements Event {}
  record PurchaseApproved() implements Event {}
  record PurchaseDenied(String reason) implements Event {}
  record ItemOrdered(String confirmation) implements Event {}
  record ProblemReported() implements Event {}
}

@JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
public sealed interface Task {
  record AskManager(Item item) implements Task {}
  record OrderItem(Item item) implements Task {}
}
```

- A **command** asks for something. It is named as an instruction, and it may be ignored.
- An **event** is a fact. It is named in the past tense, and it is kept.
- A **task** is work in the outside world, such as sending mail or calling another service.

Events and tasks are saved as JSON. The annotation is Jackson's, and has each one saved with the name of
its record. Commands are not saved, so they do not need it.

## Write the rules

Each state is a record that knows two things. `decide` says what a command means here. `apply` says
which state an event leads to.

```java
import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.time.Instant;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.SmartState;

@JsonTypeInfo(use = JsonTypeInfo.Id.SIMPLE_NAME)
public sealed interface State extends SmartState<State, Command, Event, Task> {

  record New() implements State {
    @Override
    public Decision<Event, Task> decide(Command command, Instant now) {
      return command instanceof Command.RequestPurchase(Item item)
          ? happened(new Event.PurchaseRequested(item))
              .perform(new Task.AskManager(item))
          : ignore();
    }

    @Override
    public State apply(Event event) {
      return event instanceof Event.PurchaseRequested(Item item)
          ? new Waiting(item)
          : unexpected(event);
    }
  }

  record Waiting(Item item) implements State {
    @Override
    public Decision<Event, Task> decide(Command command, Instant now) {
      return switch (command) {
        case Command.Approve() ->
            happened(new Event.PurchaseApproved())
                .perform(new Task.OrderItem(item));
        case Command.Deny(String reason) ->
            happened(new Event.PurchaseDenied(reason));
        case Command.RecordNoAnswer() ->
            happened(new Event.PurchaseDenied("nobody answered"));
        case Command.ReportProblem() -> happened(new Event.ProblemReported());
        default -> ignore();
      };
    }

    @Override
    public State apply(Event event) {
      return switch (event) {
        case Event.PurchaseApproved() -> new Ordering(item);
        case Event.PurchaseDenied(String reason) -> new Denied(item, reason);
        case Event.ProblemReported() -> new NeedsAttention(item);
        default -> unexpected(event);
      };
    }
  }

  record Ordering(Item item) implements State {
    @Override
    public Decision<Event, Task> decide(Command command, Instant now) {
      return switch (command) {
        case Command.RecordOrder(String confirmation) ->
            happened(new Event.ItemOrdered(confirmation));
        case Command.ReportProblem() -> happened(new Event.ProblemReported());
        default -> ignore();
      };
    }

    @Override
    public State apply(Event event) {
      return switch (event) {
        case Event.ItemOrdered(String confirmation) ->
            new Ordered(item, confirmation);
        case Event.ProblemReported() -> new NeedsAttention(item);
        default -> unexpected(event);
      };
    }
  }

  record Ordered(Item item, String confirmation) implements State {}

  record Denied(Item item, String reason) implements State {}

  record NeedsAttention(Item item) implements State {}

  /** What a finished purchase does. */
  @Override
  default Decision<Event, Task> decide(Command command, Instant now) {
    return ignore();
  }

  @Override
  default State apply(Event event) {
    return unexpected(event);
  }

  default State unexpected(Event event) {
    // Their names, not what is in them: this may be logged.
    throw new IllegalStateException(
        event.getClass().getSimpleName()
            + " cannot happen in "
            + getClass().getSimpleName());
  }
}
```

There is no mail in it, no database and no clock. [Writing the Rules](writing-rules.md) explains why.

## Perform the tasks

The outside world here is a mail server and a supplier. These two interfaces are the application's own,
and neither is Pawl's or Java's:

```java
import java.io.IOException;

interface Mail {
  void askToApprove(String manager, Item item, String purchaseId, String taskId)
      throws IOException;
}

interface Supplier {
  String order(Item item, String idempotencyKey) throws IOException;
}
```

One class does all the work the rules can ask for:

```java
import java.io.IOException;
import java.time.Duration;
import java.util.Optional;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;

final class PurchaseTasks implements TaskHandler<Task, Command> {

  private final Mail mail;
  private final Supplier supplier;

  PurchaseTasks(Mail mail, Supplier supplier) {
    this.mail = mail;
    this.supplier = supplier;
  }

  @Override
  public TaskPolicy policyFor(Task task) {
    return switch (task) {
      // Three tries at sending the mail, and ten days for somebody to answer it.
      case Task.AskManager _ ->
          TaskPolicy.retrying(3).totalTimeout(Duration.ofDays(10));
      case Task.OrderItem _ -> TaskPolicy.retrying(5);
    };
  }

  @Override
  public TaskOutcome<Command> perform(Task task, TaskContext context)
      throws IOException {
    return switch (task) {
      case Task.AskManager(Item item) -> {
        mail.askToApprove(
            item.manager(), item, context.instanceId(), context.taskId());
        yield TaskOutcome.awaitReply();
      }
      case Task.OrderItem(Item item) ->
          TaskOutcome.tell(
              new Command.RecordOrder(supplier.order(item, context.taskId())));
    };
  }

  @Override
  public Optional<Command> onAbandoned(
      AbandonedTask<Task> abandoned, TaskContext context) {
    return Optional.of(
        switch (abandoned) {
          case AbandonedTask.Known<Task> known ->
              switch (known.task()) {
                case Task.AskManager _ -> new Command.RecordNoAnswer();
                case Task.OrderItem _ -> new Command.ReportProblem();
              };
          case AbandonedTask.Unreadable<Task> _ -> new Command.ReportProblem();
        });
  }
}
```

`awaitReply` says the question has been asked and the answer will come later. `tell` answers
straight away. [Tasks](tasks.md) covers the policies, and what it means for a task to be abandoned.

## Start it

`build` makes the state machine. Once the `Pawl` it was made from is started, its tasks are performed in the background,
including any left from before a restart.

### With Spring Boot

Declare the state machine as a bean, made from the `Pawl` that the starter provides:

```java
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.StateMachine;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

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

The function gives the state every purchase begins in. Its argument is the purchase's id, which this one does not need.

Each step offers only the next one, so your editor shows you what is missing. `smartStates` is for states that carry their
own rules, as these do. [Keeping them apart](writing-rules.md#rules-apart-from-the-states) takes two steps more.

The starter starts the `Pawl` once every bean is in place, and closes it when the application stops.

### Without Spring Boot

Tell `Pawl` where to keep state machines, and how to save them:

```java
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.postgres.PostgresBackend;
import tools.jackson.databind.json.JsonMapper;

var pawl =
    Pawl.on(
        new PostgresBackend(dataSource, transactionManager),
        new JacksonCodecFactory(new JsonMapper()));

var purchases =
    pawl.stateMachine("purchases")
        .smartStates(State.class, id -> new State.New())
        .tasks(new PurchaseTasks(mail, supplier))
        .build();

pawl.start();
```

`dataSource` is your own. `transactionManager` is the Spring transaction manager you already use with it. If you
have none, make one with `new JdbcTransactionManager(dataSource)`: Spring's JDBC module comes with
`pawl-postgres`. `JsonMapper` is Jackson 3's.

`start` covers every state machine made from that `Pawl`, before or after. Without it, commands are accepted and tasks
are saved, but this server performs none. Call `pawl.close()` when the application stops: it finishes what is running and
starts nothing more. That can take as long as the longest attempt timeout. If you cannot wait, `pawl.stop()` takes no more
tasks and returns at once, and the tasks not yet started stay saved for another server.

## Use it

```java
var chair = new Item("chair", "mo@example.com", 240_00);
purchases.tell("p-1", new Command.RequestPurchase(chair));

purchases.state("p-1");   // Waiting[item=Item[name=chair, …]]
purchases.history("p-1"); // PurchaseRequested, and when
```

`p-1` is your own id for this purchase. There is nothing to create first:
[an instance begins](writing-rules.md#where-an-instance-begins) with its first command. When the manager answers, pass the answer on with the two ids
the mail carried. [Replies](replies.md) shows how.

## Test it

```java
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.test.PawlFixture;
import tools.jackson.databind.json.JsonMapper;

class PurchaseTest {

  private static final Item CHAIR = new Item("chair", "mo@example.com", 240_00);

  private final PawlFixture<State, Command, Event> purchases =
      PawlFixture.with(new JacksonCodecFactory(new JsonMapper()))
          .running(pawl ->
              pawl.stateMachine("purchases")
                  .smartStates(State.class, id -> new State.New())
                  .tasks(
                      new PurchaseTasks(
                          (manager, item, purchaseId, taskId) -> {},
                          (item, idempotencyKey) -> "C-1"))
                  .build());

  @Test
  void an_approved_purchase_is_ordered() {
    purchases
        .given()
            .command(new Command.RequestPurchase(CHAIR))
            .timePasses(Duration.ofDays(3))
            .reply(new Command.Approve())
        .when()
            .timePasses(Duration.ZERO)
        .then()
            .expectState(new State.Ordered(CHAIR, "C-1"));
  }

  @Test
  void a_purchase_nobody_answers_is_denied() {
    purchases
        .given().command(new Command.RequestPurchase(CHAIR))
        .when().timePasses(Duration.ofDays(10))
        .then().expectState(new State.Denied(CHAIR, "nobody answered"));
  }
}
```

No database, and no waiting. See [Testing](testing.md).

## Run it

[pawl-example](https://github.com/jwcarman/pawl/tree/main/pawl-example) is this purchase approval as a
Spring Boot application. Ask for a chair, approve it with `curl`, and kill the server half way through to
see it carry on.
