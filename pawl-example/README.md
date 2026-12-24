# Pawl example: buying a chair

Somebody asks for a chair. Their manager is asked by mail, and if the answer is yes, the chair is
ordered from a supplier that is slow and often down. The rules are in
[Purchases](src/main/java/org/jwcarman/pawl/example/Purchases.java), and what they ask for is done in
[PurchaseTasks](src/main/java/org/jwcarman/pawl/example/PurchaseTasks.java).

It needs JDK 25 and Docker. From the root of the repository:

```bash
./mvnw -q install -DskipTests
./mvnw -pl pawl-example spring-boot:run
```

Spring Boot starts the Postgres in `compose.yaml` and connects to it.

## Ask for a chair

```bash
curl -i localhost:8080/purchases -H 'Content-Type: application/json' \
  -d '{"name": "chair", "manager": "mo@example.com", "cents": 24000}'
```

The `Location` in the answer is the purchase. Look at it whenever you like, to see where it has got to
and everything that has happened:

```bash
curl localhost:8080/purchases/<id>
```

It is `Waiting`. Nothing is running while it waits: stop the application, start it again, and it is
still waiting.

## Answer the mail

No mail is sent. The application's log says what the manager would have read, with a `curl` command to
approve and one to deny. Run the first.

The log then shows the chair being ordered. The supplier takes five seconds, and fails half the time.
Pawl tries again after each failure, waiting longer each time.

## Kill it

Ask for another chair and approve it. While it says `Ordering a chair`, kill the application without
warning:

```bash
kill -9 $(lsof -ti tcp:8080 -sTCP:LISTEN)
```

Start it again. Within ten seconds the attempt that died is presumed lost and the chair is ordered.
The purchase ends up `Ordered`, once: every attempt gives the supplier the same idempotency key.
