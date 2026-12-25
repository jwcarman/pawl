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

Spring Boot starts what is in `compose.yaml` and connects to it: Postgres, and Grafana to see
[metrics and traces](#see-what-happened) in. Grafana's image is over 3 GB, so the first start takes a while.
It needs port 3000.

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

## See what happened

Open [Grafana](http://localhost:3000/explore), choose Tempo and TraceQL, and look for a purchase by its id:

```
{ span.pawl.instance.id = "<id>" }
```

There are two traces: the request that asked for the chair, and the one that approved it, which has a
link to the first. The second has every attempt at the order, including any made after you killed the application and started it
again. The attempt that died with it is missing, because it never got to report anything.

For metrics, choose Prometheus instead. This is how many attempts at each kind of task there were, and
what came of them:

```
sum by (pawl_task_type, pawl_outcome) (pawl_task_milliseconds_count)
```

## Run it as a native image

[The guide](https://jwcarman.org/pawl/guides/native-images/) shows how to build and test one.
