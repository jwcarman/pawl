/*
 * Copyright © 2026 James Carman
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package soak;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.Recorded;
import org.jwcarman.pawl.ReplyOutcome;
import org.jwcarman.pawl.TellOutcome;
import org.jwcarman.pawl.TestableStateMachine;
import org.jwcarman.pawl.postgres.PostgresStorage;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import soak.Errands.Command;
import soak.Errands.Errand;
import soak.Errands.Event;
import soak.Errands.Kind;
import soak.Errands.Task;

/**
 * Starts instances, answers and cancels them, and checks each one once it should be over. {@code
 * Driver url seconds perSecond}. Prints a line of numbers every 30 seconds, and exits with 0 only if
 * nothing was ever wrong.
 */
final class Driver {

  /** More than any errand needs, whatever is killed meanwhile. */
  private static final Duration PATIENCE = Duration.ofMinutes(6);

  /** Long enough for any attempt still running to have answered. */
  private static final Duration CALM = Duration.ofSeconds(10);

  private static final int NOTES = 20;

  /** What the driver knows of an instance that nobody else could tell it. */
  private static final class Watched {
    final String id;
    final Kind kind;
    final Instant started = Instant.now();
    final Set<Integer> notesAccepted = ConcurrentHashMap.newKeySet();
    volatile Instant due;
    volatile boolean told;
    volatile boolean startAccepted;
    volatile ReplyOutcome<Errand, Event> reply;
    volatile boolean replyUnsure;
    /** Whether a reply failed, so that nobody was told what became of it. */
    volatile boolean replyInDoubt;
    volatile Instant quietSince;

    Watched(String id, Kind kind) {
      this.id = id;
      this.kind = kind;
    }
  }

  private final Ledger ledger;
  private final JdbcClient jdbc;
  private final TransactionTemplate transactions;
  private final TestableStateMachine<Errand, Command, Event> machine;
  private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
  private final Map<String, Watched> open = new ConcurrentHashMap<>();
  private final ConcurrentLinkedQueue<Long> lateness = new ConcurrentLinkedQueue<>();
  private final ConcurrentLinkedQueue<Long> tells = new ConcurrentLinkedQueue<>();
  private final AtomicLong checked = new AtomicLong();
  private final AtomicLong problems = new AtomicLong();
  private final AtomicLong refused = new AtomicLong();
  private final Map<String, AtomicLong> outcomes = new ConcurrentHashMap<>();
  private final List<Instant> outages = Collections.synchronizedList(new ArrayList<>());
  private volatile boolean finished;

  private Driver(String url, Telemetry telemetry) throws Exception {
    this.ledger = new Ledger(url, 10);
    ledger.create();
    var pool = Ledger.pool(url, 30);
    this.jdbc = JdbcClient.create(pool);
    var manager = new JdbcTransactionManager(pool);
    this.transactions = new TransactionTemplate(manager);
    var pawl = Pawl.on(new PostgresStorage(pool, manager), Worker.JSON)
            .observations(telemetry.registry())
            .testable();
    this.machine = TestableStateMachine.of(Worker.builder(pawl, new Worker(ledger, "driver"), 1).start());
  }

  public static void main(String[] args) throws Exception {
    var telemetry = Telemetry.of("driver");
    var driver = new Driver(args[0], telemetry);
    System.out.println("ready");
    long problems = driver.run(Long.parseLong(args[1]), Integer.parseInt(args[2]));
    telemetry.close();
    System.exit(problems == 0 ? 0 : 1);
  }

  private long run(long seconds, int perSecond) throws Exception {
    Instant end = Instant.now().plusSeconds(seconds);
    threads.submit(() -> {
          watchForOutages();
          return null;
        });
    threads.submit(() -> {
          answerQuestions();
          return null;
        });
    var checking = threads.submit(() -> {
          check();
          return null;
        });
    Instant report = Instant.now().plusSeconds(30);
    long started = 0;
    long begin = System.nanoTime();
    while (Instant.now().isBefore(end)) {
      String id = "i" + ++started;
      threads.submit(() -> live(id));
      LockSupport.parkNanos(begin + started * 1_000_000_000L / perSecond - System.nanoTime());
      if (Instant.now().isAfter(report)) {
        report = report.plusSeconds(30);
        print(started);
      }
    }
    // Whatever is wrong with the last of them will have shown by then.
    Instant enough = Instant.now().plus(PATIENCE).plusSeconds(60);
    while (!open.isEmpty() && Instant.now().isBefore(enough)) {
      Thread.sleep(10_000);
      print(started);
    }
    finished = true;
    checking.get();
    checkEverything();
    print(started);
    return problems.get();
  }

  private void live(String id) {
    var random = ThreadLocalRandom.current();
    int luck = random.nextInt(100);
    Kind kind =
        luck < 40
            ? Kind.CHAIN
            : luck < 55
                ? Kind.TIMER
                : luck < 70
                    ? Kind.QUESTION
                    : luck < 80
                        ? Kind.NAG
                        : luck < 89 ? Kind.DOOMED : luck < 90 ? Kind.POISON : Kind.NOTES;
    var watched = new Watched(id, kind);
    watched.due = Instant.now().plusMillis(random.nextInt(1_000, 60_000));
    open.put(id, watched);
    try {
      watched.startAccepted = tellWith(
          "insert into soak_instance values (?)",
          List.of(id),
          id,
          new Command.Start(kind, watched.due),
          false) instanceof TellOutcome.Accepted;
      if (kind == Kind.NAG) {
        pause(random.nextInt(500, 5_000));
        cancel(id);
      } else if (kind == Kind.NOTES) {
        if (watched.startAccepted) {
          note(watched);
        }
        cancel(id);
      }
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
    } finally {
      watched.told = true;
    }
  }

  private static boolean accepted(ReplyOutcome<Errand, Event> outcome) {
    return outcome instanceof ReplyOutcome.Accepted;
  }

  /** Several threads at one instance. */
  private void note(Watched watched) throws InterruptedException {
    var pending = new ArrayList<Future<?>>();
    for (int n = 1; n <= NOTES; n++) {
      int number = n;
      pending.add(
          threads.submit(() -> {
            boolean rollBack = number % 7 == 0;
            TellOutcome<Errand, Event> outcome =
                tellWith(
                    "insert into soak_note values (?, ?)",
                    List.of(watched.id, number),
                    watched.id,
                    new Command.Note(number),
                    rollBack);
            if (outcome instanceof TellOutcome.Accepted && !rollBack) {
              watched.notesAccepted.add(number);
            }
          }));
    }
    for (var each : pending) {
      try {
        each.get();
      } catch (ExecutionException e) {
        problem(watched.id, "driver failed: " + e.getCause());
      }
    }
  }

  /** Told in a transaction that also writes a row of the driver's own. Null if nobody can say. */
  private TellOutcome<Errand, Event> tellWith(
      String sql, List<Object> params, String id, Command command, boolean rollBack) {
    long from = System.nanoTime();
    try {
      TellOutcome<Errand, Event> outcome =
          transactions.execute(status -> {
            jdbc.sql(sql).params(params).update();
            TellOutcome<Errand, Event> told = machine.tell(id, command);
            if (rollBack) {
              status.setRollbackOnly();
            }
            return told;
          });
      tells.add((System.nanoTime() - from) / 1_000);
      return outcome;
    } catch (RuntimeException e) {
      failed(id, e);
      return null;
    }
  }

  /** Repeated until somebody says it was heard. Harmless, as a second one is ignored. */
  private void cancel(String id) throws InterruptedException {
    while (!finished) {
      try {
        machine.tell(id, new Command.Cancel());
        return;
      } catch (RuntimeException e) {
        failed(id, e);
        pause(500);
      }
    }
  }

  /** Only a database that is away may make Pawl fail here. */
  private void failed(String id, RuntimeException e) {
    refused.incrementAndGet();
    Instant now = Instant.now();
    threads.submit(() -> {
      pause(5_000);
      if (!outageNear(now)) {
        problem(id, "with the database up: " + e);
      }
      return null;
    });
  }

  private void answerQuestions() throws InterruptedException {
    while (!finished) {
      try {
        record Question(String task, String instance) {}
        var questions =
            jdbc.sql(
                    "delete from soak_question where task in (select task from soak_question where"
                        + " asked < now() - interval '100 milliseconds' limit 100)"
                        + " returning task, instance")
                .query((row, n) -> new Question(row.getString(1), row.getString(2)))
                .list();
        for (Question question : questions) {
          Watched watched = open.get(question.instance());
          // One in six is never answered.
          if (watched != null && ThreadLocalRandom.current().nextInt(6) != 0) {
            threads.submit(() -> {
              pause(ThreadLocalRandom.current().nextInt(4_000));
              answer(watched, question.task());
              return null;
            });
          }
        }
      } catch (RuntimeException e) {
        failed("questions", e);
      }
      pause(200);
    }
  }

  private void answer(Watched watched, String task) {
    try {
      watched.replyUnsure = true;
      told(watched, machine.reply(watched.id, task, new Command.Answer("person")));
      ReplyOutcome<Errand, Event> again = machine.reply(watched.id, task, new Command.Answer("again"));
      watched.replyUnsure = false;
      if (accepted(again)) {
        problem(watched.id, "a second reply was accepted");
      }
    } catch (RuntimeException e) {
      watched.replyInDoubt = true;
      failed(watched.id, e);
    }
  }

  /** A task that is performed again asks again, so there can be several replies. One may be used. */
  private void told(Watched watched, ReplyOutcome<Errand, Event> outcome) {
    synchronized (watched) {
      if (accepted(watched.reply) && accepted(outcome)) {
        problem(watched.id, "two replies were accepted");
      }
      if (!accepted(watched.reply)) {
        watched.reply = outcome;
      }
    }
  }

  private void watchForOutages() throws InterruptedException {
    while (!finished) {
      try {
        ledger.jdbc.sql("select 1").query(Integer.class).single();
      } catch (RuntimeException _) {
        outages.add(Instant.now());
      }
      pause(250);
    }
  }

  private boolean outageNear(Instant when) {
    synchronized (outages) {
      return outages.stream()
          .anyMatch(at -> Duration.between(at, when).abs().compareTo(Duration.ofSeconds(20)) < 0);
    }
  }

  private void check() throws InterruptedException {
    while (!finished) {
      var pending = new ArrayList<Future<?>>();
      for (Watched watched : open.values()) {
        Instant now = Instant.now();
        boolean ripe =
            watched.quietSince == null
                ? watched.told && watched.started.plusSeconds(2).isBefore(now)
                    && (watched.kind != Kind.TIMER || watched.due.isBefore(now))
                : watched.quietSince.plus(CALM).isBefore(now);
        if (ripe) {
          pending.add(threads.submit(() -> look(watched)));
        }
      }
      for (var each : pending) {
        try {
          each.get();
        } catch (ExecutionException e) {
          problem("check", "driver failed: " + e.getCause());
        }
      }
      pause(2_000);
    }
  }

  private void look(Watched watched) {
    try {
      Errand errand = machine.state(watched.id);
      List<?> tasks = machine.openTasks(watched.id);
      boolean never = errand.kind() == null && !watched.startAccepted;
      if (watched.quietSince == null) {
        if ((errand.over() || never) && tasks.isEmpty()) {
          watched.quietSince = Instant.now();
        } else if (watched.started.plus(PATIENCE).isBefore(Instant.now())) {
          problem(watched.id, "stuck at " + errand + " with " + tasks);
          open.remove(watched.id);
        }
        return;
      }
      if (!tasks.isEmpty()) {
        problem(watched.id, "over, and yet has " + tasks);
      }
      verify(watched, errand, machine.history(watched.id));
      open.remove(watched.id);
      checked.incrementAndGet();
      for (String table : List.of("soak_attempt", "soak_abandon", "soak_question", "soak_note")) {
        jdbc.sql("delete from " + table + " where instance = ?").param(watched.id).update();
      }
    } catch (RuntimeException e) {
      failed(watched.id, e);
    }
  }

  private record Attempt(String task, int number, Instant at) {}

  private void verify(Watched watched, Errand errand, List<Recorded<Event>> history) {
    String id = watched.id;
    List<Event> events = history.stream().map(Recorded::event).toList();
    boolean row =
        jdbc.sql("select count(*) from soak_instance where id = ?")
                .param(id)
                .query(Integer.class)
                .single()
            == 1;
    expect(id, row != events.isEmpty(), "the caller's row and Pawl's disagree: row " + row, events);
    expect(id, row || !watched.startAccepted, "an accepted start was lost", events);
    if (events.isEmpty()) {
      return;
    }
    Errand replayed = Errands.RULES.initial();
    for (Event event : events) {
      replayed = Errands.RULES.apply(replayed, event);
    }
    expect(id, replayed.equals(errand), "the events lead to " + replayed + ", not " + errand, events);
    var attempts =
        jdbc.sql("select task, attempt, at from soak_attempt where instance = ? order by at")
            .param(id)
            .query((r, n) -> new Attempt(r.getString(1), r.getInt(2), r.getTimestamp(3).toInstant()))
            .list();
    List<Event> after = events.subList(1, events.size());
    expect(id, events.getFirst().equals(new Event.Started(watched.kind)), "a wrong start", events);
    switch (watched.kind) {
      case CHAIN -> {
        List<Integer> steps =
            after.stream()
                .map(e -> e instanceof Event.StepFinished(int step, _) ? step : -1)
                .toList();
        expect(id, steps.equals(List.of(1, 2, 3)), "not each step once and in order", events);
      }
      case TIMER -> {
        expect(id, after.equals(List.of(new Event.Rang())), "did not ring once", events);
        expect(id, history.getLast().at().compareTo(watched.due) >= 0, "rang early", events);
        if (!attempts.isEmpty()) {
          long late = Duration.between(watched.due, attempts.getFirst().at()).toMillis();
          lateness.add(late);
          expect(
              id,
              late < 15_000 || outageNear(watched.due),
              "rang " + late + " ms late",
              events);
        }
      }
      case QUESTION -> {
        expect(id, after.size() == 1, "not exactly one answer", events);
        boolean answered = after.contains(new Event.Answered("person"));
        boolean second = after.contains(new Event.Answered("again"));
        boolean expired = after.contains(new Event.GivenUp("Expired"));
        expect(id, answered || second || expired, "a wrong end", events);
        expect(id, !second || watched.replyUnsure, "a second reply was used", events);
        expect(id, !accepted(watched.reply) || answered, "an accepted reply was lost", events);
        expect(
            id,
            watched.reply == null || accepted(watched.reply) || !answered || watched.replyInDoubt,
            "an ignored reply was used",
            events);
      }
      case NAG -> {
        List<Event> ends = after.stream().filter(e -> !(e instanceof Event.Nagged)).toList();
        expect(id, ends.size() <= 2 && Set.copyOf(ends).size() == ends.size(), "twice", events);
        expect(
            id,
            Set.of(new Event.Cancelled(), new Event.Answered("attempt")).containsAll(ends),
            "a wrong end",
            events);
        expect(
            id,
            ends.isEmpty() || !after.subList(after.indexOf(ends.getFirst()), after.size())
                .contains(new Event.Nagged()),
            "nagged after it was over",
            events);
      }
      case DOOMED -> {
        expect(id, isGivenUpOnce(after), "not given up once", events);
        expect(id, attempts.size() <= 3, attempts.size() + " attempts", events);
      }
      case POISON -> {
        expect(id, isGivenUpOnce(after), "not given up once", events);
        var told =
            jdbc.sql("select at from soak_abandon where instance = ? order by at")
                .param(id)
                .query(Timestamp.class)
                .list()
                .stream()
                .map(Timestamp::toInstant)
                .toList();
        // Said when the last attempt fails, and again soon after, when that is presumed lost.
        for (int i = 2; i < told.size(); i++) {
          expect(
              id,
              Duration.between(told.get(i - 1), told.get(i)).toSeconds() >= 50
                  || outageNear(told.get(i - 1)),
              "abandoned again at once: " + told,
              events);
        }
      }
      case NOTES -> {
        List<Integer> noted = new ArrayList<>(errand.notes());
        Collections.sort(noted);
        var rows =
            jdbc.sql("select n from soak_note where instance = ? order by n")
                .param(id)
                .query(Integer.class)
                .list();
        expect(id, noted.equals(rows), "the caller's notes are " + rows, events);
        expect(
            id,
            new HashSet<>(noted).containsAll(watched.notesAccepted),
            "accepted " + watched.notesAccepted,
            events);
      }
    }
    String end = events.getLast() instanceof Event.GivenUp(var why) ? why : "done";
    outcomes.computeIfAbsent(watched.kind + "/" + end, k -> new AtomicLong()).incrementAndGet();
  }

  private static boolean isGivenUpOnce(List<Event> after) {
    return after.size() == 1 && after.getFirst() instanceof Event.GivenUp;
  }

  private void expect(String id, boolean right, String otherwise, List<Event> events) {
    if (!right) {
      problem(id, otherwise + "; " + events);
    }
  }

  private void problem(String id, String what) {
    problems.incrementAndGet();
    System.out.println("PROBLEM " + Instant.now() + " " + id + " " + what);
  }

  /** Whatever the checks of single instances cannot see. */
  private void checkEverything() {
    if (!open.isEmpty()) {
      problem("end", open.size() + " never checked");
    }
    for (var row :
        jdbc.sql("select at, instance, what from soak_problem").query().listOfRows()) {
      problem(String.valueOf(row.get("instance")), row.get("at") + " " + row.get("what"));
    }
    zero("tasks left", "select count(*) from pawl_task");
    zero(
        "instances only one of us knows",
        "select count(*) from pawl_instance p full join soak_instance s on s.id = p.instance_id"
            + " where s.id is null or p.instance_id is null");
    zero(
        "instances whose events do not add up",
        "select count(*) from pawl_instance p where events <> (select count(*) from pawl_event e"
            + " where e.state_machine = p.state_machine and e.instance_id = p.instance_id)");
  }

  private void zero(String what, String sql) {
    long count = jdbc.sql(sql).query(Long.class).single();
    if (count != 0) {
      problem("end", what + ": " + count);
    }
  }

  private void print(long started) {
    String database;
    try {
      database =
          jdbc.sql(
                  "select 'tasks=' || (select count(*) from pawl_task) || ' overdue=' || (select"
                      + " count(*) from pawl_task where actionable_at < now() - interval '30 s')"
                      + " || ' connections=' || (select count(*) from pg_stat_activity)"
                      + " || ' mb=' || pg_database_size(current_database()) / 1000000")
              .query(String.class)
              .single();
    } catch (RuntimeException _) {
      database = "database=away";
    }
    System.out.printf(
        "%s started=%d checked=%d open=%d problems=%d refused=%d %s late_ms=%s tell_us=%s %s%n",
        Instant.now(),
        started,
        checked.get(),
        open.size(),
        problems.get(),
        refused.get(),
        database,
        spread(lateness),
        spread(tells),
        outcomes);
  }

  /** Median, 99th percentile and worst since the last time. */
  private static String spread(ConcurrentLinkedQueue<Long> from) {
    List<Long> all = new ArrayList<>();
    for (Long next = from.poll(); next != null; next = from.poll()) {
      all.add(next);
    }
    if (all.isEmpty()) {
      return "-";
    }
    Collections.sort(all);
    return all.get(all.size() / 2) + "/" + all.get(all.size() * 99 / 100) + "/" + all.getLast();
  }

  private static void pause(long millis) throws InterruptedException {
    Thread.sleep(millis);
  }
}
