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
package org.jwcarman.pawl.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.jwcarman.codec.Codec;
import org.jwcarman.pawl.Backing;
import org.jwcarman.pawl.Backoff;
import org.jwcarman.pawl.Projection;
import org.jwcarman.pawl.store.Backend;
import org.jwcarman.pawl.store.EventStore;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.TaskStore;
import org.jwcarman.pawl.test.BackendContract;
import org.slf4j.LoggerFactory;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class PostgresBackendTest extends BackendContract {

  @Override
  protected Backend backend() {
    return Backing.postgres();
  }

  private static final Codec<String> TEXT =
      new Codec<>() {
        @Override
        public byte[] encode(String value) {
          return value.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public String decode(byte[] bytes) {
          return new String(bytes, StandardCharsets.UTF_8);
        }
      };

  private static EventStore<String, String> eventStore(Backend backend, String name) {
    return backend.eventStore(name, Projection.of(id -> "", String::concat), _ -> TEXT, _ -> TEXT);
  }

  private static void append(Backend backend, String name, String event) {
    EventStore<String, String> store = eventStore(backend, name);
    inTransaction(
        backend,
        () -> {
          store.append(store.lock("a"), List.of(event), Instant.EPOCH);
        });
  }

  private static void inTransaction(Backend backend, Runnable work) {
    backend.inTransaction(() -> {
      work.run();
      return null;
    });
  }

  @Test
  void a_step_inside_a_step_on_the_same_instance_fails_and_writes_nothing() {
    String name = "nested-" + UUID.randomUUID();
    EventStore<String, String> store = eventStore(backend(), name);
    append(backend(), name, "first");
    Runnable nested =
        () -> {
          var before = store.lock("a");
          append(backend(), name, "inner");
          store.append(before, List.of("outer"), Instant.EPOCH);
        };
    assertThatThrownBy(() -> inTransaction(backend(), nested))
        .isInstanceOf(OptimisticLockingFailureException.class);
    assertThat(store.history("a")).hasSize(1);
  }

  /** As when an application has two databases, and mixes up what belongs to which. */
  @Test
  void a_transaction_manager_for_another_data_source_is_refused() {
    String name = "mixed-up-" + UUID.randomUUID();
    var elsewhere = new JdbcTransactionManager(new DelegatingDataSource(Backing.dataSource()));
    var mixedUp = new PostgresBackend(Backing.dataSource(), elsewhere);
    EventStore<String, String> store = eventStore(mixedUp, name);
    TaskStore tasks = mixedUp.taskStore(name);
    assertThatIllegalStateException()
        .isThrownBy(() -> append(mixedUp, name, "one"))
        .withMessageContaining("transaction manager");
    assertThatIllegalStateException()
        .isThrownBy(() -> mixedUp.inTransaction(() -> store.tryLock("a")))
        .withMessageContaining("transaction manager");
    assertThatIllegalStateException()
        .isThrownBy(() -> tasks.claim(Instant.EPOCH, 1))
        .withMessageContaining("transaction manager");
    assertThat(eventStore(backend(), name).history("a")).isEmpty();
  }

  @Test
  void settings_for_a_state_machine_that_is_not_there_are_complained_of() {
    var logger = (Logger) LoggerFactory.getLogger(PostgresBackend.class);
    var logged = new ListAppender<ILoggingEvent>();
    logged.start();
    logger.addAppender(logged);
    try {
      var backend =
          new PostgresBackend(
                  Backing.dataSource(), new JdbcTransactionManager(Backing.dataSource()))
              .revision("purchase", 2)
              .revision("orders", 2);
      eventStore(backend, "purchases");
      eventStore(backend, "orders");
      backend.starting();
      backend.starting();
    } finally {
      logger.detachAppender(logged);
    }
    assertThat(logged.list)
        .extracting(ILoggingEvent::getFormattedMessage)
        .containsExactly(
            "there are snapshot settings for purchase, but no state machine of that name so far; there"
                + " are [orders, purchases]");
  }

  /** They all say their name is PostgreSQL. Only what {@code version()} returns gives them away. */
  @ParameterizedTest
  @CsvSource({
    "CockroachDB, CockroachDB CCL v24.1.0 (x86_64-pc-linux-gnu)",
    "YugabyteDB, PostgreSQL 11.2-YB-2024.1.0.0-b0 on x86_64-pc-linux-gnu"
  })
  void a_database_that_only_looks_like_postgres_is_refused(String product, String version)
      throws SQLException {
    String name = "impostor-" + UUID.randomUUID();
    DataSource impostor = saying(version);
    var backend = new PostgresBackend(impostor, new JdbcTransactionManager(impostor));
    EventStore<String, String> store = eventStore(backend, name);
    TaskStore tasks = backend.taskStore(name);
    assertRefused(product, () -> append(backend, name, "one"));
    assertRefused(product, () -> backend.inTransaction(() -> store.tryLock("a")));
    assertRefused(product, () -> tasks.claim(Instant.EPOCH, 1));
    assertThat(eventStore(backend(), name).history("a")).isEmpty();
  }

  private static void assertRefused(String product, ThrowingCallable use) {
    assertThatIllegalStateException().isThrownBy(use).withMessageEndingWith("is " + product);
  }

  /** The real database, with a function of its own found ahead of Postgres's. */
  private static DataSource saying(String version) throws SQLException {
    String schema = "impostor_" + UUID.randomUUID().toString().replace("-", "");
    var jdbc = JdbcClient.create(Backing.dataSource());
    jdbc.sql("CREATE SCHEMA " + schema).update();
    jdbc.sql(
            "CREATE FUNCTION %s.version() RETURNS text LANGUAGE sql AS $$ SELECT '%s' $$"
                .formatted(schema, version))
        .update();
    HikariDataSource real = Backing.dataSource().unwrap(HikariDataSource.class);
    var searchPath = new Properties();
    searchPath.setProperty("currentSchema", schema + ",pg_catalog,public");
    var impostor =
        new DriverManagerDataSource(real.getJdbcUrl(), real.getUsername(), real.getPassword());
    impostor.setConnectionProperties(searchPath);
    return impostor;
  }

  @Test
  void a_data_source_that_knows_about_transactions_will_do() {
    var aware = new TransactionAwareDataSourceProxy(Backing.dataSource());
    var manager = new JdbcTransactionManager(Backing.dataSource());
    String name = "aware-" + UUID.randomUUID();
    append(new PostgresBackend(aware, manager), name, "one");
    assertThat(eventStore(backend(), name).history("a")).hasSize(1);
  }

  @Nested
  class A_remembered_task {

    private final String name = "remembered-" + UUID.randomUUID();
    private final TaskStore store = backend().taskStore(name);

    private UUID remembered(String instanceId) {
      var task =
          new SavedTask(
              UUID.randomUUID(),
              instanceId,
              0,
              "private".getBytes(StandardCharsets.UTF_8),
              new SavedTask.Limits(1, Duration.ofMinutes(1), Backoff.fixed(Duration.ofSeconds(1))),
              Instant.EPOCH,
              Instant.EPOCH,
              Instant.EPOCH.plusSeconds(60),
              Optional.of("baggage: private"),
              new SavedTask.Progress(SavedTask.Status.AWAITING_REPLY, 1, Instant.EPOCH));
      inTransaction(
          backend(),
          () -> {
            store.add(List.of(task));
            store.save(task.over(SavedTask.Status.ANSWERED, Instant.EPOCH));
          });
      return task.id();
    }

    @Test
    void keeps_nothing_that_may_be_private() {
      UUID id = remembered("a");
      assertThat(
              JdbcClient.create(Backing.dataSource())
                  .sql("SELECT octet_length(body), trace_context FROM pawl_task WHERE id = ?")
                  .param(id)
                  .query()
                  .singleRow())
          .containsEntry("octet_length", 0)
          .containsEntry("trace_context", null);
    }

    @Test
    void is_left_to_whoever_is_already_forgetting_it() {
      UUID id = remembered("a");
      remembered("b");
      var rival = new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
      int forgotten =
          rival.execute(status -> {
            JdbcClient.create(Backing.dataSource())
                .sql("SELECT id FROM pawl_task WHERE id = ? FOR UPDATE")
                .param(id)
                .query(UUID.class)
                .single();
            return elsewhere(() -> store.forget(Instant.now(), 10));
          });
      assertThat(forgotten).isEqualTo(1);
      assertThat(store.find("a", id)).isPresent();
    }

    @Test
    void is_not_forgotten_inside_a_callers_transaction() {
      var caller = new TransactionTemplate(new JdbcTransactionManager(Backing.dataSource()));
      assertThatIllegalStateException()
          .isThrownBy(() -> caller.execute(status -> store.forget(Instant.EPOCH, 1)));
    }

    private static <R> R elsewhere(Supplier<R> work) {
      return CompletableFuture.supplyAsync(work).orTimeout(10, TimeUnit.SECONDS).join();
    }
  }

  @Test
  void an_instance_says_when_it_was_made_and_last_changed() {
    String name = "dated-" + UUID.randomUUID();
    append(backend(), name, "one");
    List<Instant> first = dates(name);
    assertThat(first.getFirst())
        .isEqualTo(first.getLast())
        .isCloseTo(Instant.now(), within(1, ChronoUnit.MINUTES));
    append(backend(), name, "two");
    List<Instant> second = dates(name);
    assertThat(second.getFirst()).isEqualTo(first.getFirst());
    assertThat(second.getLast()).isAfter(first.getLast());
  }

  private static List<Instant> dates(String name) {
    return JdbcClient.create(Backing.dataSource())
        .sql("SELECT created_at, updated_at FROM pawl_instance WHERE state_machine = ?")
        .param(name)
        .query((row, n) ->
            List.of(
                row.getTimestamp("created_at").toInstant(),
                row.getTimestamp("updated_at").toInstant()))
        .single();
  }
}
