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
package org.jwcarman.pawl.jdbc;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import javax.sql.DataSource;
import org.h2.jdbcx.JdbcConnectionPool;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.jwcarman.pawl.Backoff;
import org.jwcarman.pawl.store.Change;
import org.jwcarman.pawl.store.SavedEvent;
import org.jwcarman.pawl.store.SavedInstance;
import org.jwcarman.pawl.store.SavedTask;
import org.jwcarman.pawl.store.Storage;
import org.jwcarman.pawl.store.Store;
import org.jwcarman.pawl.test.StoreContract;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class JdbcStoreTest extends StoreContract {

  private static final Instant NOON = Instant.parse("2026-01-01T12:00:00Z");

  private JdbcConnectionPool database;
  private TransactionTemplate caller;
  private Storage storage;

  @BeforeEach
  void start() {
    database =
        JdbcConnectionPool.create(
            "jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1;LOCK_TIMEOUT=10000", "", "");
    new JdbcTemplate(database).execute(H2Store.TABLES);
    caller = new TransactionTemplate(new JdbcTransactionManager(database));
    storage = storage(database, caller);
  }

  @AfterEach
  void shut_down() {
    new JdbcTemplate(database).execute("SHUTDOWN");
    database.dispose();
  }

  /** Every store of the same name is the same one, as they have to share their locks. */
  private static Storage storage(DataSource dataSource, TransactionTemplate transactions) {
    Map<String, Store> stores = new ConcurrentHashMap<>();
    var operations = new JdbcTemplate(dataSource);
    return name -> stores.computeIfAbsent(name, key -> new H2Store(key, operations, transactions));
  }

  @Override
  protected Storage storage() {
    return storage;
  }

  private static SavedTask task() {
    return new SavedTask(
        UUID.randomUUID(),
        0,
        new byte[] {1},
        new SavedTask.Limits(
            4,
            Duration.ofSeconds(1),
            new Backoff(Duration.ofSeconds(1), 2.0, Duration.ofSeconds(30))),
        NOON,
        NOON,
        NOON.plus(Duration.ofDays(1)),
        Optional.empty(),
        new SavedTask.Progress(SavedTask.Status.PENDING, 0, NOON));
  }

  private static Change<String> adding(String body, SavedTask... tasks) {
    var event = new SavedEvent(NOON, body.getBytes(StandardCharsets.UTF_8));
    return new Change<>(
        body,
        Optional.of(
            new Change.Write(List.of(event), Optional.empty(), List.of(tasks), Optional.empty())));
  }

  @Nested
  class When_what_was_read_is_no_longer_there {

    @Test
    void a_change_that_changes_its_own_instance_fails_and_writes_nothing() {
      Store store = storage.open("nested");
      store.update("a", before -> adding("first"));
      assertThatThrownBy(() ->
              store.update(
                  "a",
                  before -> {
                    store.update("a", again -> adding("inner"));
                    return adding("outer");
                  }))
          .isInstanceOf(OptimisticLockingFailureException.class)
          .hasMessage("nested/a moved on");
      assertThat(store.events("a", 0)).hasSize(1);
    }

    @Test
    void a_task_that_has_gone_cannot_be_settled() {
      Store store = storage.open("gone");
      SavedTask task = task();
      UUID id = task.id();
      store.update("a", before -> adding("first", task));
      var over =
          new Change.Write(
              List.of(), Optional.empty(), List.of(), Optional.of(new Change.Fate.Over()));
      assertThatThrownBy(() ->
              store.update(
                  "a",
                  id,
                  (before, open) -> {
                    JdbcClient.create(database).sql("DELETE FROM pawl_task").update();
                    return new Change<>("", Optional.of(over));
                  }))
          .isInstanceOf(OptimisticLockingFailureException.class)
          .hasMessage("gone/a moved on");
      assertThat(store.tasks("a")).as("the deletion was undone too").hasSize(1);
    }
  }

  @Nested
  class Inside_the_callers_transaction {

    private Store store;

    @BeforeEach
    void open() {
      store = storage.open("joined");
    }

    @Test
    void a_change_is_undone_with_the_callers_own() {
      caller.executeWithoutResult(status -> {
        store.update("a", before -> adding("one"));
        status.setRollbackOnly();
      });
      assertThat(store.load("a")).isEqualTo(SavedInstance.EMPTY);
      assertThat(store.events("a", 0)).isEmpty();
    }

    @Test
    void an_action_waits_for_the_commit() {
      List<String> ran = new ArrayList<>();
      caller.executeWithoutResult(status -> {
        store.afterCommit(() -> ran.add("after"));
        assertThat(ran).isEmpty();
      });
      assertThat(ran).containsExactly("after");
    }

    @Test
    void an_action_is_forgotten_if_there_is_no_commit() {
      List<String> ran = new ArrayList<>();
      caller.executeWithoutResult(status -> {
        store.afterCommit(() -> ran.add("after"));
        status.setRollbackOnly();
      });
      assertThat(ran).isEmpty();
    }

    @Test
    void tasks_cannot_be_performed() {
      caller.executeWithoutResult(status -> {
        assertThatIllegalStateException()
            .isThrownBy(() -> store.claim(NOON, 1))
            .withMessageContaining("caller's transaction");
        assertThatIllegalStateException()
            .isThrownBy(() -> store.spent(NOON, 0, 1))
            .withMessageContaining("caller's transaction");
      });
    }
  }

  @Nested
  class Given_a_data_source_and_a_transaction_manager {

    /** As when an application has two databases, and mixes up what belongs to which. */
    @Test
    void that_do_not_belong_together_it_refuses_to_change_anything() {
      var elsewhere = new JdbcTransactionManager(new DelegatingDataSource(database));
      Store store = storage(database, new TransactionTemplate(elsewhere)).open("mixed-up");
      UUID task = UUID.randomUUID();
      List.<Runnable>of(
              () -> store.update("a", before -> adding("one")),
              () -> store.update("a", task, (before, open) -> adding("one")),
              () -> store.tryUpdate("a", task, (before, open) -> adding("one")),
              () -> store.claim(NOON, 1))
          .forEach(change ->
              assertThatIllegalStateException()
                  .isThrownBy(change::run)
                  .withMessageContaining("transaction manager"));
      assertThat(store.events("a", 0)).isEmpty();
    }

    @Test
    void a_data_source_that_knows_about_transactions_will_do() {
      Store store = storage(new TransactionAwareDataSourceProxy(database), caller).open("aware");
      store.update("a", before -> adding("one"));
      assertThat(store.events("a", 0)).hasSize(1);
    }
  }
}
