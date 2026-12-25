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

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.jwcarman.pawl.Backing;
import org.jwcarman.pawl.store.Change;
import org.jwcarman.pawl.store.SavedEvent;
import org.jwcarman.pawl.store.Storage;
import org.jwcarman.pawl.store.Store;
import org.jwcarman.pawl.test.StoreContract;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.jdbc.support.JdbcTransactionManager;

class PostgresStorageTest extends StoreContract {

  @Override
  protected Storage storage() {
    return Backing.postgres();
  }

  @Test
  void a_change_that_changes_its_own_instance_fails_and_writes_nothing() {
    Store store = storage().open("nested-" + UUID.randomUUID());
    store.update("a", before -> adding("first"));
    assertThatThrownBy(() ->
            store.update(
                "a",
                before -> {
                  store.update("a", again -> adding("inner"));
                  return adding("outer");
                }))
        .isInstanceOf(OptimisticLockingFailureException.class);
    assertThat(store.events("a", 0)).hasSize(1);
  }

  /** As when an application has two databases, and mixes up what belongs to which. */
  @Test
  void a_transaction_manager_for_another_data_source_is_refused() {
    String name = "mixed-up-" + UUID.randomUUID();
    var elsewhere = new JdbcTransactionManager(new DelegatingDataSource(Backing.dataSource()));
    Store store = new PostgresStorage(Backing.dataSource(), elsewhere).open(name);
    assertThatIllegalStateException()
        .isThrownBy(() -> store.update("a", before -> adding("one")))
        .withMessageContaining("transaction manager");
    assertThatIllegalStateException()
        .isThrownBy(() -> store.tryUpdate("a", UUID.randomUUID(), (before, task) -> adding("one")))
        .withMessageContaining("transaction manager");
    assertThatIllegalStateException()
        .isThrownBy(() -> store.claim(Instant.EPOCH, 1))
        .withMessageContaining("transaction manager");
    assertThat(storage().open(name).events("a", 0)).isEmpty();
  }

  @Test
  void a_data_source_that_knows_about_transactions_will_do() {
    var aware = new TransactionAwareDataSourceProxy(Backing.dataSource());
    var manager = new JdbcTransactionManager(Backing.dataSource());
    Store store = new PostgresStorage(aware, manager).open("aware-" + UUID.randomUUID());
    store.update("a", before -> adding("one"));
    assertThat(store.events("a", 0)).hasSize(1);
  }

  @Test
  void an_instance_says_when_it_was_made_and_last_changed() {
    String name = "dated-" + UUID.randomUUID();
    Store store = storage().open(name);
    store.update("a", before -> adding("one"));
    List<Instant> first = dates(name);
    assertThat(first.getFirst())
        .isEqualTo(first.getLast())
        .isCloseTo(Instant.now(), within(1, ChronoUnit.MINUTES));
    store.update("a", before -> adding("two"));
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

  private static Change<String> adding(String body) {
    var event = new SavedEvent(Instant.EPOCH, body.getBytes(StandardCharsets.UTF_8));
    return new Change<>(
        body,
        Optional.of(
            new Change.Write(List.of(event), Optional.empty(), List.of(), Optional.empty())));
  }
}
