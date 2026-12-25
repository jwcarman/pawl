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
package org.jwcarman.pawl.mysql;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import liquibase.resource.DirectoryResourceAccessor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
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

class MySqlStorageTest extends StoreContract {

  @Override
  protected Storage storage() {
    return Database.storage(Database.shared());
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
    var elsewhere = new JdbcTransactionManager(new DelegatingDataSource(Database.shared()));
    Store store = new MySqlStorage(Database.shared(), elsewhere).open(name);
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
    var aware = new TransactionAwareDataSourceProxy(Database.shared());
    var manager = new JdbcTransactionManager(Database.shared());
    Store store = new MySqlStorage(aware, manager).open("aware-" + UUID.randomUUID());
    store.update("a", before -> adding("one"));
    assertThat(store.events("a", 0)).hasSize(1);
  }

  @Test
  void an_instance_says_when_it_was_made_and_last_changed() {
    String name = "dated-" + UUID.randomUUID();
    Store store = storage().open(name);
    store.update("a", before -> adding("one"));
    List<Instant> first = dates(name);
    assertThat(first)
        .allSatisfy(at -> assertThat(at).isCloseTo(Instant.now(), within(1, ChronoUnit.MINUTES)));
    store.update("a", before -> adding("two"));
    List<Instant> second = dates(name);
    assertThat(second.getFirst()).isEqualTo(first.getFirst());
    assertThat(second.getLast()).isAfter(first.getLast());
  }

  private static List<Instant> dates(String name) {
    return JdbcClient.create(Database.shared())
        .sql("SELECT created_at, updated_at FROM pawl_instance WHERE state_machine = ?")
        .param(name)
        .query((row, n) ->
            List.of(
                row.getObject("created_at", LocalDateTime.class).toInstant(ZoneOffset.UTC),
                row.getObject("updated_at", LocalDateTime.class).toInstant(ZoneOffset.UTC)))
        .single();
  }

  private static Change<String> adding(String body) {
    var event = new SavedEvent(Instant.EPOCH, body.getBytes(StandardCharsets.UTF_8));
    return new Change<>(
        body,
        Optional.of(
            new Change.Write(List.of(event), Optional.empty(), List.of(), Optional.empty())));
  }

  private static long rows(String name) {
    return JdbcClient.create(Database.shared())
        .sql("SELECT count(*) FROM pawl_instance WHERE state_machine = ?")
        .param(name)
        .query(Long.class)
        .single();
  }

  @Test
  void a_new_instance_that_nothing_happens_to_leaves_no_row() {
    String name = "nothing-" + UUID.randomUUID();
    Store store = storage().open(name);
    var nothing = new Change.Write(List.of(), Optional.empty(), List.of(), Optional.empty());
    store.update("a", before -> new Change<>("", Optional.empty()));
    store.update("a", before -> new Change<>("", Optional.of(nothing)));
    store.update("a", UUID.randomUUID(), (before, task) -> new Change<>("", Optional.empty()));
    assertThat(
            store.tryUpdate(
                "a", UUID.randomUUID(), (before, task) -> new Change<>("", Optional.empty())))
        .isPresent();
    assertThat(rows(name)).isZero();
  }

  @Test
  void ids_that_differ_only_in_case_accents_or_spaces_are_different_instances() {
    String name = "exact-" + UUID.randomUUID();
    Store store = storage().open(name);
    List<String> ids = List.of("resume", "Resume", "r\u00e9sum\u00e9", "resume ", "\ud83d\udc3e");
    ids.forEach(id -> store.update(id, before -> adding(id)));
    assertThat(rows(name)).isEqualTo(ids.size());
    assertThat(ids).allSatisfy(id -> assertThat(store.load(id).events()).isEqualTo(1));
  }

  @Test
  void a_change_that_has_run_does_not_run_again_from_another_place(@TempDir Path elsewhere)
      throws Exception {
    String changes = "org/jwcarman/pawl/mysql/db/changes/0001-create-tables.xml";
    List<String> before = filesRun();
    assertThat(before).isNotEmpty().containsOnly(changes);
    try (InputStream file = getClass().getClassLoader().getResourceAsStream(changes)) {
      Files.copy(file, elsewhere.resolve("moved.xml"));
    }
    Database.migrate("moved.xml", new DirectoryResourceAccessor(elsewhere));
    assertThat(filesRun()).isEqualTo(before);
  }

  private static List<String> filesRun() {
    return JdbcClient.create(Database.shared())
        .sql("SELECT filename FROM DATABASECHANGELOG WHERE author = 'pawl'")
        .query(String.class)
        .list();
  }
}
