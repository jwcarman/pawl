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

import java.util.Objects;
import javax.sql.DataSource;
import org.jwcarman.pawl.store.Storage;
import org.jwcarman.pawl.store.Store;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Keeps state machines in Postgres, beside the application's own tables.
 *
 * <p>The tables are made by the Liquibase changelog that {@code META-INF/migratory.properties}
 * names. Run it with Migratory, or as part of the application's own.
 *
 * <p>Needs PostgreSQL itself, 15 or later. A database that only speaks its language, such as
 * CockroachDB or YugabyteDB, is refused with an {@link IllegalStateException} the first time it is
 * used to change an instance or to look for tasks.
 */
public final class PostgresStorage implements Storage {

  private final JdbcOperations operations;
  private final JdbcClient jdbc;
  private final TransactionTemplate transactions;
  private final OnlyPostgres onlyPostgres = new OnlyPostgres();

  /**
   * @param transactions the application's own manager for {@code dataSource}, so a command can join
   *     the caller's transaction
   */
  public PostgresStorage(DataSource dataSource, PlatformTransactionManager transactions) {
    this.operations =
        new JdbcTemplate(Objects.requireNonNull(dataSource, "dataSource must not be null"));
    this.jdbc = JdbcClient.create(operations);
    this.transactions =
        new TransactionTemplate(
            Objects.requireNonNull(transactions, "transactions must not be null"));
    this.transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
  }

  @Override
  public Store open(String stateMachine) {
    return new PostgresStore(stateMachine, operations, jdbc, transactions, onlyPostgres);
  }
}
