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

import java.util.Objects;
import javax.sql.DataSource;
import org.jwcarman.pawl.store.Storage;
import org.jwcarman.pawl.store.Store;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Keeps state machines in MySQL, beside the application's own tables.
 *
 * <p>The tables are made by the Liquibase changelog that {@code META-INF/migratory.properties}
 * names. Run it with Migratory, or as part of the application's own.
 *
 * <p>In a transaction of its own Pawl reads what is committed, and so holds fewer locks than at
 * MySQL's default isolation. In the caller's it works at whichever the caller chose.
 */
public final class MySqlStorage implements Storage {

  private final JdbcOperations operations;
  private final TransactionTemplate transactions;

  /**
   * @param transactions the application's own manager for {@code dataSource}, so a command can join
   *     the caller's transaction
   */
  public MySqlStorage(DataSource dataSource, PlatformTransactionManager transactions) {
    this.operations =
        new JdbcTemplate(Objects.requireNonNull(dataSource, "dataSource must not be null"));
    this.transactions =
        new TransactionTemplate(
            Objects.requireNonNull(transactions, "transactions must not be null"));
    this.transactions.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRED);
    this.transactions.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
  }

  @Override
  public Store open(String stateMachine) {
    return new MySqlStore(stateMachine, operations, transactions);
  }
}
