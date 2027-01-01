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

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.function.Supplier;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.jdbc.core.JdbcOperations;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/** The application's database, and its transactions. */
record Database(
    JdbcOperations operations,
    JdbcClient jdbc,
    TransactionTemplate transactions,
    OnlyPostgres onlyPostgres) {

  <R> R inTransaction(Supplier<R> work) {
    return transactions.execute(status -> work.get());
  }

  /** As {@link #inTransaction}, for what must not wait on a commit that is not its own. */
  <R> R inOwnTransaction(Supplier<R> work) {
    requireNoCaller();
    return inTransaction(() -> {
      requireTransaction();
      return work.get();
    });
  }

  void requireNoCaller() {
    if (TransactionSynchronizationManager.isActualTransactionActive()) {
      throw new IllegalStateException("tasks cannot be performed inside a caller's transaction");
    }
  }

  /** Without one, each statement would commit alone and a lock would be let go at once. */
  void requireTransaction() {
    if (Boolean.TRUE.equals(operations.execute(this::commitsAlone))) {
      throw new IllegalStateException(
          "there is no transaction here: the transaction manager given to PostgresBackend may not be"
              + " the one for its DataSource");
    }
  }

  private boolean commitsAlone(Connection connection) throws SQLException {
    onlyPostgres.require(connection);
    return connection.getAutoCommit();
  }

  /** Or what was read is not what is there now, and somebody else's change would be lost. */
  static void requireOne(int rows, String what) {
    if (rows != 1) {
      throw new OptimisticLockingFailureException(what + " moved on");
    }
  }

  static OffsetDateTime utc(Instant instant) {
    return instant.atOffset(ZoneOffset.UTC);
  }

  static Instant instant(ResultSet row, String column) throws SQLException {
    return row.getObject(column, OffsetDateTime.class).toInstant();
  }
}
