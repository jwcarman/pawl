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

import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.SQLException;
import liquibase.Contexts;
import liquibase.Liquibase;
import liquibase.database.jvm.JdbcConnection;
import liquibase.exception.LiquibaseException;
import liquibase.resource.ClassLoaderResourceAccessor;
import liquibase.resource.ResourceAccessor;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.testcontainers.mysql.MySQLContainer;

/** One MySQL for every test here, with Pawl's tables in it. */
final class Database {

  private static final MySQLContainer MYSQL = new MySQLContainer("mysql:8.4");

  private static HikariDataSource shared;

  private Database() {}

  static synchronized HikariDataSource shared() {
    if (shared == null) {
      MYSQL.start();
      shared = pool("");
      migrate("org/jwcarman/pawl/mysql/db/changelog.xml", new ClassLoaderResourceAccessor());
    }
    return shared;
  }

  /** Connections of their own to the same database, with these settings of the driver's. */
  static HikariDataSource with(String settings) {
    shared();
    return pool("?" + settings);
  }

  private static HikariDataSource pool(String settings) {
    var pool = new HikariDataSource();
    pool.setJdbcUrl(MYSQL.getJdbcUrl() + settings);
    pool.setUsername(MYSQL.getUsername());
    pool.setPassword(MYSQL.getPassword());
    pool.setMaximumPoolSize(20);
    return pool;
  }

  static void migrate(String changelog, ResourceAccessor files) {
    try (Connection connection = shared.getConnection();
        var liquibase = new Liquibase(changelog, files, new JdbcConnection(connection))) {
      liquibase.update(new Contexts());
    } catch (SQLException | LiquibaseException e) {
      throw new IllegalStateException(e);
    }
  }

  static MySqlStorage storage(HikariDataSource pool) {
    return new MySqlStorage(pool, new JdbcTransactionManager(pool));
  }
}
