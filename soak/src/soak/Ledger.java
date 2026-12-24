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

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import liquibase.command.CommandScope;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import org.springframework.jdbc.core.simple.JdbcClient;

/**
 * What really happened, written down apart from Pawl and in transactions of its own, to hold Pawl's
 * account against.
 */
final class Ledger implements AutoCloseable {

  static final String MACHINE = "errands";

  final HikariDataSource pool;
  final JdbcClient jdbc;

  Ledger(String url, int connections) {
    this.pool = pool(url, connections);
    this.jdbc = JdbcClient.create(pool);
  }

  static HikariDataSource pool(String url, int connections) {
    var config = new HikariConfig();
    config.setJdbcUrl(url);
    config.setUsername("soak");
    config.setPassword("soak");
    config.setMaximumPoolSize(connections);
    config.setConnectionTimeout(5_000);
    // A worker may be started while the database is away.
    config.setInitializationFailTimeout(-1);
    return new HikariDataSource(config);
  }

  void create() throws Exception {
    try (Connection connection = pool.getConnection()) {
      var database =
          DatabaseFactory.getInstance()
              .findCorrectDatabaseImplementation(new JdbcConnection(connection));
      new CommandScope("update")
          .addArgumentValue("changelogFile", "org/jwcarman/pawl/postgres/db/changelog.xml")
          .addArgumentValue("database", database)
          .execute();
    }
    for (String table :
        new String[] {
          "soak_instance (id text primary key)",
          "soak_note (instance text, n int, primary key (instance, n))",
          "soak_question (task text primary key, instance text, asked timestamptz)",
          "soak_attempt (instance text, task text, attempt int, worker text, at timestamptz,"
              + " primary key (task, attempt))",
          "soak_abandon (instance text, at timestamptz)",
          "soak_problem (at timestamptz, instance text, what text)"
        }) {
      jdbc.sql("create table " + table).update();
    }
    jdbc.sql("create index on soak_attempt (instance)").update();
    jdbc.sql("create index on soak_abandon (instance)").update();
    jdbc.sql("create index on soak_question (asked)").update();
  }

  void attempted(String instance, String task, int attempt, String worker) {
    int fresh =
        jdbc.sql("insert into soak_attempt values (?, ?, ?, ?, ?) on conflict do nothing")
            .params(instance, task, attempt, worker, now())
            .update();
    if (fresh == 0) {
      problem(instance, "attempt " + attempt + " of task " + task + " was made twice");
    }
  }

  /** How many times this instance's abandonment had been reported before. */
  int abandoned(String instance) {
    int before =
        jdbc.sql("select count(*) from soak_abandon where instance = ?")
            .param(instance)
            .query(Integer.class)
            .single();
    jdbc.sql("insert into soak_abandon values (?, ?)").params(instance, now()).update();
    return before;
  }

  void asked(String instance, String task) {
    jdbc.sql("insert into soak_question values (?, ?, ?) on conflict do nothing")
        .params(task, instance, now())
        .update();
  }

  void problem(String instance, String what) {
    jdbc.sql("insert into soak_problem values (?, ?, ?)").params(now(), instance, what).update();
  }

  static OffsetDateTime now() {
    return Instant.now(Clock.systemUTC()).atOffset(ZoneOffset.UTC);
  }

  @Override
  public void close() {
    pool.close();
  }
}
