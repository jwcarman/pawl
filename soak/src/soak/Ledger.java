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
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import liquibase.command.CommandScope;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import org.jwcarman.pawl.mysql.MySqlStorage;
import org.jwcarman.pawl.postgres.PostgresStorage;
import org.jwcarman.pawl.store.Storage;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.support.JdbcTransactionManager;

/**
 * What really happened, written down apart from Pawl and in transactions of its own, to hold Pawl's
 * account against.
 */
final class Ledger implements AutoCloseable {

  static final String MACHINE = "errands";

  final HikariDataSource pool;
  final JdbcClient jdbc;
  private final boolean mysql;

  Ledger(String url, int connections) {
    this.pool = pool(url, connections);
    this.jdbc = JdbcClient.create(pool);
    this.mysql = mysql(url);
  }

  static boolean mysql(String url) {
    return url.startsWith("jdbc:mysql:");
  }

  /** Where the state machines are kept, in whichever database the soak is of. */
  static Storage storage(String url, HikariDataSource pool) {
    var manager = new JdbcTransactionManager(pool);
    return mysql(url) ? new MySqlStorage(pool, manager) : new PostgresStorage(pool, manager);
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
          .addArgumentValue("changelogFile", "org/jwcarman/pawl/" + (mysql ? "mysql" : "postgres") + "/db/changelog.xml")
          .addArgumentValue("database", database)
          .execute();
    }
    String text = mysql ? "varchar(200)" : "text";
    String time = mysql ? "datetime(6)" : "timestamptz";
    for (String table :
        new String[] {
          "soak_instance (id $text primary key)",
          "soak_note (instance $text, n int, primary key (instance, n))",
          "soak_question (task $text primary key, instance $text, asked $time)",
          "soak_attempt (instance $text, task $text, attempt int, worker text, at $time,"
              + " primary key (task, attempt))",
          "soak_abandon (instance $text, at $time)",
          "soak_problem (at $time, instance text, what text)"
        }) {
      jdbc.sql("create table " + table.replace("$text", text).replace("$time", time)).update();
    }
    jdbc.sql("create index soak_attempt_instance on soak_attempt (instance)").update();
    jdbc.sql("create index soak_abandon_instance on soak_abandon (instance)").update();
    jdbc.sql("create index soak_question_asked on soak_question (asked)").update();
  }

  /** Nothing if there is one with the same key. */
  private int insertNew(String into, Object... params) {
    return jdbc.sql(
            mysql
                ? "insert ignore into " + into
                : "insert into " + into + " on conflict do nothing")
        .params(params)
        .update();
  }

  void attempted(String instance, String task, int attempt, String worker) {
    int fresh =
        insertNew("soak_attempt values (?, ?, ?, ?, ?)", instance, task, attempt, worker, now());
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
    insertNew("soak_question values (?, ?, ?)", task, instance, now());
  }

  void problem(String instance, String what) {
    jdbc.sql("insert into soak_problem values (?, ?, ?)").params(now(), instance, what).update();
  }

  Object now() {
    return time(Instant.now(Clock.systemUTC()));
  }

  /** MySQL's times have no zone, so they are all UTC. */
  Object time(Instant at) {
    return mysql ? LocalDateTime.ofInstant(at, ZoneOffset.UTC) : at.atOffset(ZoneOffset.UTC);
  }

  Instant time(ResultSet row, int column) throws SQLException {
    return mysql
        ? row.getObject(column, LocalDateTime.class).toInstant(ZoneOffset.UTC)
        : row.getTimestamp(column).toInstant();
  }

  /** How much is in the database, for the log. */
  String size() {
    String tasks = "select count(*) from pawl_task";
    return "tasks="
        + jdbc.sql(tasks).query(Long.class).single()
        + " overdue="
        + jdbc.sql(tasks + " where actionable_at < ?")
            .param(time(Instant.now().minusSeconds(30)))
            .query(Long.class)
            .single()
        + (mysql
            ? ""
            : jdbc.sql(
                    "select ' connections=' || (select count(*) from pg_stat_activity)"
                        + " || ' mb=' || pg_database_size(current_database()) / 1000000")
                .query(String.class)
                .single());
  }

  @Override
  public void close() {
    pool.close();
  }
}
