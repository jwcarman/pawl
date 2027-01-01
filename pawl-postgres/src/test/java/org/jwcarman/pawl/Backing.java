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
package org.jwcarman.pawl;

import com.zaxxer.hikari.HikariDataSource;
import java.time.Clock;
import java.util.UUID;
import java.util.function.Function;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.jwcarman.codec.CodecFactory;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.mimeo.Mimeo;
import org.jwcarman.pawl.postgres.PostgresBackend;
import org.jwcarman.pawl.store.Backend;
import org.jwcarman.pawl.test.MemoryBackend;
import org.springframework.jdbc.support.JdbcTransactionManager;
import tools.jackson.databind.json.JsonMapper;

/** The backends every example must behave the same on. */
public enum Backing {
  MEMORY {
    @Override
    Backend backend() {
      return new MemoryBackend();
    }
  },
  POSTGRES {
    @Override
    Backend backend() {
      return postgres();
    }
  };

  private static final CodecFactory JSON = new JacksonCodecFactory(JsonMapper.builder().build());

  private static HikariDataSource database;

  abstract Backend backend();

  /** One whose rules are settled, but not what performs its tasks. */
  public record Ruled<S, C, E, T>(
      StateMachineBuilder.NeedsTasks<S, E> settled, Class<T> tasks, Decider<S, C, E, T> decider) {
    public StateMachineBuilder<S, C, E, T> tasks(TaskHandler<T, C> handler) {
      return settled.tasks(tasks, handler).decider(decider);
    }
  }

  /** Each builder is one more server, or the same one restarted: they share what is saved. */
  public <S, C, E, T> Supplier<Ruled<S, C, E, T>> servers(
      Clock clock,
      Class<S> states,
      Class<E> events,
      Class<T> tasks,
      Projection<S, E> projection,
      Decider<S, C, E, T> decider) {
    String name = ownName();
    Pawl pawl = Pawl.on(backend(), JSON).clock(clock);
    return () ->
        new Ruled<>(
            pawl.stateMachine(name)
                .states(states, projection::initial)
                .events(events, projection::apply),
            tasks,
            decider);
  }

  public <S extends SmartState<S, C, E, T>, C, E, T>
      Supplier<StateMachineBuilder.NeedsTaskHandler<S, C, E, T>> servers(
          Clock clock, Class<S> states, Function<String, S> initial) {
    String name = ownName();
    Pawl pawl = Pawl.on(backend(), JSON).clock(clock);
    return () -> pawl.stateMachine(name).smartStates(states, initial);
  }

  /** Of its own, so tests sharing the database cannot see each other. */
  private static String ownName() {
    return "test-" + UUID.randomUUID();
  }

  /** One that performs nothing until told to, for the examples. */
  public static <S, C, E, T> TestableStateMachine<S, C, E> testable(
      StateMachineBuilder<S, C, E, T> builder) {
    return builder.testable();
  }

  public static PostgresBackend postgres() {
    return new PostgresBackend(dataSource(), new JdbcTransactionManager(dataSource()));
  }

  static Pawl pawl() {
    return Pawl.on(postgres(), JSON);
  }

  /** Uses a database that is already running, as a second process must. */
  static synchronized void connectTo(String url, String user, String password) {
    database = new HikariDataSource();
    database.setJdbcUrl(url);
    database.setUsername(user);
    database.setPassword(password);
    database.setMaximumPoolSize(20);
  }

  /** A migrated copy, made on first use, so memory tests need no Docker. */
  public static synchronized DataSource dataSource() {
    if (database == null) {
      Mimeo.Database copy = Mimeo.newDatabase();
      connectTo(copy.url(), copy.username(), copy.password());
    }
    return database;
  }
}
