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

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import com.zaxxer.hikari.HikariDataSource;
import java.util.UUID;
import javax.sql.DataSource;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.mimeo.Mimeo;
import org.springframework.jdbc.support.JdbcTransactionManager;
import tools.jackson.databind.json.JsonMapper;

/** The stores every example must behave the same on. */
public enum Backing {
  MEMORY {
    @Override
    public <S, E, F> Store<S, E, F> store(Class<S> states, Class<E> events, Class<F> effects) {
      return new MemoryStore<>();
    }
  },
  POSTGRES {
    @Override
    public <S, E, F> Store<S, E, F> store(Class<S> states, Class<E> events, Class<F> effects) {
      // A type of its own, so tests sharing the database cannot see each other.
      return postgres("test-" + UUID.randomUUID(), states, events, effects);
    }
  };

  @JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
  private interface Tagged {}

  private static HikariDataSource database;

  /** Uses a database that is already running, as a second process must. */
  static synchronized void connectTo(String url, String user, String password) {
    database = new HikariDataSource();
    database.setJdbcUrl(url);
    database.setUsername(user);
    database.setPassword(password);
    database.setMaximumPoolSize(20);
  }

  public abstract <S, E, F> Store<S, E, F> store(
      Class<S> states, Class<E> events, Class<F> effects);

  /** A migrated copy, made on first use, so memory tests need no Docker. */
  public static synchronized DataSource dataSource() {
    if (database == null) {
      Mimeo.Database copy = Mimeo.newDatabase();
      connectTo(copy.url(), copy.username(), copy.password());
    }
    return database;
  }

  public static <S, E, F> Store<S, E, F> postgres(
      String type, Class<S> states, Class<E> events, Class<F> effects) {
    JsonMapper.Builder mapper = JsonMapper.builder();
    for (Class<?> family : new Class<?>[] {states, events, effects}) {
      if (!family.isSealed()) {
        continue;
      }
      mapper.addMixIn(family, Tagged.class);
    }
    JacksonCodecFactory codecs = new JacksonCodecFactory(mapper.build());
    return new PostgresStore<>(
        type,
        dataSource(),
        new JdbcTransactionManager(dataSource()),
        codecs.create(states),
        codecs.create(events),
        codecs.create(effects));
  }
}
