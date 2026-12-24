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
package org.jwcarman.pawl.autoconfigure;

import java.time.Clock;
import javax.sql.DataSource;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.postgres.PostgresStorage;
import org.jwcarman.pawl.store.Storage;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * A {@link Pawl} on the application's own database. The application declares its state machines as
 * beans made from it, and Spring closes them before the database.
 *
 * <p>It does not take the application's {@code JsonMapper}: a setting changed for a web API would
 * change how saved states are read. An application that wants its own declares its own {@code
 * Pawl}.
 */
@AutoConfiguration(
    afterName = "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration")
@EnableConfigurationProperties(PawlProperties.class)
public class PawlAutoConfiguration {

  /**
   * @param clock the application's own, if it has one
   */
  @Bean
  @ConditionalOnBean(Storage.class)
  @ConditionalOnMissingBean
  public Pawl pawl(Storage storage, PawlProperties properties, ObjectProvider<Clock> clock) {
    return Pawl.on(storage)
        .pollEvery(properties.pollInterval())
        .clock(clock.getIfUnique(Clock::systemUTC));
  }

  @Configuration(proxyBeanMethods = false)
  @ConditionalOnClass(PostgresStorage.class)
  @ConditionalOnSingleCandidate(DataSource.class)
  @ConditionalOnMissingBean(Storage.class)
  static class PostgresConfiguration {

    /** Waits for whatever makes the tables, so nothing looks for work before they exist. */
    @Bean
    @DependsOnDatabaseInitialization
    PostgresStorage pawlStorage(DataSource dataSource, PlatformTransactionManager transactions) {
      return new PostgresStorage(dataSource, transactions);
    }
  }
}
