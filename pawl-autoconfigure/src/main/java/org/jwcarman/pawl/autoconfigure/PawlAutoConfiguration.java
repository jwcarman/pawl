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

import io.micrometer.observation.ObservationRegistry;
import java.time.Clock;
import java.util.List;
import javax.sql.DataSource;
import org.jwcarman.codec.CodecFactory;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.postgres.PostgresBackend;
import org.jwcarman.pawl.store.Backend;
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
 * beans made from it. Their tasks are performed from when all its beans are in place until they
 * begin to stop.
 *
 * <p>States, events and tasks are saved with the application's {@link CodecFactory}, such as the
 * one codec's own starter provides. What was saved with one factory may not be readable with
 * another, so an application that may change its mind about that bean should declare its own {@code
 * Pawl}.
 */
@AutoConfiguration(
    afterName = "org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration")
@EnableConfigurationProperties(PawlProperties.class)
public class PawlAutoConfiguration {

  /**
   * @param codecs required, because a guess would decide how everything is saved
   * @param clock the application's own, if it has one
   * @param observations where the application collects its metrics and traces, if it does
   */
  @Bean
  @ConditionalOnBean(Backend.class)
  @ConditionalOnMissingBean
  public Pawl pawl(
      Backend backend,
      PawlProperties properties,
      CodecFactory codecs,
      ObjectProvider<Clock> clock,
      ObjectProvider<ObservationRegistry> observations) {
    return Pawl.on(backend, codecs)
        .pollEvery(properties.pollInterval())
        .clock(clock.getIfUnique(Clock::systemUTC))
        .observations(observations.getIfUnique(() -> ObservationRegistry.NOOP));
  }

  /** For those the application declared itself, too, however many. */
  @Bean
  @ConditionalOnBean(Pawl.class)
  PawlLifecycle pawlLifecycle(List<Pawl> pawls, PawlProperties properties) {
    return new PawlLifecycle(pawls, properties.performTasks());
  }

  @Configuration(proxyBeanMethods = false)
  @ConditionalOnClass(PostgresBackend.class)
  @ConditionalOnSingleCandidate(DataSource.class)
  @ConditionalOnMissingBean(Backend.class)
  static class PostgresConfiguration {

    /** Waits for whatever makes the tables, so nothing looks for work before they exist. */
    @Bean
    @DependsOnDatabaseInitialization
    PostgresBackend pawlBackend(DataSource dataSource, PlatformTransactionManager transactions) {
      return new PostgresBackend(dataSource, transactions);
    }
  }
}
