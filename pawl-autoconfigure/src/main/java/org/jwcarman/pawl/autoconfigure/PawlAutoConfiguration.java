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
import org.jwcarman.codec.BoundCodecFactory;
import org.jwcarman.codec.CodecFactory;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.Saved;
import org.jwcarman.pawl.postgres.PostgresBackend;
import org.jwcarman.pawl.store.Backend;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.BeanFactoryUtils;
import org.springframework.beans.factory.ListableBeanFactory;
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

  private static final Logger LOG = LoggerFactory.getLogger(PawlAutoConfiguration.class);

  /**
   * @param codecs required, because a guess would decide how everything is saved
   * @param encryption what to encrypt all that is saved with, if the application has any for it.
   *     More than one is an error, because neither may be left out without a word. If there are
   *     only some that cannot be used for it, that is logged as a warning.
   * @param clock the application's own, if it has one
   * @param observations where the application collects its metrics and traces, if it does
   * @param beans where to look for what was meant to encrypt, but cannot
   */
  @Bean
  @ConditionalOnBean(Backend.class)
  @ConditionalOnMissingBean
  public Pawl pawl(
      Backend backend,
      PawlProperties properties,
      CodecFactory codecs,
      ObjectProvider<BoundCodecFactory<? super Saved, byte[]>> encryption,
      ObjectProvider<Clock> clock,
      ObjectProvider<ObservationRegistry> observations,
      ListableBeanFactory beans) {
    Pawl pawl =
        Pawl.on(backend, codecs)
            .pollEvery(properties.pollInterval())
            .clock(clock.getIfUnique(Clock::systemUTC))
            .observations(observations.getIfUnique(() -> ObservationRegistry.NOOP));
    BoundCodecFactory<? super Saved, byte[]> found = encryption.getIfAvailable();
    if (found == null) {
      warnOfUnusable(beans);
      return pawl;
    }
    return pawl.encryption(found);
  }

  /** An application that thinks it encrypts what Pawl saves must not find out from its rows. */
  private static void warnOfUnusable(ListableBeanFactory beans) {
    String[] names =
        BeanFactoryUtils.beanNamesForTypeIncludingAncestors(
            beans, BoundCodecFactory.class, true, false);
    if (names.length > 0) {
      LOG.warn(
          "Pawl does not encrypt what it saves: it cannot use {}, because only a"
              + " BoundCodecFactory<Saved, byte[]> can encrypt for it",
          String.join(", ", names));
    }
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
