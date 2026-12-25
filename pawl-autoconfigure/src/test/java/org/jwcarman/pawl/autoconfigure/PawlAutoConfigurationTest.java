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

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.observation.ObservationRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import javax.sql.DataSource;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.CodecFactory;
import org.jwcarman.codec.autoconfigure.CodecFactoryCustomizer;
import org.jwcarman.codec.autoconfigure.JacksonCodecAutoConfiguration;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Decider;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.Recorded;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.jwcarman.pawl.mysql.MySqlStorage;
import org.jwcarman.pawl.postgres.PostgresStorage;
import org.jwcarman.pawl.store.Storage;
import org.jwcarman.pawl.test.MemoryStorage;
import org.jwcarman.pawl.test.VirtualTime;
import org.jwcarman.specular.TypeRef;
import org.springframework.beans.factory.NoSuchBeanDefinitionException;
import org.springframework.beans.factory.NoUniqueBeanDefinitionException;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import tools.jackson.databind.json.JsonMapper;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PawlAutoConfigurationTest {

  private static final Instant NOON = Instant.parse("2026-01-01T12:00:00Z");

  private final ApplicationContextRunner application =
      new ApplicationContextRunner()
          .withConfiguration(
              AutoConfigurations.of(
                  PawlAutoConfiguration.class, JacksonCodecAutoConfiguration.class));

  // Never connected to: nothing here asks it for anything.
  private final DataSource database = new DriverManagerDataSource("jdbc:postgresql://nowhere/db");

  private final ApplicationContextRunner withDatabase =
      application
          .withBean(DataSource.class, () -> database)
          .withBean(PlatformTransactionManager.class, () -> new JdbcTransactionManager(database));

  /** Records what it is told, and has nothing to perform. */
  private static final class Diary implements Decider<String, String, String, String> {
    @Override
    public String initial() {
      return "";
    }

    @Override
    public Decision<String, String> decide(String state, String command, Instant now) {
      return happened(command);
    }

    @Override
    public String apply(String state, String event) {
      return event;
    }
  }

  private static final class Nothing implements TaskHandler<String, String> {
    @Override
    public TaskPolicy policyFor(String task) {
      return TaskPolicy.once();
    }

    @Override
    public TaskOutcome<String> perform(String task, TaskContext context) {
      return TaskOutcome.done();
    }

    @Override
    public Optional<String> onAbandoned(AbandonedTask<String> abandoned, TaskContext context) {
      return Optional.empty();
    }
  }

  @Test
  void an_application_with_a_database_has_a_pawl_on_it() {
    withDatabase.run(context ->
        assertThat(context).hasSingleBean(Pawl.class).hasSingleBean(PostgresStorage.class));
  }

  @Test
  void one_with_nowhere_to_keep_anything_has_none() {
    application.run(context -> assertThat(context).hasNotFailed().doesNotHaveBean(Pawl.class));
  }

  @Test
  void one_with_the_mysql_module_has_it_on_that() {
    withDatabase
        .withClassLoader(new FilteredClassLoader(PostgresStorage.class))
        .run(context ->
            assertThat(context).hasSingleBean(Pawl.class).hasSingleBean(MySqlStorage.class));
  }

  @Test
  void one_with_neither_module_has_none() {
    withDatabase
        .withClassLoader(new FilteredClassLoader(PostgresStorage.class, MySqlStorage.class))
        .run(context -> assertThat(context).hasNotFailed().doesNotHaveBean(Pawl.class));
  }

  @Test
  void a_storage_of_its_own_is_used_instead() {
    withDatabase
        .withBean(Storage.class, MemoryStorage::new)
        .run(context ->
            assertThat(context)
                .hasSingleBean(Pawl.class)
                .hasSingleBean(Storage.class)
                .doesNotHaveBean(PostgresStorage.class));
  }

  @Test
  void a_pawl_of_its_own_is_used_instead() {
    Pawl own = Pawl.on(new MemoryStorage(), marking(new ArrayList<>()));
    withDatabase
        .withBean(Pawl.class, () -> own)
        .run(context -> assertThat(context.getBean(Pawl.class)).isSameAs(own));
  }

  /** As when an application wants everything encrypted, and nothing else changed. */
  @Test
  void a_pawl_of_its_own_can_use_the_storage_it_would_have_had() {
    withDatabase
        .withUserConfiguration(OwnPawl.class)
        .run(context ->
            assertThat(context).hasSingleBean(Pawl.class).hasSingleBean(PostgresStorage.class));
  }

  @Configuration(proxyBeanMethods = false)
  static class OwnPawl {

    @Bean
    Pawl pawl(Storage storage, CodecFactory codecs) {
      return Pawl.on(storage, codecs);
    }
  }

  @Test
  void a_clock_of_its_own_is_what_tells_the_time() {
    application
        .withBean(Storage.class, MemoryStorage::new)
        .withBean(Clock.class, () -> new VirtualTime(NOON))
        .run(context -> {
          var diaries =
              context
                  .getBean(Pawl.class)
                  .testable()
                  .stateMachine("diaries", new Diary())
                  .taskHandler(new Nothing())
                  .start();
          diaries.tell("a", "hello");
          assertThat(diaries.history("a")).extracting(Recorded::at).containsExactly(NOON);
        });
  }

  /** Says so in what it saves, and is otherwise the usual one. */
  private static CodecFactory marking(List<String> asked) {
    var json = new JacksonCodecFactory(JsonMapper.shared());
    return new CodecFactory() {
      @Override
      public <X> Codec<X> create(TypeRef<X> type) {
        asked.add(type.toString());
        return json.create(type);
      }
    };
  }

  @Test
  void a_codec_factory_of_its_own_is_what_everything_is_saved_with() {
    List<String> asked = new ArrayList<>();
    withDatabase
        .withBean(Storage.class, MemoryStorage::new)
        .withBean(CodecFactory.class, () -> marking(asked))
        .run(context -> {
          context.getBean(Pawl.class).stateMachine("diaries", new Diary());
          assertThat(asked).hasSize(3);
        });
  }

  @Test
  void what_customizes_the_codec_factory_applies_to_what_is_saved() {
    var storage = new MemoryStorage();
    Codec<byte[]> backwards =
        new Codec<>() {
          @Override
          public byte[] encode(byte[] value) {
            return new StringBuilder(new String(value, UTF_8)).reverse().toString().getBytes(UTF_8);
          }

          @Override
          public byte[] decode(byte[] bytes) {
            return encode(bytes);
          }
        };
    withDatabase
        .withBean(Storage.class, () -> storage)
        .withBean(CodecFactoryCustomizer.class, () -> codecs -> codecs.andThen(backwards))
        .run(context -> {
          var diaries =
              context
                  .getBean(Pawl.class)
                  .testable()
                  .stateMachine("diaries", new Diary())
                  .taskHandler(new Nothing())
                  .start();
          diaries.tell("a", "hello");
          assertThat(diaries.state("a")).isEqualTo("hello");
          assertThat(storage.open("diaries").events("a", 0))
              .extracting(event -> new String(event.body(), UTF_8))
              .containsExactly("\"olleh\"");
        });
  }

  @Test
  void an_observation_registry_of_its_own_is_told_what_happens() {
    List<String> observed = new ArrayList<>();
    ObservationRegistry registry = ObservationRegistry.create();
    registry.observationConfig().observationHandler(context -> observed.add(context.getName()));
    application
        .withBean(Storage.class, MemoryStorage::new)
        .withBean(ObservationRegistry.class, () -> registry)
        .run(context -> {
          var diaries =
              context
                  .getBean(Pawl.class)
                  .testable()
                  .stateMachine("diaries", new Diary())
                  .taskHandler(new Nothing())
                  .start();
          diaries.tell("a", "hello");
          assertThat(observed).containsExactly("pawl.tell");
        });
  }

  @Test
  void it_will_not_guess_how_to_save_anything() {
    new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(PawlAutoConfiguration.class))
        .withBean(Storage.class, MemoryStorage::new)
        .run(context ->
            assertThat(context)
                .getFailure()
                .rootCause()
                .isInstanceOf(NoSuchBeanDefinitionException.class)
                .hasMessageContaining("CodecFactory"));
  }

  @Test
  void it_will_not_guess_between_two_codec_factories() {
    withDatabase
        .withBean("one", CodecFactory.class, () -> marking(new ArrayList<>()))
        .withBean("other", CodecFactory.class, () -> marking(new ArrayList<>()))
        .run(context ->
            assertThat(context)
                .getFailure()
                .rootCause()
                .isInstanceOf(NoUniqueBeanDefinitionException.class));
  }

  @Test
  void looks_for_work_every_second_unless_told_otherwise() {
    withDatabase.run(context ->
        assertThat(context.getBean(PawlProperties.class).pollInterval())
            .isEqualTo(Duration.ofSeconds(1)));
    withDatabase
        .withPropertyValues("pawl.poll-interval=250ms")
        .run(context ->
            assertThat(context.getBean(PawlProperties.class).pollInterval())
                .isEqualTo(Duration.ofMillis(250)));
  }

  @Test
  void an_interval_that_makes_no_sense_stops_the_application() {
    withDatabase
        .withPropertyValues("pawl.poll-interval=0s")
        .run(context ->
            assertThat(context)
                .getFailure()
                .rootCause()
                .hasMessage("the interval must be at least a millisecond"));
  }

  @Test
  void an_editor_can_complete_its_settings() throws Exception {
    try (var metadata =
        getClass().getResourceAsStream("/META-INF/spring-configuration-metadata.json")) {
      var described = JsonMapper.shared().readTree(metadata).get("properties");
      assertThat(described).hasSize(1);
      assertThat(described.get(0).get("name").asString()).isEqualTo("pawl.poll-interval");
      assertThat(described.get(0).get("defaultValue").asString()).isEqualTo("1s");
    }
  }
}
