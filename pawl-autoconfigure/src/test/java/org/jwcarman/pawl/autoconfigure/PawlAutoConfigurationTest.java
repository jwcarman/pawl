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
import static org.assertj.core.api.InstanceOfAssertFactories.STRING;
import static org.awaitility.Awaitility.await;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.micrometer.observation.ObservationRegistry;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import javax.sql.DataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.jwcarman.codec.BoundCodecFactory;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.CodecFactory;
import org.jwcarman.codec.autoconfigure.CodecFactoryCustomizer;
import org.jwcarman.codec.autoconfigure.JacksonCodecAutoConfiguration;
import org.jwcarman.codec.jackson.JacksonCodecFactory;
import org.jwcarman.pawl.AbandonedTask;
import org.jwcarman.pawl.Decider;
import org.jwcarman.pawl.Decision;
import org.jwcarman.pawl.Pawl;
import org.jwcarman.pawl.Projection;
import org.jwcarman.pawl.Recorded;
import org.jwcarman.pawl.Saved;
import org.jwcarman.pawl.StateMachine;
import org.jwcarman.pawl.TaskContext;
import org.jwcarman.pawl.TaskHandler;
import org.jwcarman.pawl.TaskOutcome;
import org.jwcarman.pawl.TaskPolicy;
import org.jwcarman.pawl.postgres.PostgresBackend;
import org.jwcarman.pawl.store.Backend;
import org.jwcarman.pawl.store.EventStore;
import org.jwcarman.pawl.store.TaskStore;
import org.jwcarman.pawl.test.MemoryBackend;
import org.jwcarman.pawl.test.VirtualTime;
import org.jwcarman.specular.TypeRef;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.NoSuchBeanDefinitionException;
import org.springframework.beans.factory.NoUniqueBeanDefinitionException;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.ResolvableType;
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
  private static final class Diary
      implements Projection<String, String>, Decider<String, String, String, String> {
    @Override
    public String initial(String instanceId) {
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
        assertThat(context).hasSingleBean(Pawl.class).hasSingleBean(PostgresBackend.class));
  }

  @Test
  void one_with_nowhere_to_keep_anything_has_none() {
    application.run(context -> assertThat(context).hasNotFailed().doesNotHaveBean(Pawl.class));
  }

  @Test
  void one_without_the_postgres_module_has_none() {
    withDatabase
        .withClassLoader(new FilteredClassLoader(PostgresBackend.class))
        .run(context -> assertThat(context).hasNotFailed().doesNotHaveBean(Pawl.class));
  }

  @Test
  void a_backend_of_its_own_is_used_instead() {
    withDatabase
        .withBean(Backend.class, MemoryBackend::new)
        .run(context ->
            assertThat(context)
                .hasSingleBean(Pawl.class)
                .hasSingleBean(Backend.class)
                .doesNotHaveBean(PostgresBackend.class));
  }

  @Test
  void a_pawl_of_its_own_is_used_instead() {
    Pawl own = Pawl.on(new MemoryBackend(), marking(new ArrayList<>()));
    withDatabase
        .withBean(Pawl.class, () -> own)
        .run(context -> assertThat(context.getBean(Pawl.class)).isSameAs(own));
  }

  /** As when an application wants everything encrypted, and nothing else changed. */
  @Test
  void a_pawl_of_its_own_can_use_the_backend_it_would_have_had() {
    withDatabase
        .withUserConfiguration(OwnPawl.class)
        .run(context ->
            assertThat(context).hasSingleBean(Pawl.class).hasSingleBean(PostgresBackend.class));
  }

  @Configuration(proxyBeanMethods = false)
  static class OwnPawl {

    @Bean
    Pawl pawl(Backend backend, CodecFactory codecs) {
      return Pawl.on(backend, codecs);
    }
  }

  @Test
  void a_clock_of_its_own_is_what_tells_the_time() {
    application
        .withBean(Backend.class, MemoryBackend::new)
        .withBean(Clock.class, () -> new VirtualTime(NOON))
        .run(context -> {
          var diaries =
              context
                  .getBean(Pawl.class)
                  .testable()
                  .stateMachine("diaries")
                  .states(String.class, new Diary()::initial)
                  .events(String.class, new Diary()::apply)
                  .tasks(String.class, new Nothing())
                  .decider(new Diary())
                  .build();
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
        .withBean(Backend.class, MemoryBackend::new)
        .withBean(CodecFactory.class, () -> marking(asked))
        .run(context -> {
          context
              .getBean(Pawl.class)
              .stateMachine("diaries")
              .states(String.class, new Diary()::initial)
              .events(String.class, new Diary()::apply)
              .tasks(String.class, new Nothing())
              .decider(new Diary());
          assertThat(asked).hasSize(3);
        });
  }

  @Test
  void what_customizes_the_codec_factory_applies_to_what_is_saved() {
    var backend = new MemoryBackend();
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
        .withBean(Backend.class, () -> backend)
        .withBean(CodecFactoryCustomizer.class, () -> codecs -> codecs.andThen(backwards))
        .run(context -> {
          var diaries =
              context
                  .getBean(Pawl.class)
                  .testable()
                  .stateMachine("diaries")
                  .states(String.class, new Diary()::initial)
                  .events(String.class, new Diary()::apply)
                  .tasks(String.class, new Nothing())
                  .decider(new Diary())
                  .build();
          diaries.tell("a", "hello");
          assertThat(diaries.state("a")).isEqualTo("hello");
          assertThat(asSaved(backend).history("a"))
              .extracting(Recorded::event)
              .containsExactly("\"olleh\"");
        });
  }

  private final Logger logger = (Logger) LoggerFactory.getLogger(PawlAutoConfiguration.class);
  private final ListAppender<ILoggingEvent> logged = new ListAppender<>();

  @BeforeEach
  void listen() {
    logged.start();
    logger.addAppender(logged);
  }

  @AfterEach
  void stopListening() {
    logger.detachAppender(logged);
  }

  private List<String> warnings() {
    return logged.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
  }

  /** Puts where a value belongs before it. */
  private record Marked(Saved place) implements Codec<byte[]> {
    @Override
    public byte[] encode(byte[] value) {
      return (place + new String(value, UTF_8)).getBytes(UTF_8);
    }

    @Override
    public byte[] decode(byte[] bytes) {
      return new String(bytes, UTF_8).substring(place.toString().length()).getBytes(UTF_8);
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class Encrypted {
    @Bean
    BoundCodecFactory<Saved, byte[]> encryption() {
      return Marked::new;
    }

    /** For rows of the application's own. */
    @Bean
    BoundCodecFactory<Long, byte[]> encryptionOfSomethingElse() {
      return _ -> {
        throw new AssertionError("this is not for Pawl");
      };
    }
  }

  /** For anything at all, so for what Pawl saves too. */
  @Configuration(proxyBeanMethods = false)
  static class EncryptedWithAnything {
    @Bean
    BoundCodecFactory<Object, byte[]> encryption() {
      return place -> new Marked((Saved) place);
    }
  }

  @ParameterizedTest
  @ValueSource(classes = {Encrypted.class, EncryptedWithAnything.class})
  void what_is_saved_is_encrypted_by_a_bean_for_it(Class<?> configuration) {
    var backend = new MemoryBackend();
    withDatabase
        .withBean(Backend.class, () -> backend)
        .withUserConfiguration(configuration)
        .run(context -> {
          tellDiary(context.getBean(Pawl.class));
          assertThat(asSaved(backend).history("a"))
              .extracting(Recorded::event)
              .containsExactly(new Saved.Event("diaries", "a", 1) + "\"hello\"");
        });
    assertThat(warnings()).isEmpty();
  }

  private static void tellDiary(Pawl pawl) {
    var diaries =
        pawl.testable()
            .stateMachine("diaries")
            .states(String.class, new Diary()::initial)
            .events(String.class, new Diary()::apply)
            .tasks(String.class, new Nothing())
            .decider(new Diary())
            .build();
    diaries.tell("a", "hello");
    assertThat(diaries.state("a")).isEqualTo("hello");
  }

  /** None can encrypt everything that Pawl saves. */
  @Configuration(proxyBeanMethods = false)
  static class EncryptedByTheWrongType {
    @Bean
    BoundCodecFactory<Saved.Event, byte[]> onlyEvents() {
      return Marked::new;
    }

    @Bean
    BoundCodecFactory<Long, byte[]> rows() {
      return _ -> {
        throw new AssertionError("this is not for Pawl");
      };
    }
  }

  @Test
  void beans_that_cannot_encrypt_for_it_are_warned_of() {
    withDatabase
        .withBean(Backend.class, MemoryBackend::new)
        .withUserConfiguration(EncryptedByTheWrongType.class)
        .run(context -> assertThat(context).hasSingleBean(Pawl.class));
    assertThat(warnings())
        .singleElement(STRING)
        .contains("does not encrypt", "onlyEvents, rows", "BoundCodecFactory<Saved, byte[]>");
  }

  @Test
  void says_nothing_of_encryption_if_there_is_none() {
    withDatabase
        .withBean(Backend.class, MemoryBackend::new)
        .run(context -> assertThat(context).hasSingleBean(Pawl.class));
    assertThat(warnings()).isEmpty();
  }

  @Configuration(proxyBeanMethods = false)
  static class EncryptedTwice {
    @Bean
    BoundCodecFactory<Saved, byte[]> one() {
      return Marked::new;
    }

    @Bean
    BoundCodecFactory<Saved, byte[]> other() {
      return Marked::new;
    }
  }

  @Test
  void two_beans_to_encrypt_with_are_an_error() {
    withDatabase
        .withBean(Backend.class, MemoryBackend::new)
        .withUserConfiguration(EncryptedTwice.class)
        .run(context ->
            assertThat(context)
                .getFailure()
                .hasRootCauseInstanceOf(NoUniqueBeanDefinitionException.class));
  }

  /** Whatever text is there, rather than what it stands for. */
  private static EventStore<String, String> asSaved(Backend backend) {
    Codec<String> text =
        new Codec<>() {
          @Override
          public byte[] encode(String value) {
            return value.getBytes(UTF_8);
          }

          @Override
          public String decode(byte[] bytes) {
            return new String(bytes, UTF_8);
          }
        };
    return backend.eventStore("diaries", new Diary(), _ -> text, _ -> text);
  }

  @Test
  void an_observation_registry_of_its_own_is_told_what_happens() {
    List<String> observed = new ArrayList<>();
    ObservationRegistry registry = ObservationRegistry.create();
    registry.observationConfig().observationHandler(context -> observed.add(context.getName()));
    application
        .withBean(Backend.class, MemoryBackend::new)
        .withBean(ObservationRegistry.class, () -> registry)
        .run(context -> {
          var diaries =
              context
                  .getBean(Pawl.class)
                  .testable()
                  .stateMachine("diaries")
                  .states(String.class, new Diary()::initial)
                  .events(String.class, new Diary()::apply)
                  .tasks(String.class, new Nothing())
                  .decider(new Diary())
                  .build();
          diaries.tell("a", "hello");
          assertThat(observed).containsExactly("pawl.tell");
        });
  }

  @Test
  void it_will_not_guess_how_to_save_anything() {
    new ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(PawlAutoConfiguration.class))
        .withBean(Backend.class, MemoryBackend::new)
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

  /** Asks for something at once, and says when it was done. */
  private static final class Errand implements Decider<String, String, String, String> {
    @Override
    public Decision<String, String> decide(String state, String command, Instant now) {
      return state.isEmpty() ? happened(command).perform("it") : happened(command);
    }
  }

  private static final class Doing implements TaskHandler<String, String> {
    @Override
    public TaskPolicy policyFor(String task) {
      return TaskPolicy.once();
    }

    @Override
    public TaskOutcome<String> perform(String task, TaskContext context) {
      return TaskOutcome.tell("done");
    }

    @Override
    public Optional<String> onAbandoned(AbandonedTask<String> abandoned, TaskContext context) {
      return Optional.empty();
    }
  }

  @Configuration(proxyBeanMethods = false)
  static class Errands {
    @Bean
    StateMachine<String, String, String> errands(Pawl pawl) {
      var errands =
          pawl.stateMachine("errands")
              .states(String.class, new Diary()::initial)
              .events(String.class, new Diary()::apply)
              .tasks(String.class, new Doing())
              .decider(new Errand())
              .build();
      errands.tell("before", "go");
      return errands;
    }
  }

  private final ApplicationContextRunner withErrands =
      application.withBean(Backend.class, MemoryBackend::new).withUserConfiguration(Errands.class);

  @Test
  void tasks_are_performed_while_the_application_is_running() {
    withErrands.run(context -> {
      var errands = errandsOf(context);
      errands.tell("after", "go");
      await().until(() -> errands.state("before").equals("done"));
      await().until(() -> errands.state("after").equals("done"));
    });
  }

  @Test
  void a_pawl_of_its_own_is_started_too() {
    Pawl own = Pawl.on(new MemoryBackend(), marking(new ArrayList<>()));
    withErrands
        .withBean(Pawl.class, () -> own)
        .run(context -> await().until(() -> errandsOf(context).state("before").equals("done")));
  }

  /** As when it has two databases. */
  @Configuration(proxyBeanMethods = false)
  static class PawlPerDatabase {
    @Bean
    Pawl here(CodecFactory codecs) {
      return Pawl.on(new MemoryBackend(), codecs);
    }

    @Bean
    Pawl there(CodecFactory codecs) {
      return Pawl.on(new MemoryBackend(), codecs);
    }
  }

  @Test
  void every_pawl_it_has_is_started_and_stopped() {
    application
        .withUserConfiguration(PawlPerDatabase.class)
        .run(context -> {
          var here = new Errands().errands(context.getBean("here", Pawl.class));
          var there = new Errands().errands(context.getBean("there", Pawl.class));
          await().until(() -> here.state("before").equals("done"));
          await().until(() -> there.state("before").equals("done"));
          context.getSourceApplicationContext().stop();
          assertNothingIsPerformed(here);
          assertNothingIsPerformed(there);
        });
  }

  /** One that does not let anybody start. */
  private record Broken(Backend backend) implements Backend {
    @Override
    public <S, E> EventStore<S, E> eventStore(
        String stateMachine,
        Projection<S, E> projection,
        BoundCodecFactory<Saved.Snapshot, S> states,
        BoundCodecFactory<Saved.Event, E> events) {
      return backend.eventStore(stateMachine, projection, states, events);
    }

    @Override
    public TaskStore taskStore(String stateMachine) {
      return backend.taskStore(stateMachine);
    }

    @Override
    public void starting() {
      throw new IllegalStateException("not today");
    }

    @Override
    public <R> R inTransaction(Supplier<R> work) {
      return backend.inTransaction(work);
    }

    @Override
    public void afterCommit(Runnable action) {
      backend.afterCommit(action);
    }
  }

  @Test
  void none_is_left_running_when_one_does_not_start() {
    CodecFactory codecs = marking(new ArrayList<>());
    Pawl first = Pawl.on(new MemoryBackend(), codecs);
    Pawl second = Pawl.on(new Broken(new MemoryBackend()), codecs);
    var errands = new Errands().errands(first);
    // Or Spring would close it, whatever started it does.
    application
        .withBean("first", Pawl.class, () -> first, bean -> bean.setDestroyMethodName(""))
        .withBean("second", Pawl.class, () -> second, bean -> bean.setDestroyMethodName(""))
        .run(context -> {
          assertThat(context).hasFailed();
          assertNothingIsPerformed(errands);
        });
  }

  @Test
  void they_are_no_longer_once_it_has_stopped() {
    withErrands.run(context -> {
      var errands = errandsOf(context);
      assertThat(context.getBean(PawlLifecycle.class).isRunning()).isTrue();
      context.getSourceApplicationContext().stop();
      assertThat(context.getBean(PawlLifecycle.class).isRunning()).isFalse();
      assertNothingIsPerformed(errands);
    });
  }

  @Test
  void a_server_can_leave_them_to_others() {
    withErrands
        .withPropertyValues("pawl.perform-tasks=false")
        .run(context -> assertNothingIsPerformed(errandsOf(context)));
  }

  private static void assertNothingIsPerformed(StateMachine<String, String, String> errands) {
    errands.tell("late", "go");
    await().during(Duration.ofMillis(200)).until(() -> errands.state("late").equals("go"));
  }

  private static StateMachine<String, String, String> errandsOf(ApplicationContext context) {
    return context
        .<StateMachine<String, String, String>>getBeanProvider(
            ResolvableType.forClassWithGenerics(
                StateMachine.class, String.class, String.class, String.class))
        .getObject();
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
      assertThat(described).hasSize(2);
      assertThat(described.get(1).get("name").asString()).isEqualTo("pawl.perform-tasks");
      assertThat(described.get(1).get("defaultValue").asBoolean()).isTrue();
      assertThat(described.get(0).get("name").asString()).isEqualTo("pawl.poll-interval");
      assertThat(described.get(0).get("defaultValue").asString()).isEqualTo("1s");
    }
  }
}
