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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.awaitility.Awaitility.await;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.tck.ObservationContextAssert;
import io.micrometer.observation.tck.TestObservationRegistry;
import io.micrometer.tracing.handler.DefaultTracingObservationHandler;
import io.micrometer.tracing.handler.PropagatingReceiverTracingObservationHandler;
import io.micrometer.tracing.handler.PropagatingSenderTracingObservationHandler;
import io.micrometer.tracing.otel.bridge.OtelCurrentTraceContext;
import io.micrometer.tracing.otel.bridge.OtelPropagator;
import io.micrometer.tracing.otel.bridge.OtelTracer;
import io.opentelemetry.api.trace.SpanId;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.pawl.Notebook.Jobs;

/** What metrics and traces are told. */
@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class ObservationsTest {

  private static final Instant START = Instant.parse("2026-01-05T09:00:00Z");

  private final VirtualTime time = new VirtualTime(START);
  private final Shelf shelf = new Shelf();

  private TestableStateMachine<Notebook, String, String> notebooks(
      Pawl pawl, ObservationRegistry registry, Jobs jobs) {
    return pawl.clock(time)
        .observations(registry)
        .stateMachine("notebooks", new Notebook())
        .taskHandler(jobs)
        .engine();
  }

  private TestableStateMachine<Notebook, String, String> notebooks(
      ObservationRegistry registry, Jobs jobs) {
    return notebooks(Pawl.on(shelf, Shelf.JSON), registry, jobs);
  }

  private static Jobs finishing() {
    return new Jobs(
        TaskPolicy.retrying(3), (job, context) -> TaskOutcome.tell("done " + job.name()));
  }

  @Test
  void need_a_registry() {
    Pawl pawl = Pawl.on(shelf, Shelf.JSON);
    assertThatNullPointerException().isThrownBy(() -> pawl.observations(null));
  }

  @Nested
  class Metrics {

    private final List<Observation.Context> stopped = new CopyOnWriteArrayList<>();
    private final ObservationRegistry registry = TestObservationRegistry.create();

    Metrics() {
      registry.observationConfig().observationHandler(new Collecting(stopped));
    }

    private static ObservationContextAssert<?> assertThatContext(Observation.Context context) {
      return ObservationContextAssert.assertThat(context);
    }

    private Observation.Context only(String name) {
      List<Observation.Context> found =
          stopped.stream().filter(context -> context.getName().equals(name)).toList();
      assertThat(found).as(name).hasSize(1);
      return found.getFirst();
    }

    @Test
    void count_what_it_was_told() {
      var notebooks = notebooks(registry, finishing());
      notebooks.tell("a", "do ship");
      assertThatContext(only("pawl.tell"))
          .hasLowCardinalityKeyValue("pawl.state.machine", "notebooks")
          .hasLowCardinalityKeyValue("pawl.outcome", "accepted")
          .hasHighCardinalityKeyValue("pawl.instance.id", "a")
          .hasKeyValuesCount(3);
    }

    @Test
    void count_replies_that_nobody_waits_for() {
      notebooks(registry, finishing()).reply("a", new UUID(0, 0).toString(), "late");
      assertThatContext(only("pawl.reply")).hasLowCardinalityKeyValue("pawl.outcome", "ignored");
    }

    /** Every instance and task would be a time series of its own. */
    @Test
    void keep_ids_out_of_the_tags() {
      var jobs = finishing();
      var notebooks = notebooks(registry, jobs);
      notebooks.tell("a", "do ship");
      notebooks.runDue();
      assertThatContext(only("pawl.task"))
          .hasLowCardinalityKeyValue("pawl.state.machine", "notebooks")
          .hasLowCardinalityKeyValue("pawl.task.type", "Job")
          .hasLowCardinalityKeyValue("pawl.outcome", "finished")
          .hasHighCardinalityKeyValue("pawl.instance.id", "a")
          .hasHighCardinalityKeyValue("pawl.task.id", jobs.attempts.getFirst().taskId())
          .hasHighCardinalityKeyValue("pawl.task.attempt", "1")
          .hasKeyValuesCount(6);
    }

    @Test
    void tell_an_attempt_that_is_waiting_from_one_that_finished() {
      var notebooks =
          notebooks(
              registry, new Jobs(TaskPolicy.once(), (job, context) -> TaskOutcome.awaitReply()));
      notebooks.tell("a", "do ship");
      notebooks.runDue();
      assertThatContext(only("pawl.task"))
          .hasLowCardinalityKeyValue("pawl.outcome", "awaiting_reply");
    }

    @Test
    void say_why_an_attempt_failed_and_that_its_task_was_abandoned() {
      var cause = new IOException("busy");
      var jobs =
          new Jobs(
              TaskPolicy.once(),
              (job, context) -> {
                throw cause;
              });
      var notebooks = notebooks(registry, jobs);
      notebooks.tell("a", "do ship");
      notebooks.runDue();
      Observation.Context attempt = only("pawl.task");
      assertThatContext(attempt).hasLowCardinalityKeyValue("pawl.outcome", "failed");
      assertThat(attempt.getError()).isSameAs(cause);
      assertThatContext(only("pawl.task.abandoned"))
          .hasLowCardinalityKeyValue("pawl.state.machine", "notebooks")
          .hasLowCardinalityKeyValue("pawl.task.type", "Job")
          .hasLowCardinalityKeyValue("pawl.outcome", "failed")
          .hasHighCardinalityKeyValue("pawl.instance.id", "a")
          .hasHighCardinalityKeyValue("pawl.task.id", jobs.attempts.getFirst().taskId())
          .hasKeyValuesCount(5);
    }

    @Test
    void count_an_attempt_that_says_it_failed_as_a_failure() {
      var cause = new IOException("busy");
      var notebooks =
          notebooks(
              registry,
              new Jobs(
                  TaskPolicy.once(), (job, context) -> TaskOutcome.failed("still busy", cause)));
      notebooks.tell("a", "do ship");
      notebooks.runDue();
      assertThatContext(only("pawl.task")).hasLowCardinalityKeyValue("pawl.outcome", "failed");
      assertThat(only("pawl.task").getError()).isSameAs(cause);
    }

    @Test
    void count_an_attempt_that_breaks_as_a_failure() {
      Jobs breaking =
          new Jobs(
              TaskPolicy.once(),
              (job, context) -> {
                throw new AssertionError("broken");
              });
      var pawl = Pawl.on(shelf, Shelf.JSON).observations(registry);
      try (var running =
          pawl.stateMachine("notebooks", new Notebook()).taskHandler(breaking).start()) {
        running.tell("a", "do ship");
        await().until(() -> stopped.stream().anyMatch(it -> it.getName().equals("pawl.task")));
      }
      assertThatContext(only("pawl.task")).hasLowCardinalityKeyValue("pawl.outcome", "failed");
      assertThat(only("pawl.task").getError()).hasRootCauseMessage("broken");
    }

    /** As with the log, the cause of what a codec throws may quote what it could not read. */
    @Test
    void are_not_told_what_was_in_what_could_not_be_saved() {
      Codec<byte[]> quoting =
          new Codec<>() {
            @Override
            public byte[] encode(byte[] value) {
              throw new InvalidPayloadException(
                  "unwritable",
                  new IllegalStateException(new String(value, StandardCharsets.UTF_8)));
            }

            @Override
            public byte[] decode(byte[] bytes) {
              return bytes;
            }
          };
      var notebooks = notebooks(Pawl.on(shelf, Shelf.JSON.andThen(quoting)), registry, finishing());
      assertThatExceptionOfType(InvalidPayloadException.class)
          .isThrownBy(() -> notebooks.tell("a", "do secret"));
      Observation.Context told = only("pawl.tell");
      assertThatContext(told).hasLowCardinalityKeyValue("pawl.outcome", "failed");
      assertThat(told.getError()).hasMessage("unwritable").hasNoCause();
    }
  }

  private record Collecting(List<Observation.Context> stopped)
      implements ObservationHandler<Observation.Context> {
    @Override
    public void onStop(Observation.Context context) {
      stopped.add(context);
    }

    @Override
    public boolean supportsContext(Observation.Context context) {
      return true;
    }
  }

  /** With a real tracer, because what matters is whether it can put the pieces together. */
  @Nested
  class Traces {

    private final InMemorySpanExporter exported = InMemorySpanExporter.create();
    private final SdkTracerProvider provider =
        SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exported)).build();
    private final Tracer otel = provider.get("test");

    /** Each server has its own, and only the database between them. */
    private ObservationRegistry server() {
      var current = new OtelCurrentTraceContext();
      var tracer = new OtelTracer(otel, current, event -> {});
      var propagator =
          new OtelPropagator(
              ContextPropagators.create(W3CTraceContextPropagator.getInstance()), otel);
      var registry = ObservationRegistry.create();
      registry
          .observationConfig()
          .observationHandler(
              new ObservationHandler.FirstMatchingCompositeObservationHandler(
                  new PropagatingSenderTracingObservationHandler<>(tracer, propagator),
                  new PropagatingReceiverTracingObservationHandler<>(tracer, propagator),
                  new DefaultTracingObservationHandler(tracer)));
      return registry;
    }

    @AfterEach
    void close() {
      provider.close();
    }

    private List<SpanData> spans(String name) {
      return exported.getFinishedSpanItems().stream()
          .filter(span -> span.getName().equals(name))
          .toList();
    }

    private SpanData span(String name) {
      assertThat(spans(name)).as(name).hasSize(1);
      return spans(name).getFirst();
    }

    private static Consumer<SpanData> under(SpanData parent) {
      return span -> {
        assertThat(span.getTraceId()).isEqualTo(parent.getTraceId());
        assertThat(span.getParentSpanId()).isEqualTo(parent.getSpanId());
      };
    }

    @Test
    void go_on_when_another_server_performs_the_task() {
      var request = server();
      Observation.createNotStarted("request", request)
          .observe(() -> notebooks(request, finishing()).tell("a", "do ship"));
      notebooks(server(), finishing()).runDue();
      assertThat(span("tell notebooks")).satisfies(under(span("request")));
      assertThat(span("perform Job")).satisfies(under(span("tell notebooks")));
    }

    @Test
    void include_what_the_task_itself_does() {
      var registry = server();
      Jobs jobs =
          new Jobs(
              TaskPolicy.once(),
              (job, context) -> {
                Observation.createNotStarted("call the supplier", registry).observe(() -> {});
                return TaskOutcome.done();
              });
      var notebooks = notebooks(registry, jobs);
      notebooks.tell("a", "do ship");
      notebooks.runDue();
      assertThat(span("call the supplier")).satisfies(under(span("perform Job")));
    }

    @Test
    void show_every_attempt_side_by_side() {
      Jobs jobs =
          new Jobs(
              TaskPolicy.retrying(3),
              (job, context) -> {
                if (context.attempt() < 3) {
                  throw new IOException("busy");
                }
                return TaskOutcome.done();
              });
      var notebooks = notebooks(server(), jobs);
      notebooks.tell("a", "do ship");
      time.elapse(Duration.ofHours(1), notebooks);
      assertThat(spans("perform Job")).hasSize(3).allSatisfy(under(span("tell notebooks")));
    }

    /** Not each inside the one before, which would go as deep as there are steps. */
    @Test
    void show_a_task_beside_the_one_whose_answer_asked_for_it() {
      Jobs jobs =
          new Jobs(
              TaskPolicy.once(),
              (job, context) ->
                  job.name().equals("ship") ? TaskOutcome.tell("do bill") : TaskOutcome.done());
      var notebooks = notebooks(server(), jobs);
      notebooks.tell("a", "do ship");
      notebooks.runDue();
      assertThat(jobs.attempts).hasSize(2);
      assertThat(spans("perform Job")).hasSize(2).allSatisfy(under(span("tell notebooks")));
    }

    @Test
    void follow_a_reply_from_wherever_it_came() {
      Jobs jobs =
          new Jobs(
              TaskPolicy.once().within(Duration.ofDays(1)),
              (job, context) ->
                  job.name().equals("ask") ? TaskOutcome.awaitReply() : TaskOutcome.done());
      var notebooks = notebooks(server(), jobs);
      notebooks.tell("a", "do ask");
      notebooks.runDue();
      notebooks.reply("a", jobs.attempts.getFirst().taskId(), "do bill");
      notebooks.runDue();
      SpanData reply = span("reply notebooks");
      assertThat(reply.getTraceId()).isNotEqualTo(span("tell notebooks").getTraceId());
      assertThat(spans("perform Job")).hasSize(2);
      assertThat(spans("perform Job").getFirst()).satisfies(under(span("tell notebooks")));
      assertThat(spans("perform Job").getLast()).satisfies(under(reply));
    }

    @Test
    void show_that_a_task_was_abandoned() {
      Jobs jobs =
          new Jobs(
              TaskPolicy.once().within(Duration.ofDays(1)),
              (job, context) -> TaskOutcome.awaitReply());
      var notebooks = notebooks(server(), jobs);
      notebooks.tell("a", "do ask");
      time.elapse(Duration.ofDays(1), notebooks);
      assertThat(span("abandon Job")).satisfies(under(span("tell notebooks")));
    }

    @Test
    void start_with_the_task_if_nobody_was_tracing_when_it_was_asked_for() {
      notebooks(ObservationRegistry.NOOP, finishing()).tell("a", "do ship");
      notebooks(server(), finishing()).runDue();
      assertThat(span("perform Job").getParentSpanId()).isEqualTo(SpanId.getInvalid());
    }
  }
}
