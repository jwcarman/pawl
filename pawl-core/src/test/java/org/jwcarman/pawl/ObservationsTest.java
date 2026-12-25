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
import io.micrometer.observation.transport.ReceiverContext;
import io.micrometer.observation.transport.SenderContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.handler.DefaultTracingObservationHandler;
import io.micrometer.tracing.handler.PropagatingReceiverTracingObservationHandler;
import io.micrometer.tracing.handler.PropagatingSenderTracingObservationHandler;
import io.micrometer.tracing.otel.bridge.OtelCurrentTraceContext;
import io.micrometer.tracing.otel.bridge.OtelPropagator;
import io.micrometer.tracing.otel.bridge.OtelTracer;
import io.micrometer.tracing.propagation.Propagator;
import io.opentelemetry.api.baggage.propagation.W3CBaggagePropagator;
import io.opentelemetry.api.trace.SpanId;
import io.opentelemetry.api.trace.TracerProvider;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.extension.trace.propagation.B3Propagator;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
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

    /** Whoever it comes from, a command is a command. */
    @Test
    void count_what_tasks_have_to_say() {
      var notebooks =
          notebooks(
              registry,
              new Jobs(TaskPolicy.once(), (job, context) -> TaskOutcome.tell("nonsense")));
      notebooks.tell("a", "do ship");
      notebooks.runDue();
      assertThat(stopped)
          .filteredOn(context -> context.getName().equals("pawl.tell"))
          .satisfiesExactly(
              first ->
                  assertThatContext(first).hasLowCardinalityKeyValue("pawl.outcome", "accepted"),
              second ->
                  assertThatContext(second).hasLowCardinalityKeyValue("pawl.outcome", "ignored"));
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
    private final TracerProvider tracers = provider;

    /** Each server has its own, and only the database between them. */
    private ObservationRegistry server() {
      return server(W3CTraceContextPropagator.getInstance());
    }

    private ObservationRegistry server(TextMapPropagator format) {
      return server(format, true);
    }

    /** What an application has that does not register {@link PawlTracing}. */
    private ObservationRegistry serverWithoutLinks() {
      return server(W3CTraceContextPropagator.getInstance(), false);
    }

    private ObservationRegistry server(TextMapPropagator format, boolean links) {
      var otel = tracers.get("test");
      var current = new OtelCurrentTraceContext();
      var tracer = new OtelTracer(otel, current, event -> {});
      var propagator = new OtelPropagator(ContextPropagators.create(format), otel);
      var registry = ObservationRegistry.create();
      List<ObservationHandler<? extends Observation.Context>> handlers = new ArrayList<>();
      if (links) {
        handlers.add(new PawlTracing(tracer, propagator));
      }
      handlers.add(new PropagatingSenderTracingObservationHandler<>(tracer, propagator));
      handlers.add(new PropagatingReceiverTracingObservationHandler<>(tracer, propagator));
      handlers.add(new DefaultTracingObservationHandler(tracer));
      registry
          .observationConfig()
          .observationHandler(
              new ObservationHandler.FirstMatchingCompositeObservationHandler(handlers));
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

    private static Jobs doingNothing() {
      return new Jobs(TaskPolicy.once(), (job, context) -> TaskOutcome.done());
    }

    private static Consumer<SpanData> linkedTo(SpanData origin) {
      return span ->
          assertThat(span.getLinks())
              .singleElement()
              .satisfies(link -> {
                assertThat(link.getSpanContext().getTraceId()).isEqualTo(origin.getTraceId());
                assertThat(link.getSpanContext().getSpanId()).isEqualTo(origin.getSpanId());
                assertThat(link.getSpanContext().isSampled()).isTrue();
              });
    }

    private static final Consumer<SpanData> BEGINNING_A_TRACE =
        span -> assertThat(span.getParentSpanId()).isEqualTo(SpanId.getInvalid());

    @Test
    void go_on_when_another_server_performs_the_task() {
      var request = server();
      Observation.createNotStarted("request", request)
          .observe(() -> notebooks(request, doingNothing()).tell("a", "do ship"));
      notebooks(server(), doingNothing()).runDue();
      assertThat(span("tell notebooks")).satisfies(under(span("request")));
      assertThat(span("perform Job"))
          .satisfies(under(span("tell notebooks")))
          .satisfies(linkedTo(span("tell notebooks")));
    }

    @Test
    void go_on_whatever_headers_the_tracer_writes() {
      var b3 = B3Propagator.injectingMultiHeaders();
      notebooks(server(b3), doingNothing()).tell("a", "do ship");
      notebooks(server(b3), doingNothing()).runDue();
      assertThat(span("perform Job")).satisfies(under(span("tell notebooks")));
    }

    /** What a tracing vendor or the application added to the trace, all the way through. */
    @Test
    void bring_along_what_came_with_the_request() {
      var format =
          TextMapPropagator.composite(
              W3CTraceContextPropagator.getInstance(), W3CBaggagePropagator.getInstance());
      var request = new ReceiverContext<Map<String, String>>(Map::get);
      request.setCarrier(
          Map.of(
              "traceparent", "00-" + "a".repeat(32) + "-" + "b".repeat(16) + "-01",
              "tracestate", "vendor=thing",
              "baggage", "tenant=acme"));
      var first = server(format);
      Observation.createNotStarted("request", () -> request, first)
          .observe(() -> notebooks(first, finishing()).tell("a", "do ship"));

      var second = server(format);
      Map<String, String> sent = new HashMap<>();
      Jobs jobs =
          new Jobs(
              TaskPolicy.once(),
              (job, context) -> {
                call(second, sent);
                return TaskOutcome.done();
              });
      notebooks(second, jobs).runDue();
      assertThat(sent)
          .containsEntry("tracestate", "vendor=thing")
          .containsEntry("baggage", "tenant=acme");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "nonsense", "traceparent: nonsense", "\n: \n"})
    void start_with_the_task_if_what_was_saved_makes_no_sense(String traceContext) {
      notebooks(ObservationRegistry.NOOP, finishing()).tell("a", "do ship");
      shelf.retrace(traceContext);
      notebooks(server(), finishing()).runDue();
      assertThat(span("perform Job").getParentSpanId()).isEqualTo(SpanId.getInvalid());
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

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void show_which_answer_asked_for_a_task(boolean links) {
      Jobs jobs =
          new Jobs(
              TaskPolicy.once(),
              (job, context) ->
                  job.name().equals("ship") ? TaskOutcome.tell("do bill") : TaskOutcome.done());
      var notebooks = notebooks(server(W3CTraceContextPropagator.getInstance(), links), jobs);
      notebooks.tell("a", "do ship");
      notebooks.runDue();
      // Each is reported as it ends, so the attempt comes after the answer it gave.
      SpanData told = spans("tell notebooks").getFirst();
      SpanData answered = spans("tell notebooks").getLast();
      SpanData ship = spans("perform Job").getFirst();
      SpanData bill = spans("perform Job").getLast();
      assertThat(ship).satisfies(under(told));
      assertThat(answered).satisfies(under(ship));
      assertThat(bill).satisfies(under(answered));
    }

    /** Or a task that asks for itself again every day would have a trace without end. */
    @Test
    void begin_again_with_a_task_that_was_put_off() {
      Jobs daily = new Jobs(TaskPolicy.once(), (job, context) -> TaskOutcome.tell("tomorrow ship"));
      var notebooks = notebooks(server(), daily);
      notebooks.tell("a", "tomorrow ship");
      time.elapse(Duration.ofDays(2), notebooks);
      List<SpanData> told = spans("tell notebooks");
      List<SpanData> performed = spans("perform Job");
      assertThat(performed).hasSize(2).allSatisfy(BEGINNING_A_TRACE);
      assertThat(performed.getFirst()).satisfies(linkedTo(told.get(0)));
      assertThat(told.get(1)).satisfies(under(performed.getFirst()));
      assertThat(performed.getLast()).satisfies(linkedTo(told.get(1)));
      assertThat(performed).extracting(SpanData::getTraceId).doesNotHaveDuplicates();
    }

    @Test
    void begin_again_even_without_links() {
      var notebooks = notebooks(serverWithoutLinks(), doingNothing());
      notebooks.tell("a", "tomorrow ship");
      time.elapse(Duration.ofDays(1), notebooks);
      assertThat(span("perform Job")).satisfies(BEGINNING_A_TRACE);
      assertThat(span("perform Job").getTraceId())
          .isNotEqualTo(span("tell notebooks").getTraceId());
    }

    @Test
    void bring_baggage_along_to_a_task_that_was_put_off() {
      var format =
          TextMapPropagator.composite(
              W3CTraceContextPropagator.getInstance(), W3CBaggagePropagator.getInstance());
      notebooks(ObservationRegistry.NOOP, doingNothing()).tell("a", "tomorrow ship");
      shelf.retrace(
          "traceparent: 00-" + "a".repeat(32) + "-" + "b".repeat(16) + "-01\nbaggage: tenant=acme");
      var registry = server(format);
      Map<String, String> sent = new HashMap<>();
      Jobs jobs =
          new Jobs(
              TaskPolicy.once(),
              (job, context) -> {
                call(registry, sent);
                return TaskOutcome.done();
              });
      time.elapse(Duration.ofDays(1), notebooks(registry, jobs));
      assertThat(sent).containsEntry("baggage", "tenant=acme");
      assertThat(sent.get("traceparent")).doesNotContain("a".repeat(32));
    }

    private static void call(ObservationRegistry registry, Map<String, String> sent) {
      var call = new SenderContext<Map<String, String>>(Map::put);
      call.setCarrier(sent);
      Observation.createNotStarted("call the supplier", () -> call, registry).observe(() -> {});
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
      assertThat(reply).satisfies(BEGINNING_A_TRACE).satisfies(linkedTo(span("tell notebooks")));
      assertThat(spans("perform Job")).hasSize(2);
      assertThat(spans("perform Job").getFirst()).satisfies(under(span("tell notebooks")));
      assertThat(spans("perform Job").getLast()).satisfies(under(reply));
    }

    @Test
    void follow_a_reply_to_nothing_from_wherever_it_came() {
      var registry = server();
      var notebooks = notebooks(registry, doingNothing());
      Observation.createNotStarted("request", registry)
          .observe(() -> notebooks.reply("a", new UUID(0, 0).toString(), "late"));
      assertThat(span("reply notebooks")).satisfies(under(span("request")));
      assertThat(span("reply notebooks").getLinks()).isEmpty();
    }

    @Test
    void leave_everything_else_to_the_other_handlers() {
      var tracing = new PawlTracing(Tracer.NOOP, Propagator.NOOP);
      assertThat(tracing.supportsContext(new Observation.Context())).isFalse();
      assertThat(tracing.supportsContext(new SenderContext<>((to, key, value) -> {}))).isFalse();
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
