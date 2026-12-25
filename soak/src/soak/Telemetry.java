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

import io.micrometer.core.instrument.Clock;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.observation.DefaultMeterObservationHandler;
import io.micrometer.observation.ObservationHandler.FirstMatchingCompositeObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.registry.otlp.OtlpConfig;
import io.micrometer.registry.otlp.OtlpMeterRegistry;
import io.micrometer.tracing.handler.DefaultTracingObservationHandler;
import io.micrometer.tracing.handler.PropagatingReceiverTracingObservationHandler;
import io.micrometer.tracing.handler.PropagatingSenderTracingObservationHandler;
import io.micrometer.tracing.otel.bridge.OtelCurrentTraceContext;
import io.micrometer.tracing.otel.bridge.OtelPropagator;
import io.micrometer.tracing.otel.bridge.OtelTracer;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.exporter.otlp.http.trace.OtlpHttpSpanExporter;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.jwcarman.pawl.PawlTracing;

/** Where one server's metrics and traces go: the collector at SOAK_OTLP, or nowhere without one. */
record Telemetry(ObservationRegistry registry, Runnable closing) implements AutoCloseable {

  static Telemetry of(String server) {
    String url = System.getenv("SOAK_OTLP");
    if (url == null) {
      return new Telemetry(ObservationRegistry.NOOP, () -> {});
    }
    Map<String, String> who = Map.of("service.name", "pawl-soak", "service.instance.id", server);
    var meters = new OtlpMeterRegistry(new OtlpConfig() {
          @Override
          public String get(String key) {
            return null;
          }

          @Override
          public String url() {
            return url + "/v1/metrics";
          }

          @Override
          public Duration step() {
            return Duration.ofSeconds(15);
          }

          @Override
          public Map<String, String> resourceAttributes() {
            return who;
          }
        }, Clock.SYSTEM);
    new JvmMemoryMetrics().bindTo(meters);
    new JvmThreadMetrics().bindTo(meters);
    var collections = new JvmGcMetrics();
    collections.bindTo(meters);

    var attributes = Attributes.builder();
    who.forEach((key, value) -> attributes.put(AttributeKey.stringKey(key), value));
    var exporter = OtlpHttpSpanExporter.builder().setEndpoint(url + "/v1/traces").build();
    var provider =
        SdkTracerProvider.builder()
            .setResource(Resource.create(attributes.build()))
            .addSpanProcessor(BatchSpanProcessor.builder(exporter).setMaxQueueSize(8192).build())
            .build();
    var otel = provider.get("soak");
    var tracer = new OtelTracer(otel, new OtelCurrentTraceContext(), event -> {});
    var propagator =
        new OtelPropagator(ContextPropagators.create(W3CTraceContextPropagator.getInstance()), otel);
    var registry = ObservationRegistry.create();
    registry
        .observationConfig()
        .observationHandler(DefaultMeterObservationHandler.builder(meters).build())
        .observationHandler(
            new FirstMatchingCompositeObservationHandler(
                new PawlTracing(tracer, propagator),
                new PropagatingSenderTracingObservationHandler<>(tracer, propagator),
                new PropagatingReceiverTracingObservationHandler<>(tracer, propagator),
                new DefaultTracingObservationHandler(tracer)));
    return new Telemetry(registry, () -> {
          provider.shutdown().join(5, TimeUnit.SECONDS);
          collections.close();
          meters.close();
        });
  }

  /** Sends what is left. */
  @Override
  public void close() {
    closing.run();
  }
}
