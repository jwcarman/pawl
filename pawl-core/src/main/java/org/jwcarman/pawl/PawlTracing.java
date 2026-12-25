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

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.tracing.Link;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.handler.TracingObservationHandler;
import io.micrometer.tracing.propagation.Propagator;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Links a task to the command that asked for it, and a reply to the question it answers, as
 * OpenTelemetry's conventions for messages ask. Micrometer's own handlers know nothing of links, so
 * without this there are none, and a task that was put off cannot be followed back.
 *
 * <p>Register it ahead of Micrometer's tracing handlers, in the same {@link
 * ObservationHandler.FirstMatchingCompositeObservationHandler}. The Spring Boot starter does. It
 * leaves every observation that is not Pawl's to them.
 *
 * <p>It can only link to a trace that was saved as W3C Trace Context.
 */
public final class PawlTracing implements TracingObservationHandler<Observation.Context> {

  private static final Pattern TRACE_PARENT =
      Pattern.compile("[0-9a-f]{2}-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2}).*");
  private static final int SAMPLED = 1;

  private final Tracer tracer;
  private final Propagator propagator;

  public PawlTracing(Tracer tracer, Propagator propagator) {
    this.tracer = Objects.requireNonNull(tracer, "tracer must not be null");
    this.propagator = Objects.requireNonNull(propagator, "propagator must not be null");
  }

  @Override
  public Tracer getTracer() {
    return tracer;
  }

  @Override
  public boolean supportsContext(Observation.Context context) {
    return context instanceof TaskObservation || context instanceof ReplyObservation;
  }

  @Override
  public void onStart(Observation.Context context) {
    getTracingContext(context)
        .setSpan(
            context instanceof TaskObservation task
                ? started(task)
                : started((ReplyObservation) context));
  }

  @Override
  public void onStop(Observation.Context context) {
    Span span = getRequiredSpan(context);
    span.name(getSpanName(context));
    tagSpan(context, span);
    endSpan(context, span);
  }

  private Span started(TaskObservation task) {
    Span.Builder span = propagator.extract(task.origin(), Map::get).kind(Span.Kind.CONSUMER);
    if (task.isPutOff()) {
      span.setNoParent();
    }
    linkTo(task.origin()).ifPresent(span::addLink);
    return span.start();
  }

  private Span started(ReplyObservation reply) {
    Span.Builder builder = tracer.spanBuilder().kind(Span.Kind.PRODUCER);
    Span parent = getParentSpan(reply);
    if (parent != null) {
      builder.setParent(parent.context());
    }
    linkTo(reply.question()).ifPresent(builder::addLink);
    Span span = builder.start();
    propagator.inject(span.context(), reply.getCarrier(), Map::put);
    return span;
  }

  private Optional<Link> linkTo(Map<String, String> headers) {
    Matcher parent = TRACE_PARENT.matcher(headers.getOrDefault("traceparent", ""));
    if (!parent.matches()) {
      return Optional.empty();
    }
    TraceContext linked =
        tracer
            .traceContextBuilder()
            .traceId(parent.group(1))
            .spanId(parent.group(2))
            .sampled((Integer.parseInt(parent.group(3), 16) & SAMPLED) != 0)
            .build();
    return Optional.of(new Link(linked));
  }
}
