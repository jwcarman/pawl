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
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.transport.Kind;
import io.micrometer.observation.transport.SenderContext;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * What a registry is told about one state machine, for metrics and traces.
 *
 * <p>A task is performed later, on another thread and perhaps another server, so the trace it
 * belongs to is saved with it, as whatever headers the application's tracer writes. The sender and
 * receiver contexts are how Micrometer is asked to write them and to read them.
 */
record Observations(ObservationRegistry registry, String stateMachine) {

  private static final String SEPARATOR = ": ";
  private static final String OUTCOME = "pawl.outcome";
  private static final String FAILED = "failed";

  /**
   * Observes a command being given to an instance.
   *
   * @param change is given the trace to save with the tasks it creates
   * @param accepted whether what the change came to means that the command was
   */
  <R> R tell(
      String instanceId, Function<Optional<String>, R> change, Predicate<? super R> accepted) {
    var sending = new SenderContext<Map<String, String>>(Map::put, Kind.PRODUCER);
    return command("tell", instanceId, sending, _ -> {}, change, accepted);
  }

  /**
   * As {@link #tell}, for one that answers a task.
   *
   * @param question finds the trace that asked for the task, if a tracer wants to know
   */
  <R> R reply(
      String instanceId,
      UUID taskId,
      Supplier<Optional<String>> question,
      Function<Optional<String>, R> change,
      Predicate<? super R> accepted) {
    return command(
        "reply",
        instanceId,
        new ReplyObservation(() -> headers(question.get())),
        observation -> identify(observation, taskId),
        change,
        accepted);
  }

  private <R> R command(
      String verb,
      String instanceId,
      SenderContext<Map<String, String>> sending,
      Consumer<Observation> also,
      Function<Optional<String>, R> change,
      Predicate<? super R> accepted) {
    Map<String, String> headers = new HashMap<>();
    sending.setCarrier(headers);
    Observation observation =
        Observation.createNotStarted("pawl." + verb, () -> sending, registry)
            .contextualName(verb + " " + stateMachine);
    also.accept(observation);
    return observed(
        observation,
        instanceId,
        () -> {
          R result = change.apply(written(headers));
          observation.lowCardinalityKeyValue(
              OUTCOME, accepted.test(result) ? "accepted" : "ignored");
          return result;
        });
  }

  /**
   * Observes one attempt at a task, and saving what it came to. A failure, until {@link #cameTo} is
   * told otherwise.
   */
  void attempt(OpenTask<?> open, Consumer<Observation> work) {
    Observation observation =
        received("pawl.task", "perform", open)
            .highCardinalityKeyValue("pawl.task.attempt", String.valueOf(open.attemptsMade()));
    observed(
        observation,
        open.instanceId(),
        () -> {
          work.accept(observation);
          return null;
        });
  }

  static void cameTo(Observation attempt, TaskOutcome<?> outcome) {
    switch (outcome) {
      case TaskOutcome.Finished<?> _ -> attempt.lowCardinalityKeyValue(OUTCOME, "finished");
      case TaskOutcome.AwaitingReply<?> _ ->
          attempt.lowCardinalityKeyValue(OUTCOME, "awaiting_reply");
    }
  }

  static void failed(Observation attempt, Exception cause) {
    attempt.error(Trouble.loggable(cause));
  }

  /** Notes that a task was abandoned. It takes no time: what matters is that it happened. */
  void abandoned(OpenTask<?> open, AbandonedTask<?> abandoned) {
    received("pawl.task.abandoned", "abandon", open)
        .lowCardinalityKeyValue("pawl.state.machine", stateMachine)
        .lowCardinalityKeyValue(OUTCOME, lowerCase(abandoned.getClass().getSimpleName()))
        .highCardinalityKeyValue("pawl.instance.id", open.instanceId())
        .start()
        .stop();
  }

  private Observation received(String name, String verb, OpenTask<?> open) {
    String type = open.task().map(Observations::typeOf).orElse("unreadable");
    Observation observation =
        Observation.createNotStarted(
                name,
                () -> new TaskObservation(headers(open.traceContext()), open.isPutOff()),
                registry)
            .contextualName(verb + " " + type)
            .lowCardinalityKeyValue("pawl.task.type", type);
    identify(observation, open.id());
    return observation;
  }

  /** An anonymous class has no name of its own, and some registries take no empty tag. */
  private static String typeOf(Object task) {
    String name = task.getClass().getSimpleName();
    return name.isEmpty() ? "anonymous" : name;
  }

  private static void identify(Observation observation, UUID taskId) {
    observation.highCardinalityKeyValue("pawl.task.id", taskId.toString());
  }

  private <R> R observed(Observation observation, String instanceId, Supplier<R> work) {
    observation
        .lowCardinalityKeyValue("pawl.state.machine", stateMachine)
        .lowCardinalityKeyValue(OUTCOME, FAILED)
        .highCardinalityKeyValue("pawl.instance.id", instanceId)
        .start();
    try (var _ = observation.openScope()) {
      return work.get();
    } catch (RuntimeException e) {
      // Not Observation.observe, which would pass on what an exception may quote of the data.
      observation.error(Trouble.loggable(e));
      throw e;
    } finally {
      observation.stop();
    }
  }

  /** A line for each header, as HTTP has them. No header's value can hold a line break. */
  private static Optional<String> written(Map<String, String> headers) {
    return headers.isEmpty()
        ? Optional.empty()
        : Optional.of(
            headers.entrySet().stream()
                .map(header -> header.getKey() + SEPARATOR + header.getValue())
                .collect(Collectors.joining("\n")));
  }

  private static Map<String, String> headers(Optional<String> traceContext) {
    return traceContext.map(Observations::read).orElse(Map.of());
  }

  /** Skips what is not a header: losing a trace must never lose a task. */
  private static Map<String, String> read(String traceContext) {
    Map<String, String> headers = new HashMap<>();
    traceContext
        .lines()
        .map(line -> line.split(SEPARATOR, 2))
        .filter(header -> header.length == 2)
        .forEach(header -> headers.put(header[0], header[1]));
    return headers;
  }

  private static String lowerCase(Object value) {
    return value.toString().toLowerCase(Locale.ROOT);
  }
}
