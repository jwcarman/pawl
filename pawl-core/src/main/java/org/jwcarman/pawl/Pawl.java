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

import io.micrometer.observation.ObservationRegistry;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.random.RandomGenerator;
import org.jwcarman.codec.BoundCodecFactory;
import org.jwcarman.codec.Codec;
import org.jwcarman.codec.CodecFactory;
import org.jwcarman.pawl.store.Backend;

/**
 * Durable state machines in the database an application already has. This says where and how they
 * are kept; {@link #stateMachine} says what they do.
 *
 * <p>Each setting returns a changed copy. They all share the state machines made from any of them,
 * so {@link #start} on one starts them all.
 */
public final class Pawl implements AutoCloseable {

  private static final Duration USUAL_POLL_INTERVAL = Duration.ofSeconds(1);

  private static final Codec<byte[]> PLAIN =
      new Codec<>() {
        @Override
        public byte[] encode(byte[] written) {
          return written;
        }

        @Override
        public byte[] decode(byte[] written) {
          return written;
        }
      };

  private final Backend backend;
  private final CodecFactory codecs;
  private final BoundCodecFactory<? super Saved, byte[]> encryption;
  private final Surroundings surroundings;

  private Pawl(
      Backend backend,
      CodecFactory codecs,
      BoundCodecFactory<? super Saved, byte[]> encryption,
      Surroundings surroundings) {
    this.backend = Objects.requireNonNull(backend, "backend must not be null");
    this.codecs = Objects.requireNonNull(codecs, "codecs must not be null");
    this.encryption = Objects.requireNonNull(encryption, "encryption must not be null");
    this.surroundings = surroundings;
  }

  /**
   * As JSON, a sealed type needs Jackson's {@code JsonTypeInfo}, or nothing would say which of its
   * kinds was saved. {@code JsonTypeInfo.Id.SIMPLE_NAME} is a good choice: a class saved under its
   * simple name can be moved, though not renamed.
   *
   * @param backend where to keep them, such as {@code PostgresBackend} from {@code pawl-postgres}
   * @param codecs how to save states, events and tasks, such as {@code JacksonCodecFactory} from
   *     {@code codec-jackson}. What was saved with one may not be readable with another, so settle
   *     this first, and test with the same one. Its codecs must be safe to share between threads,
   *     and the messages of their exceptions may be logged, so should not quote the data. To
   *     compress everything, add that with {@link CodecFactory#andThen}. To encrypt it, see {@link
   *     #encryption}. Ids, names, versions, times and policies are saved as they are, because work
   *     is found by them.
   */
  public static Pawl on(Backend backend, CodecFactory codecs) {
    return new Pawl(
        backend,
        codecs,
        _ -> PLAIN,
        new Surroundings(
            Clock.systemUTC(),
            () -> ThreadLocalRandom.current().nextLong(),
            ObservationRegistry.NOOP,
            USUAL_POLL_INTERVAL,
            false,
            new WorkerGroup()));
  }

  /**
   * Starts performing tasks in the background: those of every state machine made from this, and of
   * any made later. Until then they are only saved, so a server that never calls this leaves them
   * to those that do.
   *
   * <p>Each state machine has a thread that looks for its tasks, and one more for each task while
   * it is performed. Starting again does nothing, unless this has been closed since.
   *
   * @throws IllegalStateException after {@link #stop} or {@link #close} is called, until a close
   *     has seen every running task finish
   */
  public void start() {
    backend.starting();
    surroundings.workers().start();
  }

  /**
   * Takes no more tasks, and does not wait: those running carry on to their end, and what came of
   * them is saved. The rest stay saved, for another server or for when this is started again. A
   * look for tasks that is already under way may still start what it finds.
   *
   * <p>The state machines still take commands. {@link #close} waits for what is running, and must
   * come before another {@link #start}. Stopping what is not started does nothing.
   */
  public void stop() {
    surroundings.workers().stop();
  }

  /**
   * Starts no more tasks, and waits for those running to finish, but not beyond the {@link
   * TaskPolicy#attemptTimeout} of each. Any still running then are interrupted. The state machines
   * still take commands.
   *
   * <p>Never call this from a {@link TaskHandler}, which would be waiting for itself. Call {@link
   * #stop} there. If the thread that waits is interrupted, this returns early, and has to be called
   * again before another {@link #start}.
   */
  @Override
  public void close() {
    surroundings.workers().close();
  }

  /**
   * Encrypts every state, event and task for the one place it belongs, so that it cannot be read if
   * somebody moves it to another. {@code EnvelopeCodec} from {@code codec-crypto} does so like
   * this:
   *
   * <pre>{@code
   * Pawl.on(backend, codecs)
   *     .encryption(EnvelopeCodec.builder(keys).buildBoundFactory(Saved::toBytes));
   * }</pre>
   *
   * <p>Settle this before anything is saved: what was saved without it cannot be read with it. It
   * is used while an instance is locked, so a key service that is asked every time slows everything
   * down.
   *
   * @param encryption gives what to encrypt with for one thing that is saved. It comes after all
   *     that the {@link CodecFactory} does, and must be safe to share between threads.
   */
  public Pawl encryption(BoundCodecFactory<? super Saved, byte[]> encryption) {
    return new Pawl(backend, codecs, encryption, surroundings);
  }

  /** What time it is. The clocks of servers sharing a database should agree. */
  public Pawl clock(Clock time) {
    Objects.requireNonNull(time, "time must not be null");
    return new Pawl(backend, codecs, encryption, surroundings.withClock(time));
  }

  /** Where the jitter in a {@link Backoff} comes from. Must be safe to share between threads. */
  Pawl random(RandomGenerator source) {
    Objects.requireNonNull(source, "source must not be null");
    return new Pawl(backend, codecs, encryption, surroundings.withRandom(source));
  }

  /**
   * Where to report every command, reply, attempt at a task and abandoned task, for metrics and
   * traces. Nowhere, unless told otherwise.
   *
   * <p>If the registry traces, each task is saved with the trace that asked for it, and is
   * performed as part of that trace whenever and wherever that is. This needs W3C Trace Context,
   * which is what Micrometer Tracing uses unless set up otherwise.
   */
  public Pawl observations(ObservationRegistry registry) {
    Objects.requireNonNull(registry, "registry must not be null");
    return new Pawl(backend, codecs, encryption, surroundings.withObservations(registry));
  }

  /**
   * How late a delayed task, a retry, or a task left by another server may be noticed. Tasks this
   * server saves are started at once. A second, unless told otherwise.
   */
  public Pawl pollEvery(Duration interval) {
    if (interval.toMillis() < 1) {
      throw new IllegalArgumentException("the interval must be at least a millisecond");
    }
    return new Pawl(backend, codecs, encryption, surroundings.withPollInterval(interval));
  }

  /**
   * For test tools, such as {@code PawlFixture} from {@code pawl-test}. What is built from this is
   * a {@link TestableStateMachine}: it performs nothing until told to, and fails if anything it
   * saves cannot be read back. Pauses are exactly as long as the {@link Backoff} says, with no
   * jitter, so that a test does the same thing every time.
   */
  public Pawl testable() {
    return new Pawl(backend, codecs, encryption, surroundings.forTesting());
  }

  /**
   * Begins a state machine. What this returns asks for one thing at a time, and then offers {@link
   * StateMachineBuilder#build}.
   *
   * @param name kept with everything saved, so it must not change
   */
  public StateMachineBuilder.NeedsState stateMachine(String name) {
    Ids.requireValid("a state machine's name", name);
    return new StateMachineBuilder.NeedsState(
        new Basis(name, backend, codecs, encryption, surroundings));
  }
}
