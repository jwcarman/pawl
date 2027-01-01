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
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.jwcarman.pawl.store.Store;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Performs an engine's tasks in the background, several at a time.
 *
 * <p>Tasks this process commits are started at once. Polling finds the rest: tasks and retries
 * coming due, and tasks left by other processes. Any number of processes may each run a worker.
 */
final class Worker implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(Worker.class);

  private final Runnable pass;
  private final Runnable detach;
  private final Duration pollInterval;
  private final int atOnce;
  private final Semaphore slots;
  private final Semaphore wake = new Semaphore(1);
  private final ExecutorService performers = Executors.newVirtualThreadPerTaskExecutor();
  private final Thread loop;
  private volatile boolean closing;
  // Only the loop uses this.
  private long nextSettling = System.nanoTime();

  private <T> Worker(Engine<?, ?, ?, T> engine, Duration pollInterval, int atOnce) {
    this.pollInterval = pollInterval;
    this.atOnce = atOnce;
    this.slots = new Semaphore(atOnce);
    this.pass = () -> look(engine);
    Runnable listener = wake::release;
    engine.onWork(listener);
    this.detach = () -> engine.offWork(listener);
    this.loop = Thread.ofVirtual().name("pawl-worker").unstarted(this::loop);
  }

  /**
   * @param pollInterval how late a delayed task, a retry or another process's task may be noticed
   * @param atOnce the most tasks to perform at the same time, not counting any out of time
   */
  static Worker start(Engine<?, ?, ?, ?> engine, Duration pollInterval, int atOnce) {
    Worker worker = new Worker(engine, pollInterval, atOnce);
    worker.loop.start();
    return worker;
  }

  private void loop() {
    while (!closing) {
      try {
        // The answer does not matter: woken or timed out, it is time to look.
        boolean woken = wake.tryAcquire(pollInterval.toMillis(), TimeUnit.MILLISECONDS);
        LOG.trace("looking for work, {}", woken ? "woken" : "polling");
        // Before looking, never after: a wake-up during the pass must cause another.
        wake.drainPermits();
        Trouble.contain(pass);
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
        return;
      } catch (RuntimeException e) {
        LOG.error("could not look for work; trying again in {}", pollInterval, Trouble.loggable(e));
      }
    }
  }

  private <T> void look(Engine<?, ?, ?, T> engine) {
    // However busy the handlers are, and however much is queued ahead. Not on every wake-up, or a
    // long queue would be searched again each time a task finished.
    boolean settling = System.nanoTime() - nextSettling >= 0;
    if (settling) {
      nextSettling = System.nanoTime() + pollInterval.toNanos();
      engine.eachSpent(() -> closing, spent -> settle(engine, spent));
    }
    // Finishing a task frees a slot and wakes the loop, so nothing is lost by stopping for want of
    // one.
    boolean more = true;
    while (more && !closing) {
      more = startSome(engine);
    }
    if (settling) {
      forget(engine);
    }
  }

  /** Tidying up, so it comes last, and must not keep anything from being performed. */
  private void forget(Engine<?, ?, ?, ?> engine) {
    try {
      engine.forget(() -> closing);
    } catch (RuntimeException e) {
      LOG.error("could not forget old replies; it will be tried again", Trouble.loggable(e));
    }
  }

  private static boolean settle(Engine<?, ?, ?, ?> engine, Store.Spent spent) {
    try {
      return engine.settleOrPutOff(spent);
    } catch (RuntimeException e) {
      Trouble.report(LOG, "abandon", spent.taskId(), "it will be tried again", e);
      return false;
    }
  }

  /** Starts as many tasks as there are slots for. Says whether there may be more to start. */
  private <T> boolean startSome(Engine<?, ?, ?, T> engine) {
    int free = slots.drainPermits();
    int started = 0;
    try {
      List<OpenTask<T>> claimed = free == 0 ? List.of() : engine.claim(free);
      for (OpenTask<T> open : claimed) {
        started += start(engine, open) ? 1 : 0;
      }
      return claimed.size() == Engine.PAGE;
    } finally {
      slots.release(free - started);
    }
  }

  /** One that cannot be started must not hold up the others that were claimed with it. */
  private <T> boolean start(Engine<?, ?, ?, T> engine, OpenTask<T> open) {
    try {
      perform(engine, open);
      return true;
    } catch (RuntimeException e) {
      Trouble.report(LOG, "start", open.id(), "it will be presumed lost", e);
      return false;
    }
  }

  /**
   * Performs a task in the background. Its slot is free again when it ends or when its time is up,
   * whichever is first, so attempts that never end cannot use up every slot. One that is out of
   * time is not interrupted: it may yet have an answer.
   */
  private <T> void perform(Engine<?, ?, ?, T> engine, OpenTask<T> open) {
    CompletableFuture<Boolean> ended = new CompletableFuture<>();
    performers.execute(() -> {
      try {
        performAndRecord(engine, open);
      } catch (RuntimeException e) {
        Trouble.report(LOG, "record the outcome of", open.id(), "it will be presumed lost", e);
      } finally {
        ended.complete(true);
      }
    });
    ended
        .completeOnTimeout(false, engine.timeLeft(open).toMillis() + 1, TimeUnit.MILLISECONDS)
        .thenAccept(inTime -> {
          if (Boolean.FALSE.equals(inTime)) {
            LOG.warn(
                "attempt {} at task {} of {} is out of time and still running; starting others in"
                    + " its place",
                open.attemptsMade(),
                open.id(),
                open.instanceId());
          }
          slots.release();
          wake.release();
        });
  }

  private static <T> void performAndRecord(Engine<?, ?, ?, T> engine, OpenTask<T> open) {
    engine
        .obstacleTo(open)
        .ifPresentOrElse(
            obstacle -> engine.handBack(open, obstacle),
            () ->
                engine.observe(
                    open, attempt -> Trouble.contain(whatCameOf(engine, open, attempt))));
  }

  /** Makes the attempt. What it came to is saved when the result is run. */
  private static <T> Runnable whatCameOf(
      Engine<?, ?, ?, T> engine, OpenTask<T> open, Observation attempt) {
    try {
      return Trouble.contain(() -> engine.attempt(open, attempt));
    } catch (Trouble.Broken e) {
      // No more of an answer than an exception is.
      Observations.failed(attempt, e);
      return () -> engine.failed(open, e);
    }
  }

  /**
   * Starts nothing more, and waits for each running attempt to end or to be out of time. One that
   * is out of time is presumed lost, so it is interrupted, and given a moment to stop. Closing
   * again does nothing.
   */
  @Override
  public synchronized void close() {
    if (closing) {
      return;
    }
    closing = true;
    detach.run();
    wake.release();
    try {
      loop.join();
      slots.acquire(atOnce);
      performers.shutdownNow();
      if (!performers.awaitTermination(1, TimeUnit.SECONDS)) {
        LOG.warn("closed, though an attempt that is out of time is still running");
      }
    } catch (InterruptedException _) {
      performers.shutdownNow();
      Thread.currentThread().interrupt();
    }
  }
}
