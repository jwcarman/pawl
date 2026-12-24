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

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.jwcarman.codec.CodecException;
import org.jwcarman.pawl.store.Store;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Performs an engine's tasks in the background, several at a time.
 *
 * <p>Tasks this process commits are started at once. Polling finds the rest: timers and retries
 * coming due, and tasks left by other processes. Any number of processes may each run a worker.
 */
final class Worker implements AutoCloseable {

  private static final Logger LOG = LoggerFactory.getLogger(Worker.class);

  private final Runnable pass;
  private final Runnable detach;
  private final Duration pollInterval;
  private final Semaphore slots;
  private final Semaphore wake = new Semaphore(1);
  private final ExecutorService performers = Executors.newVirtualThreadPerTaskExecutor();
  private final Thread loop;
  private volatile boolean closing;

  private <T> Worker(Engine<?, ?, ?, T> engine, Duration pollInterval, int atOnce) {
    this.pollInterval = pollInterval;
    this.slots = new Semaphore(atOnce);
    this.pass = () -> startDue(engine);
    Runnable listener = wake::release;
    engine.onWork(listener);
    this.detach = () -> engine.offWork(listener);
    this.loop = Thread.ofVirtual().name("pawl-worker").unstarted(this::loop);
  }

  /**
   * @param pollInterval how late a timer, a retry or another process's task may be noticed
   * @param atOnce the most tasks to perform at the same time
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
        pass.run();
      } catch (InterruptedException _) {
        Thread.currentThread().interrupt();
        return;
      } catch (RuntimeException e) {
        LOG.error("could not look for work; trying again in {}", pollInterval, e);
      }
    }
  }

  private <T> void startDue(Engine<?, ?, ?, T> engine) {
    int skip = 0;
    while (!closing) {
      List<Store.Due> page = engine.due(skip);
      boolean progress = false;
      for (Store.Due due : page) {
        // Finishing a task frees a slot and wakes the loop, so nothing is lost by stopping.
        if (closing || !slots.tryAcquire()) {
          return;
        }
        progress |= start(engine, due);
      }
      if (progress) {
        skip = 0;
      } else if (page.size() == Engine.PAGE) {
        skip += page.size();
      } else {
        return;
      }
    }
  }

  /** Holds one slot on entry, and gives it back unless there is something to perform. */
  private <T> boolean start(Engine<?, ?, ?, T> engine, Store.Due due) {
    boolean performing = false;
    try {
      Engine.Claim<T> claim = engine.claim(due);
      if (claim.task().isPresent()) {
        OpenTask<T> open = claim.task().get();
        performers.execute(() -> perform(engine, open));
        performing = true;
      }
      return claim.changed();
    } catch (RuntimeException e) {
      report("start", due.taskId(), "it will be tried again", e);
      return false;
    } finally {
      if (!performing) {
        slots.release();
      }
    }
  }

  private <T> void perform(Engine<?, ?, ?, T> engine, OpenTask<T> open) {
    try {
      engine.perform(open);
    } catch (RuntimeException e) {
      report("record the outcome of", open.id(), "it will be presumed lost", e);
    } finally {
      slots.release();
      wake.release();
    }
  }

  /** The cause of a codec's failure can quote the data, so only its own message is logged. */
  private static void report(String what, UUID taskId, String next, RuntimeException e) {
    if (e instanceof CodecException) {
      LOG.error("could not {} task {}; {}: {}", what, taskId, next, e.getMessage());
    } else {
      LOG.error("could not {} task {}; {}", what, taskId, next, e);
    }
  }

  /** Starts nothing more, and waits for what is running to finish. */
  @Override
  public void close() {
    closing = true;
    detach.run();
    wake.release();
    try {
      loop.join();
    } catch (InterruptedException _) {
      Thread.currentThread().interrupt();
    }
    performers.close();
  }
}
