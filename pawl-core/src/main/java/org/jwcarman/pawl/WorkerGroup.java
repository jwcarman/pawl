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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The state machines of one {@link Pawl}, and the worker of each while they are started.
 *
 * <p>Nothing waits while holding the lock, so that stopping never has to wait for a close.
 */
final class WorkerGroup {

  private static final Logger LOG = LoggerFactory.getLogger(WorkerGroup.class);

  private enum Phase {
    IDLE,
    STARTED,
    /** From when it is told to stop or close, until a close has seen every worker finish. */
    STOPPED
  }

  private final Map<String, Supplier<Worker>> starters = new LinkedHashMap<>();
  private final List<Worker> running = new ArrayList<>();
  private final Set<String> idle = ConcurrentHashMap.newKeySet();
  private volatile Phase phase = Phase.IDLE;

  /** Starts its worker at once if the others have been. */
  synchronized void add(String stateMachine, Supplier<Worker> starter) {
    if (starters.putIfAbsent(stateMachine, starter) != null) {
      throw new IllegalStateException(
          "there already is a state machine called "
              + stateMachine
              + ", and two would take each other's tasks");
    }
    if (phase == Phase.STARTED) {
      running.add(starter.get());
    }
  }

  synchronized void start() {
    if (phase == Phase.STOPPED) {
      throw new IllegalStateException(
          "this was stopped and may still be finishing tasks; call close(), which waits for them,"
              + " before starting it again");
    }
    if (phase == Phase.IDLE) {
      phase = Phase.STARTED;
      starters.values().forEach(starter -> running.add(starter.get()));
    }
  }

  /**
   * Says so, once, if a task is due and nobody here would perform it. Takes no lock, because the
   * tasks that {@link #close} waits for lead here.
   */
  void due(String stateMachine) {
    if (phase != Phase.STARTED && idle.add(stateMachine)) {
      LOG.info(
          "a task of {} is due, but this server is not performing any, so it is left until this one is"
              + " started or another gets to it",
          stateMachine);
    }
  }

  synchronized void stop() {
    if (phase == Phase.STARTED) {
      phase = Phase.STOPPED;
      running.forEach(Worker::stop);
    }
  }

  void close() {
    // All of them first, so that they finish side by side and not one after another.
    List<Worker> stopped = stopAll();
    stopped.forEach(Worker::close);
    // Whoever was interrupted did not see them finish, so that is left to the next to close this.
    if (!Thread.currentThread().isInterrupted()) {
      closed(stopped);
    }
  }

  /** At one go, or another start could come between, and its workers be taken for these. */
  private synchronized List<Worker> stopAll() {
    stop();
    return List.copyOf(running);
  }

  /** If somebody else closed them first, there may be others running by now. */
  private synchronized void closed(List<Worker> workers) {
    running.removeAll(workers);
    if (phase == Phase.STOPPED && running.isEmpty()) {
      phase = Phase.IDLE;
    }
  }
}
