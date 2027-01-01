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

import java.util.List;
import org.jwcarman.pawl.Pawl;
import org.springframework.context.SmartLifecycle;

/**
 * Performs tasks while the application is running: from when all its beans are in place, until just
 * before they begin to stop. It is in the last phase there is, so it starts last and stops first.
 */
final class PawlLifecycle implements SmartLifecycle {

  private final List<Pawl> pawls;
  private final boolean performsTasks;
  private volatile boolean running;

  PawlLifecycle(List<Pawl> pawls, boolean performsTasks) {
    this.pawls = List.copyOf(pawls);
    this.performsTasks = performsTasks;
  }

  @Override
  public boolean isAutoStartup() {
    return performsTasks;
  }

  @Override
  public void start() {
    // First, so that those already started are closed if another cannot be.
    running = true;
    pawls.forEach(Pawl::start);
  }

  @Override
  public void stop() {
    running = false;
    // All of them first, so that none takes another task while one before it finishes.
    pawls.forEach(Pawl::stop);
    pawls.forEach(Pawl::close);
  }

  @Override
  public boolean isRunning() {
    return running;
  }
}
