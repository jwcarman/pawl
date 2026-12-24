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

import java.util.Optional;

/**
 * Performs every kind of task a state machine can ask for.
 *
 * <p>Seal the tasks and write each method as a switch, and the compiler checks that none is
 * missing.
 *
 * @param <T> tasks
 * @param <C> commands
 */
public interface TaskHandler<T, C> {

  /** How hard to try. Asked once, as the task is saved, and kept with it from then on. */
  TaskPolicy policyFor(T task);

  /**
   * Performs one attempt. Throwing means there was no answer, and asks for another try.
   *
   * <p>A task is performed at least once, so an attempt may repeat one that worked but never got to
   * say so. {@link TaskContext#taskId} lets the other side notice.
   */
  TaskOutcome<C> perform(T task, TaskContext context) throws Exception;

  /**
   * What to tell the state machine about a task that will not be tried again. Not that it was not
   * done: it may have been, and only the answer lost.
   *
   * <p>Return empty only when the state machine is not waiting for this task. One that is waiting
   * and hears nothing waits forever.
   *
   * @param context the last attempt made. Its number is zero if there never was one.
   */
  Optional<C> onAbandoned(AbandonedTask<T> abandoned, TaskContext context);
}
