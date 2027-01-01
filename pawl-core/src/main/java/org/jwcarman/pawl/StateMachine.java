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

import java.util.List;

/**
 * Durable instances of one state machine, each known by an id of the application's choosing.
 *
 * <p>An id is unique within its state machine, not across all of them. It ends up in logs, so keep
 * anything private out of it.
 *
 * @param <S> states
 * @param <C> commands
 * @param <E> events
 */
public interface StateMachine<S, C, E> extends AutoCloseable {

  /**
   * Sends a command. An instance nobody has told anything is in its initial state.
   *
   * <p>Joins the caller's transaction if there is one, so no task it leads to is performed until
   * the caller commits, and never if the caller does not.
   */
  TellOutcome<S, E> tell(String instanceId, C command);

  /**
   * Answers a task, which ends it. A reply the state machine ignores does not: the task goes on
   * waiting for one it can use.
   *
   * <p>Usually the task is waiting for a reply. One whose last attempt failed can be answered too,
   * because that attempt may have asked the question before it failed.
   *
   * <p>Safe to call with whatever comes in: a reply that is late, repeated or for a task this
   * instance does not have changes nothing, and is {@link ReplyOutcome.NotWaiting} unless {@link
   * StateMachineBuilder#rememberReplies} lets more be said. It is not a check on who is answering.
   *
   * @param instanceId from {@link TaskContext#instanceId}
   * @param taskId from {@link TaskContext#taskId}
   */
  ReplyOutcome<S, E> reply(String instanceId, String taskId, C command);

  /**
   * Where the instance is now. One to which nothing has happened is in the initial state, whether
   * or not anybody has used its id, and has an empty {@link #history}.
   */
  S state(String instanceId);

  /** Everything that has happened to an instance, oldest first. */
  List<Recorded<E>> history(String instanceId);

  /**
   * Starts no more tasks, and waits for those running to finish, but not beyond the {@link
   * TaskPolicy#attemptTimeout} of each. Any still running then are interrupted.
   */
  @Override
  void close();
}
