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
 * What became of a reply to a task.
 *
 * <p>Inside the caller's transaction none of it is committed yet, and if the caller does not commit
 * it never happened.
 *
 * @param <S> states
 * @param <E> events
 */
public sealed interface ReplyOutcome<S, E> {

  /**
   * Something happened, and the task is over.
   *
   * @param state where the reply left the instance
   * @param events all that came of the reply, oldest first, which can be more than it asked for
   */
  record Accepted<S, E>(S state, List<Recorded<E>> events) implements ReplyOutcome<S, E> {
    public Accepted {
      events = List.copyOf(events);
    }
  }

  /**
   * Nothing happened, because the state machine had no use for the reply. The task still waits for
   * one it can use.
   *
   * @param state where the reply found the instance
   */
  record Ignored<S, E>(S state) implements ReplyOutcome<S, E> {}

  /**
   * Nothing happened, because another reply was accepted first. Only known for as long as {@link
   * StateMachineBuilder#rememberReplies} says.
   *
   * @param state where the reply found the instance
   */
  record AlreadyAnswered<S, E>(S state) implements ReplyOutcome<S, E> {}

  /**
   * Nothing happened, because the task's deadline had passed. Only known for as long as {@link
   * StateMachineBuilder#rememberReplies} says.
   *
   * @param state where the reply found the instance. If the state machine is yet to hear that time
   *     ran out, this does not show it.
   */
  record Expired<S, E>(S state) implements ReplyOutcome<S, E> {}

  /**
   * Nothing happened, because the instance has no such task waiting, as far as anybody remembers.
   * It may be over or not attempted yet, belong to another instance, or never have existed.
   */
  record NotWaiting<S, E>() implements ReplyOutcome<S, E> {}
}
