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
package org.jwcarman.pawl.store;

import java.util.function.Supplier;
import org.jwcarman.codec.BoundCodecFactory;
import org.jwcarman.pawl.Projection;
import org.jwcarman.pawl.Saved;

/**
 * Somewhere that state machines can be kept. It supplies both halves of what is kept, the events
 * and the tasks, because they must be able to share a transaction.
 *
 * <p>Each state machine has an {@link EventStore} and a {@link TaskStore} of its own. Those opened
 * with the same name, on any server, see the same instances, and none sees another name's. A name
 * is 1 to 200 characters, with no control characters.
 *
 * <p>{@code BackendContract} in {@code pawl-test} holds the tests every backend must pass. Until
 * 1.0 these interfaces may change in any release, so a backend of your own may need changing with
 * them.
 */
public interface Backend {

  /**
   * @param states gives the codec for one state. Only for a backend that saves states, so as not to
   *     apply every event each time.
   * @param events gives the codec for one event, which can only be read as the version it was
   *     written as
   */
  <S, E> EventStore<S, E> eventStore(
      String stateMachine,
      Projection<S, E> projection,
      BoundCodecFactory<Saved.Snapshot, S> states,
      BoundCodecFactory<Saved.Event, E> events);

  TaskStore taskStore(String stateMachine);

  /**
   * Called each time a {@link org.jwcarman.pawl.Pawl} starts. Most state machines have been made by
   * then, so it is a chance to complain of a setting for one that has not.
   */
  default void starting() {}

  /**
   * Does {@code work}, and saves all that it writes or, if it throws, none of it. Joins the
   * transaction the caller is in, if there is one: then it is saved with the caller's own writes or
   * not at all.
   */
  <R> R inTransaction(Supplier<R> work);

  /**
   * Runs {@code action} once the transaction commits, or now if there is none. Never runs it if the
   * transaction does not commit.
   */
  void afterCommit(Runnable action);
}
