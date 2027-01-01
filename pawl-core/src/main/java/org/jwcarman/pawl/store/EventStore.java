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

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.jwcarman.pawl.Recorded;

/**
 * What has happened to the instances of one state machine, and so where each is now. Used from many
 * threads at once.
 *
 * <p>How it works out the current state is its own business: it may apply every event each time, or
 * save a state now and then to start from. Nobody can tell which.
 */
public interface EventStore<S, E> {

  /** Where an instance is. One to which nothing has happened is in its initial state. */
  Current<S> current(String instanceId);

  /** Everything that has happened to an instance, oldest first. */
  List<Recorded<E>> history(String instanceId);

  /**
   * Where an instance is, and nobody else can change it until the transaction ends. Waits for
   * whoever has it locked, and fails if there is no transaction. An instance need not have a
   * history to be locked.
   *
   * <p>If it cannot be read this throws, and the instance is locked all the same.
   */
  Current<S> lock(String instanceId);

  /** As {@link #lock}, but empty rather than wait long if somebody else has it. */
  Optional<Current<S>> tryLock(String instanceId);

  /**
   * Records that more has happened, and says where that leads. The instance must be locked, and as
   * it was when it was read.
   *
   * <p>The events are applied before they are saved, so one that the state cannot take fails this
   * and not every later read.
   *
   * @param now whole milliseconds
   */
  Current<S> append(Current<S> current, List<? extends E> events, Instant now);
}
