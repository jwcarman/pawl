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

import java.util.UUID;
import org.jwcarman.codec.BoundCodecFactory;
import org.jwcarman.pawl.store.SavedTask;

/** Writes down the tasks of one state machine, and reads them back. */
record TaskCodec<T>(String stateMachine, BoundCodecFactory<Saved.Task, T> codecs) {

  byte[] encode(String instanceId, UUID id, T task) {
    return codecs.create(ref(instanceId, id)).encode(task);
  }

  /** One that cannot be read must not stop the others, so this does not fail. */
  Task<T> read(SavedTask saved) {
    return new Task<>(saved, content(saved));
  }

  private Task.Content<T> content(SavedTask saved) {
    try {
      return new Task.Content.Readable<>(
          Trouble.contain(
              () -> codecs.create(ref(saved.instanceId(), saved.id())).decode(saved.body())));
    } catch (RuntimeException e) {
      return new Task.Content.Unreadable<>(saved.body(), e);
    }
  }

  private Saved.Task ref(String instanceId, UUID id) {
    return new Saved.Task(stateMachine, instanceId, id.toString());
  }
}
