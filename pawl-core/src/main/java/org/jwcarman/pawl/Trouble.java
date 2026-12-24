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
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import org.jwcarman.codec.CodecException;
import org.slf4j.Logger;

/** What a thread that must go on does about code that fails. */
final class Trouble {

  private Trouble() {}

  /**
   * Runs {@code code} here. Whatever it throws comes out as an exception: an {@code Error}, such as
   * a failed assertion in the application's rules, is the cause of an {@link ExecutionException}.
   */
  static <R> R contain(Callable<R> code) throws Exception {
    FutureTask<R> task = new FutureTask<>(code);
    task.run();
    try {
      return task.get();
    } catch (ExecutionException e) {
      if (e.getCause() instanceof Exception cause) {
        throw cause;
      }
      throw e;
    }
  }

  static void contain(Runnable code) throws Exception {
    contain(() -> {
      code.run();
      return null;
    });
  }

  /** The cause of a codec's failure can quote the data, so only its own message is logged. */
  static void report(Logger log, String what, UUID taskId, String next, Exception e) {
    if (e instanceof CodecException) {
      log.error("could not {} task {}; {}: {}", what, taskId, next, e.getMessage());
    } else {
      log.error("could not {} task {}; {}", what, taskId, next, e);
    }
  }
}
