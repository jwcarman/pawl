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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;
import org.jwcarman.codec.CodecException;
import org.jwcarman.codec.InvalidPayloadException;
import org.jwcarman.codec.UnsupportedFormatException;
import org.slf4j.Logger;

/** What a thread that must go on does about code that fails. */
final class Trouble {

  private Trouble() {}

  /** An {@code Error}, such as a failed assertion in the application's rules, as an exception. */
  static final class Broken extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private Broken(Throwable error) {
      super(error);
    }
  }

  /** What a codec said and where, without its cause. */
  private static final class Unquoted extends RuntimeException {
    private static final long serialVersionUID = 1L;

    private Unquoted(CodecException e) {
      super(e.getMessage(), null, false, true);
      setStackTrace(e.getStackTrace());
    }
  }

  /** Runs {@code code} here. An {@code Error} comes out as {@link Broken}. */
  static <R> R contain(Supplier<R> code) {
    try {
      return CompletableFuture.supplyAsync(code, Runnable::run).join();
    } catch (CompletionException e) {
      if (e.getCause() instanceof RuntimeException cause) {
        throw cause;
      }
      throw new Broken(e.getCause());
    }
  }

  static void contain(Runnable code) {
    contain(() -> {
      code.run();
      return null;
    });
  }

  /** Whether {@code e} says that this version cannot read something, and trying again is no use. */
  static boolean isUnreadable(Exception e) {
    return e instanceof InvalidPayloadException || e instanceof UnsupportedFormatException;
  }

  /**
   * What may be logged of {@code e}. The cause of a codec's failure can quote the data, however
   * deep it is, so then there is only what the codec itself said.
   */
  static Throwable loggable(Throwable e) {
    for (Throwable cause = e; cause != null; cause = cause.getCause()) {
      if (cause instanceof CodecException codec) {
        return new Unquoted(codec);
      }
    }
    return e;
  }

  static void report(Logger log, String what, UUID taskId, String next, Exception e) {
    log.error("could not {} task {}; {}", what, taskId, next, loggable(e));
  }
}
