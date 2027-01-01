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
package org.jwcarman.pawl.postgres;

import java.sql.Connection;
import org.jwcarman.accent.Accent;
import org.jwcarman.accent.Platform;

/**
 * Refuses a database that is not Postgres, however much it looks like it.
 *
 * <p>CockroachDB and YugabyteDB speak Postgres's language and answer to its name. But some of their
 * versions accept an advisory lock without taking it, and nothing would say so until two commands
 * met.
 */
final class OnlyPostgres {

  /** Two threads may both look the first time, which does no harm. */
  private volatile boolean found;

  /** Asks the database once, on the first use that reaches it, so it may be down until then. */
  void require(Connection connection) {
    if (found) {
      return;
    }
    Platform platform = Accent.of(connection);
    if (!(platform instanceof Platform.PostgreSQL)) {
      throw new IllegalStateException(
          "PostgresStorage needs PostgreSQL itself, and this database is "
              + platform.getClass().getSimpleName());
    }
    found = true;
  }
}
