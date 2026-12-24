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

/** Why an effect will not be tried again. */
public sealed interface GaveUp {

  /** The last attempt threw. The work may still have happened. */
  record Failed(Exception cause) implements GaveUp {}

  /** The last attempt never reported back. The work may have happened. */
  record Lost() implements GaveUp {}

  /** The deadline passed while the work was queued, being retried or waiting for a reply. */
  record Expired() implements GaveUp {}
}
