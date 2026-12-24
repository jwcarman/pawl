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

import java.time.Instant;

/**
 * What an attempt, or giving up on one, may need to know beyond the task itself.
 *
 * <p>The instance id and the task id are what a later answer needs, for {@link StateMachine#reply}.
 * Carry both to wherever the answer will come from and back: in a link, in a message's headers, or
 * in a table of the application's own.
 *
 * <p>Neither is a secret. Both may appear in logs, and the task id is given to other services, so
 * check who is answering before passing an answer on. A link that must work without signing in
 * needs a signature of the application's own.
 *
 * @param instanceId which instance asked for the task
 * @param taskId the same on every attempt, and different for every task. Give it to other services
 *     as an idempotency key, so they can tell a repeat.
 * @param attempt counts from one, so it is zero for a task abandoned before it was ever tried
 * @param deadline when the task expires, however many attempts are left
 */
public record TaskContext(String instanceId, String taskId, int attempt, Instant deadline) {}
