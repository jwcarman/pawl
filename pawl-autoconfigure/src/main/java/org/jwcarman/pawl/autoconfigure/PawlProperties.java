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
package org.jwcarman.pawl.autoconfigure;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * @param pollInterval how late a delayed task, a retry, or a task left by another server may be
 *     noticed
 * @param performTasks whether this server performs tasks. One that does not only saves them, and
 *     leaves them to those that do.
 */
@ConfigurationProperties("pawl")
public record PawlProperties(
    @DefaultValue("1s") Duration pollInterval, @DefaultValue("true") boolean performTasks) {}
