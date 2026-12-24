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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

import java.time.Duration;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class TaskPolicyTest {

  @Test
  void once_is_a_single_attempt_of_a_minute() {
    TaskPolicy once = TaskPolicy.once();
    assertThat(once.maxAttempts()).isEqualTo(1);
    assertThat(once.attemptTimeout()).isEqualTo(Duration.ofMinutes(1));
    assertThat(once.totalTimeout()).isEqualTo(Duration.ofHours(1));
  }

  @Test
  void a_short_attempt_leaves_the_whole_task_its_usual_hour() {
    TaskPolicy once = TaskPolicy.once(Duration.ofSeconds(5));
    assertThat(once.attemptTimeout()).isEqualTo(Duration.ofSeconds(5));
    assertThat(once.totalTimeout()).isEqualTo(Duration.ofHours(1));
  }

  @Test
  void an_attempt_longer_than_the_usual_hour_extends_the_whole_task() {
    TaskPolicy once = TaskPolicy.once(Duration.ofHours(3));
    assertThat(once.attemptTimeout()).isEqualTo(Duration.ofHours(3));
    assertThat(once.totalTimeout()).isEqualTo(Duration.ofHours(3));
  }

  @Test
  void nonsense_is_refused() {
    TaskPolicy policy = TaskPolicy.retrying(3);
    assertThatIllegalArgumentException().isThrownBy(() -> TaskPolicy.retrying(0));
    assertThatIllegalArgumentException().isThrownBy(() -> policy.attemptTimeout(Duration.ZERO));
    assertThatIllegalArgumentException().isThrownBy(() -> policy.within(Duration.ZERO));
  }

  @Test
  void a_millisecond_is_long_enough() {
    TaskPolicy brief =
        TaskPolicy.once().attemptTimeout(Duration.ofMillis(1)).within(Duration.ofMillis(1));
    assertThat(brief.attemptTimeout()).isEqualTo(brief.totalTimeout());
  }
}
