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

import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.jwcarman.pawl.PawlTracing;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.core.annotation.Order;

/** Links Pawl's traces to each other, in an application that has tracing. */
@AutoConfiguration(
    afterName =
        "org.springframework.boot.micrometer.tracing.autoconfigure.MicrometerTracingAutoConfiguration")
@ConditionalOnClass(Tracer.class)
public class PawlTracingAutoConfiguration {

  /** Before the first of Spring Boot, which is at 1000, because only one handler gets each. */
  static final int BEFORE_SPRING_BOOT = 500;

  @Bean
  @ConditionalOnBean({Tracer.class, Propagator.class})
  @ConditionalOnMissingBean
  @Order(BEFORE_SPRING_BOOT)
  public PawlTracing pawlTracing(Tracer tracer, Propagator propagator) {
    return new PawlTracing(tracer, propagator);
  }
}
