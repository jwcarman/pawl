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

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.observation.ObservationHandler;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.handler.PropagatingReceiverTracingObservationHandler;
import io.micrometer.tracing.handler.PropagatingSenderTracingObservationHandler;
import io.micrometer.tracing.propagation.Propagator;
import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator;
import org.junit.jupiter.api.Test;
import org.jwcarman.pawl.PawlTracing;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.micrometer.tracing.autoconfigure.MicrometerTracingAutoConfiguration;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

@DisplayNameGeneration(DisplayNameGenerator.ReplaceUnderscores.class)
class PawlTracingAutoConfigurationTest {

  private final ApplicationContextRunner application =
      new ApplicationContextRunner()
          .withConfiguration(AutoConfigurations.of(PawlTracingAutoConfiguration.class));

  private final ApplicationContextRunner traced =
      application
          .withConfiguration(AutoConfigurations.of(MicrometerTracingAutoConfiguration.class))
          .withBean(Tracer.class, () -> Tracer.NOOP)
          .withBean(Propagator.class, () -> Propagator.NOOP);

  /**
   * Spring Boot steps back for a handler that is one of its own kinds, which would be all of HTTP.
   */
  @Test
  void comes_before_the_handlers_of_spring_boot_and_does_not_replace_them() {
    traced.run(context -> {
      assertThat(context.getBeanProvider(ObservationHandler.class).orderedStream().findFirst())
          .containsInstanceOf(PawlTracing.class);
      assertThat(context)
          .hasSingleBean(PropagatingReceiverTracingObservationHandler.class)
          .hasSingleBean(PropagatingSenderTracingObservationHandler.class);
    });
  }

  @Test
  void leaves_an_application_its_own() {
    var own = new PawlTracing(Tracer.NOOP, Propagator.NOOP);
    traced
        .withBean(PawlTracing.class, () -> own)
        .run(context -> assertThat(context.getBean(PawlTracing.class)).isSameAs(own));
  }

  @Test
  void is_not_there_without_a_tracer() {
    application.run(context -> assertThat(context).doesNotHaveBean(PawlTracing.class));
  }

  @Test
  void is_not_there_without_tracing_on_the_class_path() {
    application
        .withClassLoader(new FilteredClassLoader(Tracer.class))
        .run(context -> assertThat(context).hasNotFailed().doesNotHaveBean("pawlTracing"));
  }
}
