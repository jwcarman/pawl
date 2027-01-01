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

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.stream.Stream;
import org.jwcarman.pawl.Decider;
import org.jwcarman.pawl.Projection;
import org.jwcarman.pawl.SmartState;
import org.jwcarman.pawl.StateMachine;
import org.jwcarman.pawl.TaskHandler;
import org.springframework.aot.hint.BindingReflectionHintsRegistrar;
import org.springframework.beans.factory.aot.BeanRegistrationAotContribution;
import org.springframework.beans.factory.aot.BeanRegistrationAotProcessor;
import org.springframework.beans.factory.support.RegisteredBean;
import org.springframework.core.ResolvableType;

/**
 * Lets a native image read and write the states, events and tasks that Pawl saves. A codec such as
 * Jackson finds what is in them by reflection, which an image only allows for types it was told of
 * when it was built.
 *
 * <p>They are found in what the application's beans are declared to be: a {@link StateMachine}, its
 * {@link Projection}, its {@link Decider} or its {@link TaskHandler}.
 */
final class SavedTypesAotProcessor implements BeanRegistrationAotProcessor {

  @Override
  public BeanRegistrationAotContribution processAheadOfTime(RegisteredBean bean) {
    Set<Class<?>> saved = savedBy(bean.getBeanType());
    return saved.isEmpty()
        ? null
        : (context, _) ->
            new BindingReflectionHintsRegistrar()
                .registerReflectionHints(
                    context.getRuntimeHints().reflection(), saved.toArray(Class<?>[]::new));
  }

  private static Set<Class<?>> savedBy(ResolvableType bean) {
    ResolvableType state = bean.as(StateMachine.class).getGeneric(0);
    ResolvableType rules = bean.as(Decider.class);
    ResolvableType projection = bean.as(Projection.class);
    Set<Class<?>> saved = new LinkedHashSet<>();
    Stream.of(
            state,
            bean.as(StateMachine.class).getGeneric(2),
            // A state machine does not say what its tasks are, but a state with the rules in it
            // does.
            state.as(SmartState.class).getGeneric(3),
            rules.getGeneric(0),
            rules.getGeneric(2),
            rules.getGeneric(3),
            projection.getGeneric(0),
            projection.getGeneric(1),
            bean.as(TaskHandler.class).getGeneric(0))
        .forEach(type -> collect(type, saved));
    return saved;
  }

  /**
   * Follows sealed types to what they permit, however deep, because Spring's registrar does not.
   */
  private static void collect(ResolvableType type, Set<Class<?>> saved) {
    if (type.isArray()) {
      collect(type.getComponentType(), saved);
      return;
    }
    Stream.of(type.getGenerics()).forEach(each -> collect(each, saved));
    Class<?> found = type.resolve();
    if (found == null || found.isPrimitive() || isFromJava(found) || !saved.add(found)) {
      return;
    }
    if (found.isSealed()) {
      Stream.of(found.getPermittedSubclasses())
          .forEach(each -> collect(ResolvableType.forClass(each), saved));
    }
    collect(type.getSuperType(), saved);
    for (Field field : found.getDeclaredFields()) {
      if (!Modifier.isStatic(field.getModifiers())) {
        collect(ResolvableType.forField(field, type), saved);
      }
    }
  }

  private static boolean isFromJava(Class<?> type) {
    return type.getName().startsWith("java.");
  }
}
