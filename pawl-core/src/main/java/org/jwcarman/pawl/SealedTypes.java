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

import com.fasterxml.jackson.annotation.JsonTypeInfo;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import tools.jackson.core.Version;
import tools.jackson.databind.AnnotationIntrospector;
import tools.jackson.databind.cfg.MapperConfig;
import tools.jackson.databind.introspect.Annotated;
import tools.jackson.databind.introspect.AnnotatedClass;
import tools.jackson.databind.json.JsonMapper;

/**
 * Lets Jackson read sealed types back without annotations: each object says which it is by its
 * class's simple name. Moving a class is safe, and renaming one is not. Types that carry Jackson's
 * own annotations are left to them.
 */
final class SealedTypes extends AnnotationIntrospector {

  private static final long serialVersionUID = 1L;

  /** Not a legal name for a record's component, so it cannot be mistaken for one. */
  private static final String PROPERTY = "@type";

  static JsonMapper taughtTo(JsonMapper mapper) {
    AnnotationIntrospector own = mapper.serializationConfig().getAnnotationIntrospector();
    return mapper
        .rebuild()
        .annotationIntrospector(AnnotationIntrospector.pair(own, new SealedTypes()))
        .build();
  }

  @Override
  public Version version() {
    return Version.unknownVersion();
  }

  @Override
  public JsonTypeInfo.Value findPolymorphicTypeInfo(MapperConfig<?> config, Annotated annotated) {
    return annotated instanceof AnnotatedClass && isPlainSealed(annotated.getRawType())
        ? JsonTypeInfo.Value.construct(
            JsonTypeInfo.Id.NAME, JsonTypeInfo.As.PROPERTY, PROPERTY, null, false, true)
        : null;
  }

  @Override
  public String findTypeName(MapperConfig<?> config, AnnotatedClass type) {
    return isPlainSealed(type.getRawType()) ? type.getRawType().getSimpleName() : null;
  }

  /** Whether this is, or belongs to, a sealed family that has no Jackson annotations. */
  private static boolean isPlainSealed(Class<?> type) {
    Set<Class<?>> family = new HashSet<>();
    collectSupertypes(type, family);
    return family.stream().anyMatch(SealedTypes::isSealedByTheApplication)
        && family.stream().noneMatch(member -> member.isAnnotationPresent(JsonTypeInfo.class));
  }

  /** The JDK seals some of its own, and String and Integer belong to one of them. */
  private static boolean isSealedByTheApplication(Class<?> type) {
    return type.isSealed() && !type.isEnum() && !type.getName().startsWith("java.");
  }

  private static void collectSupertypes(Class<?> type, Set<Class<?>> found) {
    if (type != null && found.add(type)) {
      collectSupertypes(type.getSuperclass(), found);
      for (Class<?> parent : type.getInterfaces()) {
        collectSupertypes(parent, found);
      }
    }
  }

  /** Fails now rather than when something is read back as something else. */
  static void requireDistinctNames(Class<?> type) {
    if (type.isSealed() && isPlainSealed(type)) {
      requireDistinctNames(type, new HashMap<>());
    }
  }

  private static void requireDistinctNames(Class<?> type, Map<String, Class<?>> seen) {
    if (type.isSealed()) {
      for (Class<?> member : type.getPermittedSubclasses()) {
        requireDistinctNames(member, seen);
      }
      return;
    }
    Class<?> other = seen.putIfAbsent(type.getSimpleName(), type);
    if (other != null && other != type) {
      throw new IllegalArgumentException(
          "%s and %s would be saved under the same name; rename one, or annotate them for Jackson"
              .formatted(other.getName(), type.getName()));
    }
  }
}
