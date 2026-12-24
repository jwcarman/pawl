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

import java.lang.reflect.GenericArrayType;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.lang.reflect.WildcardType;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Finds what a class leaves unsaid about a generic type it implements. Jackson reads a type
 * variable nobody filled in as {@code Object}, however deep it is, and gives back maps.
 */
final class DeclaredTypes {

  private DeclaredTypes() {}

  /**
   * Which of the type parameters of {@code target}, by position, {@code type} does not settle.
   * Whatever an object was created with is forgotten, so a variable of its own class is unknown.
   */
  static Set<Integer> unknown(Class<?> type, Class<?> target) {
    return unknown(type, Set.of(type.getTypeParameters()), target)
        .orElseThrow(() -> new IllegalArgumentException(type + " is not a " + target));
  }

  private static Optional<Set<Integer>> unknown(
      Class<?> type, Set<TypeVariable<?>> unfilled, Class<?> target) {
    if (type == target) {
      Set<Integer> positions = new HashSet<>();
      TypeVariable<?>[] parameters = type.getTypeParameters();
      for (int i = 0; i < parameters.length; i++) {
        if (unfilled.contains(parameters[i])) {
          positions.add(i);
        }
      }
      return Optional.of(positions);
    }
    return Stream.concat(
            Stream.ofNullable(type.getGenericSuperclass()),
            Arrays.stream(type.getGenericInterfaces()))
        .flatMap(parent -> fromParent(parent, type, unfilled, target).stream())
        .findFirst();
  }

  private static Optional<Set<Integer>> fromParent(
      Type parent, Class<?> child, Set<TypeVariable<?>> unfilled, Class<?> target) {
    if (parent instanceof ParameterizedType filled && filled.getRawType() instanceof Class<?> raw) {
      Set<TypeVariable<?>> stillUnfilled = new HashSet<>();
      TypeVariable<?>[] parameters = raw.getTypeParameters();
      for (int i = 0; i < parameters.length; i++) {
        if (leavesOut(filled.getActualTypeArguments()[i], child, unfilled)) {
          stillUnfilled.add(parameters[i]);
        }
      }
      return unknown(raw, stillUnfilled, target);
    }
    return parent instanceof Class<?> raw
        ? unknown(raw, Set.of(raw.getTypeParameters()), target)
        : Optional.empty();
  }

  private static boolean leavesOut(Type type, Class<?> child, Set<TypeVariable<?>> unfilled) {
    return switch (type) {
      // One that belongs to a method or an enclosing class is never recorded anywhere.
      case TypeVariable<?> variable ->
          variable.getGenericDeclaration() != child || unfilled.contains(variable);
      case ParameterizedType nested ->
          Stream.concat(
                  Stream.ofNullable(nested.getOwnerType()),
                  Arrays.stream(nested.getActualTypeArguments()))
              .anyMatch(part -> leavesOut(part, child, unfilled));
      case GenericArrayType array -> leavesOut(array.getGenericComponentType(), child, unfilled);
      case WildcardType wildcard ->
          Stream.concat(
                  Arrays.stream(wildcard.getUpperBounds()),
                  Arrays.stream(wildcard.getLowerBounds()))
              .anyMatch(bound -> leavesOut(bound, child, unfilled));
      default -> false;
    };
  }
}
