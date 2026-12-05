/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;

class ConstraintValidation {
  private ConstraintValidation() {}

  static void validateSchemaChange(List<Constraint> constraints, Schema previous, Schema current) {
    if (constraints.isEmpty()) {
      return;
    }

    Map<Integer, Integer> parents = TypeUtil.indexParents(current.asStruct());
    for (Constraint constraint : constraints) {
      if (constraint instanceof KeyConstraint key) {
        for (int id : key.fieldIds()) {
          Types.NestedField field = validateReference(constraint, id, previous, current);
          validateKeyField(key, field, current, parents);
        }
      } else if (constraint instanceof BaseConstraint.Check check) {
        JsonNode expression = JsonUtil.parse(check.expressionJson(), node -> node);
        validateCheckReferences(check, expression, previous, current);
      }
    }
  }

  private static void validateCheckReferences(
      Constraint constraint, JsonNode node, Schema previous, Schema current) {
    if (!node.isObject() || !node.hasNonNull("type")) {
      return;
    }

    String type = JsonUtil.getString("type", node);
    switch (type) {
      case "reference" ->
          validateReference(constraint, JsonUtil.getInt("id", node), previous, current);
      case "apply" ->
          node.path("arguments")
              .forEach(arg -> validateCheckReferences(constraint, arg, previous, current));
      case "literal", "literals" -> {}
      default -> {
        // Only operands are expressions. Single-value JSON, including map and struct literals,
        // can contain objects that look like references.
        for (String operand : List.of("child", "left", "right", "term")) {
          if (node.has(operand)) {
            validateCheckReferences(constraint, node.get(operand), previous, current);
          }
        }
      }
    }
  }

  private static Types.NestedField validateReference(
      Constraint constraint, int id, Schema previous, Schema current) {
    Types.NestedField field = current.findField(id);
    ValidationException.check(
        field != null,
        "Cannot set schema: field ID %s is referenced by %s constraint %s",
        id,
        constraint.type(),
        constraint.name());
    Type from = previous.findType(id);
    if (from != null && from.isPrimitiveType() && !from.equals(field.type())) {
      ValidationException.check(
          isSafePromotion(from, field.type()),
          "Cannot change field ID %s from %s to %s: referenced by %s constraint %s",
          id,
          from,
          field.type(),
          constraint.type(),
          constraint.name());
    }

    return field;
  }

  private static boolean isSafePromotion(Type from, Type to) {
    if (from.equals(Types.UnknownType.get())) {
      return true;
    } else if (from.equals(Types.DateType.get())) {
      return to.equals(Types.TimestampType.withoutZone())
          || to.equals(Types.TimestampNanoType.withoutZone());
    } else {
      return to.isPrimitiveType() && TypeUtil.isPromotionAllowed(from, to.asPrimitiveType());
    }
  }

  static boolean isKeyType(Type type) {
    return type.isPrimitiveType()
        && switch (type.typeId()) {
          case FLOAT, DOUBLE, GEOMETRY, GEOGRAPHY, UNKNOWN -> false;
          default -> true;
        };
  }

  private static void validateKeyField(
      KeyConstraint key, Types.NestedField field, Schema schema, Map<Integer, Integer> parents) {
    ValidationException.check(
        isKeyType(field.type()),
        "Invalid %s constraint %s: field ID %s has ineligible type %s",
        key.type(),
        key.name(),
        field.fieldId(),
        field.type());

    boolean required = key.type() == ConstraintType.PRIMARY_KEY;
    Types.NestedField current = field;
    while (true) {
      ValidationException.check(
          !required || current.isRequired(),
          "Invalid primary-key constraint %s: field ID %s must be required",
          key.name(),
          current.fieldId());
      Integer parentId = parents.get(current.fieldId());
      if (parentId == null) {
        return;
      }

      current = schema.findField(parentId);
      ValidationException.check(
          current.type().isStructType(),
          "Invalid %s constraint %s: field ID %s is nested in %s field ID %s",
          key.type(),
          key.name(),
          field.fieldId(),
          current.type().typeId(),
          parentId);
    }
  }
}
