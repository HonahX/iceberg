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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.file.Path;
import java.util.List;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestConstraintSchemaEvolution {
  private static final Schema SCHEMA =
      new Schema(
          required(1, "key", Types.StructType.of(required(3, "code", Types.IntegerType.get()))),
          optional(2, "other", Types.StringType.get()));
  @TempDir private Path temp;

  @AfterEach
  void clearTables() {
    TestTables.clearTables();
  }

  @ParameterizedTest
  @ValueSource(strings = {"key.code", "key"})
  void requiresPrimaryKeyAndAncestors(String column) {
    TestTables.TestTable table = table(BaseConstraint.primaryKey(1, "pk", false, 1L, List.of(3)));
    assertThatThrownBy(() -> table.updateSchema().makeColumnOptional(column).commit())
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("primary-key constraint pk")
        .hasMessageContaining("must be required");
    assertThat(table.schema().findField(column).isRequired()).isTrue();
  }

  @Test
  void rejectsRemovingParentOfKeyField() {
    TestTables.TestTable table = table(BaseConstraint.unique(1, "uq", false, 1L, List.of(3)));
    assertThatThrownBy(() -> table.updateSchema().deleteColumn("key").commit())
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("field ID 3 is referenced by unique constraint uq");
  }

  @Test
  void preservesUniqueKeyOnRenameAndPromotionUnderOptionalParent() {
    TestTables.TestTable table = table(BaseConstraint.unique(1, "uq", false, 1L, List.of(3)));
    table
        .updateSchema()
        .makeColumnOptional("key")
        .updateColumn("key.code", Types.LongType.get())
        .renameColumn("key.code", "new_code")
        .moveFirst("other")
        .commit();
    assertThat(table.schema().findType("key.new_code")).isEqualTo(Types.LongType.get());
    assertThat(table.schema().findField("key").isOptional()).isTrue();
    assertThat(((KeyConstraint) table.constraints().get(0)).fieldIds()).containsExactly(3);
  }

  @Test
  void rejectsRestoringNarrowerHistoricalKeyType() {
    TestTables.TestTable table = table(BaseConstraint.primaryKey(1, "pk", false, 1L, List.of(3)));
    int initialId = table.schema().schemaId();
    table.updateSchema().updateColumn("key.code", Types.LongType.get()).commit();
    TableMetadata base = table.ops().current();
    assertThatThrownBy(() -> TableMetadata.buildFrom(base).setCurrentSchema(initialId))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("field ID 3 from long to int")
        .hasMessageContaining("primary-key constraint pk");
  }

  @Test
  void rejectsRemovingCheckReferenceInFunctionArgument() {
    TestTables.TestTable table =
        table(
            BaseConstraint.check(
                1,
                "chk",
                false,
                1L,
                """
                {"type":"not","child":{"type":"eq","left":{"type":"apply","function":"my_udf",
                  "arguments":[{"type":"reference","id":3}]},"right":0}}
                """));
    assertThatThrownBy(() -> table.updateSchema().deleteColumn("key").commit())
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("field ID 3 is referenced by check constraint chk");
    table.updateSchema().renameColumn("key.code", "new_code").commit();
    assertThat(table.schema().findField("key.new_code").fieldId()).isEqualTo(3);
  }

  @Test
  void ignoresObjectsInLiteralAndFunctionMetadata() {
    TestTables.TestTable table =
        table(
            BaseConstraint.check(
                1,
                "chk",
                false,
                1L,
                """
                {"type":"eq","left":{"type":"apply","function":{"identifier":["to_int"]},
                  "arguments":[{"type":"literal","value":{"3":{"type":"reference","id":2}},
                                 "data-type":{"type":"struct","fields":[{"id":3,"name":"record",
                                    "required":false,"type":"variant"}]}}]},
                   "right":{"type":"reference","id":3}}
                """));
    table.updateSchema().deleteColumn("other").commit();
    assertThat(table.schema().findField("other")).isNull();
  }

  @Test
  void rejectsIneligibleKeyTypeAndFileSubfields() {
    for (Type type :
        List.of(
            Types.FloatType.get(),
            Types.DoubleType.get(),
            Types.UnknownType.get(),
            Types.GeometryType.crs84(),
            Types.GeographyType.crs84(),
            Types.FileType.of(3))) {
      Schema schema = new Schema(optional(3, "col", type));
      KeyConstraint unique = BaseConstraint.unique(1, "uq", false, 1L, List.of(3));
      assertThatThrownBy(
              () -> ConstraintValidation.validateSchemaChange(List.of(unique), schema, schema))
          .isInstanceOf(ValidationException.class)
          .hasMessageContaining("ineligible type " + type);
    }

    Schema schema = new Schema(optional(3, "col", Types.FileType.of(3)));
    int uriId = schema.findField("col.uri").fieldId();
    KeyConstraint unique = BaseConstraint.unique(1, "uq", false, 1L, List.of(uriId));
    assertThatThrownBy(
            () -> ConstraintValidation.validateSchemaChange(List.of(unique), schema, schema))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("nested in FILE field ID 3");
  }

  @Test
  void rejectsAKeyUnderACollection() {
    Schema schema =
        new Schema(
            optional(
                1,
                "col",
                Types.ListType.ofOptional(
                    2, Types.StructType.of(optional(3, "code", Types.IntegerType.get())))));
    KeyConstraint unique = BaseConstraint.unique(1, "uq", false, 1L, List.of(3));
    assertThatThrownBy(
            () -> ConstraintValidation.validateSchemaChange(List.of(unique), schema, schema))
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("nested in LIST field ID 1");
  }

  private TestTables.TestTable table(Constraint constraint) {
    TestTables.TestTable table =
        TestTables.create(
            temp.toFile(), "schema_constraints", SCHEMA, PartitionSpec.unpartitioned(), 4);
    TableMetadata base = table.ops().current();
    ObjectNode node = (ObjectNode) JsonUtil.parse(TableMetadataParser.toJson(base), json -> json);
    node.put(TableMetadataParser.LAST_CONSTRAINT_ID, constraint.id());
    JsonNode definition = JsonUtil.parse(ConstraintParser.toJson(constraint), json -> json);
    node.putArray(TableMetadataParser.CONSTRAINTS).add(definition);
    table.ops().commit(base, TableMetadataParser.fromJson(node));
    return table;
  }
}
