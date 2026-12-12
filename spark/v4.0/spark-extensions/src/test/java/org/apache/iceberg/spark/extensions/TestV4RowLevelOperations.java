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
package org.apache.iceberg.spark.extensions;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import org.apache.iceberg.RowLevelOperationMode;
import org.apache.iceberg.Table;
import org.apache.iceberg.spark.SparkCatalogConfig;
import org.apache.iceberg.util.LocationUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class TestV4RowLevelOperations extends ExtensionsTestBase {

  protected static Object[][] parameters() {
    return new Object[][] {
      {
        SparkCatalogConfig.HADOOP.catalogName(),
        SparkCatalogConfig.HADOOP.implementation(),
        SparkCatalogConfig.HADOOP.properties()
      }
    };
  }

  @AfterEach
  void dropTable() {
    sql("DROP TABLE IF EXISTS %s", tableName);
  }

  @ParameterizedTest
  @EnumSource(RowLevelOperationMode.class)
  void readsRowChangesAndOriginalSnapshot(RowLevelOperationMode mode) {
    sql(
        "CREATE TABLE %s (id INT, data STRING) USING iceberg TBLPROPERTIES ("
            + "'format-version'='4', 'write.update.mode'='%s', 'write.merge.mode'='%s', "
            + "'write.delete.mode'='%s')",
        tableName, mode.modeName(), mode.modeName(), mode.modeName());
    sql(
        "INSERT INTO %s SELECT /*+ COALESCE(1) */ * FROM VALUES (1, 'a'), (2, 'b'), (3, 'c') AS v(id, data)",
        tableName);
    long original = validationCatalog.loadTable(tableIdent).currentSnapshot().snapshotId();

    sql("UPDATE %s SET data='B' WHERE id=2", tableName);
    assertEquals(
        "Updated rows",
        List.of(row(1, "a"), row(2, "B"), row(3, "c")),
        sql("SELECT id, data FROM %s ORDER BY id", tableName));
    assertThat(
            scalarSql(
                "SELECT count(*) FROM %s.delete_files WHERE content_offset IS NOT NULL AND content_size_in_bytes > 0",
                tableName))
        .isEqualTo(mode == RowLevelOperationMode.MERGE_ON_READ ? 1L : 0L);

    sql(
        "MERGE INTO %s t USING (SELECT * FROM VALUES (3, 'C'), (4, 'D') AS v(id, data)) s ON t.id = s.id "
            + "WHEN MATCHED THEN UPDATE SET t.data = s.data "
            + "WHEN NOT MATCHED THEN INSERT (id, data) VALUES (s.id, s.data)",
        tableName);
    sql("DELETE FROM %s WHERE id=1", tableName);
    sql("REFRESH TABLE %s", tableName);

    assertEquals(
        "Current rows",
        List.of(row(2, "B"), row(3, "C"), row(4, "D")),
        sql("SELECT id, data FROM %s ORDER BY id", tableName));
    assertEquals(
        "Original snapshot rows",
        List.of(row(1, "a"), row(2, "b"), row(3, "c")),
        sql("SELECT id, data FROM %s VERSION AS OF %d ORDER BY id", tableName, original));
    Table table = validationCatalog.loadTable(tableIdent);
    assertThat(table.snapshots())
        .hasSize(4)
        .allSatisfy(
            snapshot -> {
              String root =
                  LocationUtil.resolveLocation(table.location(), snapshot.rootManifestLocation());
              assertThat(snapshot.rootSizeInBytes())
                  .isPositive()
                  .isEqualTo(table.io().newInputFile(root).getLength());
            });
  }
}
