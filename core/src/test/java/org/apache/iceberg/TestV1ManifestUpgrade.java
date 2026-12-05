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

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.Map;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestV1ManifestUpgrade {
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void carriesV1ManifestWithMissingCountsIntoV4(boolean inline) throws IOException {
    Schema schema = new Schema(required(1, "id", Types.IntegerType.get()));
    try (InMemoryCatalog catalog = new InMemoryCatalog()) {
      catalog.initialize("local", Map.of());
      catalog.createNamespace(Namespace.of("db"));
      Table table =
          catalog
              .buildTable(TableIdentifier.of("db", "old"), schema)
              .withLocation("s3://warehouse/db/old")
              .withProperty(TableProperties.FORMAT_VERSION, "1")
              .create();
      table.updateSpec().addField("id").commit();
      PartitionSpec spec = table.spec();
      assertThat(spec.specId()).isNotZero();
      DataFile data =
          DataFiles.builder(spec)
              .withPath("s3://warehouse/old.parquet")
              .withPartitionPath("id=5")
              .withFileSizeInBytes(100)
              .withRecordCount(12)
              .build();
      TableOperations ops = ((HasTableOperations) table).operations();
      String location = ops.metadataFileLocation("old.avro");
      long snapshotId = ops.newSnapshotId();
      try (ManifestWriter<DataFile> writer =
          ManifestFiles.write(1, spec, table.io().newOutputFile(location), snapshotId)) {
        writer.add(data);
      }

      Snapshot snapshot = oldSnapshot(ops, snapshotId, location, inline);
      assertThat(SnapshotParser.toJson(snapshot))
          .contains(inline ? location : snapshot.manifestListLocation());
      assertThat(snapshot.dataManifests(table.io()))
          .singleElement()
          .satisfies(
              manifest -> {
                assertThat(manifest.path()).isEqualTo(location);
                assertThat(manifest.length()).isPositive();
                assertThat(manifest.addedRowsCount()).isNull();
              });
      TableMetadata base = ops.current();
      ops.commit(
          base,
          TableMetadata.buildFrom(base)
              .setBranchSnapshot(snapshot, SnapshotRef.MAIN_BRANCH)
              .build());

      table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
      table.newFastAppend().commit();
      assertThat(table.currentSnapshot().addedRows()).isEqualTo(data.recordCount());
      try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
        assertThat(tasks)
            .singleElement()
            .satisfies(
                task -> {
                  assertThat(task.file().location()).isEqualTo(data.location());
                  assertThat(task.file().specId()).isEqualTo(spec.specId());
                  assertThat(task.file().firstRowId()).isZero();
                  assertThat(task.file().partition().get(0, Integer.class)).isEqualTo(5);
                });
      }
    }
  }

  private static Snapshot oldSnapshot(TableOperations ops, long id, String location, boolean inline)
      throws IOException {
    TableMetadata base = ops.current();
    if (inline) {
      return new BaseSnapshot(
          0,
          id,
          null,
          System.currentTimeMillis(),
          DataOperations.APPEND,
          Map.of(),
          base.currentSchemaId(),
          new String[] {location});
    }

    String list = ops.metadataFileLocation("v1-list.avro");
    try (ManifestListWriter writer =
        ManifestLists.write(1, ops.io().newOutputFile(list), ops.encryption(), id, null, 0, null)) {
      writer.add(
          new GenericManifestFile(ops.io().newInputFile(location), base.defaultSpecId(), id));
    }
    return new BaseSnapshot(
        0,
        id,
        null,
        System.currentTimeMillis(),
        DataOperations.APPEND,
        Map.of(),
        base.currentSchemaId(),
        list,
        null,
        null,
        null,
        null);
  }
}
