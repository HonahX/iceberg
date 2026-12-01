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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.encryption.EncryptionUtil;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestV4CatalogPurge {
  @TempDir private Path tempDir;

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void dropsMetadataAndRespectsContentOwnership(boolean gcEnabled) throws IOException {
    Schema schema = new Schema(Types.NestedField.optional(1, "id", Types.LongType.get()));
    Table table =
        new HadoopTables(new Configuration())
            .create(
                schema,
                PartitionSpec.unpartitioned(),
                Map.of(
                    TableProperties.FORMAT_VERSION,
                    "3",
                    TableProperties.GC_ENABLED,
                    String.valueOf(gcEnabled),
                    TableProperties.METADATA_PREVIOUS_VERSIONS_MAX,
                    "1"),
                tempDir.resolve("table").toUri().toString());
    TableOperations ops = ((HasTableOperations) table).operations();
    String initialMetadata = ops.current().metadataFileLocation();
    String oldData = newContentFile("old.parquet");
    String equalityDeletes = newContentFile("eq.parquet");
    DataFiles.Builder dataFiles =
        DataFiles.builder(table.spec()).withFileSizeInBytes(1).withRecordCount(1);
    table.newAppend().appendFile(dataFiles.withPath(oldData).build()).commit();
    table
        .newRowDelta()
        .addDeletes(
            FileMetadata.deleteFileBuilder(table.spec())
                .ofEqualityDeletes(1)
                .withPath(equalityDeletes)
                .withFileSizeInBytes(1)
                .withRecordCount(1)
                .build())
        .commit();

    Snapshot old = table.currentSnapshot();
    List<String> metadataFiles = Lists.newArrayList();
    metadataFiles.add(initialMetadata);
    old.allManifests(table.io()).forEach(m -> metadataFiles.add(m.path()));
    table.snapshots().forEach(s -> metadataFiles.add(s.manifestListLocation()));
    table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
    String directData = newContentFile("direct.parquet");
    table.newAppend().appendFile(dataFiles.withPath(directData).build()).commit();
    metadataFiles.add(table.currentSnapshot().rootManifestLocation());

    String leafLocation = ops.metadataFileLocation("leaf.parquet");
    String leafData = newContentFile("leaf-data.parquet");
    String dataColumns = newContentFile("columns.parquet");
    String deletedRows = newContentFile("dv.puffin");
    String dvData = newContentFile("dv-data.parquet");
    V4ManifestWriter leaf =
        V4ManifestWriter.createLeaf(
            EncryptionUtil.plainAsEncryptedOutput(table.io().newOutputFile(leafLocation)),
            table.specs(),
            StatsUtil.statsWriteSchema(schema, MetricsConfig.getDefault()),
            Map.of(),
            schema.schemaId(),
            null);
    try (leaf) {
      leaf.append(
          V4TestHelpers.dataFileWithColumnFiles(
              leafData, List.of(V4TestHelpers.columnFile(dataColumns, Set.of(1)))));
      leaf.append(
          V4TestHelpers.dataFileWithDV(
              dvData, V4TestHelpers.deletionVector(deletedRows, 0L, 1L, 1L)));
    }

    table
        .newFastAppend()
        .appendManifest(TrackedFileAdapters.asManifestFile(leaf.toTrackedManifest(leafLocation)))
        .commit();
    metadataFiles.add(leafLocation);
    metadataFiles.add(table.currentSnapshot().rootManifestLocation());
    String overlayDeletes = newContentFile("overlay-dv.puffin");
    String overlayLocation = ops.metadataFileLocation("new-deletes.parquet");
    String externalRoot = ops.metadataFileLocation("external.parquet");
    commitManifestColumnFile(
        table, leaf.toTrackedManifest(leafLocation), overlayLocation, overlayDeletes, externalRoot);
    metadataFiles.add(externalRoot);
    metadataFiles.add(overlayLocation);
    metadataFiles.add(ops.current().metadataFileLocation());
    metadataFiles.forEach(
        path -> assertThat(table.io().newInputFile(path).exists()).as(path).isTrue());
    CatalogUtil.dropTableData(table.io(), ops.current());

    metadataFiles.forEach(
        path -> assertThat(table.io().newInputFile(path).exists()).as(path).isFalse());
    for (String path :
        List.of(
            oldData,
            equalityDeletes,
            directData,
            leafData,
            dataColumns,
            dvData,
            deletedRows,
            overlayDeletes)) {
      assertThat(table.io().newInputFile(path).exists()).as(path).isEqualTo(!gcEnabled);
    }
  }

  private static void commitManifestColumnFile(
      Table table,
      TrackedFile leaf,
      String overlayLocation,
      String overlayDeletes,
      String externalRoot)
      throws IOException {
    TableOperations ops = ((HasTableOperations) table).operations();
    Schema dvColumn = new Schema(TrackedFile.DELETION_VECTOR);
    GenericRecord record = GenericRecord.create(dvColumn);
    record.set(0, V4TestHelpers.deletionVector(overlayDeletes, 0L, 1L, 1L));
    try (FileAppender<StructLike> appender =
        InternalData.write(FileFormat.PARQUET, table.io().newOutputFile(overlayLocation))
            .schema(dvColumn)
            .named("updates")
            .build()) {
      appender.add(record);
      appender.add(record);
    }

    TrackedFile leafWithOverlay =
        V4TestHelpers.manifestRefWithColumnFiles(
            FileContent.DATA_MANIFEST,
            leaf.location(),
            leaf.manifestInfo(),
            List.of(
                new ColumnFileStruct(
                    overlayLocation,
                    Set.of(TrackedFile.DELETION_VECTOR.fieldId()),
                    FileFormat.PARQUET,
                    table.io().newInputFile(overlayLocation).getLength(),
                    null)));

    V4TestHelpers.writeTrackedFiles(
        table.io().newOutputFile(externalRoot),
        FileFormat.PARQUET,
        Types.StructType.of(),
        Types.StructType.of(),
        List.of(leafWithOverlay));
    Snapshot parent = table.currentSnapshot();
    Snapshot externalSnapshot =
        new BaseSnapshot(
            parent.sequenceNumber() + 1,
            ops.newSnapshotId(),
            parent.snapshotId(),
            System.currentTimeMillis(),
            DataOperations.REPLACE,
            Map.of(),
            table.schema().schemaId(),
            null,
            externalRoot,
            ops.current().nextRowId(),
            0L,
            null);
    ops.commit(
        ops.current(),
        TableMetadata.buildFrom(ops.current())
            .setBranchSnapshot(externalSnapshot, SnapshotRef.MAIN_BRANCH)
            .build());
  }

  private String newContentFile(String name) throws IOException {
    return Files.write(tempDir.resolve(name), new byte[] {1}).toUri().toString();
  }
}
