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

import static org.apache.iceberg.V4TestHelpers.dataFile;
import static org.apache.iceberg.V4TestHelpers.writeTrackedFiles;
import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.io.File;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.encryption.EncryptionUtil;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestV4ScanPlanning {
  private static final Schema SCHEMA =
      new Schema(
          optional(1, "id", Types.IntegerType.get()), optional(2, "data", Types.StringType.get()));
  private static final Types.StructType EMPTY_PARTITION = Types.StructType.of();
  private static final PartitionData EMPTY_PARTITION_DATA = new PartitionData(EMPTY_PARTITION);
  private static final int UNPARTITIONED_SPEC_ID = PartitionSpec.unpartitioned().specId();
  private static final Types.StructType STATS_TYPE =
      StatsUtil.statsWriteSchema(SCHEMA, MetricsConfig.from(ImmutableMap.of(), SCHEMA, null));
  private static final String FILE_A = "s3://bucket/db/table/data/file-a.parquet";
  private static final String FILE_B = "s3://bucket/db/table/data/file-b.parquet";

  @TempDir private File tableDir;

  @AfterEach
  void cleanup() {
    TestTables.clearTables();
  }

  @Test
  void plansRootManifestSnapshot() throws IOException {
    TestTables.TestTable table =
        TestTables.create(tableDir, "v4_root", SCHEMA, PartitionSpec.unpartitioned(), 4);

    commitRootManifestSnapshot(
        table,
        dataFile(FILE_A, UNPARTITIONED_SPEC_ID, EMPTY_PARTITION_DATA),
        dataFile(FILE_B, UNPARTITIONED_SPEC_ID, EMPTY_PARTITION_DATA));

    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      assertThat(tasks)
          .extracting(task -> task.file().location())
          .as("a root manifest snapshot should plan its data files")
          .containsExactlyInAnyOrder(FILE_A, FILE_B);
    }
  }

  @Test
  void fastAppendRebasesOnAConcurrentAppend() throws IOException {
    TestTables.TestTable table =
        TestTables.create(tableDir, "v4_fast_append", SCHEMA, PartitionSpec.unpartitioned(), 4);
    DataFiles.Builder builder =
        DataFiles.builder(table.spec()).withFileSizeInBytes(10).withRecordCount(2);
    AppendFiles pending = table.newFastAppend().appendFile(builder.withPath(FILE_B).build());
    pending.apply();
    table.newAppend().appendFile(builder.withPath(FILE_A).build()).commit();
    pending.commit();

    assertThat(table.currentSnapshot().firstRowId()).isEqualTo(2L);
    assertThat(table.currentSnapshot().addedRows()).isEqualTo(2L);
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      assertThat(tasks)
          .extracting(task -> task.file().location(), task -> task.file().firstRowId())
          .containsExactlyInAnyOrder(tuple(FILE_A, 0L), tuple(FILE_B, 2L));
    }
  }

  @Test
  void fastAppendAssignsTrackingToANativeLeaf() throws IOException {
    TestTables.TestTable table =
        TestTables.create(tableDir, "v4_external_leaf", SCHEMA, PartitionSpec.unpartitioned(), 4);
    String location = table.ops().metadataFileLocation("appended.parquet");
    V4ManifestWriter leaf =
        V4ManifestWriter.createLeaf(
            EncryptionUtil.plainAsEncryptedOutput(table.io().newOutputFile(location)),
            table.specs(),
            STATS_TYPE,
            ImmutableMap.of(),
            table.schema().schemaId(),
            null);
    try (leaf) {
      leaf.append(dataFile(FILE_A, UNPARTITIONED_SPEC_ID, EMPTY_PARTITION_DATA));
    }

    table
        .newFastAppend()
        .appendManifest(TrackedFileAdapters.asManifestFile(leaf.toTrackedManifest(location)))
        .commit();

    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      assertThat(tasks)
          .singleElement()
          .satisfies(
              task -> {
                assertThat(task.file().location()).isEqualTo(FILE_A);
                assertThat(task.file().manifestLocation()).isEqualTo(location);
                assertThat(task.file().firstRowId()).isZero();
              });
    }
  }

  @Test
  void readsManifestListSnapshotAfterUpgradeToV4() throws IOException {
    TestTables.TestTable table =
        TestTables.create(tableDir, "v4_upgraded", SCHEMA, PartitionSpec.unpartitioned(), 3);
    DataFile file =
        DataFiles.builder(PartitionSpec.unpartitioned())
            .withPath(FILE_A)
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .build();
    table.newAppend().appendFile(file).commit();

    TableMetadata upgraded =
        TableMetadata.buildFrom(table.ops().current()).upgradeFormatVersion(4).build();
    table.ops().commit(table.ops().current(), upgraded);
    table.refresh();

    assertThat(table.ops().current().formatVersion()).isEqualTo(4);
    assertThat(table.currentSnapshot().rootManifestLocation())
        .as("a snapshot retained across upgrade should not have a root manifest")
        .isNull();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      assertThat(tasks).extracting(task -> task.file().location()).containsExactly(FILE_A);
    }
  }

  @Test
  void resumesInsideRootManifest() {
    TestTables.TestTable table =
        TestTables.create(tableDir, "micro_batches", SCHEMA, PartitionSpec.unpartitioned(), 4);
    DataFiles.Builder builder =
        DataFiles.builder(table.spec()).withFileSizeInBytes(10).withRecordCount(1);
    table.newAppend().appendFile(builder.withPath("s3://bucket/base.parquet").build()).commit();
    table
        .newAppend()
        .appendFile(builder.withPath(FILE_A).build())
        .appendFile(builder.withPath(FILE_B).withRecordCount(0).build())
        .commit();

    MicroBatches.MicroBatchBuilder batches = MicroBatches.from(table, table.currentSnapshot());
    MicroBatches.MicroBatch first = batches.generate(0, 1, Long.MAX_VALUE, false);
    MicroBatches.MicroBatch second = batches.generate(first.endFileIndex(), Long.MAX_VALUE, false);
    assertThat(first.tasks()).hasSize(1);
    assertThat(first.lastIndexOfSnapshot()).isFalse();
    assertThat(second.tasks()).hasSize(1);
    assertThat(second.lastIndexOfSnapshot()).isTrue();
    assertThat(
            List.of(
                first.tasks().get(0).file().location(), second.tasks().get(0).file().location()))
        .containsExactlyInAnyOrder(FILE_A, FILE_B);
  }

  @Test
  void incrementalAppendsAcrossUpgrade() throws IOException {
    TestTables.TestTable table =
        TestTables.create(tableDir, "incremental", SCHEMA, PartitionSpec.unpartitioned(), 3);
    DataFiles.Builder builder =
        DataFiles.builder(table.spec()).withFileSizeInBytes(10).withRecordCount(1);
    table.newAppend().appendFile(builder.withPath(FILE_A).build()).commit();
    long oldId = table.currentSnapshot().snapshotId();
    table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
    table.newAppend().appendFile(builder.withPath(FILE_B).build()).commit();

    try (CloseableIterable<FileScanTask> files =
        table.newIncrementalAppendScan().fromSnapshotInclusive(oldId).planFiles()) {
      assertThat(files)
          .extracting(task -> task.file().location())
          .containsExactlyInAnyOrder(FILE_A, FILE_B);
    }
  }

  @Test
  void filesMetadataIncludesEachReachableManifest() throws IOException {
    Table table = metadataTable(3);
    DataFiles.Builder builder =
        DataFiles.builder(table.spec()).withFileSizeInBytes(16).withRecordCount(2);
    table.newAppend().appendFile(builder.withPath(FILE_A).build()).commit();
    long oldId = table.currentSnapshot().snapshotId();
    table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
    table.newAppend().appendFile(builder.withPath(FILE_B).build()).commit();

    Table files =
        MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.DATA_FILES);
    assertThat(metadataStrings(files.newScan().select("file_path")))
        .containsExactlyInAnyOrder(FILE_A, FILE_B);
    assertThat(metadataStrings(files.newScan().useSnapshot(oldId).select("file_path")))
        .containsExactly(FILE_A);
    Table all =
        MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.ALL_DATA_FILES);
    assertThat(metadataStrings(all.newScan().select("file_path")))
        .containsExactlyInAnyOrder(FILE_A, FILE_B);
  }

  @Test
  void manifestsDescribeMixedSpecLeavesAndDirectData() throws IOException {
    Table table = metadataTable(4);
    int oldSpec = table.spec().specId();
    table.updateSpec().addField("data").commit();
    PartitionSpec newSpec = table.spec();
    String location = table.location() + "/metadata/mixed.parquet";
    V4ManifestWriter leaf =
        V4ManifestWriter.createLeaf(
            EncryptionUtil.plainAsEncryptedOutput(table.io().newOutputFile(location)),
            table.specs(),
            STATS_TYPE,
            ImmutableMap.of(),
            table.schema().schemaId(),
            null);
    try (leaf) {
      leaf.append(dataFile(FILE_A, oldSpec, EMPTY_PARTITION_DATA));
      leaf.append(dataFile(FILE_B, newSpec.specId(), V4TestHelpers.partition(newSpec, "blue")));
    }

    table
        .newFastAppend()
        .appendManifest(TrackedFileAdapters.asManifestFile(leaf.toTrackedManifest(location)))
        .appendFile(
            DataFiles.builder(newSpec)
                .withPath("s3://bucket/direct.parquet")
                .withPartition(V4TestHelpers.partition(newSpec, "green"))
                .withRecordCount(1)
                .withFileSizeInBytes(9)
                .build())
        .commit();
    Table manifests =
        MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.MANIFESTS);
    assertThat(
            metadataValues(
                manifests.newScan(),
                "is_root",
                "content",
                "partition_spec_id",
                "partition_summaries",
                "added_data_files_count",
                "modified_data_files_count",
                "replaced_data_files_count"))
        .containsExactlyInAnyOrder(
            Arrays.asList(true, null, null, null, 1, 0, 0),
            Arrays.asList(false, ManifestContent.DATA.id(), null, null, 2, 0, 0));
  }

  @Test
  void allManifestsPreserveLegacyAndRootReferences() throws IOException {
    Table table = metadataTable(3);
    DataFiles.Builder builder =
        DataFiles.builder(table.spec()).withRecordCount(1).withFileSizeInBytes(9);
    table.newAppend().appendFile(builder.withPath(FILE_A).build()).commit();
    long oldId = table.currentSnapshot().snapshotId();
    String legacy = table.currentSnapshot().allManifests(table.io()).get(0).path();
    table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
    table.newAppend().appendFile(builder.withPath(FILE_B).build()).commit();
    long newId = table.currentSnapshot().snapshotId();
    Table manifests =
        MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.MANIFESTS);
    assertThat(
            metadataValues(
                manifests.newScan().useSnapshot(oldId),
                "path",
                "is_root",
                "modified_data_files_count"))
        .containsExactly(List.of(legacy, false, 0));
    Table all =
        MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.ALL_MANIFESTS);
    assertThat(metadataValues(all.newScan(), "reference_snapshot_id", "path", "is_root"))
        .containsExactlyInAnyOrder(
            List.of(oldId, legacy, false),
            List.of(newId, legacy, false),
            List.of(newId, table.currentSnapshot().rootManifestLocation(), true));
    assertThat(
            metadataValues(
                all.newScan().filter(Expressions.equal("reference_snapshot_id", oldId)),
                "reference_snapshot_id",
                "is_root"))
        .containsExactly(List.of(oldId, false));
  }

  @Test
  void fileMetadataProjectsTypedBoundsAndCounts() throws IOException {
    Table table = metadataTable(4);
    int id = SCHEMA.findField("id").fieldId();
    Metrics metrics =
        new Metrics(
            3L,
            null,
            Map.of(id, 3L),
            Map.of(id, 0L),
            null,
            Map.of(id, Conversions.toByteBuffer(Types.IntegerType.get(), 10)),
            Map.of(id, Conversions.toByteBuffer(Types.IntegerType.get(), 19)));
    table
        .newAppend()
        .appendFile(
            DataFiles.builder(table.spec())
                .withPath(FILE_A)
                .withFileSizeInBytes(16)
                .withMetrics(metrics)
                .build())
        .commit();
    Table files = MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.FILES);
    assertThat(
            metadataValues(
                files.newScan(),
                "value_counts",
                "readable_metrics.id.lower_bound",
                "readable_metrics.id.upper_bound",
                "readable_metrics.id.null_value_count"))
        .containsExactly(List.of(Map.of(id, 3L), 10, 19, 0L));
  }

  @Test
  void rawMetricsKeepDroppedColumnIdsWhenNamesAreReused() throws IOException {
    Table table = metadataTable(4);
    int oldId = table.schema().findField("id").fieldId();
    Metrics metrics = new Metrics(3L, null, Map.of(oldId, 3L), null, null, null, null);
    table
        .newAppend()
        .appendFile(
            DataFiles.builder(table.spec())
                .withPath(FILE_A)
                .withFileSizeInBytes(16)
                .withMetrics(metrics)
                .build())
        .commit();
    table.updateSchema().deleteColumn("id").commit();
    table.updateSchema().addColumn("id", Types.StringType.get()).commit();

    Table files = MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.FILES);
    assertThat(metadataValues(files.newScan(), "value_counts", "readable_metrics.id.value_count"))
        .containsExactly(Arrays.asList(Map.of(oldId, 3L), null));
  }

  private Table metadataTable(int version) {
    String name = "metadata";
    return TestTables.create(
        tableDir,
        name,
        SCHEMA,
        PartitionSpec.unpartitioned(),
        SortOrder.unsorted(),
        version,
        new TestTables.TestTableOperations(name, tableDir, new HadoopFileIO(new Configuration())));
  }

  private List<List<Object>> metadataValues(TableScan scan, String... names) throws IOException {
    TableScan projected = scan.select(names);
    List<List<Object>> values = Lists.newArrayList();
    try (CloseableIterable<FileScanTask> tasks = projected.planFiles()) {
      for (FileScanTask task : tasks) {
        FileScanTask restored = ScanTaskParser.fromJson(ScanTaskParser.toJson(task), true);
        try (CloseableIterable<StructLike> rows = restored.asDataTask().rows()) {
          for (StructLike row : rows) {
            List<Object> fields = Lists.newArrayList();
            for (String name : names) {
              fields.add(
                  projected
                      .schema()
                      .accessorForField(projected.schema().findField(name).fieldId())
                      .get(row));
            }
            values.add(fields);
          }
        }
      }
    }
    return values;
  }

  private List<String> metadataStrings(TableScan scan) throws IOException {
    List<String> values = Lists.newArrayList();
    try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
      for (FileScanTask task : tasks) {
        FileScanTask restored = ScanTaskParser.fromJson(ScanTaskParser.toJson(task), true);
        try (CloseableIterable<StructLike> rows = restored.asDataTask().rows()) {
          rows.forEach(row -> values.add(row.get(0, String.class)));
        }
      }
    }
    return values;
  }

  private void commitRootManifestSnapshot(TestTables.TestTable table, TrackedFile... entries)
      throws IOException {
    String rootLocation =
        new File(tableDir, "metadata/root-" + System.nanoTime() + ".parquet").toURI().toString();
    OutputFile out = table.io().newOutputFile(rootLocation);
    writeTrackedFiles(
        out, FileFormat.PARQUET, EMPTY_PARTITION, STATS_TYPE, ImmutableList.copyOf(entries));

    long addedRows = entries.length;
    BaseSnapshot snapshot =
        new BaseSnapshot(
            1L,
            1L,
            null,
            System.currentTimeMillis(),
            "append",
            ImmutableMap.of("operation", "append"),
            table.schema().schemaId(),
            /* manifestList= */ null,
            rootLocation,
            0L,
            addedRows,
            null);

    TableMetadata updated =
        TableMetadata.buildFrom(table.ops().current())
            .setBranchSnapshot(snapshot, SnapshotRef.MAIN_BRANCH)
            .build();
    table.ops().commit(table.ops().current(), updated);
    table.refresh();
  }
}
