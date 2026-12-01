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

import static org.apache.iceberg.expressions.Expressions.bucket;
import static org.apache.iceberg.expressions.Expressions.equal;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TestV4PartitionMetadata {
  private static final Schema SCHEMA = new Schema(required(1, "id", Types.IntegerType.get()));
  private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("id").build();
  private final InMemoryCatalog catalog = new InMemoryCatalog();
  private Table table;

  @BeforeEach
  void createTable() {
    catalog.initialize("local", Map.of());
    catalog.createNamespace(Namespace.of("db"));
    table =
        catalog
            .buildTable(TableIdentifier.of("db", "partitions"), SCHEMA)
            .withLocation("s3://warehouse/db/partitions")
            .withPartitionSpec(SPEC)
            .withProperty(TableProperties.FORMAT_VERSION, "4")
            .create();
  }

  @Test
  void countsTheLiveVectorAtTheRequestedSnapshot() throws IOException {
    DataFile data = dataFile(1, 3);
    table.newAppend().appendFile(data).commit();
    long initial = table.currentSnapshot().snapshotId();
    table.newRowDelta().addDeletes(vector(data, 4)).commit();
    long modified = table.currentSnapshot().snapshotId();
    table.newAppend().appendFile(dataFile(2, 0)).commit();

    TableScan scan =
        MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.PARTITIONS)
            .newScan()
            .filter(equal("partition.id", 1));
    String[] fields = {
      "record_count", "file_count", "position_delete_record_count", "last_updated_snapshot_id"
    };
    assertThat(rows(scan, fields)).containsExactly(List.of(data.recordCount(), 1, 1L, modified));
    assertThat(rows(scan.useSnapshot(initial), fields))
        .containsExactly(List.of(data.recordCount(), 1, 0L, initial));
  }

  @Test
  void retainsThePartitionSpecAfterItsAddingSnapshotExpires() throws IOException {
    table.updateSpec().removeField("id").addField("b", bucket("id", 4)).commit();
    DataFile file =
        DataFiles.builder(table.spec())
            .withPath("s3://warehouse/data/b.parquet")
            .withPartitionPath("b=0")
            .withFileSizeInBytes(200)
            .withRecordCount(2)
            .build();
    table.newAppend().appendFile(file).commit();
    long initial = table.currentSnapshot().snapshotId();
    table
        .newAppend()
        .appendFile(
            DataFiles.builder(table.spec())
                .copy(file)
                .withPath("s3://warehouse/data/c.parquet")
                .withPartitionPath("b=1")
                .build())
        .commit();
    table
        .expireSnapshots()
        .expireSnapshotId(initial)
        .cleanupLevel(ExpireSnapshots.CleanupLevel.NONE)
        .commit();

    TableScan scan =
        MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.PARTITIONS)
            .newScan()
            .filter(equal("partition.b", 0));
    assertThat(rows(scan, "spec_id", "record_count"))
        .containsExactly(List.of(file.specId(), file.recordCount()));
  }

  @Test
  void includesPartitionsContainingOnlyEmptyDataFiles() throws IOException {
    table.newAppend().appendFile(dataFile(1, 0)).commit();
    assertThat(
            rows(
                MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.PARTITIONS)
                    .newScan(),
                "record_count",
                "file_count"))
        .containsExactly(List.of(0L, 1));
  }

  @Test
  void plansIndividualBlobsFromASharedDeleteFile() throws IOException {
    DataFile first = dataFile(1, 3);
    DataFile second = dataFile(2, 3);
    table.newAppend().appendFile(first).appendFile(second).commit();
    long initial = table.currentSnapshot().snapshotId();
    DeleteFile left = vector(first, 4);
    DeleteFile right = vector(second, 32);
    table.newRowDelta().addDeletes(left).addDeletes(right).commit();
    Table deletes =
        MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.POSITION_DELETES);
    try (CloseableIterable<ScanTask> tasks = deletes.newBatchScan().planFiles()) {
      assertThat(tasks)
          .map(task -> ((PositionDeletesScanTask) task).file())
          .extracting(
              DeleteFile::location, DeleteFile::contentOffset, DeleteFile::referencedDataFile)
          .containsExactlyInAnyOrder(
              tuple(left.location(), left.contentOffset(), first.location()),
              tuple(right.location(), right.contentOffset(), second.location()));
    }

    try (CloseableIterable<ScanTask> tasks =
        deletes.newBatchScan().useSnapshot(initial).planFiles()) {
      assertThat(tasks).isEmpty();
    }
  }

  @Test
  void filtersDeleteTasksOnBaseAndMetadataPartitions() throws IOException {
    DataFile first = dataFile(1, 3);
    DataFile second = dataFile(2, 3);
    table.newAppend().appendFile(first).appendFile(second).commit();
    table.newRowDelta().addDeletes(vector(first, 4)).addDeletes(vector(second, 32)).commit();
    PositionDeletesTable.PositionDeletesBatchScan scan =
        (PositionDeletesTable.PositionDeletesBatchScan)
            MetadataTableUtils.createMetadataTableInstance(
                    table, MetadataTableType.POSITION_DELETES)
                .newBatchScan();
    BatchScan one = scan.baseTableFilter(equal("id", 2));
    try (CloseableIterable<ScanTask> tasks = one.planFiles()) {
      assertThat(tasks)
          .extracting(task -> ((PositionDeletesScanTask) task).file().referencedDataFile())
          .containsExactly(second.location());
    }

    try (CloseableIterable<ScanTask> tasks = one.filter(equal("partition.id", 1)).planFiles()) {
      assertThat(tasks).isEmpty();
    }
  }

  private static List<List<Object>> rows(TableScan initial, String... fields) throws IOException {
    TableScan scan = initial.select(fields);
    List<List<Object>> result = Lists.newArrayList();
    try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
      for (FileScanTask task : tasks) {
        try (CloseableIterable<StructLike> records = task.asDataTask().rows()) {
          for (StructLike record : records) {
            List<Object> values = Lists.newArrayList();
            for (String field : fields) {
              values.add(
                  scan.schema()
                      .accessorForField(scan.schema().findField(field).fieldId())
                      .get(record));
            }
            result.add(values);
          }
        }
      }
    }
    return result;
  }

  private static DataFile dataFile(int partition, long count) {
    return DataFiles.builder(SPEC)
        .withPath("s3://warehouse/data/" + partition + ".parquet")
        .withPartitionPath("id=" + partition)
        .withFileSizeInBytes(200)
        .withRecordCount(count)
        .build();
  }

  private static DeleteFile vector(DataFile data, long offset) {
    return FileMetadata.deleteFileBuilder(SPEC)
        .ofPositionDeletes()
        .withPath("s3://warehouse/data/deletes.puffin")
        .withPartition(data.partition())
        .withReferencedDataFile(data.location())
        .withContentOffset(offset)
        .withContentSizeInBytes(28)
        .withFileSizeInBytes(100)
        .withRecordCount(1)
        .build();
  }
}
