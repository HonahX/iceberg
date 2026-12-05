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
import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestV4ManifestTree {
  private final InMemoryCatalog catalog = new InMemoryCatalog();
  private Table table;

  @BeforeEach
  void initTable() {
    catalog.initialize("local", Map.of());
    catalog.createNamespace(Namespace.of("db"));
    table =
        catalog
            .buildTable(
                TableIdentifier.of("db", "t"),
                new Schema(required(1, "id", Types.IntegerType.get())))
            .withLocation("s3://warehouse/t")
            .withProperty(TableProperties.FORMAT_VERSION, "4")
            .withProperty(TableProperties.MANIFEST_TARGET_SIZE_BYTES, "1")
            .create();
  }

  @AfterEach
  void closeCatalog() throws IOException {
    catalog.close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void spillsDataAndKeepsAssignedLineage(boolean fast) throws IOException {
    DataFile fileA = file("a");
    DataFile fileB = file("b");
    DataFile fileC = file("c");
    AppendFiles first = fast ? table.newFastAppend() : table.newAppend();
    first.appendFile(fileA).appendFile(fileB).appendFile(fileC).commit();
    List<TrackedFile> leaves = leaves(table.currentSnapshot());
    assertThat(leaves)
        .hasSize(2)
        .allSatisfy(
            leaf -> {
              assertThat(leaf.manifestInfo().formatVersion()).isEqualTo(4);
              assertThat(leaf.manifestInfo().addedFilesCount()).isOne();
              assertThat(leaf.specId()).isNull();
            });
    Snapshot snapshot = table.currentSnapshot();
    Map<String, DataFile> previous = files(table.newScan());
    assertThat(previous.values())
        .extracting(DataFile::firstRowId)
        .containsExactlyInAnyOrder(0L, 2L, 4L);

    DataFile fileD = file("d");
    table.newFastAppend().appendFile(fileD).commit();
    assertThat(table.currentSnapshot().addedRows()).isEqualTo(fileD.recordCount());
    Map<String, DataFile> current = files(table.newScan());
    assertThat(current.keySet())
        .containsExactlyInAnyOrder(
            fileA.location(), fileB.location(), fileC.location(), fileD.location());
    for (DataFile old : previous.values()) {
      DataFile carried = current.get(old.location());
      assertThat(carried.firstRowId()).isEqualTo(old.firstRowId());
      assertThat(carried.dataSequenceNumber()).isEqualTo(old.dataSequenceNumber());
      assertThat(carried.fileSequenceNumber()).isEqualTo(old.fileSequenceNumber());
    }
    assertThat(current.get(fileD.location()).firstRowId()).isEqualTo(6);
    assertThat(files(table.newIncrementalAppendScan().fromSnapshotExclusive(snapshot.snapshotId())))
        .containsOnlyKeys(fileD.location());
    assertThat(leaves(table.currentSnapshot()))
        .extracting(TrackedFile::location)
        .containsAll(leaves.stream().map(TrackedFile::location).toList());
  }

  @Test
  void cleansPendingLeavesAfterRebase() throws IOException {
    DataFile fileA = file("a");
    DataFile fileB = file("b");
    AppendFiles append = table.newFastAppend().appendFile(fileA).appendFile(fileB);
    Snapshot pending = append.apply();
    List<TrackedFile> uncommitted = leaves(pending);
    assertThat(uncommitted).hasSize(1);
    table.newFastAppend().appendFile(file("concurrent")).commit();
    append.commit();
    assertThat(files(table.newScan())).hasSize(3);
    assertThat(table.currentSnapshot().addedRows()).isEqualTo(4);
    assertThat(uncommitted)
        .allSatisfy(
            leaf -> assertThat(table.io().newInputFile(leaf.location()).exists()).isFalse());
    assertThat(leaves(table.currentSnapshot()))
        .allSatisfy(leaf -> assertThat(table.io().newInputFile(leaf.location()).exists()).isTrue());
  }

  private List<TrackedFile> leaves(Snapshot snapshot) throws IOException {
    return AdaptiveMetadataTestBase.readRoot(table, snapshot).stream()
        .filter(file -> file.contentType() == FileContent.DATA_MANIFEST)
        .toList();
  }

  private static Map<String, DataFile> files(Scan<?, FileScanTask, ?> scan) throws IOException {
    Map<String, DataFile> result = Maps.newHashMap();
    try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
      for (FileScanTask task : tasks) {
        assertThat(result.put(task.file().location(), task.file().copy())).isNull();
      }
    }
    return result;
  }

  private DataFile file(String name) {
    return DataFiles.builder(table.spec())
        .withPath("s3://warehouse/t/data/" + name + ".parquet")
        .withFileSizeInBytes(100)
        .withRecordCount(2)
        .build();
  }
}
