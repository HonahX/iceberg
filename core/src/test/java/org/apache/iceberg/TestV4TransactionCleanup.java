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

import java.io.File;
import java.io.IOException;
import java.util.List;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.LocationUtil;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestV4TransactionCleanup {
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
  private static final PartitionSpec SPEC = PartitionSpec.unpartitioned();
  private static final DataFile FILE =
      DataFiles.builder(SPEC)
          .withPath("s3://bucket/data/a.parquet")
          .withRecordCount(1)
          .withFileSizeInBytes(10)
          .build();

  private static final DataFile SECOND_FILE =
      DataFiles.builder(SPEC).copy(FILE).withPath("s3://bucket/data/b.parquet").build();

  @TempDir private File temp;

  @AfterEach
  void clearTables() {
    TestTables.clearTables();
  }

  @Test
  void concurrentCommitDeletesTheSupersededRootAndLeaf() throws IOException {
    Table table = TestTables.create(temp, "pointerlessTransaction", SCHEMA, SPEC, 4);
    table.updateProperties().set(TableProperties.MANIFEST_TARGET_SIZE_BYTES, "1").commit();
    Transaction txn = table.newTransaction();
    txn.newFastAppend().appendFile(FILE).appendFile(SECOND_FILE).commit();
    List<String> initialLeaves = leaves(table, txn.table().currentSnapshot());
    assertThat(initialLeaves).hasSize(1);
    String firstRoot = rootLocation(txn.table(), txn.table().currentSnapshot());
    assertThat(table.io().newInputFile(firstRoot).exists()).isTrue();

    table.updateProperties().set("owner", "another-writer").commit();
    txn.commitTransaction();

    assertThat(rootLocation(table, table.currentSnapshot())).isNotEqualTo(firstRoot);
    assertThat(table.io().newInputFile(firstRoot).exists()).isFalse();
    assertThat(initialLeaves)
        .allSatisfy(path -> assertThat(table.io().newInputFile(path).exists()).isFalse());
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      assertThat(tasks)
          .extracting(task -> task.file().location())
          .containsExactlyInAnyOrder(FILE.location(), SECOND_FILE.location());
    }
  }

  @Test
  void cleansUnusedAttemptWhenTransactionAlsoContainsAnExternalRoot() {
    Table table = TestTables.create(temp, "externalRootTransaction", SCHEMA, SPEC, 4);
    table.updateProperties().set(TableProperties.MANIFEST_TARGET_SIZE_BYTES, "1").commit();
    Snapshot external = table.newFastAppend().appendFile(FILE).appendFile(SECOND_FILE).apply();
    Transaction txn = table.newTransaction();
    TableOperations ops = ((HasTableOperations) txn.table()).operations();
    ops.commit(ops.current(), TableMetadata.buildFrom(ops.current()).addSnapshot(external).build());
    AppendFiles append = txn.newFastAppend().appendFile(FILE);
    String unused = rootLocation(txn.table(), append.apply());
    append.commit();
    BaseTransaction transaction = (BaseTransaction) txn;
    transaction.deletedFiles().add(rootLocation(table, external));
    transaction.deletedFiles().addAll(leaves(table, external));
    txn.commitTransaction();

    assertThat(table.io().newInputFile(unused).exists()).isFalse();
    assertThat(table.io().newInputFile(rootLocation(table, external)).exists()).isTrue();
    assertThat(leaves(table, external))
        .hasSize(1)
        .allSatisfy(path -> assertThat(table.io().newInputFile(path).exists()).isTrue());
    assertThat(table.io().newInputFile(rootLocation(table, table.currentSnapshot())).exists())
        .isTrue();
  }

  private static List<String> leaves(Table table, Snapshot snapshot) {
    ManifestFile root = RootManifestFile.from(snapshot, table.location(), table.io());
    return V4ManifestReader.readManifestLocations(root, table.location(), table.io());
  }

  private static String rootLocation(Table table, Snapshot snapshot) {
    return LocationUtil.resolveLocation(table.location(), snapshot.rootManifestLocation());
  }
}
