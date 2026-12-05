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
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.util.List;
import java.util.Set;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class TestRemoveSnapshotsV4 extends AdaptiveMetadataTestBase {
  @AfterEach
  void clearTables() {
    InMemoryTables.clearTables();
  }

  @ParameterizedTest
  @EnumSource(
      value = ExpireSnapshots.CleanupLevel.class,
      names = {"ALL", "METADATA_ONLY"})
  void expiresOnlyUnreferencedObjects(ExpireSnapshots.CleanupLevel level) {
    Table table = create("root-cleanup", SCHEMA, SPEC, 4);
    table.newAppend().appendFile(FILE_A).commit();
    Snapshot original = table.currentSnapshot();
    table.newOverwrite().deleteFile(FILE_A).addFile(FILE_B).commit();
    Set<String> deleted = Sets.newHashSet();
    table
        .expireSnapshots()
        .expireSnapshotId(original.snapshotId())
        .cleanupLevel(level)
        .deleteWith(deleted::add)
        .commit();

    if (level == ExpireSnapshots.CleanupLevel.ALL) {
      assertThat(deleted)
          .containsExactlyInAnyOrder(original.rootManifestLocation(), FILE_A.location());
    } else {
      assertThat(deleted).containsExactly(original.rootManifestLocation());
    }
  }

  @Test
  void comparesPhysicalPuffinPathsAcrossSnapshotsAndBranches() {
    Table table = create("shared-dv", SCHEMA, SPEC, 4);
    table.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();
    table.newRowDelta().addDeletes(FILE_A_DV).commit();
    Snapshot first = table.currentSnapshot();
    table.manageSnapshots().createTag("audit", first.snapshotId()).commit();
    DeleteFile secondRange =
        FileMetadata.deleteFileBuilder(SPEC)
            .ofPositionDeletes()
            .withPath(FILE_A_DV.location())
            .withPartition(FILE_B.partition())
            .withFileSizeInBytes(FILE_A_DV.fileSizeInBytes())
            .withRecordCount(1)
            .withReferencedDataFile(FILE_B.location())
            .withContentOffset(0)
            .withContentSizeInBytes(4)
            .build();
    table.newRowDelta().addDeletes(secondRange).commit();
    Snapshot shared = table.currentSnapshot();
    table.manageSnapshots().createBranch("review", shared.snapshotId()).commit();
    table.newDelete().deleteFile(FILE_A).deleteFile(FILE_B).commit();

    assertThatThrownBy(() -> table.expireSnapshots().expireSnapshotId(first.snapshotId()).commit())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("audit");
    table.manageSnapshots().removeTag("audit").commit();
    Set<String> deleted = Sets.newHashSet();
    table.expireSnapshots().expireSnapshotId(first.snapshotId()).deleteWith(deleted::add).commit();
    assertThat(deleted).containsExactly(first.rootManifestLocation());
    table.manageSnapshots().removeBranch("review").commit();
    table.expireSnapshots().expireSnapshotId(shared.snapshotId()).deleteWith(deleted::add).commit();
    assertThat(deleted).contains(FILE_A_DV.location());
  }

  @Test
  void retainsPuffinReferencedByStatisticsAfterExpiringItsLastDeleteVector() {
    Table table = create("stats", SCHEMA, SPEC, 4);
    table.newAppend().appendFile(FILE_A).appendFile(FILE_B).commit();
    table.newRowDelta().addDeletes(FILE_A_DV).commit();
    Snapshot old = table.currentSnapshot();
    String oldStats = "metadata/expired.puffin";
    table
        .updateStatistics()
        .setStatistics(new GenericStatisticsFile(old.snapshotId(), oldStats, 50L, 10L, List.of()))
        .commit();
    table.newDelete().deleteFile(FILE_A).commit();
    table
        .updateStatistics()
        .setStatistics(
            new GenericStatisticsFile(
                table.currentSnapshot().snapshotId(), FILE_A_DV.location(), 50L, 10L, List.of()))
        .commit();

    Set<String> deleted = Sets.newHashSet();
    table.expireSnapshots().expireSnapshotId(old.snapshotId()).deleteWith(deleted::add).commit();
    assertThat(deleted)
        .containsExactlyInAnyOrder(old.rootManifestLocation(), table.location() + "/" + oldStats);
  }

  @Test
  void preservesAnUpgradedLeafWhileExpiringItsOldManifestList() {
    Table table = create("mixed", SCHEMA, SPEC, 3);
    table.newAppend().appendFile(FILE_A).commit();
    table.newRowDelta().addDeletes(FILE_A_EQ_DELETES).commit();
    Snapshot old = table.currentSnapshot();
    table = upgrade("mixed", 4);
    table.newAppend().appendFile(FILE_B).commit();
    Set<String> deleted = Sets.newHashSet();
    table.expireSnapshots().expireSnapshotId(old.snapshotId()).deleteWith(deleted::add).commit();
    assertThat(deleted).containsExactly(old.manifestListLocation());
  }

  @Test
  void expiresContentMaskedInASharedLeaf() throws IOException {
    Table table = create("shared-leaf", SCHEMA, SPEC, 4);
    ManifestFile leaf =
        writeLeafManifest(
            table,
            table.io().newOutputFile(table.location() + "/metadata/leaf.parquet"),
            FILE_A,
            FILE_B);
    table.newFastAppend().appendManifest(leaf).commit();
    Snapshot old = table.currentSnapshot();
    table.newDelete().deleteFile(FILE_A).commit();

    Set<String> deleted = Sets.newHashSet();
    table.expireSnapshots().expireSnapshotId(old.snapshotId()).deleteWith(deleted::add).commit();
    assertThat(deleted).containsExactlyInAnyOrder(FILE_A.location(), old.rootManifestLocation());
  }

  @Test
  void removesOnlySpecsUnusedByRetainedFiles() {
    Table table = create("spec-history", SCHEMA, SPEC, 4);
    int originalSpec = table.spec().specId();
    table.newAppend().appendFile(FILE_A).commit();
    Snapshot first = table.currentSnapshot();
    table.updateSpec().addField("id").commit();
    table.updateSpec().addField("data").commit();
    int currentSpec = table.spec().specId();
    table.newAppend().appendFile(FILE_B).commit();

    table
        .expireSnapshots()
        .expireSnapshotId(first.snapshotId())
        .cleanExpiredMetadata(true)
        .commit();
    assertThat(table.specs().keySet()).containsExactlyInAnyOrder(originalSpec, currentSpec);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void preservesPartitionSpecsOfRetainedTerminalEntries(boolean mixedLeaf) throws IOException {
    Table table = create("terminal-spec", SCHEMA, SPEC, 4);
    table.updateSpec().addField("id").commit();
    DataFile current =
        DataFiles.builder(table.spec())
            .withPath(table.location() + "/data/current.parquet")
            .withPartition(TestHelpers.Row.of(2, 123))
            .withFileSizeInBytes(10)
            .withRecordCount(1)
            .build();
    AppendFiles append = table.newFastAppend();
    if (mixedLeaf) {
      ManifestFile leaf =
          writeLeafManifest(
              table,
              table.io().newOutputFile(table.location() + "/metadata/mixed.parquet"),
              FILE_A,
              current);
      append.appendManifest(leaf);
    } else {
      append.appendFile(FILE_A).appendFile(current);
    }
    append.commit();
    Snapshot first = table.currentSnapshot();
    table.newDelete().deleteFile(FILE_A).commit();
    table
        .expireSnapshots()
        .expireSnapshotId(first.snapshotId())
        .cleanExpiredMetadata(true)
        .commit();

    Table entries =
        MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.ENTRIES);
    Set<Integer> retired = Sets.newHashSet();
    try (CloseableIterable<FileScanTask> tasks =
        entries.newScan().select("status", "data_file.spec_id").planFiles()) {
      for (FileScanTask task : tasks) {
        try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
          for (StructLike row : rows) {
            if (row.get(0, Integer.class) == EntryStatus.DELETED.id()) {
              retired.add(row.get(1, StructLike.class).get(0, Integer.class));
            }
          }
        }
      }
    }
    assertThat(retired).containsExactly(FILE_A.specId());
  }

  @Test
  void reevaluatesTagProtectionAfterApply() {
    Table table = tableWithRootManifestSnapshot();
    Snapshot first = table.snapshot(table.currentSnapshot().parentId());
    ExpireSnapshots pending =
        table
            .expireSnapshots()
            .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
            .retainLast(1);
    assertThat(pending.apply())
        .extracting(Snapshot::snapshotId)
        .containsExactly(first.snapshotId());
    table.manageSnapshots().createTag("audit", first.snapshotId()).commit();
    Set<String> deleted = Sets.newHashSet();
    pending.deleteWith(deleted::add).commit();
    assertThat(table.snapshot("audit").snapshotId()).isEqualTo(first.snapshotId());
    assertThat(deleted).isEmpty();
  }

  @Test
  void abortsDeletionWhenARetainedRootCannotBeRead() {
    Table table = tableWithRootManifestSnapshot();
    Snapshot first = table.snapshot(table.currentSnapshot().parentId());
    table.io().deleteFile(table.currentSnapshot().rootManifestLocation());
    Set<String> deleted = Sets.newHashSet();
    assertThatThrownBy(
            () ->
                table
                    .expireSnapshots()
                    .expireSnapshotId(first.snapshotId())
                    .deleteWith(deleted::add)
                    .commit())
        .isInstanceOf(NotFoundException.class)
        .hasMessageContaining(table.currentSnapshot().rootManifestLocation());
    assertThat(deleted).isEmpty();
  }

  @Test
  void skipsAnAlreadyMissingExpiredRoot() {
    Table table = tableWithRootManifestSnapshot();
    Snapshot first = table.snapshot(table.currentSnapshot().parentId());
    table.io().deleteFile(first.rootManifestLocation());
    Set<String> deleted = Sets.newHashSet();
    table.expireSnapshots().expireSnapshotId(first.snapshotId()).deleteWith(deleted::add).commit();

    assertThat(deleted).containsExactly(first.rootManifestLocation());
    assertThat(table.snapshots()).containsExactly(table.currentSnapshot());
  }

  @Test
  void skipsDeletionIfNewMetadataReferencesACandidate() {
    Table table = create("concurrent", SCHEMA, SPEC, 4);
    TableOperations ops = ((HasTableOperations) table).operations();
    table.newAppend().appendFile(FILE_A).commit();
    Snapshot original = table.currentSnapshot();
    table.newOverwrite().deleteFile(FILE_A).addFile(FILE_B).commit();
    TableMetadata before = ops.current();
    table
        .expireSnapshots()
        .expireSnapshotId(original.snapshotId())
        .cleanupLevel(ExpireSnapshots.CleanupLevel.NONE)
        .commit();
    TableMetadata after = ops.current();
    table.newAppend().appendFile(FILE_A).commit();

    Set<String> deleted = Sets.newHashSet();
    new V4ReachableFileCleanup(ops, null, null, deleted::add)
        .cleanFiles(before, after, ExpireSnapshots.CleanupLevel.ALL);
    assertThat(deleted).isEmpty();
  }

  @Test
  void respectsGarbageCollectionPropertyChangedAfterPlanning() {
    Table table = tableWithRootManifestSnapshot();
    Snapshot first = table.snapshot(table.currentSnapshot().parentId());
    ExpireSnapshots pending = table.expireSnapshots().expireSnapshotId(first.snapshotId());
    pending.apply();
    table.updateProperties().set(TableProperties.GC_ENABLED, "false").commit();

    assertThatThrownBy(pending::commit)
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("GC is disabled");
    assertThat(table.snapshot(first.snapshotId())).isNotNull();
  }

  @Test
  void allowsExpirationWithoutFileCleanupWithRootManifestSnapshot() {
    Table table = tableWithRootManifestSnapshot();
    Set<String> deletedFiles = Sets.newHashSet();

    table
        .expireSnapshots()
        .expireOlderThan(table.currentSnapshot().timestampMillis() + 1)
        .retainLast(1)
        .cleanupLevel(ExpireSnapshots.CleanupLevel.NONE)
        .deleteWith(deletedFiles::add)
        .commit();

    table.refresh();
    assertThat(table.snapshots()).as("one snapshot should be expired").hasSize(1);
    assertThat(deletedFiles).as("no files should be deleted").isEmpty();
  }

  private Table tableWithRootManifestSnapshot() {
    Table table = create("table", SCHEMA, SPEC, 4);
    table.newAppend().appendFile(FILE_A).commit();
    table.newAppend().appendFile(FILE_B).commit();
    return table;
  }
}
