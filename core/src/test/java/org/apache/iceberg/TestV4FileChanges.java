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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.DVFileWriter;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.LocationUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestV4FileChanges {
  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.IntegerType.get()), required(2, "value", Types.StringType.get()));
  private static final PartitionSpec SPEC = PartitionSpec.builderFor(SCHEMA).identity("id").build();
  private static final TableIdentifier TABLE = TableIdentifier.of("db", "table");
  private static final DataFile A = dataFile("a", 1);
  private static final DataFile B = dataFile("b", 2);
  private static final DataFile C = dataFile("c", 1);
  private final InMemoryCatalog catalog = new InMemoryCatalog();

  @BeforeEach
  void createNamespace() {
    catalog.initialize("local", Map.of());
    catalog.createNamespace(Namespace.of("db"));
  }

  @Test
  void recordsRootSizeAfterUpgrade() {
    Table table = createTable(3);
    table.newAppend().appendFile(A).commit();
    long oldId = table.currentSnapshot().snapshotId();
    table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
    table.newAppend().appendFile(B).commit();

    Table reloaded = catalog.loadTable(TABLE);
    Snapshot snapshot = reloaded.currentSnapshot();
    long size = reloaded.io().newInputFile(snapshot.rootManifestLocation()).getLength();
    assertThat(snapshot.rootSizeInBytes()).isEqualTo(size);
    assertThat(SnapshotParser.toJson(snapshot, false)).contains("\"root-size-in-bytes\":" + size);
    assertThat(reloaded.snapshot(oldId).rootSizeInBytes()).isNull();
  }

  @Test
  void overwritesMatchingPartitionAndRetainsHistory() throws IOException {
    Table table = createTable(4);
    table.newAppend().appendFile(A).appendFile(B).commit();
    long previous = table.currentSnapshot().snapshotId();
    table.newOverwrite().overwriteByRowFilter(Expressions.equal("id", 1)).addFile(C).commit();

    assertThat(files(table.newScan())).containsExactlyInAnyOrder(B.location(), C.location());
    assertThat(files(table.newScan().useSnapshot(previous)))
        .containsExactlyInAnyOrder(A.location(), B.location());
    assertThat(table.currentSnapshot().summary())
        .containsEntry(SnapshotSummary.DELETED_FILES_PROP, "1")
        .containsEntry(SnapshotSummary.TOTAL_DATA_FILES_PROP, "2");
  }

  @Test
  void rejectsPartialFileDelete() {
    Table table = createTable(4);
    table.newAppend().appendFile(A).commit();
    assertThatThrownBy(
            () ->
                table
                    .newDelete()
                    .deleteFromRowFilter(Expressions.equal("value", "partial"))
                    .commit())
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("some, but not all, rows match");
  }

  @Test
  void requiresEveryRewriteInput() {
    Table table = createTable(4);
    table.newAppend().appendFile(A).commit();
    assertThatThrownBy(
            () ->
                table
                    .newRewrite()
                    .validateFromSnapshot(table.currentSnapshot().snapshotId())
                    .deleteFile(B)
                    .addFile(C)
                    .commit())
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Missing required files to delete");
  }

  @Test
  void entryMetadataDistinguishesModifiedAndReplaced() throws IOException {
    Table table = createTable(4);
    table.newAppend().appendFile(A).commit();
    long added = table.currentSnapshot().snapshotId();
    table.newRowDelta().validateFromSnapshot(added).addDeletes(dv(A, "entries")).commit();
    long changed = table.currentSnapshot().snapshotId();
    Table entries =
        MetadataTableUtils.createMetadataTableInstance(table, MetadataTableType.ENTRIES);
    List<Object> actual = Lists.newArrayList();
    try (CloseableIterable<FileScanTask> tasks =
        entries.newScan().select("status", "snapshot_id", "modified_snapshot_id").planFiles()) {
      for (FileScanTask task : tasks) {
        try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
          rows.forEach(
              row ->
                  actual.add(
                      tuple(
                          row.get(0, Integer.class),
                          row.get(1, Long.class),
                          row.get(2, Long.class))));
        }
      }
    }
    assertThat(actual)
        .containsExactlyInAnyOrder(
            tuple(EntryStatus.REPLACED.id(), changed, null),
            tuple(EntryStatus.MODIFIED.id(), added, changed));
  }

  @Test
  void metadataFilesIncludeColocatedDeletionVectors() throws IOException {
    Table table = createTable(4);
    table.newAppend().appendFile(A).commit();
    long added = table.currentSnapshot().snapshotId();
    DeleteFile dv = dv(A, "metadata");
    table.newRowDelta().validateFromSnapshot(added).addDeletes(dv).commit();
    long updated = table.currentSnapshot().snapshotId();

    try (CloseableIterable<V4MetadataEntries.Entry> entries =
        V4MetadataEntries.liveFiles(table, table.currentSnapshot())) {
      assertThat(entries)
          .extracting(e -> e.file().location(), e -> e.status(), e -> e.modifiedSnapshotId())
          .containsExactlyInAnyOrder(
              tuple(A.location(), EntryStatus.MODIFIED, updated),
              tuple(dv.location(), EntryStatus.MODIFIED, updated));
    }
  }

  @Test
  void replacesDeletionVectorAndPreservesLineage() throws IOException {
    Table table = createTable(4);
    table.newAppend().appendFile(A).commit();
    DeleteFile first = dv(A, "first");
    DeleteFile second = dv(A, "second");
    table
        .newRowDelta()
        .validateFromSnapshot(table.currentSnapshot().snapshotId())
        .addDeletes(first)
        .commit();

    table
        .newRowDelta()
        .validateFromSnapshot(table.currentSnapshot().snapshotId())
        .removeDeletes(first)
        .addDeletes(second)
        .commit();

    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      assertThat(tasks)
          .singleElement()
          .satisfies(
              task -> {
                assertThat(task.file().firstRowId()).isZero();
                assertThat(task.deletes())
                    .extracting(DeleteFile::location)
                    .containsExactly(second.location());
              });
    }
    Schema projection = new Schema(TrackedFile.TRACKING);
    try (CloseableIterable<TrackedFile> entries =
        InternalData.read(
                FileFormat.PARQUET,
                table.io().newInputFile(table.currentSnapshot().rootManifestLocation()))
            .project(projection)
            .setRootType(TrackedFileStruct.class)
            .setCustomType(TrackedFile.TRACKING.fieldId(), TrackingStruct.class)
            .build()) {
      assertThat(entries)
          .extracting(
              file -> file.tracking().status(), file -> file.tracking().modifiedSnapshotId())
          .containsExactlyInAnyOrder(
              tuple(EntryStatus.MODIFIED, table.currentSnapshot().snapshotId()),
              tuple(EntryStatus.REPLACED, table.currentSnapshot().parentId()));
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void keepsCommittedRootAndLeavesWhenTheCatalogChangesTheirRootSpelling(
      boolean relative, @TempDir Path temp) throws IOException {
    Table table = withCatalogRootLocations(createLocalTable(temp), relative);
    table.updateProperties().set(TableProperties.MANIFEST_TARGET_SIZE_BYTES, "1").commit();
    AppendFiles append = table.newFastAppend().appendFile(A).appendFile(B);
    Snapshot pending = append.apply();
    String pendingLeaf =
        AdaptiveMetadataTestBase.readRoot(table, pending).stream()
            .filter(file -> file.contentType() == FileContent.DATA_MANIFEST)
            .findFirst()
            .orElseThrow()
            .location();

    append.commit();

    String root = table.currentSnapshot().rootManifestLocation();
    assertThat(LocationUtil.hasScheme(root)).isNotEqualTo(relative);
    assertThat(
            table.io().newInputFile(LocationUtil.resolveLocation(table.location(), root)).exists())
        .isTrue();
    assertThat(files(table.newScan())).containsExactlyInAnyOrder(A.location(), B.location());
    assertThat(table.io().newInputFile(pending.rootManifestLocation()).exists()).isFalse();
    assertThat(table.io().newInputFile(pendingLeaf).exists()).isFalse();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void cleansMergedVectorsFromUncommittedAttempts(boolean relative, @TempDir Path temp)
      throws IOException {
    Table original = createLocalTable(temp);
    original.newAppend().appendFile(A).commit();
    Table table = withCatalogRootLocations(original, relative);
    OutputFileFactory outputs =
        OutputFileFactory.builderFor(table, 0, 0).format(FileFormat.PUFFIN).build();
    DeleteFile first = writeDV(table, outputs, A, 0);
    DeleteFile second = writeDV(table, outputs, A, 1);
    RowDelta delta =
        table
            .newRowDelta()
            .validateFromSnapshot(table.currentSnapshot().snapshotId())
            .addDeletes(first)
            .addDeletes(second);
    Snapshot pending = delta.apply();
    String uncommitted =
        Iterables.getOnlyElement(AdaptiveMetadataTestBase.readRoot(table, pending))
            .deletionVector()
            .location();
    assertThat(table.io().newInputFile(uncommitted).exists()).isTrue();

    delta.commit();

    assertThat(table.io().newInputFile(uncommitted).exists()).isFalse();
    assertThat(table.io().newInputFile(first.location()).exists()).isTrue();
    assertThat(table.io().newInputFile(second.location()).exists()).isTrue();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      DeleteFile committed = Iterables.getOnlyElement(Iterables.getOnlyElement(tasks).deletes());
      assertThat(DVUtil.readDV(committed, table.io()).cardinality()).isEqualTo(2);
    }
  }

  @Test
  void masksOldLeafEntriesAcrossCommits() throws IOException {
    Table table = createTable(3);
    table.newAppend().appendFile(A).appendFile(B).commit();
    table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
    table.newDelete().deleteFile(A).commit();
    assertThat(files(table.newScan())).containsExactly(B.location());
    table.newAppend().appendFile(C).commit();
    assertThat(files(table.newScan())).containsExactlyInAnyOrder(B.location(), C.location());
    table.newDelete().deleteFile(B).commit();
    assertThat(files(table.newScan())).containsExactly(C.location());
  }

  @Test
  void replacesPreUpgradeDVWithColocatedDV() throws IOException {
    Table table = createTable(3);
    table.newAppend().appendFile(A).commit();
    DeleteFile legacy = dv(A, "legacy");
    table.newRowDelta().addDeletes(legacy).commit();
    table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
    long parent = table.currentSnapshot().snapshotId();
    DeleteFile replacement = dv(A, "replacement");

    assertThatThrownBy(
            () -> table.newRowDelta().validateFromSnapshot(parent).addDeletes(replacement).commit())
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("without removing the previous vector");
    table
        .newRowDelta()
        .validateFromSnapshot(parent)
        .removeDeletes(legacy)
        .addDeletes(replacement)
        .commit();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      assertThat(tasks)
          .singleElement()
          .satisfies(
              task ->
                  assertThat(task.deletes())
                      .extracting(DeleteFile::location)
                      .containsExactly(replacement.location()));
    }
  }

  @Test
  void retriesDeleteAgainstConcurrentAppend() throws IOException {
    Table table = createTable(4);
    table.newAppend().appendFile(A).commit();
    DeleteFiles pending = table.newDelete().deleteFile(A);
    pending.apply();
    table.newAppend().appendFile(B).commit();
    pending.commit();
    assertThat(files(table.newScan())).containsExactly(B.location());
    assertThat(table.currentSnapshot().summary())
        .containsEntry(SnapshotSummary.DELETED_FILES_PROP, "1");
  }

  @Test
  void commitsOverwriteAfterAppendToDisjointPartition() throws IOException {
    Table table = createTable(4);
    table.newAppend().appendFile(A).commit();
    OverwriteFiles pending = overwritePartitionOne(table);
    table.newAppend().appendFile(B).commit();
    pending.commit();
    assertThat(files(table.newScan())).containsExactlyInAnyOrder(B.location(), C.location());
  }

  @Test
  void rejectsOverwriteAfterAppendToMatchingPartition() {
    Table table = createTable(4);
    table.newAppend().appendFile(A).commit();
    OverwriteFiles pending = overwritePartitionOne(table);
    DataFile concurrent = dataFile("concurrent", 1);
    table.newAppend().appendFile(concurrent).commit();
    assertThatThrownBy(pending::commit)
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Found conflicting ADDED file %s", concurrent.location());
  }

  @Test
  void commitsDeletionVectorsForDisjointFilesConcurrently() throws IOException {
    Table table = createTable(4);
    table.newAppend().appendFile(A).appendFile(B).commit();
    long parent = table.currentSnapshot().snapshotId();
    table.newRowDelta().validateFromSnapshot(parent).addDeletes(dv(A, "dv-a")).commit();
    table.newRowDelta().validateFromSnapshot(parent).addDeletes(dv(B, "dv-b")).commit();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      assertThat(tasks).hasSize(2).allSatisfy(task -> assertThat(task.deletes()).hasSize(1));
    }
  }

  @Test
  void rejectsConcurrentDVForTheSameFile() {
    Table table = createTable(4);
    table.newAppend().appendFile(A).commit();
    long parent = table.currentSnapshot().snapshotId();
    RowDelta pending =
        table.newRowDelta().validateFromSnapshot(parent).addDeletes(dv(A, "pending"));
    table.newRowDelta().validateFromSnapshot(parent).addDeletes(dv(A, "committed")).commit();
    assertThatThrownBy(pending::commit)
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Found conflicting")
        .hasMessageContaining(A.location());
  }

  @Test
  void rejectsRewriteAfterConcurrentDV() {
    Table table = createTable(4);
    table.newAppend().appendFile(A).commit();
    long parent = table.currentSnapshot().snapshotId();
    RewriteFiles pending = table.newRewrite().validateFromSnapshot(parent).deleteFile(A).addFile(C);
    table.newRowDelta().validateFromSnapshot(parent).addDeletes(dv(A, "committed")).commit();
    assertThatThrownBy(pending::commit)
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Found conflicting")
        .hasMessageContaining(A.location());
  }

  @Test
  void detectsRemovedFileInLegacyManifestMask() {
    Table table = createTable(3);
    table.newAppend().appendFile(A).appendFile(B).commit();
    table.updateProperties().set(TableProperties.FORMAT_VERSION, "4").commit();
    long parent = table.currentSnapshot().snapshotId();
    RowDelta pending =
        table
            .newRowDelta()
            .validateFromSnapshot(parent)
            .validateDeletedFiles()
            .validateDataFilesExist(List.of(A.location()))
            .addDeletes(dv(A, "pending"));
    table.newDelete().deleteFile(A).commit();
    assertThatThrownBy(pending::commit)
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("Found conflicting DELETED file %s", A.location());
  }

  private static OverwriteFiles overwritePartitionOne(Table table) {
    return table
        .newOverwrite()
        .validateFromSnapshot(table.currentSnapshot().snapshotId())
        .overwriteByRowFilter(Expressions.equal("id", 1))
        .addFile(C)
        .validateNoConflictingData()
        .validateNoConflictingDeletes();
  }

  private static Table createLocalTable(Path temp) {
    return new HadoopTables()
        .buildTable(temp.resolve("table").toUri().toString(), SCHEMA)
        .withPartitionSpec(SPEC)
        .withProperty(TableProperties.FORMAT_VERSION, "4")
        .create();
  }

  private static Table withCatalogRootLocations(Table table, boolean relative) {
    TableOperations backend = ((HasTableOperations) table).operations();
    TableOperations ops = mock(TableOperations.class, delegatesTo(backend));
    doAnswer(
            call -> {
              TableMetadata updated = call.getArgument(1);
              JsonNode json = JsonUtil.mapper().readTree(TableMetadataParser.toJson(updated));
              for (JsonNode snapshot : json.path("snapshots")) {
                String root = snapshot.get("root-manifest").asText();
                if (LocationUtil.hasScheme(root)) {
                  Path path = Path.of(URI.create(root));
                  Path base = Path.of(URI.create(updated.location()));
                  String location =
                      relative
                          ? base.relativize(path).toString()
                          : root.startsWith("file:///")
                              ? path.toFile().toURI().toString()
                              : path.toUri().toString();
                  ((ObjectNode) snapshot).put("root-manifest", location);
                }
              }

              backend.commit(call.getArgument(0), TableMetadataParser.fromJson(json));
              return null;
            })
        .when(ops)
        .commit(any(), any());
    return new BaseTable(ops, table.name());
  }

  private Table createTable(int version) {
    return catalog
        .buildTable(TABLE, SCHEMA)
        .withPartitionSpec(SPEC)
        .withLocation("s3://warehouse/db/table")
        .withProperty(TableProperties.FORMAT_VERSION, String.valueOf(version))
        .create();
  }

  private static List<String> files(TableScan scan) throws IOException {
    try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
      List<String> files = Lists.newArrayList();
      for (FileScanTask task : tasks) {
        files.add(task.file().location());
      }
      return files;
    }
  }

  private static DataFile dataFile(String name, int id) {
    return DataFiles.builder(SPEC)
        .withPath("s3://warehouse/data/" + name + ".parquet")
        .withPartitionPath("id=" + id)
        .withRecordCount(4)
        .withFileSizeInBytes(200)
        .build();
  }

  private static DeleteFile writeDV(Table table, OutputFileFactory outputs, DataFile file, long pos)
      throws IOException {
    DVFileWriter writer = new BaseDVFileWriter(outputs, ignored -> null);
    try (writer) {
      writer.delete(file.location(), pos, table.spec(), file.partition());
    }
    return Iterables.getOnlyElement(writer.result().deleteFiles());
  }

  private static DeleteFile dv(DataFile file, String name) {
    return FileMetadata.deleteFileBuilder(SPEC)
        .ofPositionDeletes()
        .withPath("s3://warehouse/data/" + name + ".puffin")
        .withPartition(file.partition())
        .withReferencedDataFile(file.location())
        .withContentOffset(4)
        .withContentSizeInBytes(28)
        .withFileSizeInBytes(100)
        .withRecordCount(1)
        .build();
  }
}
