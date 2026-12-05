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

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.deletes.BaseDVFileWriter;
import org.apache.iceberg.deletes.DVFileWriter;
import org.apache.iceberg.encryption.EncryptionUtil;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.mumbling.MumblingBitmaps;
import org.apache.iceberg.mumbling.MutableBitmap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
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
  void preservesColumnFilesInExternalLeaves(boolean fast) throws IOException {
    TableOperations ops = ((HasTableOperations) table).operations();
    String location = ops.metadataFileLocation("with-columns.parquet");
    V4ManifestWriter writer =
        V4ManifestWriter.createLeaf(
            EncryptionUtil.plainAsEncryptedOutput(table.io().newOutputFile(location)),
                table.specs(),
            StatsUtil.statsWriteSchema(table.schema(), MetricsConfig.forTable(table)), Map.of(),
            table.schema().schemaId(), null);
    DataFile data = file("base");
    String column = table.location() + "/data/column.parquet";
    try (writer) {
      writer.append(
          V4TestHelpers.dataFileWithColumnFiles(
              data.location(), List.of(V4TestHelpers.columnFile(column, Set.of(1)))));
    }

    AppendFiles append = fast ? table.newFastAppend() : table.newAppend();
    append
        .appendManifest(TrackedFileAdapters.asManifestFile(writer.toTrackedManifest(location)))
        .commit();

    Snapshot snapshot = table.currentSnapshot();
    assertThat(snapshot.summary()).containsEntry(SnapshotSummary.ADDED_FILES_PROP, "1");
    Set<String> liveFiles = Sets.newHashSet();
    ReachableFileUtil.visitContentFileLocations(table, snapshot, liveFiles::add);
    assertThat(liveFiles).containsExactlyInAnyOrder(data.location(), column);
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

  @Test
  void compactsOnlyLiveEntriesAndPreservesTheirVectors() throws IOException {
    DataFile replaced = file("replaced");
    DataFile removed = file("removed");
    DataFile survivor = file("survivor");
    DataFile withVector = file("with-vector");
    DeleteFile originalDV = writeDV(withVector);
    ManifestFile first = leaf(null, replaced, removed, survivor);
    ManifestFile second = leaf(originalDV, withVector);
    table.newFastAppend().appendManifest(first).appendManifest(second).commit();
    Snapshot original = table.currentSnapshot();

    DeleteFile replacementDV = writeDV(replaced);
    table.newRowDelta().addDeletes(replacementDV).commit();
    TrackedFile replacedLeaf = leafReference(first);
    assertThat(replacedLeaf.tracking().status()).isEqualTo(EntryStatus.MODIFIED);
    assertThat(replacedLeaf.tracking().replacedPositions()).isNotNull();
    assertThat(replacedLeaf.manifestInfo().manifestDeletionVector().cardinality()).isOne();

    table.newDelete().deleteFile(removed).commit();
    TrackedFile deletedLeaf = leafReference(first);
    assertThat(deletedLeaf.tracking().deletedPositions()).isNotNull();
    assertThat(deletedLeaf.tracking().replacedPositions()).isNull();
    assertThat(deletedLeaf.manifestInfo().manifestDeletionVector().cardinality()).isEqualTo(2);

    table
        .updateProperties()
        .set(TableProperties.MANIFEST_TARGET_SIZE_BYTES, "8388608")
        .set(TableProperties.MANIFEST_MIN_MERGE_COUNT, "2")
        .commit();
    table.newFastAppend().appendFile(file("fast")).commit();
    TrackedFile carried = leafReference(first);
    assertThat(carried.tracking().status()).isEqualTo(EntryStatus.EXISTING);
    assertThat(carried.tracking().deletedPositions()).isNull();
    assertThat(carried.manifestInfo().manifestDeletionVector().cardinality()).isEqualTo(2);
    Map<String, DataFile> before = files(table.newScan());
    assertThat(before.get(withVector.location()).deletionVector().location())
        .isEqualTo(originalDV.location());
    assertThat(before.get(replaced.location()).deletionVector().location())
        .isEqualTo(replacementDV.location());

    table.updateProperties().set(TableProperties.MANIFEST_MERGE_ENABLED, "false").commit();
    table.newAppend().appendFile(file("disabled")).commit();
    assertThat(leaves(table.currentSnapshot())).hasSize(2);

    table.updateProperties().set(TableProperties.MANIFEST_MERGE_ENABLED, "true").commit();
    long parent = table.currentSnapshot().snapshotId();
    DataFile appended = file("new");
    table.newAppend().appendFile(appended).commit();
    assertThat(leaves(table.currentSnapshot())).isEmpty();
    assertThat(table.currentSnapshot().addedRows()).isEqualTo(appended.recordCount());
    Map<String, DataFile> current = files(table.newScan());
    assertThat(current).doesNotContainKey(removed.location());
    assertThat(current.get(withVector.location()).deletionVector().location())
        .isEqualTo(originalDV.location());
    assertThat(current.get(replaced.location()).deletionVector().location())
        .isEqualTo(replacementDV.location());
    for (DataFile previous : before.values()) {
      assertThat(current.get(previous.location()).firstRowId()).isEqualTo(previous.firstRowId());
      assertThat(current.get(previous.location()).fileSequenceNumber())
          .isEqualTo(previous.fileSequenceNumber());
    }
    assertThat(files(table.newIncrementalAppendScan().fromSnapshotExclusive(parent)))
        .containsOnlyKeys(appended.location());
    assertThat(files(table.newScan().useSnapshot(original.snapshotId())))
        .containsKeys(removed.location(), replaced.location());
    assertThat(table.io().newInputFile(first.path()).exists()).isTrue();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void appendsMixedSpecLeafWithAnInheritedVector(boolean fast) throws IOException {
    DataFile unpartitioned = file("old-spec");
    table.updateSpec().addField("id").commit();
    DataFile partitioned =
        DataFiles.builder(table.spec())
            .withPartitionPath("id=12")
            .withPath("s3://warehouse/t/data/current-spec.parquet")
            .withFileSizeInBytes(80)
            .withRecordCount(5)
            .build();
    DeleteFile vector = writeDV(partitioned);
    ManifestFile external = leaf(vector, unpartitioned, partitioned);
    AppendFiles append = fast ? table.newFastAppend() : table.newAppend();
    append.appendManifest(external).commit();

    Snapshot snapshot = table.currentSnapshot();
    assertThat(snapshot.addedRows()).isEqualTo(7);
    assertThat(snapshot.summary())
        .containsEntry(SnapshotSummary.ADDED_FILES_PROP, "2")
        .containsEntry(SnapshotSummary.ADDED_DVS_PROP, "1")
        .containsEntry(SnapshotSummary.TOTAL_POS_DELETES_PROP, "1");
    assertThat(leafReference(external).specId()).isNull();
    Map<String, DataFile> current = files(table.newScan());
    assertThat(current.get(unpartitioned.location()).specId()).isEqualTo(unpartitioned.specId());
    DataFile withVector = current.get(partitioned.location());
    assertThat(withVector.specId()).isEqualTo(partitioned.specId());
    assertThat(withVector.partition().get(0, Integer.class)).isEqualTo(12);
    assertThat(withVector.firstRowId()).isEqualTo(unpartitioned.recordCount());
    assertThat(withVector.fileSequenceNumber()).isEqualTo(snapshot.sequenceNumber());
    assertThat(withVector.deletionVector().location()).isEqualTo(vector.location());
    assertThat(withVector.deletionVector().offset()).isEqualTo(vector.contentOffset());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void rejectsMaskedAndCommittedLeavesWithoutTakingOwnership(boolean fast) throws IOException {
    ManifestFile external = leaf(null, file("first"));
    TrackedFile descriptor = TrackedFileAdapters.asTrackedFile(external);
    MutableBitmap mask = MumblingBitmaps.newMutableBitmap();
    mask.set(0);
    ManifestFile masked =
        TrackedFileAdapters.asManifestFile(
            new Delegates.DelegatingTrackedFile(descriptor) {
              @Override
              public ManifestInfo manifestInfo() {
                return ManifestInfoStruct.withDeletionVector(descriptor.manifestInfo(), mask);
              }
            });

    AppendFiles append = fast ? table.newFastAppend() : table.newAppend();
    assertThatThrownBy(() -> append.appendManifest(masked))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("non-added entries");
    assertThat(table.currentSnapshot()).isNull();
    assertThat(table.io().newInputFile(external.path()).exists()).isTrue();
    append.appendManifest(external).commit();
    ManifestFile assigned = TrackedFileAdapters.asManifestFile(leafReference(external));
    AppendFiles next = fast ? table.newFastAppend() : table.newAppend();
    assertThatThrownBy(() -> next.appendManifest(assigned))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("assigned during commit");
    assertThat(files(table.newScan())).hasSize(1);
    assertThat(table.io().newInputFile(external.path()).exists()).isTrue();
  }

  @Test
  void rejectsAStoredSnapshotIdEvenWhenTheDescriptorIsUnassigned() throws IOException {
    DataFile file = file("first");
    String location =
        ((HasTableOperations) table).operations().metadataFileLocation("assigned-entry.parquet");
    V4ManifestWriter writer =
        V4ManifestWriter.createLeaf(
            EncryptionUtil.plainAsEncryptedOutput(table.io().newOutputFile(location)),
            table.specs(),
            StatsUtil.statsWriteSchema(table.schema(), MetricsConfig.forTable(table)),
            Map.of(),
            table.schema().schemaId(),
            12L);
    try (writer) {
      writer.append(TrackedFileAdapters.asTrackedFile(file, table.schema()));
    }
    ManifestFile manifest = TrackedFileAdapters.asManifestFile(writer.toTrackedManifest(location));
    assertThatThrownBy(() -> table.newFastAppend().appendManifest(manifest))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("non-additive entry");
    assertThat(table.currentSnapshot()).isNull();
    assertThat(table.io().newInputFile(location).exists()).isTrue();
  }

  @Test
  void rollsModifiedEntriesWithoutReassigningRows() throws IOException {
    table.updateProperties().set(TableProperties.MANIFEST_TARGET_SIZE_BYTES, "8388608").commit();
    DataFile first = file("first");
    DataFile second = file("second");
    table.newFastAppend().appendFile(first).appendFile(second).commit();
    Snapshot original = table.currentSnapshot();
    Map<String, DataFile> before = files(table.newScan());
    assertThat(leaves(original)).isEmpty();

    table.updateProperties().set(TableProperties.MANIFEST_TARGET_SIZE_BYTES, "1").commit();
    RowDelta update = table.newRowDelta().addDeletes(writeDV(first)).addDeletes(writeDV(second));
    Snapshot pending = update.apply();
    List<TrackedFile> stagedLeaves = leaves(pending);
    assertThat(stagedLeaves).hasSize(1);
    table.updateProperties().set("test.retry", "true").commit();
    update.commit();
    assertThat(stagedLeaves)
        .allSatisfy(
            leaf -> assertThat(table.io().newInputFile(leaf.location()).exists()).isFalse());
    Snapshot modified = table.currentSnapshot();
    assertThat(modified.addedRows()).isZero();
    ManifestFile root = RootManifestFile.from(modified, table.location(), table.io());
    try (V4ManifestReader reader =
            V4ManifestReader.builder(root, table.io(), table.schema(), table.specs())
                .tableLocation(table.location())
                .metricsConfig(MetricsConfig.forTable(table))
                .build();
        CloseableIterator<TrackedFile> entries = reader.allEntries()) {
      Set<String> retired = Sets.newHashSet();
      while (entries.hasNext()) {
        TrackedFile entry = entries.next();
        if (entry.tracking().status() == EntryStatus.REPLACED) {
          retired.add(entry.location());
          assertThat(entry.tracking().snapshotId()).isEqualTo(modified.snapshotId());
          assertThat(entry.tracking().firstRowId())
              .isEqualTo(before.get(entry.location()).firstRowId());
          assertThat(entry.deletionVector()).isNull();
        }
      }
      assertThat(retired).containsExactlyInAnyOrder(first.location(), second.location());
    }
    assertThat(leaves(modified))
        .singleElement()
        .satisfies(
            leaf -> {
              assertThat(leaf.manifestInfo().modifiedFilesCount()).isOne();
              ManifestFile manifest = TrackedFileAdapters.asManifestFile(leaf);
              try (V4ManifestReader reader =
                  V4ManifestReader.builder(manifest, table.io(), table.schema(), table.specs())
                      .tableLocation(table.location())
                      .metricsConfig(MetricsConfig.forTable(table))
                      .build()) {
                assertThat(reader)
                    .singleElement()
                    .satisfies(
                        entry -> {
                          assertThat(entry.tracking().status()).isEqualTo(EntryStatus.MODIFIED);
                          assertThat(entry.tracking().modifiedSnapshotId())
                              .isEqualTo(modified.snapshotId());
                          assertThat(entry.tracking().snapshotId())
                              .isEqualTo(original.snapshotId());
                          assertThat(entry.tracking().dataSequenceNumber())
                              .isEqualTo(original.sequenceNumber());
                          assertThat(entry.tracking().firstRowId())
                              .isEqualTo(before.get(entry.location()).firstRowId());
                          assertThat(entry.deletionVector()).isNotNull();
                        });
              }
            });
    Map<String, DataFile> current = files(table.newScan());
    assertThat(current).hasSize(2);
    assertThat(current.values()).allSatisfy(file -> assertThat(file.deletionVector()).isNotNull());
    assertThat(files(table.newScan().useSnapshot(original.snapshotId())).values())
        .allSatisfy(file -> assertThat(file.deletionVector()).isNull());
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void importsDataFileWithItsVectorAndAssignsDestinationRowIds(boolean fast) throws IOException {
    DataFile source = file("source");
    table.newFastAppend().appendFile(source).commit();
    DeleteFile vector = writeDV(source);
    table.newRowDelta().addDeletes(vector).commit();
    DataFile imported = files(table.newScan()).get(source.location());
    assertThat(imported.firstRowId()).isZero();
    assertThat(imported.deletionVector().cardinality()).isOne();

    Table destination =
        catalog
            .buildTable(TableIdentifier.of("db", "destination"), table.schema())
            .withLocation("s3://warehouse/destination")
            .withProperty(TableProperties.FORMAT_VERSION, "4")
            .create();
    destination.newFastAppend().appendFile(file("destination-seed")).commit();
    AppendFiles append = fast ? destination.newFastAppend() : destination.newAppend();
    append.appendFile(imported).commit();
    DataFile added = files(destination.newScan()).get(imported.location());
    assertThat(added.firstRowId()).isEqualTo(2);
    assertThat(added.fileSequenceNumber())
        .isEqualTo(destination.currentSnapshot().sequenceNumber());
    assertThat(added.deletionVector().location()).isEqualTo(vector.location());
    assertThat(added.deletionVector().sizeInBytes()).isEqualTo(vector.contentSizeInBytes());
    assertThat(destination.currentSnapshot().summary())
        .containsEntry(SnapshotSummary.ADDED_DVS_PROP, "1")
        .containsEntry(SnapshotSummary.TOTAL_POS_DELETES_PROP, "1")
        .containsEntry(
            SnapshotSummary.ADDED_FILE_SIZE_PROP,
            String.valueOf(source.fileSizeInBytes() + vector.contentSizeInBytes()));
    try (CloseableIterable<FileScanTask> tasks = destination.newScan().planFiles()) {
      DeleteFile planned =
          Iterables.getOnlyElement(
              Iterables.concat(Iterables.transform(tasks, FileScanTask::deletes)));
      assertThat(DVUtil.readDV(planned, destination.io()).isDeleted(0)).isTrue();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void rejectsDataFileWithColocatedVectorBeforeV4(boolean fast) throws IOException {
    DataFile source = file("source");
    table.newFastAppend().appendFile(source).commit();
    table.newRowDelta().addDeletes(writeDV(source)).commit();
    DataFile imported = files(table.newScan()).get(source.location());
    Table legacy =
        catalog
            .buildTable(TableIdentifier.of("db", "legacy"), table.schema())
            .withLocation("s3://warehouse/legacy")
            .withProperty(TableProperties.FORMAT_VERSION, "3")
            .create();
    AppendFiles unsupported = fast ? legacy.newFastAppend() : legacy.newAppend();
    assertThatThrownBy(() -> unsupported.appendFile(imported))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("colocated deletion vector");
    assertThat(legacy.currentSnapshot()).isNull();
  }

  @ParameterizedTest
  @CsvSource({"true,true", "true,false", "false,true", "false,false"})
  void rejectsRelocatedExternalManifest(boolean fast, boolean relativeManifest) throws IOException {
    DataFile file =
        DataFiles.builder(table.spec())
            .withPath(
                relativeManifest
                    ? table.location() + "/data/absolute.parquet"
                    : "data/relative.parquet")
            .withFileSizeInBytes(123)
            .withRecordCount(1)
            .build();
    ManifestFile external = leaf(null, file);
    String relative = external.path().substring(table.location().length() + 1);
    ManifestFile input =
        relativeManifest
            ? TrackedFileAdapters.asManifestFile(
                new Delegates.DelegatingTrackedFile(TrackedFileAdapters.asTrackedFile(external)) {
                  @Override
                  public String location() {
                    return relative;
                  }
                })
            : external;
    AppendFiles append = fast ? table.newFastAppend() : table.newAppend();
    append.appendManifest(input);
    Snapshot pending = append.apply();
    table.updateLocation().setLocation("s3://moved/table").commit();

    assertThatThrownBy(append::apply)
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("table location changed");
    assertThatThrownBy(append::commit)
        .isInstanceOf(ValidationException.class)
        .hasMessageContaining("table location changed");
    assertThat(table.currentSnapshot()).isNull();
    assertThat(table.io().newInputFile(pending.rootManifestLocation()).exists()).isFalse();
    assertThat(table.io().newInputFile(external.path()).exists()).isTrue();
  }

  private TrackedFile leafReference(ManifestFile manifest) throws IOException {
    return Iterables.getOnlyElement(
        leaves(table.currentSnapshot()).stream()
            .filter(file -> file.location().equals(manifest.path()))
            .toList());
  }

  private ManifestFile leaf(DeleteFile dv, DataFile... files) throws IOException {
    TableOperations ops = ((HasTableOperations) table).operations();
    String location = ops.metadataFileLocation("external-" + UUID.randomUUID() + ".parquet");
    V4ManifestWriter writer =
        V4ManifestWriter.createLeaf(
            EncryptionUtil.plainAsEncryptedOutput(table.io().newOutputFile(location)),
                table.specs(),
            StatsUtil.statsWriteSchema(table.schema(), MetricsConfig.forTable(table)), Map.of(),
            table.schema().schemaId(), null);
    try (writer) {
      for (DataFile file : files) {
        TrackedFile entry = TrackedFileAdapters.asTrackedFile(file, table.schema());
        if (dv != null && file.location().equals(dv.referencedDataFile())) {
          DeletionVector vector =
              DeletionVectorStruct.builder()
                  .location(dv.location())
                  .offset(dv.contentOffset())
                  .sizeInBytes(dv.contentSizeInBytes())
                  .cardinality(dv.recordCount())
                  .build();
          entry = Delegates.withDataDV(entry, vector);
        }
        writer.append(entry);
      }
    }
    return TrackedFileAdapters.asManifestFile(writer.toTrackedManifest(location));
  }

  private DeleteFile writeDV(DataFile file) throws IOException {
    OutputFileFactory outputs =
        OutputFileFactory.builderFor(table, 0, 0).format(FileFormat.PUFFIN).build();
    DVFileWriter writer = new BaseDVFileWriter(outputs, ignored -> null);
    try (writer) {
      writer.delete(file.location(), 0, table.specs().get(file.specId()), file.partition());
    }
    return Iterables.getOnlyElement(writer.result().deleteFiles());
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
