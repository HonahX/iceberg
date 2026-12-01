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

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.mumbling.MumblingBitmaps;
import org.apache.iceberg.mumbling.MutableBitmap;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.DataFileSet;
import org.apache.iceberg.util.DeleteFileSet;

/** Applies one commit attempt's changes to the files inherited from its parent snapshot. */
class RootManifestChanges {
  private final TableMetadata base;
  private final FileIO io;
  private final ManifestFilterManager<DataFile> dataFilter;
  private final ManifestFilterManager<DeleteFile> deleteFilter;
  private final Predicate<DataFile> deleteData;
  private final Predicate<DeleteFile> deleteDeletes;
  private final Set<String> removedDataPaths = Sets.newHashSet();
  private final DataFileSet removedData = DataFileSet.create();
  private final DeleteFileSet removedDeletes = DeleteFileSet.create();
  private final Map<String, DeleteFile> newDVs = Maps.newHashMap();
  private final Set<String> updatedDVPaths = Sets.newHashSet();
  private final SnapshotSummary.Builder summary;

  RootManifestChanges(
      TableMetadata base,
      FileIO io,
      Schema schema,
      ManifestFilterManager<DataFile> dataFilter,
      ManifestFilterManager<DeleteFile> deleteFilter,
      List<DeleteFile> dvs,
      SnapshotSummary.Builder summary) {
    this.base = base;
    this.io = io;
    this.dataFilter = dataFilter;
    this.deleteFilter = deleteFilter;
    this.deleteData = dataFilter.fileFilter(schema, base.specsById());
    this.deleteDeletes = deleteFilter.fileFilter(schema, base.specsById());
    this.summary = summary;
    for (DeleteFile dv : dvs) {
      newDVs.put(dv.referencedDataFile(), dv);
      updatedDVPaths.add(dv.referencedDataFile());
    }
  }

  TrackedFile prepareAdded(TrackedFile file) {
    DeletionVector dv = takeDV(file.location());
    ValidationException.check(
        dv == null || file.deletionVector() == null,
        "Cannot add two deletion vectors for %s",
        file.location());
    return dv != null ? Delegates.withDataDV(file, dv) : file;
  }

  void writeData(V4ManifestWriter writer, RollingV4ManifestWriter live, TrackedFile file)
      throws IOException {
    updateData(writer, live, file, TrackedFileAdapters.asDataFile(file, base.specsById()), null);
  }

  void writeDataManifest(V4ManifestWriter writer, RollingV4ManifestWriter live, TrackedFile file)
      throws IOException {
    if (!dataFilter.containsDeletes() && !deleteFilter.containsDeletes() && newDVs.isEmpty()) {
      writer.existing(file);
      return;
    }

    ManifestFile manifest = TrackedFileAdapters.asManifestFile(file);
    EntryChanges changes = new EntryChanges();
    if (manifest.formatVersion() == ManifestInfo.PRE_V4_FORMAT_VERSION) {
      TrackedFileAdapters.DataTrackedFile adapter = TrackedFileAdapters.forDataFile(base.schema());
      try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, io, base.specsById());
          CloseableIterable<ManifestEntry<DataFile>> entries = reader.liveEntries()) {
        for (ManifestEntry<DataFile> entry : entries) {
          updateData(writer, live, adapter.wrap(entry), entry.file(), changes);
        }
      }
    } else {
      ValidationException.check(
          manifest.formatVersion() == 4,
          "Unsupported manifest format version %s: %s",
          manifest.formatVersion(),
          manifest.path());
      ValidationException.check(
          file.columnFiles() == null || file.columnFiles().isEmpty(),
          "Cannot update a manifest with column files: %s",
          manifest.path());
      try (V4ManifestReader reader =
          V4ManifestReader.builder(manifest, io, base.schema(), base.specsById())
              .tableLocation(base.location())
              .metricsConfig(MetricsConfig.forTable(base))
              .build()) {
        for (TrackedFile entry : reader) {
          updateData(
              writer,
              live,
              entry,
              TrackedFileAdapters.asDataFile(entry, base.specsById()),
              changes);
        }
      }
    }

    changes.write(writer, file);
  }

  private void updateData(
      V4ManifestWriter writer,
      RollingV4ManifestWriter live,
      TrackedFile file,
      DataFile dataFile,
      EntryChanges leaf)
      throws IOException {
    boolean remove = deleteData.test(dataFile);
    DeleteFile oldDV =
        file.deletionVector() != null
            ? TrackedFileAdapters.asDVDeleteFile(file, base.specsById())
            : null;
    boolean removeDV = oldDV != null && (remove || deleteDeletes.test(oldDV));
    DeletionVector newDV = takeDV(file.location());

    if (removeDV) {
      removedDeletes.add(oldDV.copyWithoutStats());
      summary.deletedFile(base.spec(dataFile.specId()), oldDV);
    }

    if (remove) {
      ValidationException.check(
          newDV == null, "Cannot write a deletion vector for deleted file %s", file.location());
      removedDataPaths.add(dataFile.location());
      removedData.add(dataFile.copyWithoutStats());
      summary.deletedFile(base.spec(dataFile.specId()), dataFile);
      if (leaf == null) {
        writer.delete(file);
      } else {
        leaf.deleted.set(Math.toIntExact(file.tracking().manifestPos()));
      }
    } else if (newDV != null || removeDV) {
      ValidationException.check(
          oldDV == null || removeDV,
          "Cannot replace a deletion vector without removing the previous vector for %s",
          file.location());
      if (leaf == null) {
        writer.replace(file);
      } else {
        leaf.replaced.set(Math.toIntExact(file.tracking().manifestPos()));
      }
      live.writer().modify(file, newDV);
    } else if (leaf == null) {
      live.writer().existing(file);
    }
  }

  void writeDeleteManifest(V4ManifestWriter writer, TrackedFile file) throws IOException {
    if (!deleteFilter.containsDeletes() && removedData.isEmpty() && updatedDVPaths.isEmpty()) {
      writer.existing(file);
      return;
    }

    ManifestFile manifest = TrackedFileAdapters.asManifestFile(file);
    EntryChanges changes = new EntryChanges();
    try (ManifestReader<DeleteFile> reader =
            ManifestFiles.readDeleteManifest(manifest, io, base.specsById());
        CloseableIterable<ManifestEntry<DeleteFile>> entries = reader.liveEntries()) {
      for (ManifestEntry<DeleteFile> entry : entries) {
        DeleteFile delete = entry.file();
        boolean isDV = ContentFileUtil.isDV(delete);
        boolean remove =
            deleteDeletes.test(delete)
                || (isDV && removedDataPaths.contains(delete.referencedDataFile()));
        ValidationException.check(
            !isDV || remove || !updatedDVPaths.contains(delete.referencedDataFile()),
            "Cannot replace a deletion vector without removing the previous vector for %s",
            delete.referencedDataFile());
        if (remove) {
          changes.deleted.set(Math.toIntExact(delete.pos()));
          removedDeletes.add(delete.copyWithoutStats());
          summary.deletedFile(base.spec(delete.specId()), delete);
        }
      }
    }
    changes.write(writer, file);
  }

  private DeletionVector takeDV(String location) {
    DeleteFile dv = newDVs.remove(location);
    if (dv == null) {
      return null;
    }

    summary.addedFile(base.spec(dv.specId()), dv);
    return DeletionVectorStruct.builder()
        .location(dv.location())
        .offset(dv.contentOffset())
        .sizeInBytes(dv.contentSizeInBytes())
        .cardinality(dv.recordCount())
        .keyMetadata(dv.keyMetadata())
        .build();
  }

  void validate() {
    ValidationException.check(
        newDVs.isEmpty(),
        "Cannot add deletion vectors for missing data files: %s",
        newDVs.keySet());
    dataFilter.validateRequiredDeletes(removedData);
    deleteFilter.validateRequiredDeletes(removedDeletes);
  }

  private static class EntryChanges {
    private final MutableBitmap deleted = MumblingBitmaps.newMutableBitmap();
    private final MutableBitmap replaced = MumblingBitmaps.newMutableBitmap();

    void write(V4ManifestWriter writer, TrackedFile manifest) {
      if (deleted.cardinality() == 0 && replaced.cardinality() == 0) {
        writer.existing(manifest);
      } else {
        writer.maskEntries(manifest, deleted, replaced);
      }
    }
  }
}
