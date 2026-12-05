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
import java.io.UncheckedIOException;
import java.util.Objects;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.util.LocationUtil;

class V4AppendManifest {
  private V4AppendManifest() {}

  static void validate(ManifestFile manifest) {
    Preconditions.checkArgument(
        manifest.formatVersion() == 4 && manifest.content() == ManifestContent.DATA,
        "Cannot append a non-v4 data manifest: %s",
        manifest.path());
    Preconditions.checkArgument(
        manifest.snapshotId() == null
            && manifest.firstRowId() == null
            && manifest.sequenceNumber() == ManifestWriter.UNASSIGNED_SEQ,
        "Cannot append a manifest with assigned tracking: %s",
        manifest.path());
    Preconditions.checkArgument(
        manifest.existingFilesCount() == 0
            && manifest.deletedFilesCount() == 0
            && manifest.modifiedFilesCount() == 0
            && manifest.replacedFilesCount() == 0
            && manifest.manifestDeletionVector() == null,
        "Cannot append a manifest with non-added entries: %s",
        manifest.path());
  }

  static SnapshotSummary.Builder summary(
      TableOperations ops, ManifestFile manifest, long snapshotId) {
    validate(manifest);
    TableMetadata base = ops.current();
    SnapshotSummary.Builder summary = SnapshotSummary.builder();
    int files = 0;
    long rows = 0;
    ManifestFile input = resolve(manifest, base.location());
    try (V4ManifestReader reader =
            V4ManifestReader.uncommitted(input, ops.io(), base.schema(), base.specsById())
                .tableLocation(base.location())
                .metricsConfig(MetricsConfig.forTable(base))
                .select(
                    "tracking",
                    "location",
                    "spec_id",
                    "partition",
                    "record_count",
                    "file_size_in_bytes",
                    "deletion_vector")
                .build();
        CloseableIterator<TrackedFile> entries = reader.allEntries()) {
      while (entries.hasNext()) {
        TrackedFile file = entries.next();
        Tracking tracking = file.tracking();
        Preconditions.checkArgument(
            file.contentType() == FileContent.DATA
                && tracking.status() == EntryStatus.ADDED
                && (tracking.snapshotId() == null
                    || Objects.equals(tracking.snapshotId(), snapshotId))
                && tracking.firstRowId() == null
                && tracking.fileSequenceNumber() == null
                && tracking.modifiedSnapshotId() == null,
            "Cannot append non-additive entry %s in manifest %s",
            file.location(),
            manifest.path());
        DataFile data = TrackedFileAdapters.asDataFile(file, base.specsById());
        PartitionSpec spec = base.spec(data.specId());
        summary.addedFile(spec, data);
        if (file.deletionVector() != null) {
          summary.addedFile(spec, TrackedFileAdapters.asDVDeleteFile(file, base.specsById()));
        }
        files++;
        rows += file.recordCount();
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Cannot read appended manifest: " + manifest.path(), e);
    }

    Preconditions.checkArgument(
        files == manifest.addedFilesCount() && rows == manifest.addedRowsCount(),
        "Invalid append manifest counts: %s contains %s files and %s rows",
        manifest.path(),
        files,
        rows);
    return summary;
  }

  private static ManifestFile resolve(ManifestFile manifest, String tableLocation) {
    String location = LocationUtil.resolveLocation(tableLocation, manifest.path());
    if (location.equals(manifest.path())) {
      return manifest;
    }

    return TrackedFileAdapters.asManifestFile(
        new Delegates.DelegatingTrackedFile(TrackedFileAdapters.asTrackedFile(manifest)) {
          @Override
          public String location() {
            return location;
          }
        });
  }
}
