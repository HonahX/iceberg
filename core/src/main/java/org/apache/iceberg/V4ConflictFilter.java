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
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.Objects;
import java.util.function.Predicate;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.expressions.Evaluator;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.InclusiveMetricsEvaluator;
import org.apache.iceberg.expressions.Projections;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.mumbling.MumblingBitmaps;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.PartitionSet;

class V4ConflictFilter {
  enum Change {
    ADDED_DATA,
    DELETED_DATA,
    UPDATED_ROWS
  }

  private final Change change;
  private final Expression filter;
  private final PartitionSet partitions;
  private final Predicate<String> matchesLocation;

  V4ConflictFilter(
      Change change,
      Expression filter,
      PartitionSet partitions,
      Predicate<String> matchesLocation) {
    this.change = change;
    this.filter = filter == null ? Expressions.alwaysTrue() : filter;
    this.partitions = partitions;
    this.matchesLocation = matchesLocation;
  }

  void validate(
      TableMetadata base,
      FileIO io,
      Long startingSnapshotId,
      Snapshot snapshot,
      boolean caseSensitive) {
    new Validation(base, io, startingSnapshotId, snapshot, caseSensitive).check();
  }

  private class Validation {
    private final TableMetadata base;
    private final FileIO io;
    private final Long startingSnapshotId;
    private final Snapshot snapshot;
    private final boolean caseSensitive;
    private final InclusiveMetricsEvaluator metrics;
    private final Map<Integer, Evaluator> partitionFilters = Maps.newHashMap();

    Validation(
        TableMetadata base,
        FileIO io,
        Long startingSnapshotId,
        Snapshot snapshot,
        boolean caseSensitive) {
      this.base = base;
      this.io = io;
      this.startingSnapshotId = startingSnapshotId;
      this.snapshot = snapshot;
      this.caseSensitive = caseSensitive;
      this.metrics =
          filter == Expressions.alwaysTrue()
              ? null
              : new InclusiveMetricsEvaluator(base.schema(), filter, caseSensitive);
    }

    void check() {
      ManifestFile root = RootManifestFile.from(snapshot, base.location(), io);
      try (V4ManifestReader reader = reader(root);
          CloseableIterator<TrackedFile> entries = reader.allEntries()) {
        while (entries.hasNext()) {
          TrackedFile file = entries.next();
          EntryStatus status = status(file.tracking());
          if (status != null) {
            checkRootEntry(file, status);
          }
        }
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to validate changes in " + root.path(), e);
      }
    }

    private void checkRootEntry(TrackedFile file, EntryStatus status) throws IOException {
      if (file.contentType() == FileContent.DATA) {
        checkData(file, status);
      } else if (file.contentType() == FileContent.DATA_MANIFEST
          && (status == EntryStatus.ADDED || status == EntryStatus.MODIFIED)
          && (file.columnFiles() == null || file.columnFiles().isEmpty())) {
        checkLeaf(file);
      } else if (file.contentType() != FileContent.DELETE_MANIFEST
          || change == Change.UPDATED_ROWS) {
        // Replacing an entire leaf or changing a legacy delete manifest may affect arbitrary rows.
        throw new ValidationException(
            "Cannot validate change to %s manifest %s between snapshots %s and %s",
            status, file.location(), startingSnapshotId, snapshot.snapshotId());
      }
    }

    private V4ManifestReader reader(ManifestFile manifest) {
      return V4ManifestReader.builder(manifest, io, base.schema(), base.specsById())
          .tableLocation(base.location())
          .metricsConfig(MetricsConfig.forTable(base))
          .build();
    }

    private void checkLeaf(TrackedFile reference) throws IOException {
      ManifestFile manifest = TrackedFileAdapters.asManifestFile(reference);
      ManifestBitmap deleted = bitmap(reference.tracking().deletedPositions());
      ManifestBitmap replaced = bitmap(reference.tracking().replacedPositions());
      if (manifest.formatVersion() == ManifestInfo.PRE_V4_FORMAT_VERSION) {
        TrackedFileAdapters.DataTrackedFile adapter =
            TrackedFileAdapters.forDataFile(base.schema());
        try (ManifestReader<DataFile> reader = ManifestFiles.read(manifest, io, base.specsById());
            CloseableIterable<ManifestEntry<DataFile>> entries = reader.entries()) {
          for (ManifestEntry<DataFile> entry : entries) {
            checkLeafEntry(adapter.wrap(entry), deleted, replaced);
          }
        }
      } else {
        try (V4ManifestReader reader = reader(manifest);
            CloseableIterator<TrackedFile> entries = reader.allEntries()) {
          while (entries.hasNext()) {
            checkLeafEntry(entries.next(), deleted, replaced);
          }
        }
      }
    }

    private void checkLeafEntry(TrackedFile file, ManifestBitmap deleted, ManifestBitmap replaced) {
      int pos = Math.toIntExact(file.tracking().manifestPos());
      if (deleted != null && deleted.isSet(pos)) {
        checkData(file, EntryStatus.DELETED);
      } else if (replaced != null && replaced.isSet(pos)) {
        checkData(file, EntryStatus.REPLACED);
      } else {
        EntryStatus status = status(file.tracking());
        if (status != null) {
          checkData(file, status);
        }
      }
    }

    private EntryStatus status(Tracking tracking) {
      if (tracking.status() == EntryStatus.EXISTING) {
        return null;
      }
      Long changed =
          tracking.status() == EntryStatus.MODIFIED
              ? tracking.modifiedSnapshotId()
              : tracking.snapshotId();
      ValidationException.check(
          changed != null,
          "Missing snapshot ID for %s entry while validating snapshot %s",
          tracking.status(),
          snapshot.snapshotId());
      return Objects.equals(changed, snapshot.snapshotId()) ? tracking.status() : null;
    }

    private void checkData(TrackedFile tracked, EntryStatus status) {
      if (!matchesChange(tracked, status)
          || (matchesLocation != null && !matchesLocation.test(tracked.location()))) {
        return;
      }
      ValidationException.check(
          tracked.columnFiles() == null || tracked.columnFiles().isEmpty(),
          "Cannot validate file %s with column updates between snapshots %s and %s",
          tracked.location(),
          startingSnapshotId,
          snapshot.snapshotId());
      DataFile file = TrackedFileAdapters.asDataFile(tracked, base.specsById());
      if (partitions != null && !partitions.contains(file.specId(), file.partition())) {
        return;
      }
      if (metrics != null
          && (!partitionFilters
                  .computeIfAbsent(file.specId(), this::partitionFilter)
                  .eval(file.partition())
              || !metrics.eval(file))) {
        return;
      }
      throw new ValidationException(
          "Found conflicting %s file %s between snapshots %s and %s",
          status, tracked.location(), startingSnapshotId, snapshot.snapshotId());
    }

    private Evaluator partitionFilter(int specId) {
      PartitionSpec spec = base.spec(specId);
      return new Evaluator(
          spec.partitionType(),
          Projections.inclusive(spec, caseSensitive).project(filter),
          caseSensitive);
    }

    private boolean matchesChange(TrackedFile file, EntryStatus status) {
      return switch (change) {
        case ADDED_DATA -> status == EntryStatus.ADDED;
        case DELETED_DATA -> status == EntryStatus.DELETED;
        case UPDATED_ROWS ->
            status == EntryStatus.MODIFIED
                || status == EntryStatus.REPLACED
                || (status == EntryStatus.ADDED && file.deletionVector() != null);
      };
    }
  }

  private static ManifestBitmap bitmap(ByteBuffer buffer) {
    return buffer != null ? MumblingBitmaps.read(buffer) : null;
  }
}
