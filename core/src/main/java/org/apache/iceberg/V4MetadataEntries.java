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
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import org.apache.iceberg.io.CloseableGroup;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.mumbling.MumblingBitmaps;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;

final class V4MetadataEntries {
  private V4MetadataEntries() {}

  record Entry(EntryStatus status, Long snapshotId, Long modifiedSnapshotId, ContentFile<?> file) {
    Long dataSequenceNumber() {
      return file.dataSequenceNumber();
    }

    Long fileSequenceNumber() {
      return file.fileSequenceNumber();
    }
  }

  static CloseableIterable<Entry> liveFiles(Table table, Snapshot snapshot) {
    return files(table, snapshot, true, true);
  }

  static CloseableIterable<Entry> files(
      Table table, Snapshot snapshot, boolean liveOnly, boolean includeRowDvs) {
    ManifestFile root = RootManifestFile.from(snapshot, table.location(), table.io());
    return files(
        root,
        table.location(),
        table.io(),
        table.schema(),
        table.specs(),
        liveOnly,
        includeRowDvs,
        Set.of());
  }

  static CloseableIterable<Entry> files(
      ManifestFile root,
      String location,
      FileIO io,
      Schema schema,
      Map<Integer, PartitionSpec> specs,
      boolean liveOnly,
      boolean includeRowDvs,
      Set<String> skipLeaves) {
    CloseableIterable<TrackedFile> roots = tracked(root, location, io, schema, specs, liveOnly);
    return flatMap(
        roots,
        file -> {
          if (file.contentType() == FileContent.DATA) {
            return content(file, specs, null, includeRowDvs);
          } else if (!file.tracking().isLive()) {
            return CloseableIterable.empty();
          }
          if (file.columnFiles() != null && !file.columnFiles().isEmpty()) {
            throw new UnsupportedOperationException(
                "Cannot read a manifest with column updates: " + file.location());
          }
          if (skipLeaves.contains(file.location())) {
            return CloseableIterable.empty();
          }
          ManifestFile leaf = TrackedFileAdapters.asManifestFile(file);
          Mask mask = liveOnly ? null : new Mask(file);
          if (leaf.formatVersion() < 4) {
            ManifestReader<?> reader = ManifestFiles.open(leaf, io, specs);
            return legacy(reader, liveOnly, mask);
          }
          CloseableIterable<TrackedFile> children =
              tracked(leaf, location, io, schema, specs, liveOnly);
          return flatMap(children, child -> content(child, specs, mask, includeRowDvs));
        });
  }

  record LeafState(
      String path,
      Long snapshotId,
      long sequenceNumber,
      Long firstRowId,
      ByteBuffer mask,
      ByteBuffer deleted,
      ByteBuffer replaced,
      Long modifiedSnapshotId) {
    static LeafState of(ManifestFile manifest, Tracking tracking) {
      ManifestBitmap mask = manifest.manifestDeletionVector();
      return new LeafState(
          manifest.path(),
          manifest.snapshotId(),
          manifest.sequenceNumber(),
          manifest.firstRowId(),
          mask != null ? mask.buffer() : null,
          tracking != null ? tracking.deletedPositions() : null,
          tracking != null ? tracking.replacedPositions() : null,
          tracking != null ? tracking.modifiedSnapshotId() : null);
    }
  }

  static Set<String> repeatedLeaves(Table table, Snapshot snapshot, Set<LeafState> seen) {
    ManifestFile root = RootManifestFile.from(snapshot, table.location(), table.io());
    Set<String> repeated = Sets.newHashSet();
    try (V4ManifestReader reader =
        V4ManifestReader.builder(root, table.io(), new Schema(), Map.of())
            .tableLocation(table.location())
            .metricsConfig(MetricsConfig.getDefault())
            .select("location", "tracking", "manifest_info", "file_size_in_bytes", "spec_id")
            .build()) {
      for (TrackedFile file : reader) {
        if (file.contentType() != FileContent.DATA
            && !seen.add(LeafState.of(TrackedFileAdapters.asManifestFile(file), file.tracking()))) {
          repeated.add(file.location());
        }
      }
      return repeated;
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read root manifest " + root.path(), e);
    }
  }

  private static <F extends ContentFile<F>> CloseableIterable<Entry> legacy(
      ManifestReader<F> reader, boolean liveOnly, Mask mask) {
    CloseableIterable<ManifestEntry<F>> entries =
        liveOnly ? reader.liveEntries() : reader.entries();
    CloseableIterable<Entry> rows =
        CloseableIterable.transform(
            entries,
            entry -> {
              F copy = entry.file().copy();
              Entry row =
                  new Entry(
                      EntryStatus.fromId(entry.status().id()), entry.snapshotId(), null, copy);
              return mask != null ? mask.apply(row, entry.file().pos()) : row;
            });
    return CloseableIterable.filter(rows, Objects::nonNull);
  }

  private static <I, O> CloseableIterable<O> flatMap(
      CloseableIterable<I> input, Function<I, CloseableIterable<O>> transform) {
    CloseableIterable<O> result =
        CloseableIterable.concat(Iterables.transform(input, transform::apply));
    CloseableGroup resources = new CloseableGroup();
    resources.addCloseable(result);
    resources.addCloseable(input);
    return CloseableIterable.combine(result, resources);
  }

  private static CloseableIterable<TrackedFile> tracked(
      ManifestFile manifest,
      String location,
      FileIO io,
      Schema schema,
      Map<Integer, PartitionSpec> specs,
      boolean liveOnly) {
    V4ManifestReader reader =
        V4ManifestReader.builder(manifest, io, schema, specs)
            .tableLocation(location)
            .projectStats(schema.idToName().keySet())
            .build();
    return liveOnly ? reader : CloseableIterable.combine(reader::allEntries, reader);
  }

  private static CloseableIterable<Entry> content(
      TrackedFile file, Map<Integer, PartitionSpec> specs, Mask mask, boolean includeRowDvs) {
    Tracking tracking = file.tracking();
    Entry row =
        new Entry(
            tracking.status(),
            tracking.snapshotId(),
            tracking.modifiedSnapshotId(),
            TrackedFileAdapters.asDataFile(file, specs));
    if (mask != null) {
      row = mask.apply(row, tracking.manifestPos());
      if (row == null) {
        return CloseableIterable.empty();
      }
    }

    if (includeRowDvs && file.deletionVector() != null) {
      Entry dv =
          new Entry(
              row.status(),
              row.snapshotId(),
              row.modifiedSnapshotId(),
              TrackedFileAdapters.asDVDeleteFile(file, specs));
      return CloseableIterable.of(List.of(row, dv));
    }

    return CloseableIterable.withNoopClose(row);
  }

  private static class Mask {
    private final ManifestBitmap masked;
    private final ManifestBitmap deleted;
    private final ManifestBitmap replaced;
    private final Long modifiedSnapshotId;

    Mask(TrackedFile leaf) {
      this.masked = leaf.manifestInfo().manifestDeletionVector();
      Tracking tracking = leaf.tracking();
      this.deleted =
          tracking.deletedPositions() != null
              ? MumblingBitmaps.read(tracking.deletedPositions())
              : null;
      this.replaced =
          tracking.replacedPositions() != null
              ? MumblingBitmaps.read(tracking.replacedPositions())
              : null;
      this.modifiedSnapshotId = tracking.modifiedSnapshotId();
    }

    Entry apply(Entry entry, long pos) {
      int index = Math.toIntExact(pos);
      if (masked == null || !masked.isSet(index)) {
        return entry;
      } else if (replaced != null && replaced.isSet(index)) {
        return new Entry(
            EntryStatus.REPLACED, modifiedSnapshotId, entry.modifiedSnapshotId(), entry.file());
      } else if (deleted != null && deleted.isSet(index)) {
        return new Entry(
            EntryStatus.DELETED, modifiedSnapshotId, entry.modifiedSnapshotId(), entry.file());
      }
      return null;
    }
  }
}
