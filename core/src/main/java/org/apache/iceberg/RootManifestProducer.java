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
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableSet;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Exceptions;

/** Responsible for producing v4 root manifest files for a commit. */
class RootManifestProducer {
  private final TableOperations ops;
  private final FileIO io;
  private final long snapshotId;
  private final Set<String> createdLeaves;
  private final Map<String, String> writerProperties = Map.of();
  private final List<TrackedFile> appendedDataFiles = Lists.newArrayList();

  private final List<TrackedFile> appendedManifests = Lists.newArrayList();

  // internal state
  private final String commitUUID = UUID.randomUUID().toString();
  private final AtomicInteger attempt = new AtomicInteger(0);

  // commit metadata
  private final Set<String> manifestLocations = Sets.newHashSet();
  private long assignedRowIds = 0;
  private boolean mergeSmallManifests = false;

  RootManifestProducer(TableOperations ops, long snapshotId, Set<String> createdLeaves) {
    this.createdLeaves = createdLeaves;
    this.ops = ops;
    this.io = ops.io();
    this.snapshotId = snapshotId;
  }

  void mergeSmallManifests() {
    this.mergeSmallManifests = true;
  }

  void appendFile(DataFile dataFile) {
    appendedDataFiles.add(TrackedFileAdapters.asTrackedFile(dataFile, ops.current().schema()));
  }

  void appendManifest(ManifestFile manifest) {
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
    appendedManifests.add(TrackedFileAdapters.asTrackedFile(manifest));
  }

  TrackedFile apply(TableMetadata base, Snapshot parent, long attemptSequenceNumber) {
    return apply(base, parent, attemptSequenceNumber, null, null);
  }

  TrackedFile apply(
      TableMetadata base,
      Snapshot parent,
      long attemptSequenceNumber,
      Long dataSequenceNumber,
      RootManifestChanges changes) {
    RootMetadata root = RootMetadata.fromSnapshot(base, parent, io);
    manifestLocations.clear();
    String rootLocation = newRootLocation();
    EncryptedOutputFile output = ops.encryption().encrypt(io.newOutputFile(rootLocation));

    Preconditions.checkArgument(
        output.keyMetadata().buffer() == null, "Encrypted v4 root manifests are not supported");
    Set<String> attemptLeaves = Sets.newHashSet();
    try {
      V4ManifestWriter writer =
          newRootWriter(output, base, attemptSequenceNumber, base.nextRowId());
      try (writer;
          RollingV4ManifestWriter data =
              new RollingV4ManifestWriter(writer, ops, base, snapshotId, attemptLeaves)) {
        for (TrackedFile added : appendedDataFiles) {
          TrackedFile file = changes == null ? added : changes.prepareAdded(added);
          if (dataSequenceNumber == null) {
            data.writer().append(file);
          } else {
            data.writer().appendAtSeq(file, dataSequenceNumber);
          }
        }

        for (TrackedFile manifest : appendedManifests) {
          writer.append(manifest);
          manifestLocations.add(manifest.location());
        }

        if (root != null) {
          writeExisting(base, writer, data, root, changes);
        }

        if (changes != null) {
          changes.validate();
        }
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to write root manifest", e);
      }

      this.assignedRowIds = writer.assignedRowIds();
      TrackedFile result = writer.toTrackedManifest(rootLocation);
      manifestLocations.addAll(attemptLeaves);
      createdLeaves.addAll(attemptLeaves);
      return result;
    } catch (RuntimeException e) {
      for (String location : attemptLeaves) {
        Exceptions.suppressExceptions(e, () -> io.deleteFile(location));
      }
      throw Exceptions.suppressExceptions(e, () -> io.deleteFile(rootLocation));
    }
  }

  private void writeExisting(
      TableMetadata base,
      V4ManifestWriter writer,
      RollingV4ManifestWriter data,
      RootMetadata root,
      RootManifestChanges changes)
      throws IOException {
    for (TrackedFile file : root.dataFiles()) {
      if (changes == null) {
        data.writer().existing(file);
      } else {
        changes.writeData(writer, file);
      }
    }

    Set<String> toMerge =
        changes == null && mergeSmallManifests
            ? manifestsToMerge(base, root.dataManifests())
            : ImmutableSet.of();
    for (TrackedFile manifest : root.dataManifests()) {
      if (toMerge.contains(manifest.location())) {
        try (V4ManifestReader reader =
            V4ManifestReader.builder(
                    TrackedFileAdapters.asManifestFile(manifest),
                    io,
                    base.schema(),
                    base.specsById())
                .tableLocation(base.location())
                .metricsConfig(MetricsConfig.forTable(base))
                .build()) {
          for (TrackedFile file : reader) {
            data.writer().existing(file);
          }
        }
        continue;
      }

      if (changes == null) {
        writer.existing(manifest);
      } else {
        changes.writeDataManifest(writer, manifest);
      }
      manifestLocations.add(manifest.location());
    }

    for (TrackedFile manifest : root.deleteManifests()) {
      if (changes == null) {
        writer.existing(manifest);
      } else {
        changes.writeDeleteManifest(writer, manifest);
      }
      manifestLocations.add(manifest.location());
    }
  }

  private static Set<String> manifestsToMerge(TableMetadata base, List<TrackedFile> manifests) {
    if (!base.propertyAsBoolean(
        TableProperties.MANIFEST_MERGE_ENABLED, TableProperties.MANIFEST_MERGE_ENABLED_DEFAULT)) {
      return ImmutableSet.of();
    }

    int minCount =
        base.propertyAsInt(
            TableProperties.MANIFEST_MIN_MERGE_COUNT,
            TableProperties.MANIFEST_MIN_MERGE_COUNT_DEFAULT);
    if (manifests.size() < minCount) {
      return ImmutableSet.of();
    }

    // Limit the read amplification of one append to one target-sized group of native leaves.
    long budget =
        base.propertyAsLong(
            TableProperties.MANIFEST_TARGET_SIZE_BYTES,
            TableProperties.MANIFEST_TARGET_SIZE_BYTES_DEFAULT);
    Set<String> selected = Sets.newHashSet();
    for (TrackedFile file : manifests) {
      if (file.manifestInfo().formatVersion() == 4
          && (file.columnFiles() == null || file.columnFiles().isEmpty())
          && file.fileSizeInBytes() <= budget) {
        selected.add(file.location());
        budget -= file.fileSizeInBytes();
      }
    }
    return selected.size() >= minCount ? selected : ImmutableSet.of();
  }

  long assignedRowIds() {
    return assignedRowIds;
  }

  Set<String> manifestLocations() {
    return ImmutableSet.copyOf(manifestLocations);
  }

  private String newRootLocation() {
    String filename =
        String.format(
            Locale.ROOT, "root-%d-%d-%s", snapshotId, attempt.incrementAndGet(), commitUUID);
    return ops.metadataFileLocation(FileFormat.PARQUET.addExtension(filename));
  }

  private V4ManifestWriter newRootWriter(
      EncryptedOutputFile output, TableMetadata base, long sequenceNumber, long firstRowId) {
    // always use the latest stats type to prevent dropping stats from new files in the root
    Types.StructType statsType =
        StatsUtil.statsWriteSchema(base.schema(), MetricsConfig.forTable(base));
    return V4ManifestWriter.createRoot(
        output,
        base.specsById(),
        statsType,
        writerProperties,
        base.currentSchemaId(),
        snapshotId,
        sequenceNumber,
        firstRowId);
  }

  private record RootMetadata(
      List<TrackedFile> dataFiles,
      List<TrackedFile> dataManifests,
      List<TrackedFile> deleteManifests) {
    private static RootMetadata fromRootManifest(TableMetadata meta, Snapshot snapshot, FileIO io) {
      ManifestFile root = RootManifestFile.from(snapshot, meta.location(), io);

      ImmutableList.Builder<TrackedFile> rootDataFiles = ImmutableList.builder();
      ImmutableList.Builder<TrackedFile> dataManifests = ImmutableList.builder();
      ImmutableList.Builder<TrackedFile> deleteManifests = ImmutableList.builder();

      try (V4ManifestReader reader =
          V4ManifestReader.builder(root, io, meta.schema(), meta.specsById())
              .tableLocation(meta.location())
              .metricsConfig(MetricsConfig.forTable(meta))
              .build()) {

        for (TrackedFile file : reader) {
          switch (file.contentType()) {
            case DATA -> rootDataFiles.add(file);
            case DATA_MANIFEST -> dataManifests.add(file);
            case DELETE_MANIFEST -> deleteManifests.add(file);
            default ->
                throw new IllegalStateException(
                    String.format(
                        "Invalid %s file in root manifest: %s",
                        file.contentType(), file.location()));
          }
        }

        return new RootMetadata(
            rootDataFiles.build(), dataManifests.build(), deleteManifests.build());
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to read root manifest: " + root.path(), e);
      }
    }

    private static RootMetadata fromSnapshot(TableMetadata meta, Snapshot snapshot, FileIO io) {
      if (snapshot == null) {
        return null;
      } else if (snapshot.rootManifestLocation() == null) {
        boolean inline = snapshot.manifestListLocation() == null;
        List<TrackedFile> dataManifests =
            Lists.transform(
                snapshot.dataManifests(io),
                manifest -> {
                  if (inline || missingCounts(manifest)) {
                    return TrackedFileAdapters.asTrackedFile(
                        ManifestFiles.readManifestMetadata(
                            manifest, io, inline ? null : meta.specsById()));
                  }
                  return TrackedFileAdapters.asTrackedFile(manifest);
                });
        List<TrackedFile> deleteManifests =
            Lists.transform(snapshot.deleteManifests(io), TrackedFileAdapters::asTrackedFile);
        return new RootMetadata(ImmutableList.of(), dataManifests, deleteManifests);
      }

      return fromRootManifest(meta, snapshot, io);
    }

    private static boolean missingCounts(ManifestFile manifest) {
      return manifest.addedFilesCount() == null
          || manifest.existingFilesCount() == null
          || manifest.deletedFilesCount() == null
          || manifest.addedRowsCount() == null
          || manifest.existingRowsCount() == null
          || manifest.deletedRowsCount() == null;
    }
  }
}
