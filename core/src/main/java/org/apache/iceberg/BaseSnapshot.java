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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.exceptions.RuntimeIOException;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.base.MoreObjects;
import org.apache.iceberg.relocated.com.google.common.base.Objects;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;

class BaseSnapshot implements Snapshot {
  private final long snapshotId;
  private final Long parentId;
  private final long sequenceNumber;
  private final long timestampMillis;
  private final String manifestListLocation;
  private final String rootManifestLocation;
  private final Long rootSizeInBytes;
  private final String operation;
  private final Map<String, String> summary;
  private final Integer schemaId;
  private final String[] v1ManifestLocations;
  private final Long firstRowId;
  private final Long addedRows;
  private final String keyId;
  private final Map<Integer, ConstraintStatus> constraintStatuses;

  // lazily initialized
  private transient volatile List<ManifestFile> allManifests = null;
  private transient volatile List<ManifestFile> dataManifests = null;
  private transient volatile List<ManifestFile> deleteManifests = null;
  private transient volatile List<DataFile> addedDataFiles = null;
  private transient volatile List<DataFile> removedDataFiles = null;
  private transient volatile List<DeleteFile> addedDeleteFiles = null;
  private transient volatile List<DeleteFile> removedDeleteFiles = null;

  BaseSnapshot(
      long sequenceNumber,
      long snapshotId,
      Long parentId,
      long timestampMillis,
      String operation,
      Map<String, String> summary,
      Integer schemaId,
      String manifestList,
      String rootManifest,
      Long firstRowId,
      Long addedRows,
      String keyId) {
    this(
        sequenceNumber,
        snapshotId,
        parentId,
        timestampMillis,
        operation,
        summary,
        schemaId,
        manifestList,
        rootManifest,
        null,
        firstRowId,
        addedRows,
        keyId,
        null);
  }

  BaseSnapshot(
      long sequenceNumber,
      long snapshotId,
      Long parentId,
      long timestampMillis,
      String operation,
      Map<String, String> summary,
      Integer schemaId,
      String manifestList,
      String rootManifest,
      Long rootSizeInBytes,
      Long firstRowId,
      Long addedRows,
      String keyId,
      Map<Integer, ConstraintStatus> constraintStatuses) {
    Preconditions.checkArgument(
        manifestList == null || rootManifest == null,
        "Snapshot %s cannot have both a manifest list and a root manifest",
        snapshotId);
    Preconditions.checkArgument(
        manifestList != null || rootManifest != null,
        "Snapshot %s must have a manifest list or a root manifest",
        snapshotId);
    Preconditions.checkArgument(
        rootSizeInBytes == null || rootManifest != null, "Root size requires a root manifest");
    Preconditions.checkArgument(
        rootSizeInBytes == null || rootSizeInBytes >= 0,
        "Invalid root manifest size (cannot be negative): %s",
        rootSizeInBytes);
    Preconditions.checkArgument(
        firstRowId == null || firstRowId >= 0,
        "Invalid first-row-id (cannot be negative): %s",
        firstRowId);
    Preconditions.checkArgument(
        addedRows == null || addedRows >= 0,
        "Invalid added-rows (cannot be negative): %s",
        addedRows);
    Preconditions.checkArgument(
        firstRowId == null || addedRows != null,
        "Invalid added-rows (required when first-row-id is set): null");
    this.sequenceNumber = sequenceNumber;
    this.snapshotId = snapshotId;
    this.parentId = parentId;
    this.timestampMillis = timestampMillis;
    this.operation = operation;
    this.summary = summary;
    this.schemaId = schemaId;
    this.manifestListLocation = manifestList;
    this.rootManifestLocation = rootManifest;
    this.rootSizeInBytes = rootSizeInBytes;
    this.v1ManifestLocations = null;
    this.firstRowId = firstRowId;
    this.addedRows = firstRowId != null ? addedRows : null;
    this.keyId = keyId;
    this.constraintStatuses =
        constraintStatuses != null ? ImmutableMap.copyOf(constraintStatuses) : ImmutableMap.of();
  }

  BaseSnapshot(
      long sequenceNumber,
      long snapshotId,
      Long parentId,
      long timestampMillis,
      String operation,
      Map<String, String> summary,
      Integer schemaId,
      String[] v1ManifestLocations) {
    this.sequenceNumber = sequenceNumber;
    this.snapshotId = snapshotId;
    this.parentId = parentId;
    this.timestampMillis = timestampMillis;
    this.operation = operation;
    this.summary = summary;
    this.schemaId = schemaId;
    this.manifestListLocation = null;
    this.rootManifestLocation = null;
    this.rootSizeInBytes = null;
    this.v1ManifestLocations = v1ManifestLocations;
    this.firstRowId = null;
    this.addedRows = null;
    this.keyId = null;
    this.constraintStatuses = ImmutableMap.of();
  }

  @Override
  public long sequenceNumber() {
    return sequenceNumber;
  }

  @Override
  public long snapshotId() {
    return snapshotId;
  }

  @Override
  public Long parentId() {
    return parentId;
  }

  @Override
  public long timestampMillis() {
    return timestampMillis;
  }

  @Override
  public String operation() {
    return operation;
  }

  @Override
  public Map<String, String> summary() {
    return summary;
  }

  @Override
  public Integer schemaId() {
    return schemaId;
  }

  @Override
  public Long firstRowId() {
    return firstRowId;
  }

  @Override
  public Long addedRows() {
    return addedRows;
  }

  @Override
  public String keyId() {
    return keyId;
  }

  @Override
  public Map<Integer, ConstraintStatus> constraintStatuses() {
    return constraintStatuses;
  }

  private synchronized void cacheManifests(FileIO fileIO) {
    Preconditions.checkState(
        rootManifestLocation == null,
        "Cannot read manifests from snapshot %s: root manifests are not supported",
        snapshotId);

    if (fileIO == null) {
      throw new IllegalArgumentException("Cannot cache changes: FileIO is null");
    }

    if (allManifests == null) {
      // if manifests isn't set, then the manifest list must be read
      this.allManifests =
          ManifestLists.read(
              ManifestLists.newInputFile(
                  fileIO, new BaseManifestListFile(manifestListLocation, keyId)));
    }

    if (dataManifests == null || deleteManifests == null) {
      this.dataManifests =
          ImmutableList.copyOf(
              Iterables.filter(
                  allManifests, manifest -> manifest.content() == ManifestContent.DATA));
      this.deleteManifests =
          ImmutableList.copyOf(
              Iterables.filter(
                  allManifests, manifest -> manifest.content() == ManifestContent.DELETES));
    }
  }

  private List<ManifestFile> inlineManifests(FileIO io) {
    Preconditions.checkArgument(io != null, "Cannot load inline manifests: FileIO is null");
    return Lists.transform(
        Arrays.asList(v1ManifestLocations),
        location -> new GenericManifestFile(location, io.newInputFile(location), 0, snapshotId));
  }

  @Override
  public List<ManifestFile> allManifests(FileIO fileIO) {
    if (v1ManifestLocations != null) {
      return inlineManifests(fileIO);
    }

    if (allManifests == null) {
      cacheManifests(fileIO);
    }
    return allManifests;
  }

  @Override
  public List<ManifestFile> dataManifests(FileIO fileIO) {
    if (v1ManifestLocations != null) {
      return inlineManifests(fileIO);
    }

    if (dataManifests == null) {
      cacheManifests(fileIO);
    }
    return dataManifests;
  }

  @Override
  public List<ManifestFile> deleteManifests(FileIO fileIO) {
    if (v1ManifestLocations != null) {
      return ImmutableList.of();
    }

    if (deleteManifests == null) {
      cacheManifests(fileIO);
    }
    return deleteManifests;
  }

  @Override
  public List<DataFile> addedDataFiles(FileIO fileIO) {
    if (addedDataFiles == null) {
      cacheDataFileChanges(fileIO);
    }
    return addedDataFiles;
  }

  @Override
  public List<DataFile> removedDataFiles(FileIO fileIO) {
    if (removedDataFiles == null) {
      cacheDataFileChanges(fileIO);
    }
    return removedDataFiles;
  }

  @Override
  public Iterable<DeleteFile> addedDeleteFiles(FileIO fileIO) {
    if (addedDeleteFiles == null) {
      cacheDeleteFileChanges(fileIO);
    }
    return addedDeleteFiles;
  }

  @Override
  public Iterable<DeleteFile> removedDeleteFiles(FileIO fileIO) {
    if (removedDeleteFiles == null) {
      cacheDeleteFileChanges(fileIO);
    }
    return removedDeleteFiles;
  }

  @Override
  public String manifestListLocation() {
    return manifestListLocation;
  }

  @Override
  public String rootManifestLocation() {
    return rootManifestLocation;
  }

  @Override
  public Long rootSizeInBytes() {
    return rootSizeInBytes;
  }

  private synchronized void cacheDeleteFileChanges(FileIO fileIO) {
    Preconditions.checkArgument(fileIO != null, "Cannot cache delete file changes: FileIO is null");

    if (addedDeleteFiles != null && removedDeleteFiles != null) {
      return;
    }

    ImmutableList.Builder<DeleteFile> adds = ImmutableList.builder();
    ImmutableList.Builder<DeleteFile> deletes = ImmutableList.builder();

    Iterable<ManifestFile> changedManifests =
        Iterables.filter(
            deleteManifests(fileIO), manifest -> Objects.equal(manifest.snapshotId(), snapshotId));

    for (ManifestFile manifest : changedManifests) {
      try (ManifestReader<DeleteFile> reader =
          ManifestFiles.readDeleteManifest(manifest, fileIO, null)) {
        for (ManifestEntry<DeleteFile> entry : reader.entries()) {
          switch (entry.status()) {
            case ADDED:
              adds.add(entry.file().copy());
              break;
            case DELETED:
              deletes.add(entry.file().copyWithoutStats());
              break;
            default:
              // ignore existing
          }
        }
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to close manifest reader", e);
      }
    }

    this.addedDeleteFiles = adds.build();
    this.removedDeleteFiles = deletes.build();
  }

  private synchronized void cacheDataFileChanges(FileIO fileIO) {
    Preconditions.checkArgument(fileIO != null, "Cannot cache data file changes: FileIO is null");

    if (addedDataFiles != null && removedDataFiles != null) {
      return;
    }

    ImmutableList.Builder<DataFile> adds = ImmutableList.builder();
    ImmutableList.Builder<DataFile> deletes = ImmutableList.builder();

    // read only manifests that were created by this snapshot
    Iterable<ManifestFile> changedManifests =
        Iterables.filter(
            dataManifests(fileIO), manifest -> Objects.equal(manifest.snapshotId(), snapshotId));
    try (CloseableIterable<ManifestEntry<DataFile>> entries =
        new ManifestGroup(fileIO, changedManifests).ignoreExisting().entries()) {
      for (ManifestEntry<DataFile> entry : entries) {
        switch (entry.status()) {
          case ADDED:
            adds.add(entry.file().copy());
            break;
          case DELETED:
            deletes.add(entry.file().copyWithoutStats());
            break;
          default:
            throw new IllegalStateException(
                "Unexpected entry status, not added or deleted: " + entry);
        }
      }
    } catch (IOException e) {
      throw new RuntimeIOException(e, "Failed to close entries while caching changes");
    }

    this.addedDataFiles = adds.build();
    this.removedDataFiles = deletes.build();
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }

    if (o instanceof BaseSnapshot) {
      BaseSnapshot other = (BaseSnapshot) o;
      return this.snapshotId == other.snapshotId()
          && Objects.equal(this.parentId, other.parentId())
          && this.sequenceNumber == other.sequenceNumber()
          && this.timestampMillis == other.timestampMillis()
          && Objects.equal(this.schemaId, other.schemaId())
          && Objects.equal(this.firstRowId, other.firstRowId())
          && Objects.equal(this.addedRows, other.addedRows())
          && Objects.equal(this.keyId, other.keyId())
          && Objects.equal(this.constraintStatuses, other.constraintStatuses());
    }

    return false;
  }

  @Override
  public int hashCode() {
    return Objects.hashCode(
        this.snapshotId,
        this.parentId,
        this.sequenceNumber,
        this.timestampMillis,
        this.schemaId,
        this.firstRowId,
        this.addedRows,
        this.keyId,
        this.constraintStatuses);
  }

  @Override
  public String toString() {
    return MoreObjects.toStringHelper(this)
        .add("id", snapshotId)
        .add("timestamp_ms", timestampMillis)
        .add("operation", operation)
        .add("summary", summary)
        .add("manifest-list", manifestListLocation)
        .add("root-manifest", rootManifestLocation)
        .add("root-size-in-bytes", rootSizeInBytes)
        .add("schema-id", schemaId)
        .add("first-row-id", firstRowId)
        .add("added-rows", addedRows)
        .add("key-id", keyId)
        .add("constraint-statuses", constraintStatuses)
        .toString();
  }
}
