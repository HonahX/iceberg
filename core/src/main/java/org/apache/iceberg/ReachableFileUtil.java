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
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Predicate;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.hadoop.Util;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.LocationUtil;
import org.apache.iceberg.util.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ReachableFileUtil {

  private static final Logger LOG = LoggerFactory.getLogger(ReachableFileUtil.class);
  private static final String METADATA_FOLDER_NAME = "metadata";

  private ReachableFileUtil() {}

  /**
   * Returns the location of the version hint file
   *
   * @param table table for which version hint file's path needs to be retrieved
   * @return the location of the version hint file
   */
  public static String versionHintLocation(Table table) {
    // only Hadoop tables have a hint file and such tables have a fixed metadata layout
    Path metadataPath = new Path(table.location() + "/" + METADATA_FOLDER_NAME);
    Path versionHintPath = new Path(metadataPath + "/" + Util.VERSION_HINT_FILENAME);
    return versionHintPath.toString();
  }

  /**
   * Returns locations of JSON metadata files in a table.
   *
   * @param table Table to get JSON metadata files from
   * @param recursive When true, recursively retrieves all the reachable JSON metadata files. When
   *     false, gets the all the JSON metadata files only from the current metadata.
   * @return locations of JSON metadata files
   */
  public static Set<String> metadataFileLocations(Table table, boolean recursive) {
    TableOperations ops = ((HasTableOperations) table).operations();
    TableMetadata metadata = ops.current();
    Set<String> locations = previousMetadataFileLocations(metadata, ops.io(), recursive);
    locations.add(metadata.metadataFileLocation());
    return locations;
  }

  static Set<String> previousMetadataFileLocations(
      TableMetadata metadata, FileIO io, boolean recursive) {
    Set<String> locations = Sets.newHashSet();
    TableMetadata current = metadata;
    while (current != null) {
      TableMetadata version = current;
      List<String> previous =
          Lists.transform(
              current.previousFiles(), entry -> resolveMetadataPath(version, entry.file()));
      if (!locations.addAll(previous) || !recursive) {
        break;
      }
      current = findFirstExistentPreviousMetadata(previous, io);
    }
    return locations;
  }

  private static TableMetadata findFirstExistentPreviousMetadata(
      List<String> locations, FileIO io) {
    for (String location : locations) {
      try {
        return TableMetadataParser.read(io, location);
      } catch (RuntimeException e) {
        LOG.error("Failed to load {}", location, e);
      }
    }

    return null;
  }

  static String resolveMetadataPath(TableMetadata metadata, String location) {
    return metadata.formatVersion() >= 4
        ? LocationUtil.resolveLocation(metadata.location(), location)
        : location;
  }

  /**
   * Returns locations of manifest lists in a table.
   *
   * @param table table for which manifestList needs to be fetched
   * @return the location of manifest lists
   */
  public static List<String> manifestListLocations(Table table) {
    return manifestListLocations(table, null);
  }

  /**
   * Returns locations of manifest lists in a table.
   *
   * @param table table for which manifestList needs to be fetched
   * @param snapshotIds ids of snapshots for which manifest lists will be returned
   * @return the location of manifest lists
   */
  public static List<String> manifestListLocations(Table table, Set<Long> snapshotIds) {
    Iterable<Snapshot> snapshots = table.snapshots();
    if (snapshotIds != null) {
      snapshots = Iterables.filter(snapshots, s -> snapshotIds.contains(s.snapshotId()));
    }

    List<String> manifestListLocations = Lists.newArrayList();
    for (Snapshot snapshot : snapshots) {
      String manifestListLocation = snapshot.manifestListLocation();
      if (manifestListLocation != null) {
        manifestListLocations.add(manifestListLocation);
      }
    }
    return manifestListLocations;
  }

  /**
   * Visits the locations of live data, delete, and column files in a snapshot. A location may be
   * visited multiple times when several tracked files refer to the same physical file.
   *
   * @param table the table containing the snapshot
   * @param snapshot the snapshot to inspect
   * @param visitor consumes each location
   */
  public static void visitContentFileLocations(
      Table table, Snapshot snapshot, Consumer<String> visitor) {
    if (snapshot.rootManifestLocation() != null) {
      ManifestFile root = RootManifestFile.from(snapshot, table.location(), table.io());
      visitManifestLocations(table, root, visitor);
    } else {
      snapshot
          .allManifests(table.io())
          .forEach(manifest -> visitManifestLocations(table, manifest, visitor));
    }
  }

  private static void visitManifestLocations(
      Table table, ManifestFile manifest, Consumer<String> visitor) {
    if (manifest.formatVersion() == ManifestInfo.PRE_V4_FORMAT_VERSION) {
      try (CloseableIterable<String> paths =
          ManifestFiles.readPaths(manifest, table.io(), table.specs())) {
        paths.forEach(visitor);
      } catch (IOException e) {
        throw new UncheckedIOException("Failed to close manifest: " + manifest.path(), e);
      }
      return;
    }

    visitV4Manifest(
        manifest,
        table.location(),
        table.io(),
        true,
        leaf -> visitManifestLocations(table, leaf, visitor),
        column -> {
          throw new UnsupportedOperationException(
              "Cannot resolve live content locations for a manifest column file: "
                  + column.location());
        },
        visitor);
  }

  static void visitV4Manifest(
      ManifestFile manifest,
      String tableLocation,
      FileIO io,
      boolean liveOnly,
      Consumer<ManifestFile> leafVisitor,
      Consumer<ColumnFile> manifestColumnVisitor,
      Consumer<String> contentVisitor) {
    readTrackedFiles(
        manifest,
        tableLocation,
        io,
        liveOnly,
        file -> {
          switch (file.contentType()) {
            case DATA -> {
              contentVisitor.accept(file.location());
              if (file.columnFiles() != null) {
                file.columnFiles().forEach(column -> contentVisitor.accept(column.location()));
              }
              if (file.deletionVector() != null) {
                contentVisitor.accept(file.deletionVector().location());
              }
            }
            case DATA_MANIFEST, DELETE_MANIFEST -> {
              Preconditions.checkArgument(
                  manifest instanceof RootManifestFile,
                  "Invalid manifest reference in a leaf manifest: %s",
                  manifest.path());
              if (file.columnFiles() != null) {
                file.columnFiles().forEach(manifestColumnVisitor);
              }
              leafVisitor.accept(TrackedFileAdapters.asManifestFile(file));
            }
            default ->
                throw new IllegalArgumentException("Invalid manifest entry: " + file.contentType());
          }
        });
  }

  static void readTrackedFiles(
      ManifestFile manifest,
      String tableLocation,
      FileIO io,
      boolean liveOnly,
      Consumer<TrackedFile> visitor) {
    try (CloseableIterable<TrackedFile> files =
        trackedFiles(manifest, tableLocation, io, liveOnly)) {
      files.forEach(visitor);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to close manifest: " + manifest.path(), e);
    }
  }

  static CloseableIterable<TrackedFile> trackedFiles(
      ManifestFile manifest, String tableLocation, FileIO io, boolean liveOnly) {
    V4ManifestReader reader =
        V4ManifestReader.builder(manifest, io, new Schema(), Map.of())
            .tableLocation(tableLocation)
            .metricsConfig(MetricsConfig.getDefault())
            .select(
                "location",
                "tracking",
                "manifest_info",
                "deletion_vector.location",
                "column_files",
                "spec_id",
                "file_size_in_bytes",
                "key_metadata")
            .build();
    return liveOnly ? reader : CloseableIterable.combine(reader::allEntries, reader);
  }

  /**
   * Returns manifest and content locations for snapshot expiration. An expired snapshot contributes
   * candidates, while a retained snapshot protects files. Compare physical locations across all
   * types before deleting. Manifest lists and statistics are tracked outside manifests.
   *
   * @param table table containing the snapshot
   * @param snapshot snapshot to inspect
   * @param expired whether the snapshot has been expired
   * @return potentially repeated physical locations and their types; callers must close the
   *     iterable
   */
  public static CloseableIterable<Pair<String, FileContent>> filesForExpiration(
      Table table, Snapshot snapshot, boolean expired) {
    return SnapshotFileTraversal.files(table, snapshot, expired);
  }

  static void visitManifestColumnLocations(
      ColumnFile column, String tableLocation, FileIO io, Consumer<String> visitor) {
    try (CloseableIterable<Pair<String, FileContent>> files =
        manifestColumnLocations(column, tableLocation, io)) {
      files.forEach(file -> visitor.accept(file.first()));
    } catch (IOException e) {
      throw new UncheckedIOException(
          "Failed to close manifest column file: " + column.location(), e);
    }
  }

  static CloseableIterable<Pair<String, FileContent>> manifestColumnLocations(
      ColumnFile column, String tableLocation, FileIO io) {
    Schema schema = manifestColumnLocationProjection(column);
    if (schema.columns().isEmpty()) {
      return CloseableIterable.empty();
    }

    Preconditions.checkArgument(
        column.keyMetadata() == null,
        "Cannot read encrypted manifest column file: %s",
        column.location());
    CloseableIterable<TrackedFile> entries =
        InternalData.read(
                column.fileFormat(), io.newInputFile(column.location(), column.fileSizeInBytes()))
            .project(schema)
            .setRootType(TrackedFileStruct.class)
            .setCustomType(TrackedFile.DELETION_VECTOR.fieldId(), DeletionVectorStruct.class)
            .setCustomType(
                TrackedFile.COLUMN_FILES.type().asListType().elementId(), ColumnFileStruct.class)
            .reuseContainers()
            .build();
    return SnapshotFileTraversal.flatMap(
        entries,
        entry ->
            SnapshotFileTraversal.contentFiles(
                entry, path -> LocationUtil.resolveLocation(tableLocation, path)));
  }

  private static Schema manifestColumnLocationProjection(ColumnFile column) {
    List<String> projection = Lists.newArrayList();
    Set<Integer> ids = column.fieldIds();
    if (ids.contains(TrackedFile.LOCATION.fieldId())) {
      projection.add("location");
    }
    if (ids.contains(TrackedFile.DELETION_VECTOR.fieldId())
        || ids.contains(DeletionVector.LOCATION.fieldId())) {
      projection.add("deletion_vector.location");
    }
    if (ids.contains(TrackedFile.COLUMN_FILES.fieldId())
        || ids.contains(TrackedFile.COLUMN_FILES.type().asListType().elementId())
        || ids.contains(ColumnFile.LOCATION.fieldId())) {
      projection.add("column_files.location");
    }
    return TrackedFile.readSchema(Types.StructType.of(), Types.StructType.of()).select(projection);
  }

  /**
   * Returns locations of all statistics files in a table.
   *
   * @param table table for which statistics files needs to be listed
   * @return the location of statistics files
   */
  public static List<String> statisticsFilesLocations(Table table) {
    return statisticsFilesLocationsForSnapshots(table, null);
  }

  /**
   * Returns locations of all statistics files for a table matching the given snapshot IDs.
   *
   * @param table table for which statistics files needs to be listed
   * @param snapshotIds ids of snapshots for which statistics files will be returned. If null,
   *     statistics files for all the snapshots will be returned.
   * @return the location of statistics files
   */
  public static List<String> statisticsFilesLocationsForSnapshots(
      Table table, Set<Long> snapshotIds) {
    List<String> statsFileLocations = Lists.newArrayList();

    Predicate<StatisticsFile> statsFilePredicate;
    Predicate<PartitionStatisticsFile> partitionStatsFilePredicate;
    if (snapshotIds == null) {
      statsFilePredicate = file -> true;
      partitionStatsFilePredicate = file -> true;
    } else {
      statsFilePredicate = file -> snapshotIds.contains(file.snapshotId());
      partitionStatsFilePredicate = file -> snapshotIds.contains(file.snapshotId());
    }

    table.statisticsFiles().stream()
        .filter(statsFilePredicate)
        .map(StatisticsFile::path)
        .forEach(statsFileLocations::add);

    table.partitionStatisticsFiles().stream()
        .filter(partitionStatsFilePredicate)
        .map(PartitionStatisticsFile::path)
        .forEach(statsFileLocations::add);

    if (!statsFileLocations.isEmpty() && TableUtil.formatVersion(table) >= 4) {
      statsFileLocations.replaceAll(path -> LocationUtil.resolveLocation(table.location(), path));
    }
    return statsFileLocations;
  }
}
