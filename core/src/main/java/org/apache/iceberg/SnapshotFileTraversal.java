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

import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.io.CloseableGroup;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.AbstractIterator;
import org.apache.iceberg.relocated.com.google.common.collect.Iterables;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.util.LocationUtil;
import org.apache.iceberg.util.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class SnapshotFileTraversal {
  private static final Logger LOG = LoggerFactory.getLogger(SnapshotFileTraversal.class);

  private SnapshotFileTraversal() {}

  static CloseableIterable<Pair<String, FileContent>> files(
      Table table, Snapshot snapshot, boolean expired) {
    if (snapshot.rootManifestLocation() == null) {
      return new ManifestFilesIterable<>(
          expired,
          () ->
              CloseableIterable.concat(
                  Iterables.transform(
                      snapshot.allManifests(table.io()),
                      leaf -> leafFiles(table, leaf, null, expired))));
    }

    String root = LocationUtil.resolveLocation(table.location(), snapshot.rootManifestLocation());
    return CloseableIterable.concat(
        List.of(
            CloseableIterable.withNoopClose(Pair.of(root, FileContent.DATA_MANIFEST)),
            new ManifestFilesIterable<>(
                expired,
                () -> {
                  ManifestFile manifest =
                      RootManifestFile.from(snapshot, table.location(), table.io());
                  return flatMap(
                      ReachableFileUtil.trackedFiles(manifest, table.location(), table.io(), true),
                      entry ->
                          switch (entry.contentType()) {
                            case DATA -> contentFiles(entry, UnaryOperator.identity());
                            case DATA_MANIFEST, DELETE_MANIFEST ->
                                leafFiles(
                                    table,
                                    TrackedFileAdapters.asManifestFile(entry),
                                    entry.columnFiles(),
                                    expired);
                            default ->
                                throw new IllegalArgumentException(
                                    "Invalid root entry: " + entry.contentType());
                          });
                })));
  }

  static CloseableIterable<Pair<String, FileContent>> contentFiles(
      TrackedFile file, UnaryOperator<String> resolve) {
    List<Pair<String, FileContent>> files = Lists.newArrayList();
    if (file.location() != null) {
      files.add(Pair.of(resolve.apply(file.location()), FileContent.DATA));
    }
    if (file.columnFiles() != null) {
      file.columnFiles()
          .forEach(
              column -> files.add(Pair.of(resolve.apply(column.location()), FileContent.DATA)));
    }
    if (file.deletionVector() != null) {
      files.add(
          Pair.of(resolve.apply(file.deletionVector().location()), FileContent.POSITION_DELETES));
    }
    return CloseableIterable.withNoopClose(files);
  }

  private static CloseableIterable<Pair<String, FileContent>> leafFiles(
      Table table, ManifestFile leaf, List<ColumnFile> columns, boolean expired) {
    FileContent type =
        leaf.content() == ManifestContent.DATA
            ? FileContent.DATA_MANIFEST
            : FileContent.DELETE_MANIFEST;
    List<CloseableIterable<Pair<String, FileContent>>> files = Lists.newArrayList();
    files.add(CloseableIterable.withNoopClose(Pair.of(leaf.path(), type)));
    boolean hasOverlay = columns != null && !columns.isEmpty();
    if (hasOverlay) {
      for (ColumnFile column : columns) {
        files.add(CloseableIterable.withNoopClose(Pair.of(column.location(), type)));
        if (!expired) {
          // Overlay values may replace file locations or deletion vectors in the base leaf.
          files.add(
              new ManifestFilesIterable<>(
                  false,
                  () ->
                      ReachableFileUtil.manifestColumnLocations(
                          column, table.location(), table.io())));
        }
      }
    }
    // An expired partial overlay cannot establish ownership of displaced content by itself.
    if (!hasOverlay || !expired) {
      files.add(
          new ManifestFilesIterable<>(
              expired,
              () -> {
                if (leaf.formatVersion() == ManifestInfo.PRE_V4_FORMAT_VERSION) {
                  ManifestReader<?> reader = ManifestFiles.open(leaf, table.io(), table.specs());
                  reader.select(List.of("file_path", "content"));
                  return CloseableIterable.transform(
                      reader, file -> Pair.of(file.location(), file.content()));
                }
                return flatMap(
                    ReachableFileUtil.trackedFiles(leaf, table.location(), table.io(), !hasOverlay),
                    entry -> {
                      Preconditions.checkArgument(
                          entry.contentType() == FileContent.DATA,
                          "Invalid content in a leaf manifest: %s",
                          leaf.path());
                      return contentFiles(entry, UnaryOperator.identity());
                    });
              }));
    }
    return CloseableIterable.concat(files);
  }

  static <I, O> CloseableIterable<O> flatMap(
      CloseableIterable<I> inputs, Function<I, CloseableIterable<O>> convert) {
    CloseableIterable<O> outputs =
        CloseableIterable.concat(CloseableIterable.transform(inputs, convert));
    CloseableGroup resources = new CloseableGroup();
    resources.addCloseable(outputs);
    resources.addCloseable(inputs);
    return CloseableIterable.combine(outputs, resources);
  }

  private static class ManifestFilesIterable<T> extends CloseableGroup
      implements CloseableIterable<T> {
    private final boolean expired;
    private final Supplier<CloseableIterable<T>> open;

    ManifestFilesIterable(boolean expired, Supplier<CloseableIterable<T>> open) {
      this.expired = expired;
      this.open = open;
    }

    @Override
    public CloseableIterator<T> iterator() {
      return CloseableIterator.withClose(
          new AbstractIterator<T>() {
            private CloseableIterator<T> entries;

            @Override
            protected T computeNext() {
              try {
                if (entries == null) {
                  CloseableIterable<T> files = open.get();
                  addCloseable(files);
                  entries = files.iterator();
                  addCloseable(entries);
                }
                return entries.hasNext() ? entries.next() : endOfData();
              } catch (NotFoundException e) {
                if (!expired) {
                  throw e;
                }
                LOG.warn("Skipping missing metadata for an expired snapshot", e);
                return endOfData();
              }
            }
          });
    }
  }

  static void visitReferencedMetadataIds(
      Snapshot snapshot,
      TableMetadata metadata,
      FileIO io,
      Set<Integer> specIds,
      Set<Integer> schemaIds) {
    if (snapshot.rootManifestLocation() == null) {
      for (ManifestFile leaf : snapshot.allManifests(io)) {
        specIds.add(leaf.partitionSpecId());
        if (metadata.formatVersion() >= 4 && leaf.content() == ManifestContent.DELETES) {
          schemaIds.addAll(metadata.schemasById().keySet());
        }
      }
      return;
    }
    ManifestFile root = RootManifestFile.from(snapshot, metadata.location(), io);
    ReachableFileUtil.readTrackedFiles(
        root,
        metadata.location(),
        io,
        true,
        file -> {
          if (file.contentType() == FileContent.DELETE_MANIFEST) {
            // Historical equality deletes may use a field dropped from the snapshot schema.
            schemaIds.addAll(metadata.schemasById().keySet());
          }
          if (file.columnFiles() != null
              && !file.columnFiles().isEmpty()
              && file.contentType() != FileContent.DATA) {
            specIds.addAll(metadata.specsById().keySet());
          } else if (file.specId() != null) {
            specIds.add(file.specId());
          } else if (file.contentType() == FileContent.DATA) {
            addUnpartitionedSpecs(metadata, specIds);
          } else {
            ManifestFile leaf = TrackedFileAdapters.asManifestFile(file);
            ReachableFileUtil.readTrackedFiles(
                leaf,
                metadata.location(),
                io,
                true,
                entry -> {
                  if (entry.specId() != null) {
                    specIds.add(entry.specId());
                  } else {
                    addUnpartitionedSpecs(metadata, specIds);
                  }
                });
          }
        });
  }

  private static void addUnpartitionedSpecs(TableMetadata metadata, Set<Integer> specIds) {
    metadata.specs().stream()
        .filter(PartitionSpec::isUnpartitioned)
        .map(PartitionSpec::specId)
        .forEach(specIds::add);
  }
}
