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
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.Tasks;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

class V4ReachableFileCleanup extends FileCleanupStrategy {
  private static final Logger LOG = LoggerFactory.getLogger(V4ReachableFileCleanup.class);
  private final TableOperations ops;

  V4ReachableFileCleanup(
      TableOperations ops,
      ExecutorService deletes,
      ExecutorService planning,
      Consumer<String> delete) {
    super(ops.io(), deletes, planning, delete);
    this.ops = ops;
  }

  @Override
  public void cleanFiles(
      TableMetadata beforeExpiration,
      TableMetadata afterExpiration,
      ExpireSnapshots.CleanupLevel level) {
    List<Snapshot> expired =
        beforeExpiration.snapshots().stream()
            .filter(s -> afterExpiration.snapshot(s.snapshotId()) == null)
            .toList();
    if (expired.isEmpty()) {
      return;
    }
    Set<Long> expiredIds = expired.stream().map(Snapshot::snapshotId).collect(Collectors.toSet());
    Set<String> candidates = Sets.newConcurrentHashSet();
    Table previous = staticTable(beforeExpiration);
    Table retained = staticTable(afterExpiration);
    candidates.addAll(ReachableFileUtil.statisticsFilesLocationsForSnapshots(previous, expiredIds));
    visitSnapshots(
        previous,
        expired,
        true,
        candidates::add,
        (path, type) -> {
          if (level == ExpireSnapshots.CleanupLevel.ALL
              || type == FileContent.DATA_MANIFEST
              || type == FileContent.DELETE_MANIFEST) {
            candidates.add(path);
          }
        });
    visitSnapshots(
        retained,
        retained.snapshots(),
        false,
        candidates::remove,
        (path, type) -> candidates.remove(path));
    candidates.removeAll(ReachableFileUtil.statisticsFilesLocations(retained));
    TableMetadata latest = ops.refresh();
    if (latest == afterExpiration
        || (latest.metadataFileLocation() != null
            && Objects.equals(
                latest.metadataFileLocation(), afterExpiration.metadataFileLocation()))) {
      deleteFiles(candidates, "expired");
    } else {
      LOG.info("Skipping expired file cleanup because the table changed during planning");
    }
  }

  private Table staticTable(TableMetadata metadata) {
    return new BaseTable(new StaticTableOperations(metadata, fileIO), metadata.location());
  }

  private void visitSnapshots(
      Table table,
      Iterable<Snapshot> snapshots,
      boolean expired,
      Consumer<String> listVisitor,
      BiConsumer<String, FileContent> fileVisitor) {
    Tasks.foreach(snapshots)
        .executeWith(planExecutorService)
        .run(
            snapshot -> {
              if (snapshot.manifestListLocation() != null) {
                listVisitor.accept(snapshot.manifestListLocation());
              }
              try (CloseableIterable<Pair<String, FileContent>> files =
                  ReachableFileUtil.filesForExpiration(table, snapshot, expired)) {
                files.forEach(file -> fileVisitor.accept(file.first(), file.second()));
              } catch (IOException e) {
                throw new UncheckedIOException(
                    "Failed to close snapshot files: " + snapshot.snapshotId(), e);
              }
            });
  }
}
