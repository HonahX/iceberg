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
import java.util.concurrent.ExecutorService;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.io.CloseableGroup;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.metrics.ScanMetrics;
import org.apache.iceberg.metrics.ScanMetricsUtil;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.relocated.com.google.common.collect.Sets;
import org.apache.iceberg.util.ArrayUtil;
import org.apache.iceberg.util.ContentFileUtil;
import org.apache.iceberg.util.ParallelIterable;
import org.apache.iceberg.util.ThreadPools;

/**
 * Plans {@link FileScanTask}s from a V4 root manifest.
 *
 * <p>Emits a task for each live {@code DATA} entry and expands {@code DATA_MANIFEST} entries into
 * their leaf manifests, which may be v4 manifests or data manifests written in v1-v3. A data file's
 * colocated deletion vector is attached to its task as a {@link DeleteFile}.
 */
class FilePlanner {
  private final FileIO io;
  private final ManifestFile root;
  private final Schema tableSchema;
  private final Map<Integer, PartitionSpec> specsById;
  private final Map<Integer, TaskContext> taskContextsBySpec = Maps.newHashMap();

  private Map<Integer, Schema> schemasById = null;
  private String tableLocation = null;
  private Expression dataFilter = Expressions.alwaysTrue();
  private Set<Integer> statsFieldIds = null;
  private boolean ignoreResiduals = false;
  private boolean caseSensitive = true;
  private boolean onlyAddedFiles = false;
  private boolean includeEmptyFiles = false;
  private ScanMetrics scanMetrics = ScanMetrics.noop();
  private ExecutorService executorService = ThreadPools.getWorkerPool();

  FilePlanner(
      FileIO io, ManifestFile root, Schema tableSchema, Map<Integer, PartitionSpec> specsById) {
    Preconditions.checkArgument(io != null, "Invalid file IO: null");
    Preconditions.checkArgument(root != null, "Invalid root manifest: null");
    Preconditions.checkArgument(tableSchema != null, "Invalid table schema: null");
    Preconditions.checkArgument(specsById != null, "Invalid specs by ID: null");
    this.io = io;
    this.root = root;
    this.tableSchema = tableSchema;
    this.specsById = ImmutableMap.copyOf(specsById);
  }

  static FilePlanner forSnapshot(
      Table table, Snapshot snapshot, Schema schema, Map<Integer, PartitionSpec> specs) {
    ManifestFile root = RootManifestFile.from(snapshot, table.location(), table.io());
    return new FilePlanner(table.io(), root, schema, specs)
        .schemasById(table.schemas())
        .tableLocation(table.location());
  }

  FilePlanner onlyAddedFiles() {
    this.onlyAddedFiles = true;
    return this;
  }

  FilePlanner forMicroBatch(boolean scanAllFiles) {
    // Checkpoint positions count empty data files and must be repeatable across restarts.
    this.includeEmptyFiles = true;
    this.onlyAddedFiles = !scanAllFiles;
    return planWith(null);
  }

  private boolean shouldPlan(TrackedFile entry) {
    return !onlyAddedFiles
        || (entry.tracking().status() == EntryStatus.ADDED
            && root.snapshotId().equals(entry.tracking().snapshotId()));
  }

  FilePlanner schemasById(Map<Integer, Schema> newSchemasById) {
    this.schemasById = newSchemasById;
    return this;
  }

  FilePlanner tableLocation(String newTableLocation) {
    Preconditions.checkArgument(newTableLocation != null, "Invalid table location: null");
    this.tableLocation = newTableLocation;
    return this;
  }

  FilePlanner filterData(Expression expr) {
    Preconditions.checkArgument(expr != null, "Invalid filter: null");
    this.dataFilter = expr;
    return this;
  }

  FilePlanner projectStats(int... fieldIds) {
    Preconditions.checkArgument(fieldIds != null, "Invalid field IDs: null");
    return projectStats(ArrayUtil.toIntList(fieldIds));
  }

  FilePlanner projectStats(Iterable<Integer> fieldIds) {
    Preconditions.checkArgument(fieldIds != null, "Invalid field IDs: null");
    this.statsFieldIds = Sets.newLinkedHashSet(fieldIds);
    return this;
  }

  FilePlanner ignoreResiduals() {
    return ignoreResiduals(true);
  }

  FilePlanner ignoreResiduals(boolean shouldIgnoreResiduals) {
    this.ignoreResiduals = shouldIgnoreResiduals;
    return this;
  }

  FilePlanner caseSensitive(boolean newCaseSensitive) {
    this.caseSensitive = newCaseSensitive;
    return this;
  }

  FilePlanner scanMetrics(ScanMetrics newScanMetrics) {
    Preconditions.checkArgument(newScanMetrics != null, "Invalid scan metrics: null");
    this.scanMetrics = newScanMetrics;
    return this;
  }

  FilePlanner planWith(ExecutorService newExecutorService) {
    this.executorService = newExecutorService;
    return this;
  }

  CloseableIterable<FileScanTask> planFiles() {
    List<DataFile> rootDataFiles = Lists.newArrayList();
    List<ManifestFile> leafManifests = Lists.newArrayList();
    List<ManifestFile> deleteManifests = Lists.newArrayList();

    try (CloseableIterable<TrackedFile> rootEntries = reader(root)) {
      for (TrackedFile entry : rootEntries) {
        if (!shouldPlan(entry)) {
          continue;
        }

        switch (entry.contentType()) {
          case DATA:
            rootDataFiles.add(TrackedFileAdapters.asDataFile(entry, specsById));
            break;
          case DATA_MANIFEST:
            if (entry.columnFiles() != null && !entry.columnFiles().isEmpty()) {
              throw new UnsupportedOperationException(
                  "Cannot plan a manifest with column updates: " + entry.location());
            }
            leafManifests.add(TrackedFileAdapters.asManifestFile(entry));
            break;
          case DELETE_MANIFEST:
            Preconditions.checkArgument(
                entry.manifestInfo() != null
                    && entry.manifestInfo().formatVersion() == ManifestInfo.PRE_V4_FORMAT_VERSION,
                "Expected a pre-v4 delete manifest: %s",
                entry.location());
            deleteManifests.add(TrackedFileAdapters.asManifestFile(entry));
            break;
          default:
            throw new UnsupportedOperationException(
                "Unsupported file type in root manifest: " + entry.contentType());
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to close root manifest: " + root.path(), e);
    }

    List<CloseableIterable<DataFile>> leafPlanTasks = Lists.newArrayList();
    for (ManifestFile leaf : leafManifests) {
      if (hasLiveFiles(leaf)) {
        leafPlanTasks.add(dataFiles(leaf));
      } else {
        scanMetrics.skippedDataManifests().increment();
        scanMetrics.totalDataManifests().increment();
      }
    }

    CloseableIterable<DataFile> leafDataFiles =
        executorService != null && leafPlanTasks.size() > 1
            ? new ParallelIterable<>(leafPlanTasks, executorService)
            : CloseableIterable.concat(leafPlanTasks);

    CloseableIterable<DataFile> dataFiles =
        CloseableIterable.concat(
            ImmutableList.of(CloseableIterable.of(rootDataFiles), leafDataFiles));

    DeleteFileIndex deleteIndex = deleteIndex(deleteManifests);
    return CloseableIterable.transform(dataFiles, file -> createTask(file, deleteIndex));
  }

  private DeleteFileIndex deleteIndex(List<ManifestFile> deleteManifests) {
    if (deleteManifests.isEmpty()) {
      return DeleteFileIndex.EMPTY;
    }

    scanMetrics.totalDeleteManifests().increment((long) deleteManifests.size());
    DeleteFileIndex.Builder builder =
        DeleteFileIndex.builderFor(io, deleteManifests)
            .schemasById(schemasById)
            .specsById(specsById)
            .filterData(dataFilter)
            .caseSensitive(caseSensitive)
            .scanMetrics(scanMetrics)
            .planWith(executorService);
    if (ignoreResiduals) {
      builder.ignoreResiduals();
    }

    return builder.build();
  }

  private CloseableIterable<DataFile> dataFiles(ManifestFile leaf) {
    if (leaf.formatVersion() == ManifestInfo.PRE_V4_FORMAT_VERSION) {
      return new PreV4DataFiles(leaf);
    }

    return CloseableIterable.transform(
        CloseableIterable.filter(reader(leaf), this::shouldPlan),
        file -> TrackedFileAdapters.asDataFile(file, specsById));
  }

  private CloseableIterable<TrackedFile> reader(ManifestFile manifest) {
    V4ManifestReader.Builder builder =
        V4ManifestReader.builder(manifest, io, tableSchema, specsById)
            .forScanPlanning()
            .filter(dataFilter)
            .caseSensitive(caseSensitive)
            .scanMetrics(scanMetrics);
    if (includeEmptyFiles) {
      builder.includeEmptyFiles();
    }

    if (tableLocation != null) {
      builder.tableLocation(tableLocation);
    }

    if (statsFieldIds != null) {
      builder.projectStats(statsFieldIds);
    }

    return builder.build();
  }

  private FileScanTask createTask(DataFile dataFile, DeleteFileIndex deleteIndex) {
    TaskContext context =
        taskContextsBySpec.computeIfAbsent(dataFile.specId(), this::newTaskContext);

    DeleteFile[] deletes;
    if (dataFile.deletionVector() != null) {
      TrackedFile tracked = TrackedFileAdapters.asTrackedFileUnchecked(dataFile);
      DeleteFile dv = TrackedFileAdapters.asDVDeleteFile(tracked, specsById);
      scanMetrics.dvs().increment();
      deletes = deleteIndex.forDataFileWithDV(dataFile, dv);
    } else {
      deletes = deleteIndex.forDataFile(dataFile);
    }

    ScanMetricsUtil.fileTask(scanMetrics, dataFile, deletes);

    return new BaseFileScanTask(
        dataFile, deletes, context.schemaAsString, context.specAsString, context.residuals);
  }

  private TaskContext newTaskContext(int specId) {
    PartitionSpec spec = specsById.get(specId);
    Expression filter = ignoreResiduals ? Expressions.alwaysTrue() : dataFilter;
    return new TaskContext(
        SchemaParser.toJson(spec.schema()),
        PartitionSpecParser.toJson(spec),
        ResidualEvaluator.of(spec, filter, caseSensitive));
  }

  private static boolean hasLiveFiles(ManifestFile leaf) {
    return leaf.hasAddedFiles()
        || leaf.hasExistingFiles()
        || (leaf.modifiedFilesCount() != null && leaf.modifiedFilesCount() > 0);
  }

  /** Data files in a manifest written before v4, read using the v1-v3 reader when iterated. */
  private class PreV4DataFiles extends CloseableGroup implements CloseableIterable<DataFile> {
    private final ManifestFile manifest;

    private PreV4DataFiles(ManifestFile manifest) {
      this.manifest = manifest;
    }

    @Override
    public CloseableIterator<DataFile> iterator() {
      scanMetrics.scannedDataManifests().increment();
      scanMetrics.totalDataManifests().increment();

      ManifestReader<DataFile> reader =
          ManifestFiles.read(manifest, io, specsById)
              .select(
                  statsFieldIds != null ? BaseScan.SCAN_WITH_STATS_COLUMNS : BaseScan.SCAN_COLUMNS)
              .filterRows(dataFilter)
              .caseSensitive(caseSensitive)
              .scanMetrics(scanMetrics);
      addCloseable(reader);

      return CloseableIterable.transform(
              CloseableIterable.filter(
                  reader.liveEntries(),
                  entry ->
                      !onlyAddedFiles
                          || (entry.status() == ManifestEntry.Status.ADDED
                              && root.snapshotId().equals(entry.snapshotId()))),
              entry -> ContentFileUtil.copy(entry.file(), statsFieldIds != null, statsFieldIds))
          .iterator();
    }
  }

  /** Per-spec task inputs computed once and shared across all files of a spec. */
  private static class TaskContext {
    private final String schemaAsString;
    private final String specAsString;
    private final ResidualEvaluator residuals;

    private TaskContext(String schemaAsString, String specAsString, ResidualEvaluator residuals) {
      this.schemaAsString = schemaAsString;
      this.specAsString = specAsString;
      this.residuals = residuals;
    }
  }
}
