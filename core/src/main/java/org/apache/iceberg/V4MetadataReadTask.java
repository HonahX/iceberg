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

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.ResidualEvaluator;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.PropertyUtil;
import org.apache.iceberg.util.StructProjection;

class V4MetadataReadTask extends BaseFileScanTask implements DataTask {
  private final MetadataTableType type;
  private final String location;
  private final FileIO io;
  private final Snapshot snapshot;
  private final Schema dataSchema;
  private final Schema statsSchema;
  private final Map<Integer, PartitionSpec> specs;
  private final Schema projection;
  private final Set<String> skipLeaves;

  static V4MetadataReadTask of(
      Table table,
      Snapshot snapshot,
      MetadataTableType type,
      Schema projection,
      TableScanContext context) {
    return of(table, snapshot, type, projection, context, Set.of());
  }

  static V4MetadataReadTask of(
      Table table,
      Snapshot snapshot,
      MetadataTableType type,
      Schema projection,
      TableScanContext context,
      Set<String> skipLeaves) {
    return new V4MetadataReadTask(
        type,
        table.location(),
        table.io(),
        snapshot,
        table.schema(),
        statsSchema(table, projection),
        table.specs(),
        projection,
        context.ignoreResiduals() ? Expressions.alwaysTrue() : context.rowFilter(),
        skipLeaves);
  }

  V4MetadataReadTask(
      MetadataTableType type,
      String location,
      FileIO io,
      Snapshot snapshot,
      Schema dataSchema,
      Schema statsSchema,
      Map<Integer, PartitionSpec> specs,
      Schema projection,
      Expression residual,
      Set<String> skipLeaves) {
    super(
        metadataFile(location, io, snapshot),
        null,
        SchemaParser.toJson(projection),
        PartitionSpecParser.toJson(PartitionSpec.unpartitioned()),
        ResidualEvaluator.unpartitioned(residual));
    this.type = type;
    this.skipLeaves = Set.copyOf(skipLeaves);
    this.location = location;
    this.io = io;
    this.snapshot = snapshot;
    this.dataSchema = dataSchema;
    this.statsSchema = statsSchema;
    this.specs = Maps.newHashMap(specs);
    this.projection = projection;
  }

  private static Schema statsSchema(Table table, Schema projection) {
    boolean raw =
        MetricsUtil.READABLE_METRIC_COLS.stream()
            .anyMatch(col -> projection.findField(col.originalCol().fieldId()) != null);
    if (!raw) {
      return projection.findField(MetricsUtil.READABLE_METRICS) == null
          ? new Schema()
          : table.schema();
    }
    // Raw maps key by field ID. A dropped column can still have metrics in a retained manifest,
    // even when its name has since been assigned to a different field.
    Map<Integer, Types.NestedField> fields = Maps.newLinkedHashMap();
    List<Schema> schemas =
        table.schemas().values().stream()
            .sorted(Comparator.comparingInt(Schema::schemaId).reversed())
            .toList();
    for (Schema schema : schemas) {
      for (int id : schema.idToName().keySet()) {
        Types.NestedField field = schema.findField(id);
        if (field.type().isPrimitiveType()) {
          fields.putIfAbsent(id, Types.NestedField.optional(id, "field_" + id, field.type()));
        }
      }
    }
    return new Schema(List.copyOf(fields.values()));
  }

  private static DataFile metadataFile(String location, FileIO io, Snapshot snapshot) {
    ManifestFile root = RootManifestFile.from(snapshot, location, io);
    Map<String, String> summary = snapshot.summary() != null ? snapshot.summary() : Map.of();
    long count =
        PropertyUtil.propertyAsLong(summary, SnapshotSummary.TOTAL_DATA_FILES_PROP, 0L)
            + PropertyUtil.propertyAsLong(summary, SnapshotSummary.TOTAL_DELETE_FILES_PROP, 0L);
    return DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(root.path())
        .withFormat(FileFormat.METADATA)
        .withFileSizeInBytes(root.length())
        .withRecordCount(count)
        .build();
  }

  Set<String> skipLeaves() {
    return skipLeaves;
  }

  String location() {
    return location;
  }

  FileIO io() {
    return io;
  }

  Snapshot snapshot() {
    return snapshot;
  }

  Schema dataSchema() {
    return dataSchema;
  }

  Schema statsSchema() {
    return statsSchema;
  }

  Map<Integer, PartitionSpec> specs() {
    return specs;
  }

  Schema projection() {
    return projection;
  }

  MetadataTableType type() {
    return type;
  }

  @Override
  public Iterable<FileScanTask> split(long splitSize) {
    return List.of(this);
  }

  @Override
  public CloseableIterable<StructLike> rows() {
    ManifestFile root = RootManifestFile.from(snapshot, location, io);
    boolean entries = type == MetadataTableType.ENTRIES || type == MetadataTableType.ALL_ENTRIES;
    Types.NestedField metrics = projection.findField(MetricsUtil.READABLE_METRICS);
    CloseableIterable<V4MetadataEntries.Entry> files =
        V4MetadataEntries.files(
            root, location, io, statsSchema, specs, !entries, !entries, skipLeaves);
    CloseableIterable<V4MetadataEntries.Entry> filtered =
        CloseableIterable.filter(files, entry -> matches(entry.file().content()));
    Schema physical =
        new Schema(projection.columns().stream().filter(f -> !f.equals(metrics)).toList());
    Map<Integer, StructProjection> projections = Maps.newHashMap();
    return CloseableIterable.transform(
        filtered,
        entry -> {
          ContentFile<?> file = entry.file();
          PartitionSpec spec = specs.get(file.specId());
          StructProjection project =
              projections.computeIfAbsent(
                  file.specId(),
                  id -> {
                    Types.StructType fileType = DataFile.getType(spec.partitionType());
                    Types.StructType source =
                        entries
                            ? TypeUtil.join(
                                    ManifestEntry.wrapFileSchema(fileType),
                                    new Schema(Tracking.MODIFIED_SNAPSHOT_ID))
                                .asStruct()
                            : fileType;
                    return StructProjection.createAllowMissing(source, physical.asStruct());
                  });
          StructLike struct;
          if (file instanceof StructLike existing) {
            struct = existing;
          } else if (file instanceof DataFile data) {
            struct = (StructLike) DataFiles.builder(spec).copy(data).build();
          } else {
            struct =
                (StructLike) FileMetadata.deleteFileBuilder(spec).copy((DeleteFile) file).build();
          }
          if (entries) {
            struct =
                StaticDataTask.Row.of(
                    entry.status().id(),
                    entry.snapshotId(),
                    entry.dataSequenceNumber(),
                    entry.fileSequenceNumber(),
                    struct,
                    entry.modifiedSnapshotId());
          }
          StructLike row = project.wrap(struct);
          if (metrics == null) {
            return row;
          }
          return new MetricsUtil.StructWithReadableMetrics(
              row,
              projection.columns().size(),
              MetricsUtil.readableMetricsStruct(dataSchema, file, metrics.type().asStructType()),
              projection.columns().indexOf(metrics));
        });
  }

  private boolean matches(FileContent content) {
    return switch (type) {
      case DATA_FILES, ALL_DATA_FILES -> content == FileContent.DATA;
      case DELETE_FILES, ALL_DELETE_FILES -> content != FileContent.DATA;
      default -> true;
    };
  }
}
