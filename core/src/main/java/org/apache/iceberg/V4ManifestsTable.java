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
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;

final class V4ManifestsTable {
  private static final Types.NestedField IS_ROOT =
      Types.NestedField.required(20, "is_root", Types.BooleanType.get());
  private static final Types.NestedField MODIFIED =
      Types.NestedField.optional(21, "modified_data_files_count", Types.IntegerType.get());
  private static final Types.NestedField REPLACED =
      Types.NestedField.optional(22, "replaced_data_files_count", Types.IntegerType.get());

  private V4ManifestsTable() {}

  static Schema schema(Schema legacy) {
    Set<String> optional = Set.of("content", "partition_spec_id", "partition_summaries");
    List<Types.NestedField> fields = Lists.newArrayList();
    for (Types.NestedField field : legacy.columns()) {
      fields.add(optional.contains(field.name()) ? field.asOptional() : field);
    }
    fields.add(IS_ROOT);
    fields.add(MODIFIED);
    fields.add(REPLACED);
    return new Schema(fields);
  }

  static boolean projectsV4Fields(Schema schema) {
    return schema.findField(IS_ROOT.fieldId()) != null
        || schema.findField(MODIFIED.fieldId()) != null
        || schema.findField(REPLACED.fieldId()) != null;
  }

  static StaticDataTask.Row legacyRow(StaticDataTask.Row row) {
    List<Object> values = Lists.newArrayListWithCapacity(row.size() + 3);
    for (int i = 0; i < row.size(); i++) {
      values.add(row.get(i, Object.class));
    }
    values.add(false);
    values.add(0);
    values.add(0);
    return StaticDataTask.Row.of(values.toArray());
  }

  static DataTask task(
      Table table, Snapshot snapshot, Schema schema, Schema projection, boolean all) {
    ManifestFile root = RootManifestFile.from(snapshot, table.location(), table.io());
    List<StaticDataTask.Row> rows = Lists.newArrayList();
    int[] direct = new int[EntryStatus.values().length];
    Long referenceId = all ? snapshot.snapshotId() : null;
    try (V4ManifestReader reader =
            V4ManifestReader.builder(root, table.io(), new Schema(), Map.of())
                .tableLocation(table.location())
                .metricsConfig(MetricsConfig.getDefault())
                .select(
                    "tracking",
                    "manifest_info",
                    "location",
                    "spec_id",
                    "file_size_in_bytes",
                    "key_metadata")
                .build();
        CloseableIterator<TrackedFile> entries = reader.allEntries()) {
      while (entries.hasNext()) {
        TrackedFile file = entries.next();
        if (file.contentType() == FileContent.DATA) {
          direct[file.tracking().status().id()]++;
        } else if (file.tracking().isLive()) {
          ManifestFile leaf = TrackedFileAdapters.asManifestFile(file);
          rows.add(row(leaf, file.specId(), null, referenceId));
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read root manifest " + root.path(), e);
    }

    rows.add(row(root, null, direct, referenceId));
    return StaticDataTask.of(table.io().newInputFile(root), schema, projection, rows, row -> row);
  }

  private static StaticDataTask.Row row(
      ManifestFile file, Integer specId, int[] direct, Long referenceSnapshotId) {
    boolean root = direct != null;
    int[] data = root ? direct : counts(file, ManifestContent.DATA);
    int[] deletes = counts(file, ManifestContent.DELETES);
    List<Object> values = Lists.newArrayList();
    values.add(root ? null : file.content().id());
    values.add(file.path());
    values.add(file.length());
    values.add(specId);
    values.add(file.snapshotId());
    values.add(data[EntryStatus.ADDED.id()]);
    values.add(data[EntryStatus.EXISTING.id()]);
    values.add(data[EntryStatus.DELETED.id()]);
    values.add(deletes[EntryStatus.ADDED.id()]);
    values.add(deletes[EntryStatus.EXISTING.id()]);
    values.add(deletes[EntryStatus.DELETED.id()]);
    values.add(null);
    if (referenceSnapshotId != null) {
      values.add(referenceSnapshotId);
      values.add(file.keyMetadata());
    }
    values.add(root);
    values.add(data[EntryStatus.MODIFIED.id()]);
    values.add(data[EntryStatus.REPLACED.id()]);
    return StaticDataTask.Row.of(values.toArray());
  }

  private static int[] counts(ManifestFile file, ManifestContent content) {
    int[] counts = new int[EntryStatus.values().length];
    if (file.content() == content) {
      counts[EntryStatus.ADDED.id()] = file.addedFilesCount();
      counts[EntryStatus.EXISTING.id()] = file.existingFilesCount();
      counts[EntryStatus.MODIFIED.id()] = file.modifiedFilesCount();
      counts[EntryStatus.DELETED.id()] = file.deletedFilesCount();
      counts[EntryStatus.REPLACED.id()] = file.replacedFilesCount();
    }
    return counts;
  }
}
