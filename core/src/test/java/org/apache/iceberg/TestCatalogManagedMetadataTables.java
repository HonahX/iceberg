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

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class TestCatalogManagedMetadataTables {
  private final InMemoryCatalog catalog = new InMemoryCatalog();
  private Table table;
  private String previousFile;

  @BeforeEach
  void loadInlineMetadata() {
    catalog.initialize("local", Map.of());
    catalog.createNamespace(Namespace.of("db"));
    Table original =
        catalog
            .buildTable(
                TableIdentifier.of("db", "events"),
                new Schema(required(1, "id", Types.IntegerType.get())))
            .withLocation("s3://warehouse/db/events")
            .withProperty(TableProperties.FORMAT_VERSION, "4")
            .create();
    this.previousFile = TableUtil.metadataFileLocation(original);
    DataFile data =
        DataFiles.builder(original.spec())
            .withPath("data/a.parquet")
            .withRecordCount(2)
            .withFileSizeInBytes(10)
            .build();
    original.newFastAppend().appendFile(data).commit();

    TableMetadata current = ((HasTableOperations) original).operations().current();
    TableMetadata inline = TableMetadataParser.fromJson(TableMetadataParser.toJson(current));
    this.table = new BaseTable(new StaticTableOperations(inline, original.io()), original.name());
  }

  @AfterEach
  void closeCatalog() throws IOException {
    catalog.close();
  }

  @ParameterizedTest
  @EnumSource(
      value = MetadataTableType.class,
      names = {"SNAPSHOTS", "HISTORY", "REFS", "PARTITIONS"})
  void scansWithoutMetadataFile(MetadataTableType type) throws IOException {
    String field =
        type == MetadataTableType.PARTITIONS ? "last_updated_snapshot_id" : "snapshot_id";
    assertThat(values(type, field, Long.class))
        .containsExactly(table.currentSnapshot().snapshotId());
  }

  @Test
  void metadataLogListsOnlyPhysicalFiles() throws IOException {
    assertThat(values(MetadataTableType.METADATA_LOG_ENTRIES, "file", String.class))
        .containsExactly(previousFile);
  }

  private <T> List<T> values(MetadataTableType type, String field, Class<T> javaClass)
      throws IOException {
    Table metadataTable = MetadataTableUtils.createMetadataTableInstance(table, type);
    List<T> values = Lists.newArrayList();
    try (CloseableIterable<FileScanTask> tasks =
        metadataTable.newScan().select(field).planFiles()) {
      for (FileScanTask task : tasks) {
        try (CloseableIterable<StructLike> rows = task.asDataTask().rows()) {
          for (StructLike row : rows) {
            values.add(row.get(0, javaClass));
          }
        }
      }
    }

    return values;
  }
}
