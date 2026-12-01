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
package org.apache.iceberg.spark.actions;

import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.spark.TestBase;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.LocationUtil;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestV4ReachableFiles extends TestBase {
  @TempDir private Path warehouse;
  private Table table;
  private DataFile data;

  @BeforeEach
  void createTable() throws IOException {
    table =
        new HadoopTables(new Configuration())
            .create(
                new Schema(required(1, "id", Types.IntegerType.get())),
                PartitionSpec.unpartitioned(),
                Map.of(TableProperties.FORMAT_VERSION, "4"),
                warehouse.toUri().toString());
    Path path = Files.createFile(warehouse.resolve("data.parquet"));
    data =
        DataFiles.builder(table.spec())
            .withPath(path.toUri().toString())
            .withFileSizeInBytes(0)
            .withRecordCount(0)
            .build();
    table.newFastAppend().appendFile(data).commit();
  }

  @Test
  void orphanRemovalProtectsRootsAndHistoricalData() throws IOException {
    table.newDelete().deleteFile(data).commit();
    Path orphan = Files.createFile(warehouse.resolve("stray.parquet"));
    Set<String> selected = ConcurrentHashMap.newKeySet();
    SparkActions.get()
        .deleteOrphanFiles(table)
        .olderThan(Long.MAX_VALUE)
        .deleteWith(selected::add)
        .execute();
    assertThat(selected).singleElement().asString().endsWith("/" + orphan.getFileName());
  }

  @Test
  void cleanupIncludesRootAndDirectContent() {
    String root =
        LocationUtil.resolveLocation(
            table.location(), table.currentSnapshot().rootManifestLocation());
    String metadata = ((BaseTable) table).operations().current().metadataFileLocation();
    Set<String> selected = ConcurrentHashMap.newKeySet();
    SparkActions.get()
        .deleteReachableFiles(metadata)
        .io(table.io())
        .deleteWith(selected::add)
        .execute();
    assertThat(selected).contains(data.location(), root, metadata);
  }
}
