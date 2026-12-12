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
package org.apache.iceberg.rest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

class TestRESTTableOperations {
  private static final String PATH = "v1/namespaces/ns/tables/t";
  private static final Supplier<Map<String, String>> HEADERS = Map::of;
  private final RESTClient client = mock(RESTClient.class);
  private final TableMetadata base = newMetadata();
  private final RESTTableOperations ops =
      new RESTTableOperations(
          client,
          PATH,
          HEADERS,
          new InMemoryFileIO(),
          null,
          base,
          Set.of(Endpoint.V1_LOAD_TABLE, Endpoint.V1_UPDATE_TABLE));

  @Test
  void refreshesWithoutAMetadataFile() {
    respondToRefresh(updatedMetadata());

    assertThat(ops.refresh().properties()).containsEntry("key", "value");
  }

  @Test
  void refreshesPropertiesEvenWhenTheTimestampHasNotAdvanced() {
    ObjectNode updated = RESTObjectMapper.mapper().valueToTree(updatedMetadata());
    updated.put("last-updated-ms", base.lastUpdatedMillis());
    respondToRefresh(TableMetadataParser.fromJson(updated));

    assertThat(ops.refresh().properties()).containsEntry("key", "value");
  }

  @Test
  void checksTableIdentityWithoutAMetadataFile() {
    respondToRefresh(newMetadata());

    assertThatThrownBy(ops::refresh)
        .isInstanceOf(IllegalStateException.class)
        .hasMessageContaining("Table UUID does not match");
    assertThat(ops.current()).isSameAs(base);
  }

  @Test
  void commitsWithoutAMetadataFile() {
    TableMetadata updated = updatedMetadata();
    when(client.post(eq(PATH), any(), eq(LoadTableResponse.class), eq(HEADERS), any()))
        .thenReturn(LoadTableResponse.builder().withTableMetadata(updated).build());

    ops.commit(base, updated);

    assertThat(ops.current().properties()).containsEntry("key", "value");
  }

  private void respondToRefresh(TableMetadata metadata) {
    when(client.get(eq(PATH), eq(Map.of()), eq(LoadTableResponse.class), eq(HEADERS), any()))
        .thenReturn(LoadTableResponse.builder().withTableMetadata(metadata).build());
  }

  private TableMetadata updatedMetadata() {
    return TableMetadata.buildFrom(base).setProperties(Map.of("key", "value")).build();
  }

  private static TableMetadata newMetadata() {
    return TableMetadata.newTableMetadata(
        new Schema(Types.NestedField.required(1, "id", Types.LongType.get())),
        PartitionSpec.unpartitioned(),
        "file:/warehouse/t",
        Map.of(TableProperties.FORMAT_VERSION, "4"));
  }
}
