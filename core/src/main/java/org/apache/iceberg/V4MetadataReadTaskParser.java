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

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.util.List;
import java.util.Set;
import org.apache.iceberg.expressions.ExpressionParser;
import org.apache.iceberg.io.FileIOParser;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.PartitionUtil;

class V4MetadataReadTaskParser {
  private static final String TYPE = "metadata-table";
  private static final String LOCATION = "table-location";
  private static final String IO = "file-io";
  private static final String SNAPSHOT = "snapshot";
  private static final String SCHEMA = "schema";
  private static final String STATS_SCHEMA = "stats-schema";
  private static final String SPECS = "partition-specs";
  private static final String PROJECTION = "projection";
  private static final String SKIP_LEAVES = "skip-leaves";
  private static final String RESIDUAL = "residual-filter";

  private V4MetadataReadTaskParser() {}

  static void toJson(V4MetadataReadTask task, JsonGenerator gen) throws IOException {
    gen.writeStringField(TYPE, task.type().name());
    gen.writeStringField(LOCATION, task.location());
    gen.writeFieldName(IO);
    FileIOParser.toJson(task.io(), gen);
    gen.writeFieldName(SNAPSHOT);
    SnapshotParser.toJson(task.snapshot(), gen);
    gen.writeFieldName(SCHEMA);
    SchemaParser.toJson(task.dataSchema(), gen);
    gen.writeFieldName(STATS_SCHEMA);
    SchemaParser.toJson(task.statsSchema(), gen);
    gen.writeArrayFieldStart(SPECS);
    for (PartitionSpec spec : task.specs().values()) {
      PartitionSpecParser.toJson(spec, gen);
    }
    gen.writeEndArray();
    gen.writeFieldName(PROJECTION);
    SchemaParser.toJson(task.projection(), gen);
    if (!task.skipLeaves().isEmpty()) {
      JsonUtil.writeStringArray(SKIP_LEAVES, task.skipLeaves(), gen);
    }
    gen.writeFieldName(RESIDUAL);
    ExpressionParser.toJson(task.residual(), gen);
  }

  static V4MetadataReadTask fromJson(JsonNode json) {
    Schema schema = SchemaParser.fromJson(JsonUtil.get(SCHEMA, json));
    List<PartitionSpec> specs = Lists.newArrayList();
    for (JsonNode node : JsonUtil.get(SPECS, json)) {
      specs.add(PartitionSpecParser.fromJson(schema, node));
    }
    return new V4MetadataReadTask(
        MetadataTableType.from(JsonUtil.getString(TYPE, json)),
        JsonUtil.getString(LOCATION, json),
        FileIOParser.fromJson(JsonUtil.get(IO, json), null),
        SnapshotParser.fromJson(JsonUtil.get(SNAPSHOT, json)),
        schema,
        json.has(STATS_SCHEMA) ? SchemaParser.fromJson(JsonUtil.get(STATS_SCHEMA, json)) : schema,
        PartitionUtil.indexSpecs(specs),
        SchemaParser.fromJson(JsonUtil.get(PROJECTION, json)),
        ExpressionParser.fromJson(JsonUtil.get(RESIDUAL, json)),
        json.has(SKIP_LEAVES) ? JsonUtil.getStringSet(SKIP_LEAVES, json) : Set.of());
  }
}
