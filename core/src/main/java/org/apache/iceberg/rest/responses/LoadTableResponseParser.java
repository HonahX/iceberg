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
package org.apache.iceberg.rest.responses;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import org.apache.iceberg.LabelsParser;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.rest.RemoteSigningConfigParser;
import org.apache.iceberg.rest.credentials.Credential;
import org.apache.iceberg.rest.credentials.CredentialParser;
import org.apache.iceberg.util.JsonUtil;

public class LoadTableResponseParser {

  private static final String METADATA_LOCATION = "metadata-location";
  private static final String TABLE_LOCATION = "table-location";
  private static final String METADATA = "metadata";
  private static final String CONFIG = "config";
  private static final String STORAGE_CREDENTIALS = "storage-credentials";
  private static final String REMOTE_SIGNING_CONFIG = "remote-signing-config";
  private static final String LABELS = "labels";
  private static final String READ_RESTRICTIONS = "read-restrictions";
  private static final String REQUIRED_ROW_FILTER = "required-row-filter";
  private static final String REQUIRED_COLUMN_PROJECTIONS = "required-column-projections";

  private LoadTableResponseParser() {}

  public static String toJson(LoadTableResponse response) {
    return toJson(response, false);
  }

  public static String toJson(LoadTableResponse response, boolean pretty) {
    return JsonUtil.generate(gen -> toJson(response, gen), pretty);
  }

  public static void toJson(LoadTableResponse response, JsonGenerator gen) throws IOException {
    Preconditions.checkArgument(null != response, "Invalid load table response: null");

    gen.writeStartObject();

    if (null != response.metadataLocation()) {
      gen.writeStringField(METADATA_LOCATION, response.metadataLocation());
    }

    writeMetadata(response.tableMetadata(), response.tableLocation(), gen);

    if (!response.config().isEmpty()) {
      JsonUtil.writeStringMap(CONFIG, response.config(), gen);
    }

    if (!response.credentials().isEmpty()) {
      gen.writeArrayFieldStart(STORAGE_CREDENTIALS);
      for (Credential credential : response.credentials()) {
        CredentialParser.toJson(credential, gen);
      }

      gen.writeEndArray();
    }

    if (null != response.remoteSigningConfig() && !response.remoteSigningConfig().isEmpty()) {
      gen.writeFieldName(REMOTE_SIGNING_CONFIG);
      RemoteSigningConfigParser.toJson(response.remoteSigningConfig(), gen);
    }

    if (!response.labels().isEmpty()) {
      gen.writeFieldName(LABELS);
      LabelsParser.toJson(response.labels(), gen);
    }

    gen.writeEndObject();
  }

  public static LoadTableResponse fromJson(String json) {
    return JsonUtil.parse(json, LoadTableResponseParser::fromJson);
  }

  public static LoadTableResponse fromJson(JsonNode json) {
    Preconditions.checkArgument(null != json, "Cannot parse load table response from null object");

    String metadataLocation = JsonUtil.getStringOrNull(METADATA_LOCATION, json);
    String tableLocation = JsonUtil.getStringOrNull(TABLE_LOCATION, json);
    TableMetadata metadata = readMetadata(json, metadataLocation, tableLocation);
    LoadTableResponse.Builder builder =
        LoadTableResponse.builder().withTableMetadata(metadata).withTableLocation(tableLocation);

    if (json.hasNonNull(CONFIG)) {
      builder.addAllConfig(JsonUtil.getStringMap(CONFIG, json));
    }

    if (json.hasNonNull(STORAGE_CREDENTIALS)) {
      builder.addAllCredentials(LoadCredentialsResponseParser.fromJson(json).credentials());
    }

    if (json.hasNonNull(REMOTE_SIGNING_CONFIG)) {
      builder.withRemoteSigningConfig(
          RemoteSigningConfigParser.fromJson(JsonUtil.get(REMOTE_SIGNING_CONFIG, json)));
    }

    if (json.hasNonNull(LABELS)) {
      builder.withLabels(LabelsParser.fromJson(JsonUtil.get(LABELS, json)));
    }

    return builder.build();
  }

  static void writeMetadata(TableMetadata metadata, String tableLocation, JsonGenerator gen)
      throws IOException {
    if (tableLocation != null) {
      gen.writeStringField(TABLE_LOCATION, tableLocation);
    }

    gen.writeFieldName(METADATA);
    TableMetadataParser.toJson(metadata, gen, tableLocation == null);
  }

  static TableMetadata readMetadata(JsonNode json, String metadataLocation, String tableLocation) {
    checkReadRestrictions(json);
    TableMetadata metadata =
        TableMetadataParser.fromJson(metadataLocation, JsonUtil.get(METADATA, json), tableLocation);
    Preconditions.checkArgument(
        metadata.location() != null,
        "Missing table base: supply table-location or metadata.location");
    return metadata;
  }

  private static void checkReadRestrictions(JsonNode json) {
    if (!json.hasNonNull(READ_RESTRICTIONS)) {
      return;
    }

    JsonNode restrictions = json.get(READ_RESTRICTIONS);
    if (restrictions.isObject()
        && restrictions.properties().stream()
            .allMatch(
                entry ->
                    switch (entry.getKey()) {
                      case REQUIRED_ROW_FILTER -> isUnrestrictedFilter(entry.getValue());
                      case REQUIRED_COLUMN_PROJECTIONS ->
                          entry.getValue().isArray() && entry.getValue().isEmpty();
                      default -> false;
                    })) {
      return;
    }

    throw new UnsupportedOperationException("Cannot apply read restrictions in table response");
  }

  private static boolean isUnrestrictedFilter(JsonNode filter) {
    return filter.isNull()
        || (filter.isBoolean() && filter.booleanValue())
        || (filter.isObject()
            && filter.size() == 1
            && "true".equals(filter.path("type").textValue()));
  }
}
