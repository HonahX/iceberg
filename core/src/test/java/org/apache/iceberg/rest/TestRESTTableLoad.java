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

import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.LoadContext;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.ResolvingFileIO;
import org.apache.iceberg.io.StorageCredential;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.rest.HTTPRequest.HTTPMethod;
import org.apache.iceberg.rest.credentials.ImmutableCredential;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.rest.responses.LoadTableResponse;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TestRESTTableLoad {
  private static final Endpoint LOAD_V2 =
      Endpoint.fromString("GET /v2/{prefix}/namespaces/{namespace}/tables/{table}");
  private static final TableIdentifier IDENT = TableIdentifier.of("db", "t");
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.LongType.get()));
  private static final String V1_PATH = "v1/namespaces/db/tables/t";
  private static final String V2_PATH = "v2/namespaces/db/tables/t";

  private final InMemoryCatalog backend = new InMemoryCatalog();
  private final List<HTTPRequest> requests = Lists.newArrayList();
  private RESTCatalog catalog;
  private UnaryOperator<LoadTableResponse> transformLoad = UnaryOperator.identity();

  @BeforeEach
  void createNamespace() {
    backend.initialize("backend", Map.of(CatalogProperties.WAREHOUSE_LOCATION, "file:/warehouse"));
    backend.createNamespace(IDENT.namespace());
  }

  @AfterEach
  void closeCatalog() throws Exception {
    if (catalog != null) {
      catalog.close();
    }
    backend.close();
  }

  @ParameterizedTest
  @ValueSource(ints = {1, 2, 3, 4})
  void prefersV2ForEveryFormat(int version) {
    backend
        .buildTable(IDENT, SCHEMA)
        .withProperty(TableProperties.FORMAT_VERSION, String.valueOf(version))
        .create();
    initialize(List.of(Endpoint.V1_LOAD_TABLE, LOAD_V2), Map.of());

    Table table = catalog.loadTable(IDENT);
    table.refresh();

    assertThat(requests).extracting(HTTPRequest::path).containsExactly(V2_PATH, V2_PATH);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void preservesLegacyLoads(boolean advertisesEndpoints) {
    backend.createTable(IDENT, SCHEMA);
    initialize(advertisesEndpoints ? List.of(Endpoint.V1_LOAD_TABLE) : List.of(), Map.of());

    catalog.loadTable(IDENT).refresh();

    assertThat(requests).extracting(HTTPRequest::path).containsExactly(V1_PATH, V1_PATH);
  }

  @Test
  void refreshesCreatedTableThroughV2AndCommitsThroughV1() {
    initialize(List.of(LOAD_V2, Endpoint.V1_CREATE_TABLE, Endpoint.V1_UPDATE_TABLE), Map.of());
    Table table =
        catalog
            .buildTable(IDENT, SCHEMA)
            .withProperty(TableProperties.FORMAT_VERSION, "4")
            .create();
    table.refresh();
    table.updateProperties().set("key", "value").commit();

    assertThat(backend.loadTable(IDENT).properties()).containsEntry("key", "value");
    assertThat(requests)
        .filteredOn(r -> r.method() == HTTPMethod.GET)
        .extracting(HTTPRequest::path)
        .isNotEmpty()
        .containsOnly(V2_PATH);
    assertThat(requests)
        .filteredOn(r -> r.method() == HTTPMethod.POST)
        .extracting(HTTPRequest::path)
        .containsExactly("v1/namespaces/db/tables", V1_PATH);
  }

  @Test
  void commitsSchemaTransactionWithoutAMetadataFile() {
    backend.buildTable(IDENT, SCHEMA).withProperty(TableProperties.FORMAT_VERSION, "4").create();
    this.transformLoad =
        load ->
            LoadTableResponse.builder()
                .withTableMetadata(
                    TableMetadataParser.fromJson(TableMetadataParser.toJson(load.tableMetadata())))
                .build();
    initialize(List.of(LOAD_V2, Endpoint.V1_UPDATE_TABLE), Map.of());

    Transaction transaction = catalog.loadTable(IDENT).newTransaction();
    transaction.updateSchema().addColumn("label", Types.StringType.get()).commit();
    transaction.commitTransaction();

    assertThat(backend.loadTable(IDENT).schema().findType("label"))
        .isEqualTo(Types.StringType.get());
  }

  @Test
  void loadsMetadataTableWithOnlyV2() {
    backend.createTable(IDENT, SCHEMA);
    initialize(List.of(LOAD_V2), Map.of());

    catalog.loadTable(TableIdentifier.of("db", "t", "snapshots"));

    assertThat(requests)
        .extracting(HTTPRequest::path)
        .containsExactly("v2/namespaces/db%1Ft/tables/snapshots", V2_PATH);
  }

  @Test
  void sendsLoadContextForLazyHistoryAndRefresh() {
    backend.createTable(IDENT, SCHEMA);
    initialize(List.of(LOAD_V2), Map.of(RESTCatalogProperties.SNAPSHOT_LOADING_MODE, "refs"));
    LoadContext context =
        LoadContext.builder().referencedBy(List.of(TableIdentifier.of("db", "view"))).build();

    Table table = catalog.loadTable(IDENT, context);
    table.snapshots();
    table.refresh();

    assertThat(requests).extracting(HTTPRequest::path).containsExactly(V2_PATH, V2_PATH, V2_PATH);
    assertThat(requests)
        .extracting(HTTPRequest::queryParameters)
        .containsExactly(
            Map.of("snapshots", "refs", "referenced-by", "db%1Fview"),
            Map.of("snapshots", "all", "referenced-by", "db%1Fview"),
            Map.of("referenced-by", "db%1Fview"));
  }

  @Test
  void revalidatesCachedMetadataThroughV2() {
    backend.createTable(IDENT, SCHEMA);
    initialize(List.of(LOAD_V2), Map.of());

    Table original = catalog.loadTable(IDENT);
    Table reloaded = catalog.loadTable(IDENT);

    assertThat(reloaded.uuid()).isEqualTo(original.uuid());
    assertThat(requests).extracting(HTTPRequest::path).containsExactly(V2_PATH, V2_PATH);
    assertThat(requests.get(1).headers().firstEntry("If-None-Match")).isPresent();
  }

  @Test
  void doesNotRetryForbiddenLoadThroughV1() {
    initialize(List.of(LOAD_V2, Endpoint.V1_LOAD_TABLE), Map.of());
    assertThatThrownBy(() -> catalog.loadTable(TableIdentifier.of("db", "denied")))
        .isInstanceOf(ForbiddenException.class)
        .hasMessage("Denied");
    assertThat(requests)
        .extracting(HTTPRequest::path)
        .containsExactly("v2/namespaces/db/tables/denied");
  }

  @Test
  void usesOnlyStructuredStorageAccessFromV2() {
    backend.createTable(IDENT, SCHEMA);
    RemoteSigningConfig signing =
        ImmutableRemoteSigningConfig.builder().putProperties("table", "t").build();
    Map<String, String> credential = Map.of("s3.session-token", "vended");
    transformLoad =
        response ->
            LoadTableResponse.builder()
                .withTableMetadata(response.tableMetadata())
                .addConfig(CatalogProperties.FILE_IO_IMPL, ResolvingFileIO.class.getName())
                .addConfig("client.region", "us-east-1")
                .addConfig("s3.session-token", "legacy")
                .addConfig("signer.uri", "https://legacy.invalid")
                .addConfig("s3.remote-signing-enabled", "true")
                .addCredential(
                    ImmutableCredential.builder().prefix("s3://bucket").config(credential).build())
                .withRemoteSigningConfig(signing)
                .build();
    initialize(List.of(LOAD_V2), Map.of());

    ResolvingFileIO io = (ResolvingFileIO) catalog.loadTable(IDENT).io();

    assertThat(io.properties())
        .containsEntry("client.region", "us-east-1")
        .containsEntry(
            RESTCatalogProperties.REMOTE_SIGNING_CONFIG, RemoteSigningConfigParser.toJson(signing))
        .doesNotContainKeys("s3.session-token", "signer.uri", "s3.remote-signing-enabled");
    assertThat(io.credentials())
        .containsExactly(StorageCredential.create("s3://bucket", credential));
  }

  private void initialize(List<Endpoint> endpoints, Map<String, String> properties) {
    RESTCatalogAdapter adapter =
        new RESTCatalogAdapter(backend) {
          @Override
          protected <T extends RESTResponse> T execute(
              HTTPRequest request,
              Class<T> type,
              Consumer<ErrorResponse> errors,
              Consumer<Map<String, String>> headers) {
            if (ResourcePaths.config().equals(request.path())) {
              return castResponse(type, ConfigResponse.builder().withEndpoints(endpoints).build());
            }

            requests.add(request);
            if (request.path().equals("v2/namespaces/db/tables/denied")) {
              throw new ForbiddenException("Denied");
            }

            if (request.method() == HTTPMethod.GET && request.path().startsWith("v2/")) {
              // The in-memory test adapter only knows the legacy route.
              HTTPRequest legacy =
                  ImmutableHTTPRequest.builder()
                      .from(request)
                      .path("v1/" + request.path().substring(3))
                      .build();
              T result = super.execute(legacy, type, errors, headers);
              return result instanceof LoadTableResponse load
                  ? castResponse(type, transformLoad.apply(load))
                  : result;
            }

            return super.execute(request, type, errors, headers);
          }
        };

    catalog = new RESTCatalog(config -> adapter);
    Map<String, String> config = Maps.newHashMap(properties);
    config.put(CatalogProperties.FILE_IO_IMPL, InMemoryFileIO.class.getName());
    catalog.initialize("rest", config);
  }
}
