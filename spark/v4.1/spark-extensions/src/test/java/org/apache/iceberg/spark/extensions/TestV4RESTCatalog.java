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
package org.apache.iceberg.spark.extensions;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.InetAddress;
import java.nio.file.Path;
import org.apache.iceberg.rest.V4LoadTableServer;
import org.apache.iceberg.spark.Spark3Util;
import org.apache.iceberg.spark.SparkCatalog;
import org.apache.iceberg.spark.TestBase;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TestV4RESTCatalog {
  private static final String CREATE = "POST /v1/namespaces/db/tables";
  private static final String COMMIT = CREATE + "/orders";
  private static final String LOAD = "GET /v2/namespaces/db/tables/orders";

  @Test
  void readsAndCommitsThroughNegotiatedEndpoints(@TempDir Path warehouse) throws Exception {
    try (V4LoadTableServer server = new V4LoadTableServer(warehouse)) {
      server.start();
      try (SparkSession spark =
          SparkSession.builder()
              .master("local[2]")
              .config("spark.driver.host", InetAddress.getLoopbackAddress().getHostAddress())
              .config(TestBase.DISABLE_UI)
              .config("spark.sql.shuffle.partitions", "2")
              .config("spark.sql.extensions", IcebergSparkSessionExtensions.class.getName())
              .config("spark.sql.catalog.irc", SparkCatalog.class.getName())
              .config("spark.sql.catalog.irc.type", "rest")
              .config("spark.sql.catalog.irc.uri", server.uri())
              .config("spark.sql.catalog.irc.cache-enabled", "false")
              .getOrCreate()) {
        spark.sql("CREATE NAMESPACE irc.db");
        spark.sql(
            "CREATE TABLE irc.db.orders (id BIGINT, qty INT) USING iceberg TBLPROPERTIES "
                + "('format-version'='4', 'write.update.mode'='merge-on-read')");
        assertThat(server.count(CREATE)).isOne();

        long beforeInsert = server.count(COMMIT);
        spark.sql(
            "INSERT INTO irc.db.orders SELECT /*+ COALESCE(1) */ * "
                + "FROM VALUES (1, 2), (2, 3) AS items(id, qty)");
        assertThat(server.count(COMMIT)).isGreaterThan(beforeInsert);
        long original =
            Spark3Util.loadIcebergTable(spark, "irc.db.orders").currentSnapshot().snapshotId();

        long beforeUpdate = server.count(COMMIT);
        spark.sql("UPDATE irc.db.orders SET qty=7 WHERE id=1");
        assertThat(server.count(COMMIT)).isGreaterThan(beforeUpdate);

        long beforeRefresh = server.count(LOAD);
        spark.sql("REFRESH TABLE irc.db.orders");
        assertThat(spark.sql("SELECT * FROM irc.db.orders ORDER BY id").collectAsList())
            .containsExactly(RowFactory.create(1L, 7), RowFactory.create(2L, 3));
        assertThat(server.count(LOAD)).isGreaterThan(beforeRefresh);
        assertThat(
                spark
                    .sql(
                        "SELECT content FROM irc.db.orders.delete_files WHERE content_offset IS NOT NULL "
                            + "AND content_size_in_bytes > 0")
                    .collectAsList())
            .containsExactly(RowFactory.create(1));
        assertThat(
                spark
                    .sql("SELECT * FROM irc.db.orders VERSION AS OF " + original + " ORDER BY id")
                    .collectAsList())
            .containsExactly(RowFactory.create(1L, 2), RowFactory.create(2L, 3));
        assertThat(
                spark
                    .sql(
                        "SELECT snapshot_id FROM irc.db.orders.snapshots WHERE snapshot_id = "
                            + original)
                    .collectAsList())
            .containsExactly(RowFactory.create(original));
        assertThat(server.count("GET /v1/namespaces/db/tables/orders")).isZero();
      }
    }
  }
}
