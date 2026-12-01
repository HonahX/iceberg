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

import java.io.Closeable;
import java.io.IOException;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

class RollingV4ManifestWriter implements Closeable {
  private static final int ROWS_PER_SIZE_CHECK = 250;
  private final V4ManifestWriter root;
  private final TableOperations ops;
  private final TableMetadata base;
  private final long snapshotId;
  private final Set<String> createdLeaves;
  private final long targetSize;
  private V4ManifestWriter current;
  private String leafLocation;
  private int count;

  RollingV4ManifestWriter(
      V4ManifestWriter root,
      TableOperations ops,
      TableMetadata base,
      long snapshotId,
      Set<String> createdLeaves) {
    this.root = root;
    this.current = root;
    this.ops = ops;
    this.base = base;
    this.snapshotId = snapshotId;
    this.createdLeaves = createdLeaves;
    this.targetSize =
        base.propertyAsLong(
            TableProperties.MANIFEST_TARGET_SIZE_BYTES,
            TableProperties.MANIFEST_TARGET_SIZE_BYTES_DEFAULT);
  }

  V4ManifestWriter writer() throws IOException {
    if ((count == 1 || (count > 0 && count % ROWS_PER_SIZE_CHECK == 0))
        && current.length() >= targetSize) {
      closeLeaf();
      this.leafLocation =
          ops.metadataFileLocation("leaf-" + snapshotId + "-" + UUID.randomUUID() + ".parquet");
      EncryptedOutputFile output = ops.encryption().encrypt(ops.io().newOutputFile(leafLocation));
      Preconditions.checkArgument(
          output.keyMetadata().buffer() == null, "Encrypted v4 leaf manifests are not supported");
      createdLeaves.add(leafLocation);
      this.current =
          V4ManifestWriter.createLeaf(
              output,
              base.specsById(),
              StatsUtil.statsWriteSchema(base.schema(), MetricsConfig.forTable(base)),
              Map.of(),
              base.currentSchemaId(),
              snapshotId);
      this.count = 0;
    }

    count++;
    return current;
  }

  private void closeLeaf() throws IOException {
    if (current != root) {
      V4ManifestWriter leaf = current;
      this.current = root;
      leaf.close();
      root.appendLeaf(leaf.toTrackedManifest(leafLocation), leaf.assignedRowIds());
    }
  }

  @Override
  public void close() throws IOException {
    closeLeaf();
  }
}
