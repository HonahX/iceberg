# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# /// script
# requires-python = ">=3.11"
# dependencies = ["pyspark==4.1.4"]
# ///
"""Exercise the locally built Spark runtime through SQL and inspect the committed Parquet roots.

With a JDK 17 or 21 and uv, run from the repository root:

    ./gradlew -DsparkVersions=4.1 :iceberg-spark:iceberg-spark-runtime-4.1_2.13:shadowJar \
        :iceberg-core:test --tests org.apache.iceberg.TestV4ScanPlanning
    uv run dev/spark-v4-e2e.py spark/v4.1/spark-runtime/build/libs/iceberg-spark-runtime-4.1_2.13-*.jar

Use --work-dir to retain the catalog, warehouse, and checkpoints after the run.
"""

import argparse
import hashlib
import json
import os
import sqlite3
import tempfile
import tomllib
from pathlib import Path
from urllib.parse import unquote, urlparse

from pyspark.errors import StreamingQueryException
from pyspark.sql import SparkSession


def local_path(location, base=None):
    uri = urlparse(location)
    if uri.scheme == "file":
        return Path(unquote(uri.path))
    if not uri.scheme and base is not None:
        return base / location
    raise ValueError(f"Expected a local file reference, got {location!r}")


def current_metadata(table):
    catalog, namespace, name = table.split(".")
    with sqlite3.connect("catalog.db") as connection:
        (location,) = connection.execute(
            "SELECT metadata_location FROM iceberg_tables "
            "WHERE catalog_name=? AND table_namespace=? AND table_name=?",
            (catalog, namespace, name),
        ).fetchone()
    metadata = json.loads(local_path(location).read_text())
    assert metadata["format-version"] == 4, metadata["format-version"]
    return metadata


def current_root(table):
    metadata = current_metadata(table)
    snapshot_id = metadata["current-snapshot-id"]
    snapshot = next(s for s in metadata["snapshots"] if s["snapshot-id"] == snapshot_id)
    assert "manifest-list" not in snapshot, snapshot
    base = local_path(metadata["location"])
    root = local_path(snapshot["root-manifest"], base)
    with root.open("rb") as stream:
        assert stream.read(4) == b"PAR1", root
    return snapshot_id, base, root


def check_rows(spark, table, expected):
    actual = [
        tuple(row) for row in spark.sql(f"SELECT * FROM {table} ORDER BY id").collect()
    ]
    assert actual == expected, (table, actual, expected)


def ddl_and_history(spark):
    table = "local.db.inventory"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING iceberg TBLPROPERTIES ('format-version'='4')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    original, _, _ = current_root(table)
    spark.sql(f"ALTER TABLE {table} ADD COLUMN label STRING")
    spark.sql(f"INSERT INTO {table} VALUES (2, 'pear')")
    spark.sql(f"REFRESH TABLE {table}")
    check_rows(spark, table, [(1, None), (2, "pear")])
    check_rows(spark, f"{table} VERSION AS OF {original}", [(1,)])
    spark.sql(f"INSERT OVERWRITE {table} VALUES (3, 'plum')")
    check_rows(spark, table, [(3, "plum")])
    latest, _, _ = current_root(table)
    ancestors = spark.sql(
        "CALL local.system.ancestors_of('local.db.inventory')"
    ).collect()
    assert {original, latest} <= {row.snapshot_id for row in ancestors}, ancestors
    result = spark.sql(
        f"CALL local.system.rollback_to_snapshot('local.db.inventory', {original}L)"
    ).first()
    assert (result.previous_snapshot_id, result.current_snapshot_id) == (
        latest,
        original,
    ), result
    # Rolling back selects an earlier snapshot and retains the current table schema.
    check_rows(spark, table, [(1, None)])
    print(
        f"PASS schema evolution, append, overwrite, time travel and rollback ({original}, {latest})"
    )


def partitioned_writes(spark):
    table = "local.db.partitioned"
    spark.sql(
        f"CREATE TABLE {table} USING iceberg PARTITIONED BY (part) TBLPROPERTIES "
        "('format-version'='4') AS SELECT * FROM VALUES (1,'a'), (2,'b') v(id,part)"
    )
    check_rows(spark, table, [(1, "a"), (2, "b")])
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    try:
        spark.sql(f"INSERT OVERWRITE {table} VALUES (3, 'a')")
    finally:
        spark.conf.unset("spark.sql.sources.partitionOverwriteMode")
    check_rows(spark, table, [(2, "b"), (3, "a")])
    spark.sql(
        f"REPLACE TABLE {table} USING iceberg TBLPROPERTIES ('format-version'='4') "
        "AS SELECT 4 id, 'd' part"
    )
    check_rows(spark, table, [(4, "d")])
    spark.sql(f"TRUNCATE TABLE {table}")
    check_rows(spark, table, [])
    print(
        f"PASS CTAS, dynamic partition overwrite, RTAS and TRUNCATE ({current_root(table)[0]})"
    )


def check_colocated_dv(spark, base, root):
    fields = (
        "content_type INT, location STRING, tracking STRUCT<status:INT>, "
        "deletion_vector STRUCT<location:STRING,offset:BIGINT,size_in_bytes:BIGINT,cardinality:BIGINT>"
    )
    entries = spark.read.schema(fields).parquet(root.as_uri()).collect()
    data = []
    for entry in entries:
        if entry.tracking.status in (2, 3):  # DELETED or REPLACED
            continue
        if entry.content_type == 3:
            path = local_path(entry.location, base)
            data.extend(spark.read.schema(fields).parquet(path.as_uri()).collect())
        else:
            assert entry.content_type == 0, entry
            data.append(entry)
    live_dvs = [
        entry.deletion_vector
        for entry in data
        if entry.tracking.status in (0, 1, 4) and entry.deletion_vector is not None
    ]
    assert live_dvs, f"No colocated deletion vector in {root}"
    for dv in live_dvs:
        puffin = local_path(dv.location, base)
        assert (
            dv.cardinality > 0
            and 0 < dv.offset < dv.offset + dv.size_in_bytes <= puffin.stat().st_size
        )
        with puffin.open("rb") as stream:
            assert stream.read(4) == b"PFA1", puffin


def row_changes(spark, mode):
    name = "cow" if mode == "copy-on-write" else "mor"
    table = f"local.db.{name}"
    spark.sql(
        f"""CREATE TABLE {table} (id INT, label STRING) USING iceberg TBLPROPERTIES (
            'format-version'='4', 'write.delete.mode'='{mode}',
            'write.update.mode'='{mode}', 'write.merge.mode'='{mode}')"""
    )
    spark.sql(
        f"INSERT INTO {table} SELECT /*+ COALESCE(1) */ * FROM "
        "VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd') v(id,label)"
    )
    initial, _, _ = current_root(table)
    original_row_ids = {
        row.id: row._row_id
        for row in spark.sql(f"SELECT id, _row_id FROM {table}").collect()
    }
    assert (
        len(set(original_row_ids.values())) == 4
        and None not in original_row_ids.values()
    )
    spark.sql(f"UPDATE {table} SET label='B' WHERE id=2")
    check_rows(spark, table, [(1, "a"), (2, "B"), (3, "c"), (4, "d")])
    if name == "mor":
        _, base, root = current_root(table)
        check_colocated_dv(spark, base, root)
    spark.sql(
        f"""MERGE INTO {table} t USING (SELECT * FROM VALUES (3,'C'), (5,'E') v(id,label)) s
        ON t.id=s.id WHEN MATCHED THEN UPDATE SET label=s.label
        WHEN NOT MATCHED THEN INSERT (id,label) VALUES (s.id,s.label)"""
    )
    spark.sql(f"DELETE FROM {table} WHERE id=1")
    expected = [(2, "B"), (3, "C"), (4, "d"), (5, "E")]
    check_rows(spark.newSession(), table, expected)
    current_row_ids = {
        row.id: row._row_id
        for row in spark.sql(f"SELECT id, _row_id FROM {table}").collect()
    }
    assert all(current_row_ids[i] == original_row_ids[i] for i in (2, 3, 4)), (
        current_row_ids
    )
    assert (
        current_row_ids[5] is not None
        and current_row_ids[5] not in original_row_ids.values()
    )
    check_rows(
        spark,
        f"{table} VERSION AS OF {initial}",
        [(1, "a"), (2, "b"), (3, "c"), (4, "d")],
    )
    print(f"PASS {mode} UPDATE, MERGE and DELETE ({current_root(table)[0]})")


def upgraded_table(spark):
    table = "local.db.upgraded"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING iceberg TBLPROPERTIES ('format-version'='3')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (8)")
    previous = (
        spark.sql(f"SELECT snapshot_id FROM {table}.snapshots").first().snapshot_id
    )
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('format-version'='4')")
    spark.sql(f"INSERT INTO {table} VALUES (9)")
    latest, base, root = current_root(table)
    snapshots = {
        row.snapshot_id: row
        for row in spark.sql(
            f"SELECT snapshot_id, manifest_list, root_manifest FROM {table}.snapshots"
        ).collect()
    }
    assert (
        snapshots[previous].manifest_list and snapshots[previous].root_manifest is None
    )
    assert (
        snapshots[latest].manifest_list is None
        and local_path(snapshots[latest].root_manifest, base) == root
    )
    incremental = (
        spark.read.format("iceberg")
        .option("start-snapshot-id", previous)
        .option("end-snapshot-id", latest)
        .load(table)
        .collect()
    )
    assert [row.id for row in incremental] == [9], incremental
    check_rows(spark.newSession(), table, [(8,), (9,)])
    check_rows(spark, f"{table} VERSION AS OF {previous}", [(8,)])
    print(f"PASS upgraded V3 manifest and V4 write ({previous}, {latest})")


def import_files(spark):
    table = "local.db.imported"
    external = Path.cwd() / "source-parquet"
    spark.sql("SELECT * FROM VALUES (1,'a'), (2,'b') v(id,part)").write.partitionBy(
        "part"
    ).parquet(external.as_uri())
    spark.sql(
        f"CREATE TABLE {table} (id INT, part STRING) USING iceberg PARTITIONED BY (part) "
        "TBLPROPERTIES ('format-version'='4')"
    )
    source = f"parquet.`{external.as_uri()}`"
    call = (
        f"CALL local.system.add_files(table => '{table}', source_table => '{source}')"
    )
    result = spark.sql(call).first()
    assert result.added_files_count == 2, result
    check_rows(spark, table, [(1, "a"), (2, "b")])
    snapshot, _, _ = current_root(table)
    try:
        spark.sql(call).collect()
    except Exception as e:
        if "already" not in str(e) or "check_duplicate_files" not in str(e):
            raise
    else:
        raise AssertionError("Expected a repeated import to reject duplicate files")
    assert current_root(table)[0] == snapshot
    print(f"PASS partitioned add_files and duplicate rejection ({snapshot})")


def streaming(spark):
    source = "local.db.events"
    target = "local.db.delivered"
    spark.sql(
        f"CREATE TABLE {source} (id INT) USING iceberg TBLPROPERTIES ('format-version'='3')"
    )
    spark.sql(f"INSERT INTO {source} VALUES (1)")
    spark.sql(f"ALTER TABLE {source} SET TBLPROPERTIES ('format-version'='4')")
    spark.sql(f"INSERT INTO {source} VALUES (2), (3)")
    spark.sql(
        f"CREATE TABLE {target} (id INT) USING iceberg TBLPROPERTIES ('format-version'='4')"
    )

    def deliver(async_planning=False, skip_overwrites=False):
        query = (
            spark.readStream.option("streaming-max-files-per-micro-batch", "1")
            .option("async-micro-batch-planning-enabled", str(async_planning).lower())
            .option("streaming-skip-overwrite-snapshots", str(skip_overwrites).lower())
            .table(source)
            .writeStream.option(
                "checkpointLocation", (Path.cwd() / "checkpoint").as_uri()
            )
            .trigger(availableNow=True)
            .toTable(target)
        )
        try:
            assert query.awaitTermination(120), (
                f"Streaming query did not finish: {query.status}"
            )
        finally:
            query.stop()

    deliver()
    check_rows(spark, target, [(1,), (2,), (3,)])
    spark.sql(f"INSERT INTO {source} VALUES (4)")
    deliver(async_planning=True)
    expected = [(1,), (2,), (3,), (4,)]
    check_rows(spark, target, expected)
    spark.sql(f"INSERT OVERWRITE {source} VALUES (10)")
    spark.sql(f"INSERT INTO {source} VALUES (11)")
    try:
        deliver()
    except StreamingQueryException as e:
        if "Cannot process overwrite snapshot" not in str(e):
            raise
    else:
        raise AssertionError(
            "Expected the append stream to reject an overwrite snapshot"
        )
    check_rows(spark, target, expected)
    deliver(skip_overwrites=True)
    check_rows(spark, target, [*expected, (11,)])
    print(
        f"PASS append streaming sink, mixed-version source and checkpoint resume ({current_root(target)[0]})"
    )


def branch_and_rewrite(spark):
    table = "local.db.ledger"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING iceberg TBLPROPERTIES ('format-version'='4')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1)")
    original, _, _ = current_root(table)
    spark.sql(f"ALTER TABLE {table} CREATE BRANCH audit")
    spark.sql(f"INSERT INTO {table}.branch_audit VALUES (2)")
    check_rows(spark, table, [(1,)])
    check_rows(spark, f"{table}.branch_audit", [(1,), (2,)])
    spark.sql("CALL local.system.fast_forward('db.ledger', 'main', 'audit')").collect()
    check_rows(spark, table, [(1,), (2,)])
    compacted = spark.sql(
        "CALL local.system.rewrite_data_files(table => 'db.ledger', "
        "options => map('rewrite-all', 'true'))"
    ).first()
    assert compacted.rewritten_data_files_count == 2, compacted
    assert compacted.added_data_files_count == 1, compacted
    check_rows(spark, table, [(1,), (2,)])
    check_rows(spark, f"{table} VERSION AS OF {original}", [(1,)])
    print("PASS branch isolation, fast-forward, data compaction and time travel")


def purge_table(spark):
    table = "local.db.purgeable"
    spark.sql(
        f"CREATE TABLE {table} (id INT) USING iceberg TBLPROPERTIES ("
        "'format-version'='4', 'write.delete.mode'='merge-on-read', 'gc.enabled'='false')"
    )
    spark.sql(
        f"INSERT INTO {table} SELECT /*+ COALESCE(1) */ * FROM VALUES (1), (2) v(id)"
    )
    spark.sql(f"DELETE FROM {table} WHERE id=1")
    _, base, root = current_root(table)
    check_colocated_dv(spark, base, root)
    files = [
        p
        for p in base.rglob("*")
        if p.suffix in {".parquet", ".puffin", ".avro", ".json"}
    ]
    try:
        spark.sql(f"DROP TABLE {table} PURGE").collect()
    except Exception as e:
        if "GC is disabled" not in str(e):
            raise
    else:
        raise AssertionError(
            "Expected purge to reject a table with garbage collection disabled"
        )
    check_rows(spark.newSession(), table, [(2,)])
    assert all(p.exists() for p in files)
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('gc.enabled'='true')")
    files.extend(base.rglob("*.metadata.json"))
    spark.sql(f"DROP TABLE {table} PURGE")
    assert not spark.newSession().catalog.tableExists(table), table
    remaining = [p for p in files if p.exists()]
    assert not remaining, remaining
    print(
        "PASS purge removes table metadata, roots, data and deletion vectors after GC is enabled"
    )


def jdbc_driver():
    versions = Path(__file__).resolve().parents[1] / "gradle/libs.versions.toml"
    with versions.open("rb") as stream:
        version = tomllib.load(stream)["versions"]["sqlite-jdbc"]
    cache = (
        Path(os.getenv("GRADLE_USER_HOME", Path.home() / ".gradle"))
        / "caches/modules-2/files-2.1"
    )
    drivers = list(
        (cache / "org.xerial/sqlite-jdbc" / version).glob(
            f"*/sqlite-jdbc-{version}.jar"
        )
    )
    if not drivers:
        raise FileNotFoundError(
            "Run :iceberg-core:test or pass the sqlite-jdbc JAR with --jdbc-jar"
        )
    return drivers[0]


def run(jar, jdbc_jar, work, cases):
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    # Keep the JDBC database, Spark's scratch files, and the private warehouse together.
    os.chdir(work)
    spark = (
        SparkSession.builder.master("local[2]")
        .appName("Iceberg V4 SDK verification")
        .config("spark.jars", f"{jar.as_uri()},{jdbc_jar.as_uri()}")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "jdbc")
        .config("spark.sql.catalog.local.jdbc.schema-version", "V1")
        .config("spark.sql.catalog.local.uri", f"jdbc:sqlite:{work / 'catalog.db'}")
        .config("spark.sql.catalog.local.warehouse", (work / "warehouse").as_uri())
        .config("spark.sql.catalog.local.cache-enabled", "false")
        .config("spark.sql.iceberg.data-planning-mode", "DISTRIBUTED")
        .config("spark.sql.iceberg.delete-planning-mode", "DISTRIBUTED")
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        loader = spark._jvm.java.lang.Thread.currentThread().getContextClassLoader()
        catalog = loader.loadClass("org.apache.iceberg.spark.SparkCatalog")
        loaded_jar = local_path(
            catalog.getProtectionDomain().getCodeSource().getLocation().toString()
        )
        digest = hashlib.sha256(jar.read_bytes()).hexdigest()
        assert hashlib.sha256(loaded_jar.read_bytes()).hexdigest() == digest, loaded_jar
        print(
            f"Spark {spark.version}, runtime {jar.name}, SHA-256 {digest}", flush=True
        )
        spark.sql("CREATE NAMESPACE local.db")
        for case in cases:
            print(f"Running {case}", flush=True)
            if case == "history":
                ddl_and_history(spark)
            elif case == "partitions":
                partitioned_writes(spark)
            elif case == "import":
                import_files(spark)
            elif case == "streaming":
                streaming(spark)
            elif case == "maintenance":
                branch_and_rewrite(spark)
            elif case == "purge":
                purge_table(spark)
            elif case == "upgrade":
                upgraded_table(spark)
            else:
                row_changes(spark, case)
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("jar", type=Path)
    parser.add_argument(
        "--jdbc-jar", type=Path, help="SQLite JDBC driver from the Gradle test runtime"
    )
    choices = [
        "history",
        "partitions",
        "upgrade",
        "copy-on-write",
        "merge-on-read",
        "streaming",
        "import",
        "maintenance",
        "purge",
    ]
    parser.add_argument(
        "--case", choices=choices, action="append", help="Run a subset of scenarios"
    )
    parser.add_argument(
        "--work-dir", type=Path, help="Preserve the warehouse in a new directory"
    )
    args = parser.parse_args()
    jar_path = args.jar.resolve(strict=True)
    driver = args.jdbc_jar.resolve(strict=True) if args.jdbc_jar else jdbc_driver()
    if args.work_dir:
        directory = args.work_dir.resolve()
        directory.mkdir(parents=True)
        run(jar_path, driver, directory, args.case or choices)
    else:
        with tempfile.TemporaryDirectory(prefix="iceberg-v4-") as directory:
            run(jar_path, driver, Path(directory).resolve(), args.case or choices)
