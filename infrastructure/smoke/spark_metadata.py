"""Compare Probe SQL metadata relations with Spark's independent Iceberg implementation."""

import datetime
import json
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

from pyspark.sql import Row, SparkSession

HTTP = build_opener(ProxyHandler({}))
URL = "http://probe:8080"

FILE_COLUMNS = (
    "content, file_path, file_format, spec_id, partition, record_count, file_size_in_bytes, "
    "column_sizes, value_counts, null_value_counts, nan_value_counts, lower_bounds, "
    "upper_bounds, key_metadata, split_offsets, equality_ids, sort_order_id"
)

TABLES = {
    "snapshots": "committed_at, snapshot_id, parent_id, operation, manifest_list, summary",
    "history": "made_current_at, snapshot_id, parent_id, is_current_ancestor",
    "refs": "name, type, snapshot_id, max_reference_age_in_ms, min_snapshots_to_keep, max_snapshot_age_in_ms",
    "manifests": "content, path, length, partition_spec_id, added_snapshot_id, added_data_files_count, "
                 "existing_data_files_count, deleted_data_files_count, added_delete_files_count, "
                 "existing_delete_files_count, deleted_delete_files_count, partition_summaries",
    "files": FILE_COLUMNS,
    "data_files": FILE_COLUMNS,
    "delete_files": FILE_COLUMNS,
    "partitions": "partition, spec_id, record_count, file_count, total_data_file_size_in_bytes, "
                  "position_delete_record_count, position_delete_file_count, equality_delete_record_count, "
                  "equality_delete_file_count, last_updated_at, last_updated_snapshot_id",
}


def normalize(value):
    if isinstance(value, Row):
        return normalize(value.asDict(recursive=True))
    if isinstance(value, dict):
        # Probe's JSON transport stringifies integral map keys and encodes binary as hex.
        # The pinned Iceberg Rust revision collapses omitted and empty file metric maps.
        metrics = {"column_sizes", "value_counts", "null_value_counts", "nan_value_counts", "lower_bounds", "upper_bounds"}
        return {str(k): normalize(v) for k, v in value.items() if v is not None and not (k in metrics and v == {})}
    if isinstance(value, (list, tuple)):
        return [normalize(item) for item in value]
    if isinstance(value, (bytes, bytearray)):
        return value.hex()
    if isinstance(value, int) and abs(value) > (1 << 53) - 1:
        return str(value)
    if isinstance(value, datetime.datetime):
        return value.replace(tzinfo=datetime.timezone.utc).isoformat(timespec="milliseconds")
    if isinstance(value, str) and "T" in value:
        try:
            stamp = datetime.datetime.fromisoformat(value.replace("Z", "+00:00"))
            return stamp.astimezone(datetime.timezone.utc).isoformat(timespec="milliseconds")
        except ValueError:
            pass
    return value


def canonical(rows):
    return sorted(json.dumps(normalize(row), sort_keys=True) for row in rows)


def probe(sql):
    payload = json.dumps({"catalog": "polaris", "database": "smoke", "sql": sql}).encode()
    try:
        with HTTP.open(Request(f"{URL}/v1/query", payload, {"Content-Type": "application/json"}), timeout=60) as response:
            result = json.load(response)
    except HTTPError as error:
        print(f"Probe SQL rejected: {sql}\n{error.read().decode()}", flush=True)
        raise
    if "cursor_url" not in result:
        return result["rows"]
    with HTTP.open(f"{URL}{result['cursor_url']}", timeout=60) as response:
        return [json.loads(line) for line in response if line.strip()]


def compare(spark, table, columns, snapshot=None, source="events"):
    version = f" VERSION AS OF {snapshot}" if snapshot is not None else ""
    spark_sql = f"SELECT {columns} FROM polaris.smoke.{source}.{table}{version}"
    probe_sql = f"SELECT {columns} FROM {source}.{table}{version}"
    expected = canonical(spark.sql(spark_sql).collect())
    actual = canonical(probe(probe_sql))
    if expected != actual:
        raise AssertionError(f"{probe_sql}\nSpark: {expected}\nProbe: {actual}")
    print(f"Matched Spark {source}.{table}{version}: {len(actual)} rows", flush=True)


def main():
    spark = (
        SparkSession.builder.appName("Probe Iceberg metadata parity")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.polaris", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.polaris.type", "rest")
        .config("spark.sql.catalog.polaris.uri", "http://polaris:8181/api/catalog")
        .config("spark.sql.catalog.polaris.warehouse", "probe_smoke")
        .config("spark.sql.catalog.polaris.credential", "root:probe-smoke-catalog-secret")
        .config("spark.sql.catalog.polaris.scope", "PRINCIPAL_ROLE:ALL")
        .config("spark.sql.catalog.polaris.header.Polaris-Realm", "POLARIS")
        .config("spark.sql.catalog.polaris.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.polaris.s3.endpoint", "http://rustfs:9000")
        .config("spark.sql.catalog.polaris.s3.path-style-access", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        for table, columns in TABLES.items():
            compare(spark, table, columns)
        baseline = spark.sql("SELECT snapshot_id FROM polaris.smoke.events.refs WHERE name = 'baseline'").first()[0]
        for table in ("manifests", "files", "data_files", "delete_files", "partitions"):
            compare(spark, table, TABLES[table], baseline)
        for table in ("files", "data_files", "delete_files", "partitions", "manifests"):
            compare(spark, table, TABLES[table], source="metadata_evolved")
        for table in ("files", "partitions"):
            columns = TABLES[table].replace("partition, ", "")
            if table == "partitions":
                columns = columns.replace("spec_id, ", "")
            compare(spark, table, columns, source="metadata_unpartitioned")
        for table in ("snapshots", "history", "files", "partitions", "manifests"):
            compare(spark, table, TABLES[table], source="metadata_empty")
        compare(spark, "files", "file_path, record_count, file_size_in_bytes", source="metadata_many")
        assert probe(f'SELECT count(*) AS n FROM "events$files@{baseline}"') == [{"n": 2}]
        assert probe("SELECT count(*) AS n FROM polaris.smoke.events.files") == [{"n": 3}]
        try:
            probe("SELECT * FROM events.files VERSION AS OF 0")
        except HTTPError:
            pass
        else:
            raise AssertionError("Unknown snapshot should fail")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
