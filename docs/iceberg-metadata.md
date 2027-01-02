# Iceberg Metadata Tables

Query Iceberg's table metadata directly through Probe's HTTP, Arrow Flight or GraphQL SQL interfaces. Supply the catalog and database as usual. Metadata queries read table metadata JSON, snapshot manifest lists and Avro manifests through the configured REST or AWS Glue catalog and storage adapter. They require no Parquet data-file reads.

## Table Names

Use `events.files`, `analytics.events.files` or `lakehouse.analytics.events.files` for an Iceberg table named `events` in the selected catalog and database. The Iceberg Rust convention `"events$files"` is also supported. If the base table name matches the database, use the fully qualified form or `$` form to distinguish it from an ordinary qualified table named `files`. Use explicit aliases when joining metadata relations or qualifying columns.

```json
{
  "catalog": "lakehouse",
  "database": "analytics",
  "sql": "SELECT file_path, record_count, file_size_in_bytes FROM events.data_files"
}
```

| Table | Contents |
| --- | --- |
| `snapshots` | Commit timestamp, snapshot and parent IDs, operation, manifest list path and summary map. |
| `history` | Snapshot history, parent ID and whether the snapshot is a current ancestor. |
| `refs` | Branches, tags, referenced snapshot IDs and retention settings. |
| `manifests` | Manifest content, path, byte length, partition spec ID, added snapshot ID, per-content added/existing/deleted file counts and partition summaries. |
| `files` | All live data and delete files in the chosen snapshot. |
| `data_files` | Live data files only. |
| `delete_files` | Live position and equality delete files only. |
| `partitions` | File counts, pre-delete data records, data bytes, separate position/equality delete counts and latest retained snapshot affecting live files in each partition. |

File metadata includes `content` (0 data, 1 position delete, 2 equality delete), `file_path`, `file_format`, `spec_id`, `partition`, `record_count`, `file_size_in_bytes`, `column_sizes`, `value_counts`, `null_value_counts`, `nan_value_counts`, `lower_bounds`, `upper_bounds`, `key_metadata`, `split_offsets`, `equality_ids` and `sort_order_id`. V3 file lineage and deletion-vector metadata are exposed when available through `first_row_id`, `referenced_data_file`, `content_offset` and `content_size_in_bytes`.

Column metrics use Iceberg field IDs. Arrow clients receive typed integer-keyed maps, binary bounds and native partition structs. JSON clients receive stringified map keys and hexadecimal binary values. Lower and upper bounds use Iceberg's binary single-value encoding for the source column type. Omitted statistics are null. The native reader currently conflates empty and omitted metric maps, which Probe exposes as null. Unpartitioned file tables omit the partition struct, and unpartitioned `partitions` omits both `partition` and `spec_id`.

## Snapshot Selection

`manifests`, `files`, `data_files`, `delete_files` and `partitions` default to the current snapshot. Select an existing snapshot using `VERSION AS OF` with the numeric ID or the quoted provider form `"events$files@123456789"`. Snapshot IDs are signed 64-bit integers, represented as decimal strings when exceeding JSON's safe integer range. The `VERSION AS OF` form works with the default SQL dialect and dialects that parse that clause. `snapshots`, `history` and `refs` describe the currently loaded table metadata.

```sql
SELECT snapshot_id, committed_at, operation
FROM events.snapshots
ORDER BY committed_at DESC;

SELECT file_path, record_count, file_size_in_bytes
FROM events.files VERSION AS OF 123456789;
```

Use an existing snapshot ID from the first query. A table with no snapshots returns an empty result for snapshot-scoped metadata tables.

## Analytical SQL Examples

Identify partitions with many small data files (example threshold of 32 MiB).

```sql
SELECT partition, spec_id,
       COUNT(*) AS small_files,
       SUM(file_size_in_bytes) AS small_file_bytes
FROM events.data_files
WHERE file_size_in_bytes < 32 * 1024 * 1024
GROUP BY partition, spec_id
ORDER BY small_files DESC;
```

Inspect skew and delete-file pressure.

```sql
SELECT partition, file_count, record_count,
       total_data_file_size_in_bytes,
       position_delete_file_count, equality_delete_file_count
FROM events.partitions
ORDER BY total_data_file_size_in_bytes DESC;
```

Inspect retention and references together.

```sql
SELECT r.name, r.type, r.snapshot_id, s.committed_at,
       r.max_reference_age_in_ms, r.min_snapshots_to_keep
FROM events.refs AS r
JOIN events.snapshots AS s ON r.snapshot_id = s.snapshot_id
ORDER BY s.committed_at;
```

Inspect available file-level statistics for clustering analysis. Field ID `1` is an example. Cast the literal to a 32-bit integer to match the native Iceberg map key type.

```sql
SELECT file_path, sort_order_id, record_count,
       column_sizes[CAST(1 AS INT)] AS column_bytes,
       null_value_counts[CAST(1 AS INT)] AS nulls,
       lower_bounds[CAST(1 AS INT)] AS lower_bound,
       upper_bounds[CAST(1 AS INT)] AS upper_bound,
       split_offsets
FROM events.data_files
ORDER BY file_size_in_bytes DESC;
```

## Execution and Scope

Metadata relations resolve within the selected catalog and database using the same request-local Iceberg table instance as data queries. The `IcebergMetadataScan` operator participates in the DataFusion physical plan, engine admission, cancellation and profiling. Manifest reads occur on demand, one manifest at a time, and rows are delivered in bounded Arrow batches. DataFusion projection determines which metadata values are constructed, so queries such as `COUNT(*)` can avoid constructing file-statistics maps and partition structs. Partition statistics require aggregating live manifest entries before delivery and reserve DataFusion memory as distinct partitions accumulate.

The pinned Iceberg Rust revision currently materializes individual Avro manifests and the manifest list during decoding. Probe accounts for their retained memory approximately. Native metadata serialization is used to enumerate references because this revision does not expose a public reference iterator. Very large manifests and partition aggregations remain subject to engine and query limits. Predicate evaluation and SQL aggregation use DataFusion.

Iceberg Rust tracks broader native metadata-table support in [issue #823](https://github.com/apache/iceberg-rust/issues/823). The Apache [DataFusion Iceberg connector](https://github.com/apache/datafusion-iceberg) is the upstream integration project. Probe's provider can be simplified as compatible releases expose these metadata tables and streaming APIs.

Lakecursor can consume these tables as an external client. Maintenance recommendations, execution and scheduling belong to the client. Optional Parquet footer inspection for row-group statistics, compression, encoding and clustering using bounded object-store range reads is a future capability.

See the [Spark Iceberg metadata table conventions](https://iceberg.apache.org/docs/latest/spark-queries/) and [integration fixture](testing.md#spark-metadata-table-parity).
