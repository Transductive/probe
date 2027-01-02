# Iceberg Catalogs

Use a boot catalog for a connection that belongs to the deployment. Register a
catalog through HTTP to add it while Probe is running. The management routes
can change catalog metadata even though the SQL interface is read-only.

## Startup Configuration

Boot-time Iceberg catalogs are loaded from [config/catalogs.json](../config/catalogs.json), or the file specified by `PROBE_CATALOG_CONFIG`. The file ships with an empty catalog list. The built-in `local.public` development catalog is always available. See [catalogs.example.json](../catalogs.example.json) for REST and Glue configurations. The properties are passed to the respective Iceberg catalog builders. Use the service's AWS credential chain or configure catalog/storage credentials through your deployment environment. Query requests select a registered catalog by name.

## AWS Glue and S3

Probe integrates the Iceberg Rust Glue catalog and the AWS Glue SDK with the OpenDAL S3 storage implementation. To try an existing Iceberg table registered in Glue, configure a catalog in `config/catalogs.json`.

```json
[
  {
    "name": "glue",
    "kind": "glue",
    "properties": {
      "warehouse": "s3://your-iceberg-warehouse",
      "region_name": "us-east-1"
    }
  }
]
```

Use the target region and your actual warehouse location. For cross-account catalogs, the Glue builder also accepts `catalog_id`. Provide permitted AWS credentials through the execution environment. The Compose configuration passes through `AWS_REGION`, `AWS_DEFAULT_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN`. Omit secrets from the catalog file and issue reports.

After starting Probe, use the Catalog Explorer or query an existing table.

```sh
curl --http2-prior-knowledge -X POST http://localhost:8080/v1/query \
  -H 'Content-Type: application/json' \
  -d '{"catalog":"glue","database":"analytics","sql":"SELECT * FROM events LIMIT 10"}'
```

The authenticated AWS identity needs access to the Glue catalog metadata and the Iceberg table's S3 data and metadata files. Grant any additional AWS-managed encryption access required by your environment. The Glue integration regression exercises the real AWS SDK with a disposable Moto Glue endpoint and RustFS, including catalog and table registration, namespace discovery, and queries over actual Iceberg data and delete files. Live AWS account validation is an alpha testing target.

## Catalog Management (HTTP Only)

| Method | Route | Operation |
| --- | --- | --- |
| GET, POST | `/v1/catalogs` | List or register an Iceberg REST or Glue catalog |
| GET, POST | `/v1/catalogs/{catalog}/databases` | List or create top-level Iceberg namespaces |
| DELETE | `/v1/catalogs/{catalog}` | Remove a runtime catalog registration (HTTP 204) |
| GET, POST | `/v1/catalogs/{catalog}/databases/{database}/tables` | List, create, or register Iceberg tables |

Register a catalog using the same configuration object as in the boot file. Probe checks namespace access, creates clients on every engine, and saves the registration to `PROBE_CATALOG_REGISTRY` (locally `config/catalogs.runtime.json`) before publishing it. The runtime registry is reloaded at startup. The Compose service mounts the boot file read-only and keeps the runtime registry in a named volume. Set `PROBE_CATALOG_CONFIG_FILE` to use a different host boot file with Compose.

Catalog listings include names, kinds, and sources without returning connection properties. SQL planning uses the supplied catalog and database and loads only referenced Iceberg tables directly. Explicit metadata exploration can enumerate tables.

Inspect the Iceberg metadata of any accessible table using SQL. See [Iceberg metadata tables](iceberg-metadata.md) for snapshot selection, file statistics, and analytical examples.

Catalog management has a separate concurrency ceiling (`PROBE_CATALOG_MAX_CONCURRENT_REQUESTS`, default 8) and timeout (`PROBE_CATALOG_TIMEOUT_MS`, default 30000).

Runtime catalog registrations that fail to connect at startup remain listed with `ready: false`. Other catalogs remain usable. Remove and re-register an unavailable catalog to reconnect. DELETE removes its persisted registration and the per-engine catalog clients. Existing Iceberg namespaces, tables and data remain intact. Boot and built-in catalogs are managed through startup configuration.

```sh
curl -X POST http://localhost:8080/v1/catalogs \
  -H 'Content-Type: application/json' \
  -d '{"name":"lakehouse","kind":"rest","properties":{"uri":"http://iceberg:8181","warehouse":"s3://example-warehouse"}}'

curl -X POST http://localhost:8080/v1/catalogs/lakehouse/databases \
  -H 'Content-Type: application/json' \
  -d '{"name":"analytics","properties":{}}'

curl -X POST http://localhost:8080/v1/catalogs/lakehouse/databases/analytics/tables \
  -H 'Content-Type: application/json' \
  -d '{"name":"events","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"event_id","required":true,"type":"long"}]}}'
```

Creating a table accepts native Iceberg schema JSON, optional `location`, `partition_spec`, `sort_order`, and string-valued `properties`. To register an existing Iceberg table, send its name and `metadata_location` instead of a schema. These operations use the catalog's native Iceberg APIs. A subsequent query sees the latest namespace and table metadata on any engine. Successful writes return HTTP 201, conflicts return 409, and missing catalogs or namespaces return 404. The built-in local catalog is read-only. The SQL, GraphQL and Flight query interfaces remain read-only.

---

Previous · [Submitting a query](queries.md)   |   [Contents](../README.md)   |   Next · [Query inspection](console.md)
