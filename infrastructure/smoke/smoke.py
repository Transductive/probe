import base64
import json
import os
import sys
import time
import uuid
import threading
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener

import pyarrow as pa
from pyarrow import flight, fs
from websocket import create_connection

POLARIS = "http://polaris:8181"
PROBE = "http://probe:8080"
BUCKET = "probe-iceberg-smoke"
COLD_OBJECT = f"{BUCKET}/smoke/events/data/region=cold/rows.parquet"
FILTERED = "SELECT id, region FROM events WHERE region = 'hot'"
EXPECTED = set(range(20_000)) - {7}
HTTP = build_opener(ProxyHandler({}))


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def request(url, payload=None, *, method=None, headers=None):
    headers = dict(headers or {})
    if isinstance(payload, dict):
        payload = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    return HTTP.open(Request(url, payload, headers, method=method), timeout=30)


def read_json(url, payload=None, **options):
    with request(url, payload, **options) as response:
        body = response.read()
    return json.loads(body) if body else None


def wait_for(url):
    deadline = time.monotonic() + 40
    while True:
        try:
            with request(url):
                return
        except URLError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.25)


def storage():
    return fs.S3FileSystem(
        access_key=os.environ["AWS_ACCESS_KEY_ID"],
        secret_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        region=os.environ["AWS_REGION"],
        endpoint_override="rustfs:9000",
        scheme="http",
        allow_bucket_creation=True,
    )


def bootstrap():
    storage().create_dir(BUCKET)
    root = base64.b64encode(b"root:probe-smoke-catalog-secret").decode()
    token = read_json(
        f"{POLARIS}/api/catalog/v1/oauth/tokens",
        urlencode({"grant_type": "client_credentials", "scope": "PRINCIPAL_ROLE:ALL"}).encode(),
        headers={
            "Authorization": f"Basic {root}",
            "Content-Type": "application/x-www-form-urlencoded",
            "Polaris-Realm": "POLARIS",
        },
    )["access_token"]
    headers = {"Authorization": f"Bearer {token}", "Polaris-Realm": "POLARIS"}
    catalogs = f"{POLARIS}/api/management/v1/catalogs"
    existing = read_json(catalogs, headers=headers)["catalogs"]
    if any(item["name"] == "probe_smoke" for item in existing):
        return

    location = f"s3://{BUCKET}"
    read_json(
        catalogs,
        {
            "catalog": {
                "name": "probe_smoke",
                "type": "INTERNAL",
                "readOnly": False,
                "properties": {"default-base-location": location},
                "storageConfigInfo": {
                    "storageType": "S3",
                    "allowedLocations": [location],
                    "endpoint": "http://rustfs:9000",
                    "endpointInternal": "http://rustfs:9000",
                    "pathStyleAccess": True,
                    "stsUnavailable": True,
                    "region": os.environ["AWS_REGION"],
                },
            }
        },
        headers=headers,
    )
    read_json(
        f"{catalogs}/probe_smoke/catalog-roles/catalog_admin/grants",
        {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"},
        method="PUT",
        headers=headers,
    )
    print(f"Created Polaris catalog probe_smoke at {location}")


def query(sql, **options):
    return {"catalog": "polaris", "database": "smoke", "sql": sql, **options}


def check_rows(batches, protocol, *, cache_payload=False):
    ids = []
    batch_count = 0
    payload_bytes = 0
    for batch in batches:
        batch_count += 1
        check(all(row["region"] == "hot" for row in batch), f"{protocol} returned the cold partition")
        ids.extend(row["id"] for row in batch)
        if cache_payload:
            for row in batch:
                check(row["payload"] == str(row["id"]) * 128, f"{protocol} corrupted a cached payload")
                payload_bytes += len(row["payload"])
    check(batch_count > 1, f"{protocol} did not stream multiple batches")
    check(len(ids) == len(EXPECTED) and set(ids) == EXPECTED, f"{protocol} returned incorrect IDs")
    if cache_payload:
        check(payload_bytes > 8 * 1024 * 1024, f"{protocol} must exercise a result larger than one cache entry and the memory tier")
    payload_description = f", {payload_bytes / (1024 * 1024):.2f} MiB payload" if cache_payload else ""
    print(f"{protocol}: {len(ids):,} rows across {batch_count} batches{payload_description}")


def verify_http():
    trace_id = uuid.uuid4().hex
    parent_id = uuid.uuid4().hex[:16]
    with request(f"{PROBE}/v1/query", query(FILTERED, response_type="arrow"), headers={"traceparent": f"00-{trace_id}-{parent_id}-01"}) as response:
        check(response.status == 202, "Expected an HTTP cursor for the large scan")
        result = json.load(response)
        cursor = result["cursor_url"]
    with request(f"{PROBE}{cursor}") as response:
        check_rows((batch.to_pylist() for batch in pa.ipc.open_stream(response)), "HTTP Arrow cursor")
    detail = read_json(f"{PROBE}/v1/admin/queries/{result['query_id']}")
    profile = detail["profile"]
    check(profile["finalized"], "Query profile was not finalized")
    check("IcebergTableScan" in profile["physical_plan"], "Profile omitted its physical scan")
    scan = profile["iceberg_scans"][0]
    check(scan["catalog"] == "polaris" and scan["table"] == "events", "Incorrect Iceberg table provenance")
    check(isinstance(scan["snapshot_id"], str) and scan["snapshot_id"], "Snapshot ID must retain its exact digits")
    check(scan["files_selected"] == 1 and scan["files_pruned"] == 1, f"Unexpected file pruning metrics: {scan}")
    check(scan["bytes_read"] > 0, "Iceberg storage read metric was not captured")
    print(f"Profile: snapshot {scan['snapshot_id']}, {scan['bytes_read']:,} bytes read, one data file pruned")
    if tempo := os.environ.get("PROBE_SMOKE_TEMPO_URL"):
        check(detail["trace_id"] == trace_id and detail["trace_sampled"], "W3C query trace propagation failed")
        expected = {"probe.query", "probe.query.admission", "probe.query.planning", "probe.catalog.call", "probe.query.execution", "probe.iceberg.scan", "probe.iceberg.plan_files", "probe.iceberg.read", "probe.query.delivery"}
        deadline = time.monotonic() + 35
        while True:
            try:
                trace = read_json(f"{tempo}/api/traces/{trace_id}")
                spans = [span for batch in trace.get("batches", []) for scope in batch.get("scopeSpans", []) for span in scope.get("spans", [])]
                names = {span["name"] for span in spans}
                if expected <= names:
                    by_name = {span["name"]: span for span in spans}
                    check(by_name["probe.query"]["parentSpanId"] == base64.b64encode(bytes.fromhex(parent_id)).decode() or by_name["probe.query"]["parentSpanId"] == parent_id, "Root span lost remote parent")
                    parents = {
                        "probe.query.admission": "probe.query",
                        "probe.query.planning": "probe.query",
                        "probe.query.execution": "probe.query",
                        "probe.query.delivery": "probe.query",
                        "probe.catalog.call": "probe.query.planning",
                        "probe.iceberg.scan": "probe.query.execution",
                        "probe.iceberg.plan_files": "probe.iceberg.scan",
                        "probe.iceberg.read": "probe.iceberg.scan",
                    }
                    for child, parent in parents.items():
                        check(by_name[child]["parentSpanId"] == by_name[parent]["spanId"], f"Incorrect span parent for {child}")
                    read_attrs = {attribute["key"]: attribute["value"] for attribute in by_name["probe.iceberg.read"]["attributes"]}
                    check(int(read_attrs["probe.iceberg.bytes_read"]["intValue"]) > 0, "Trace omitted Iceberg read bytes")
                    print(f"Tempo: {len(spans)} spans across query, metadata, file planning, storage, and delivery")
                    break
            except HTTPError as error:
                if error.code != 404:
                    raise
            check(time.monotonic() < deadline, "Timed out waiting for complete query trace in Tempo")
            time.sleep(1)


def verify_flight():
    descriptor = flight.FlightDescriptor.for_command(json.dumps(query(FILTERED)).encode())
    options = flight.FlightCallOptions(timeout=30)
    with flight.FlightClient("grpc://probe:50051") as client:
        before = read_json(f"{PROBE}/engines")["workload"]
        client.get_schema(descriptor, options)
        after = read_json(f"{PROBE}/engines")["workload"]
        check(after["metadata"]["completed"] - before["metadata"]["completed"] == 1 and after["counters"]["submitted"] == before["counters"]["submitted"], "Flight schema polluted SQL workload counters")
        info = client.get_flight_info(descriptor, options)
        reader = client.do_get(info.endpoints[0].ticket, options)
        check_rows((chunk.data.to_pylist() for chunk in reader), "Arrow Flight")


def verify_subscription():
    socket = create_connection("ws://probe:8080/graphql", subprotocols=["graphql-transport-ws"], timeout=30)
    try:
        socket.send(json.dumps({"type": "connection_init"}))
        check(json.loads(socket.recv())["type"] == "connection_ack", "GraphQL connection did not acknowledge")
        socket.send(json.dumps({
            "id": "iceberg-smoke",
            "type": "subscribe",
            "payload": {
                "query": """
                    subscription Scan($sql: String!) {
                        sqlBatches(catalog: "polaris", database: "smoke", sql: $sql) { rows }
                    }
                """,
                "variables": {"sql": FILTERED},
            },
        }))

        def batches():
            while True:
                event = json.loads(socket.recv())
                if event["type"] == "complete":
                    return
                if event["type"] == "ping":
                    socket.send(json.dumps({"type": "pong", "payload": event.get("payload")}))
                    continue
                payload = event["payload"]
                check(event["type"] == "next" and "errors" not in payload, f"GraphQL error: {payload}")
                yield payload["data"]["sqlBatches"]["rows"]

        check_rows(batches(), "GraphQL subscription")
    finally:
        socket.close()


def verify_cache():
    # A unique exact SQL key keeps repeat smoke runs independent of live TTLs.
    sql = FILTERED.replace("SELECT id, region", "SELECT id, region, repeat(CAST(id AS VARCHAR), 128) AS payload")
    sql += f" /* cache smoke {uuid.uuid4().hex} */"
    endpoint = f"{PROBE}/v1/query"
    with request(endpoint, query(sql, response_type="arrow", cache={"ttl_seconds": 300})) as response:
        check(response.status == 202 and response.headers["x-probe-cache-hit"] == "false", "Initial scan must execute live")
        check(response.headers["x-probe-cache-status"] == "pending", "Unconsumed cursor must have pending cache population")
        original = json.load(response)
        check(original["cache"]["status"] == "pending", "Cursor must report pending cache population")
    status_url = f"{PROBE}/v1/queries/{original['query_id']}"
    check(read_json(status_url)["cache"]["status"] == "pending", "Query status must report pending population")
    with request(f"{PROBE}{original['cursor_url']}") as response:
        check_rows((batch.to_pylist() for batch in pa.ipc.open_stream(response)), "HTTP cache population", cache_payload=True)
    outcome = read_json(status_url)
    check(outcome["status"] == "completed" and outcome["cache"] == {"status": "stored", "reason": None, "requested_ttl_seconds": 300}, f"Unexpected cache outcome: {outcome}")

    # Replay the complete ordered manifest from both Foyer tiers across protocols.
    before = read_json(f"{PROBE}/engines")["workload"]["counters"]["submitted"]
    descriptor = flight.FlightDescriptor.for_command(json.dumps(query(sql)).encode())
    options = flight.FlightCallOptions(timeout=30)
    with flight.FlightClient("grpc://probe:50051") as client:
        info = client.get_flight_info(descriptor, options)
        reader = client.do_get(info.endpoints[0].ticket, options)
        check_rows((chunk.data.to_pylist() for chunk in reader), "Arrow Flight cache replay", cache_payload=True)
    after = read_json(f"{PROBE}/engines")["workload"]["counters"]["submitted"]
    check(before == after, "Cache replay entered the engine pool")
    cache = read_json(f"{PROBE}/v1/admin")["query_cache"]
    check(cache["disk_write_bytes"] > 0 and cache["disk_read_bytes"] > 0, f"Expected Foyer disk spill and replay: {cache}")

    with request(endpoint, query(sql, response_type="arrow", cache={"bypass": True})) as response:
        check(response.headers["x-probe-cache-hit"] == "false", "Explicit bypass must execute live")
        check(response.headers["x-probe-cache-status"] == "bypassed", "Bypass must be reported independently of execution")
        bypassed = json.load(response)
    with request(f"{PROBE}{bypassed['cursor_url']}") as response:
        check_rows((batch.to_pylist() for batch in pa.ipc.open_stream(response)), "HTTP cache bypass", cache_payload=True)
    with request(endpoint, query(sql, response_type="arrow")) as response:
        check(response.headers["x-probe-cache-hit"] == "true", "Bypass must preserve the cached result")
        check(response.headers["x-probe-cache-status"] == "hit", "Replay must report cache hit")
        cached = json.load(response)
        check(cached["query_id"] != original["query_id"] and cached["engine_id"] is None, "Cache hit must have a new identity without an engine")
    with request(f"{PROBE}{cached['cursor_url']}") as response:
        check_rows((batch.to_pylist() for batch in pa.ipc.open_stream(response)), "HTTP cache replay", cache_payload=True)


def verify_pruning():
    # Remove only the cold data object in this disposable fixture. A scan that
    # actually opens it will fail while the hot partition remains readable.
    s3 = storage()
    with s3.open_input_file(COLD_OBJECT) as source:
        cold_data = source.read()
    s3.delete_file(COLD_OBJECT)
    try:
        metadata = read_json(f"{PROBE}/v1/query", query("SELECT count(*) AS n FROM events.files"))
        check(metadata["rows"] == [{"n": 3}], "Metadata scan must succeed when a data file is missing")
        cold_scan = "SELECT id FROM events WHERE region = 'cold'"
        try:
            read_json(f"{PROBE}/v1/query", query(cold_scan))
        except HTTPError as error:
            message = error.read().decode()
            check("rows.parquet" in message, f"Cold scan failed for an unexpected reason: {message}")
        else:
            raise RuntimeError("The cold scan succeeded without its data object")
        sql = FILTERED + " AND id IN (6, 7, 8) ORDER BY id"
        result = read_json(f"{PROBE}/v1/query", query(sql))
        check(result["rows"] == [{"id": 6, "region": "hot"}, {"id": 8, "region": "hot"}],
              "The hot scan failed partition pruning or position delete handling")
    finally:
        with s3.open_output_stream(COLD_OBJECT) as target:
            target.write(cold_data)
    print("Verified partition pruning with the cold object unavailable, and verified deleted row 7 is absent")


def verify():
    wait_for(f"{PROBE}/health")
    verify_http()
    verify_flight()
    verify_subscription()
    verify_cache()
    verify_pruning()
    verify_metadata()
    limited = read_json(f"{PROBE}/v1/query", query(FILTERED + " LIMIT 1"))
    check(len(limited["rows"]) == 1 and limited["rows"][0]["region"] == "hot" and limited["rows"][0]["id"] in EXPECTED, "Pushed-down Iceberg limit returned incorrect records")
    print("Verified pushed-down Iceberg LIMIT with native batch iteration")


def verify_metadata():
    # A metadata join and a mixed data/metadata join share one pinned source table.
    for sql, expected in (
        ("SELECT count(*) AS n FROM events.refs r JOIN events.snapshots s ON r.snapshot_id = s.snapshot_id", 3),
        ("SELECT SUM(e.n) AS n FROM events.files f CROSS JOIN (SELECT count(*) AS n FROM events) e", 60_093),
        ("SELECT count(*) AS n FROM metadata_many.files", 300),
    ):
        result = read_json(f"{PROBE}/v1/query", query(sql))
        check(result["rows"] == [{"n": expected}], f"Incorrect metadata join/count: {sql}")
    sql = "SELECT content, file_path, record_count, lower_bounds, split_offsets FROM events.files ORDER BY content, file_path"
    http_result = read_json(f"{PROBE}/v1/query", query(sql))
    rows = http_result["rows"]
    check(len(rows) == 3 and rows[-1]["content"] == 1, "Wrong live data/delete file rows")
    profile = read_json(f"{PROBE}/v1/admin/queries/{http_result['query_id']}")["profile"]
    check(profile["finalized"] and "IcebergMetadataScan" in profile["physical_plan"], "Missing metadata execution profile")
    check(not profile["iceberg_scans"], "Metadata scan should not execute a Parquet scan")
    with flight.FlightClient("grpc://probe:50051") as client:
        descriptor = flight.FlightDescriptor.for_command(json.dumps(query(sql)).encode())
        info = client.get_flight_info(descriptor, flight.FlightCallOptions(timeout=30))
        reader = client.do_get(info.endpoints[0].ticket, flight.FlightCallOptions(timeout=30))
        table = reader.read_all()
        check(table.num_rows == 3 and pa.types.is_map(table.schema.field("lower_bounds").type), "Flight did not preserve typed Iceberg bounds")
        check(pa.types.is_binary(table.schema.field("lower_bounds").type.item_type), "Flight bounds must be binary")
        check(table["record_count"].to_pylist() == [row["record_count"] for row in rows], "Flight metadata disagrees with HTTP")
    socket = create_connection("ws://probe:8080/graphql", subprotocols=["graphql-transport-ws"], timeout=30)
    try:
        socket.send(json.dumps({"type": "connection_init"}))
        check(json.loads(socket.recv())["type"] == "connection_ack", "GraphQL connection did not acknowledge")
        socket.send(json.dumps({"id": "metadata", "type": "subscribe", "payload": {
            "query": 'subscription Metadata($sql: String!) { sqlBatches(catalog: "polaris", database: "smoke", sql: $sql) { rows } }',
            "variables": {"sql": sql},
        }}))
        delivered = []
        while True:
            message = json.loads(socket.recv())
            if message["type"] == "complete":
                break
            if message["type"] == "ping":
                socket.send(json.dumps({"type": "pong", "payload": message.get("payload")}))
                continue
            check(message["type"] == "next" and "errors" not in message["payload"], f"Metadata GraphQL error: {message}")
            delivered.extend(message["payload"]["data"]["sqlBatches"]["rows"])
        check(delivered == rows, "GraphQL metadata disagrees with HTTP")
    finally:
        socket.close()
    limited = read_json(f"{PROBE}/v1/query", query("SELECT file_path FROM metadata_many.files LIMIT 1"))
    profile = read_json(f"{PROBE}/v1/admin/queries/{limited['query_id']}")["profile"]
    scan_metrics = next(operator["metrics"] for operator in profile["operators"] if operator["name"] == "IcebergMetadataScan")
    check(next(metric["value"] for metric in scan_metrics if metric["name"] == "manifests_read") == 1, "Metadata LIMIT should not read the second manifest")
    with request(f"{PROBE}/v1/query", query("SELECT file_path FROM metadata_many.files", response_type="arrow")) as response:
        check(response.status == 202, "Large metadata result should be returned as a cursor")
        cursor = json.load(response)["cursor_url"]
    with request(f"{PROBE}{cursor}") as response:
        batches = list(pa.ipc.open_stream(response))
        check(sum(batch.num_rows for batch in batches) == 300, "Metadata cursor lost files")
        check(len(batches) > 1, "Metadata cursor should deliver multiple Arrow batches")
    pending = read_json(f"{PROBE}/v1/query", query("SELECT file_path FROM metadata_many.files"))
    query_id = pending["query_id"]
    read_json(f"{PROBE}/v1/admin/queries/{query_id}/cancel", {})
    wait_until(lambda: read_json(f"{PROBE}/v1/admin/queries/{query_id}")["query"]["stop_reason"] == "user_cancelled")
    try:
        with request(f"{PROBE}{pending['cursor_url']}"):
            raise RuntimeError("Cancelled metadata cursor remained redeemable")
    except HTTPError:
        pass
    print("Verified metadata-only HTTP, Flight, and GraphQL, including binary bounds")


def verify_glue():
    """Exercise the real Glue SDK catalog and S3 reads using disposable endpoints."""
    wait_for(f"{PROBE}/health")
    wait_for("http://glue:5000/")
    catalog = read_json(f"{PROBE}/v1/catalogs", {
        "name": "glue_smoke",
        "kind": "glue",
        "properties": {
            "uri": "http://glue:5000",
            "warehouse": f"s3://{BUCKET}",
            "region_name": os.environ["AWS_REGION"],
            "aws_access_key_id": os.environ["AWS_ACCESS_KEY_ID"],
            "aws_secret_access_key": os.environ["AWS_SECRET_ACCESS_KEY"],
            "s3.endpoint": "http://rustfs:9000",
            "s3.path-style-access": "true",
        },
    })
    check(catalog["name"] == "glue_smoke", "Glue catalog registration failed")
    databases = f"{PROBE}/v1/catalogs/glue_smoke/databases"
    read_json(databases, {"name": "smoke"})
    check("smoke" in read_json(databases)["databases"], "Glue namespace discovery failed")

    # Register the latest real Iceberg metadata from the existing seeded table.
    # The data still resides in RustFS and includes a V2 position delete.
    metadata = storage().get_file_info(fs.FileSelector(f"{BUCKET}/smoke/events/metadata"))
    candidates = sorted(item.path for item in metadata if item.path.endswith(".metadata.json"))
    check(bool(candidates), "Fixture did not contain Iceberg metadata")
    tables = f"{databases}/smoke/tables"
    read_json(tables, {"name": "events", "metadata_location": f"s3://{candidates[-1]}"})
    check("events" in read_json(tables)["tables"], "Glue table discovery failed")

    with request(f"{PROBE}/v1/query", {
        "catalog": "glue_smoke", "database": "smoke", "sql": FILTERED,
        "response_type": "arrow", "stream": True,
    }) as response:
        query_id = response.headers["X-Probe-Query-Id"]
        check_rows((batch.to_pylist() for batch in pa.ipc.open_stream(response)), "AWS Glue SDK / S3")
    profile = read_json(f"{PROBE}/v1/admin/queries/{query_id}")["profile"]
    scan = profile["iceberg_scans"][0]
    check(scan["catalog"] == "glue_smoke" and scan["files_selected"] == 1 and scan["files_pruned"] == 1, f"Unexpected Glue scan provenance or pruning: {scan}")
    metadata = read_json(f"{PROBE}/v1/query", {"catalog": "glue_smoke", "database": "smoke", "sql": "SELECT content, COUNT(*) AS n FROM events.files GROUP BY content ORDER BY content"})
    check(metadata["rows"] == [{"content": 0, "n": 2}, {"content": 1, "n": 1}], "Glue metadata scan returned incorrect file counts")
    print("Verified Glue catalog registration, namespace and table discovery, Iceberg S3 reads, partition pruning, and position deletes with emulated AWS services")


def prepare_outage():
    tickets = []
    with flight.FlightClient("grpc://probe:50051") as client:
        for _ in range(2):
            info = client.get_flight_info(flight.FlightDescriptor.for_command(json.dumps(query(FILTERED)).encode()), flight.FlightCallOptions(timeout=30))
            tickets.append(info.endpoints[0].ticket.ticket.decode())
    print(json.dumps(tickets))


def storage_circuit():
    catalogs = read_json(f"{PROBE}/v1/catalogs")["catalogs"]
    return next(item["storage_circuit"] for item in catalogs if item["name"] == "polaris")


def wait_until(predicate, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = predicate()
        if result:
            return result
        time.sleep(0.025)
    raise RuntimeError("Timed out waiting for storage regression condition")


def verify_outage():
    first, second = json.loads(os.environ["PROBE_SMOKE_OUTAGE_TICKETS"])
    failures = []

    def claim(ticket):
        try:
            with request(f"{PROBE}/v1/cursors/{ticket}") as response:
                response.read()
        except Exception as error:
            failures.append(error)

    def active_io_query():
        snapshot = read_json(f"{PROBE}/v1/admin")
        if snapshot["resources"]["storage"]["io_in_flight"] > 0:
            return next((item["id"] for item in snapshot["traffic"]["active"] if item["status"] == "streaming" and item["catalog"] == "polaris"), None)

    worker = threading.Thread(target=claim, args=(first,), daemon=True)
    worker.start()
    query_id = wait_until(active_io_query, timeout=2)
    read_json(f"{PROBE}/v1/admin/queries/{query_id}/cancel", method="POST")
    worker.join(timeout=5)
    check(not worker.is_alive(), "Cancelled Iceberg read held its transport open")
    wait_until(lambda: read_json(f"{PROBE}/v1/admin")["resources"]["storage"]["io_in_flight"] == 0)
    check(storage_circuit()["state"] == "closed", "Cancellation tripped the storage breaker")

    previous_failures = len(failures)
    claim(second)
    check(len(failures) > previous_failures, "Storage outage unexpectedly delivered a successful result")
    check(storage_circuit()["state"] == "open", "Storage timeout failed to open its circuit")
    try:
        read_json(f"{PROBE}/v1/query", query(FILTERED))
    except HTTPError as error:
        check(error.code == 503, f"Open storage circuit returned {error.code}")
    else:
        raise RuntimeError("Open storage circuit admitted a new query")
    result = read_json(f"{PROBE}/v1/query", {"catalog":"local", "database":"public", "sql":"SELECT 42 AS n"})
    check(result["rows"] == [{"n":42}], "Storage outage blocked healthy local queries")
    print("Verified cancellation, storage I/O permit release, open circuit rejection, and healthy catalog isolation")


def verify_recovery():
    wait_until(lambda: storage_circuit()["state"] != "open")
    def recovered():
        try:
            result = read_json(f"{PROBE}/v1/query", query(FILTERED + " AND id IN (6, 7, 8) ORDER BY id"))
        except HTTPError:
            return False
        return result.get("rows") == [{"id":6, "region":"hot"}, {"id":8, "region":"hot"}] and storage_circuit()["state"] == "closed"
    wait_until(recovered, timeout=15)
    print("Verified storage breaker recovery after RustFS resumed")


if __name__ == "__main__":
    {"bootstrap": bootstrap, "verify": verify, "verify-glue": verify_glue, "prepare-outage": prepare_outage, "verify-outage": verify_outage, "verify-recovery": verify_recovery}[sys.argv[1]]()
