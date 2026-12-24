import base64
import json
import os
import sys
import time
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


def check_rows(batches, protocol):
    ids = []
    batch_count = 0
    for batch in batches:
        batch_count += 1
        check(all(row["region"] == "hot" for row in batch), f"{protocol} returned the cold partition")
        ids.extend(row["id"] for row in batch)
    check(batch_count > 1, f"{protocol} did not stream multiple batches")
    check(len(ids) == len(EXPECTED) and set(ids) == EXPECTED, f"{protocol} returned incorrect IDs")
    print(f"{protocol}: {len(ids):,} rows across {batch_count} batches")


def verify_http():
    with request(f"{PROBE}/v1/query", query(FILTERED, response_type="arrow")) as response:
        check(response.status == 202, "Expected an HTTP cursor for the large scan")
        cursor = json.load(response)["cursor_url"]
    with request(f"{PROBE}{cursor}") as response:
        check_rows((batch.to_pylist() for batch in pa.ipc.open_stream(response)), "HTTP Arrow cursor")


def verify_flight():
    descriptor = flight.FlightDescriptor.for_command(json.dumps(query(FILTERED)).encode())
    options = flight.FlightCallOptions(timeout=30)
    with flight.FlightClient("grpc://probe:50051") as client:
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


def verify_pruning():
    # Remove only the cold data object in this disposable fixture. A scan that
    # actually opens it will fail while the hot partition remains readable.
    s3 = storage()
    with s3.open_input_file(COLD_OBJECT) as source:
        cold_data = source.read()
    s3.delete_file(COLD_OBJECT)
    try:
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
    verify_pruning()


if __name__ == "__main__":
    {"bootstrap": bootstrap, "verify": verify}[sys.argv[1]]()
