import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import net from "node:net";
import http2 from "node:http2";
import { setTimeout as sleep } from "node:timers/promises";
import { promisify } from "node:util";

const execute = promisify(execFile);
const image = process.argv[2] ?? "probe-ci:local";
const name = `probe-ingress-smoke-${randomUUID().slice(0, 8)}`;
async function docker(...args) {
  return (await execute("docker", args, { timeout: 30_000 })).stdout.trim();
}

let base;
const stalledSockets = [];
let stalledSession;
let flightSession;
let stalledFlightSession;
async function request(path, options = {}) {
  const response = await fetch(`${base}${path}`, { signal: AbortSignal.timeout(15_000), ...options });
  return { status: response.status, text: await response.text() };
}
function query(sql) {
  return request("/v1/query", {
    method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ catalog: "local", database: "public", sql }),
  });
}
async function waitFor(predicate, description) {
  const deadline = Date.now() + 10_000;
  do {
    try { if (await predicate()) return; } catch {}
    await sleep(25);
  } while (Date.now() < deadline);
  throw new Error(`Timed out waiting for ${description}`);
}

async function stallUpload() {
  const url = new URL(base);
  const socket = net.createConnection({host: url.hostname, port: Number(url.port)});
  stalledSockets.push(socket);
  await new Promise((resolve, reject) => { socket.once("connect", resolve); socket.once("error", reject); });
  socket.on("error", () => {});
  socket.on("data", () => {});
  socket.write(`POST /v1/query HTTP/1.1\r\nHost: ${url.host}\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{`);
}

function protoBytes(tag, data) {
  const length = [];
  let remaining = data.length;
  while (remaining >= 128) {
    length.push((remaining & 127) | 128);
    remaining >>>= 7;
  }
  length.push(remaining);
  return Buffer.concat([Buffer.from([tag, ...length]), data]);
}

function grpcFrame(data) {
  const prefix = Buffer.alloc(5);
  prefix.writeUInt32BE(data.length, 1);
  return Buffer.concat([prefix, data]);
}

try {
  await docker("run", "-d", "--name", name, "-p", "127.0.0.1::8080", "-p", "127.0.0.1::50051", "--memory", "768m", "--cpus", "2",
    "-e", "PROBE_HTTP_ADDR=0.0.0.0:8080", "-e", "PROBE_FLIGHT_ADDR=0.0.0.0:50051", "-e", "PROBE_POOL_SIZE=1", "-e", "PROBE_ENGINE_CPU_THREADS=1",
    "-e", "PROBE_ENGINE_CONCURRENCY=1", "-e", "PROBE_MAX_INGRESS_REQUESTS=2", "-e", "PROBE_MAX_CURSOR_REQUESTS=1",
    "-e", "PROBE_MAX_UI_REQUESTS=1",
    "-e", "PROBE_QUEUE_CAPACITY=4", "-e", "PROBE_INLINE_ROWS=1", "-e", "PROBE_INLINE_BYTES=5000",
    "-e", "PROBE_QUERY_HISTORY_CAPACITY=0", "-e", "PROBE_MAX_ENCODED_BYTES=5000",
    "-e", "PROBE_REQUEST_BODY_TIMEOUT_MS=4000", "-e", "PROBE_STREAM_IDLE_TIMEOUT_MS=750",
    "-e", "PROBE_MONITOR_ENDPOINTS=http://127.0.0.1:8080", "-e", "PROBE_MONITOR_INTERVAL_MS=500",
    "-e", "PROBE_MONITOR_WINDOW_MS=1500", "-e", "PROBE_MONITOR_MIN_OBSERVATIONS=3",
    "-e", "PROBE_SATURATION_POLICY=queue", "-e", "PROBE_CURSOR_TTL_SECONDS=30", "-e", "PROBE_DRAIN_TIMEOUT_MS=5000", image);
  base = `http://${await docker("port", name, "8080/tcp")}`;
  await waitFor(async () => (await request("/health")).status === 200, "Probe health");
  await Promise.all([stallUpload(), stallUpload()]);
  await sleep(100);
  await waitFor(async () => {
    const response = await query("SELECT 1 AS n");
    if (response.status !== 429) return false;
    const fleet = JSON.parse((await request("/v1/backends")).text);
    return fleet.recommendation === "ingress_bottleneck" && fleet.ensemble.mean_active_queries === 0;
  }, "ingress-only saturation classification with idle engines");
  await waitFor(async () => (await query("SELECT 1 AS n")).status === 200, "partial upload deadline releases capacity");
  for (const socket of stalledSockets) socket.destroy();
  console.log("Stalled uploads release admission capacity and never trigger compute expansion");

  stalledSession = http2.connect(base, {settings: {initialWindowSize: 0}});
  stalledSession.on("error", () => {});
  await new Promise((resolve, reject) => { stalledSession.once("remoteSettings", resolve); stalledSession.once("error", reject); });
  const staticAsset = stalledSession.request({":method":"GET", ":path":"/"});
  staticAsset.on("error", () => {});
  const assetHeaders = new Promise(resolve => staticAsset.once("response", resolve));
  staticAsset.end();
  assert.equal((await Promise.race([assetHeaders, sleep(5000).then(() => { throw new Error("Static asset response timed out"); })]))[":status"], 200);
  assert.equal((await request("/assets/another-file.js")).status, 429);
  assert.equal((await request("/engines")).status, 200);
  staticAsset.close();
  console.log("Dashboard response capacity is independent of administrative requests");
  const stalledResponses = Array.from({length: 2}, () => {
    const stream = stalledSession.request({":method":"POST",":path":"/v1/query","content-type":"application/json"});
    stream.on("error", () => {});
    const headers = new Promise(resolve => stream.once("response", resolve));
    stream.end(JSON.stringify({catalog:"local",database:"public",sql:"SELECT repeat('x', 2500) AS n"}));
    return headers;
  });
  const headers = await Promise.race([Promise.all(stalledResponses), sleep(5000).then(() => { throw new Error("HTTP/2 response headers timed out"); })]);
  for (const responseHeaders of headers) assert.equal(responseHeaders[":status"], 200);
  await waitFor(async () => {
    const snapshot = JSON.parse((await request("/v1/admin")).text);
    return snapshot.result_memory.reserved_bytes === 0 && snapshot.engines[0].active_queries === 0 && (await query("SELECT 1 AS n")).status === 200;
  }, "HTTP/2 zero-window delivery releases reserved bytes and ingress capacity");
  stalledSession.destroy();
  stalledSession = undefined;
  console.log("HTTP/2 result watchdog releases unpolled responses with zero flow-control credit");

  const wide = `SELECT n AS "${"a".repeat(5500)}" FROM generate_series(1, 10000) AS t(n)`;
  assert.equal((await query(wide)).status, 413);
  const gql = (sql, fields) => request("/graphql", {method: "POST", headers: {"content-type":"application/json"}, body: JSON.stringify({query:`query Q($sql:String!) { sql(catalog:"local",database:"public",sql:$sql){ ${fields} } }`,variables:{sql}})});
  await waitFor(async () => JSON.parse((await request("/v1/admin")).text).engines[0].active_queries === 0, "HTTP provisional cursor release");
  assert.equal((await gql(wide, "cursorUrl columns { name }")).status, 413);
  await waitFor(async () => JSON.parse((await request("/v1/admin")).text).engines[0].active_queries === 0, "GraphQL provisional cursor release");
  const omitted = await gql("SELECT n FROM generate_series(1, 10000) AS t(n)", "rows");
  assert.ok(JSON.parse(omitted.text).errors.length);
  await waitFor(async () => { const snapshot = JSON.parse((await request("/v1/admin")).text); return snapshot.pending_cursors === 0 && snapshot.engines[0].active_queries === 0; }, "omitted ticket releases cursor");
  console.log("Oversized or unselected cursor publications roll back across HTTP and GraphQL");

  // A native gRPC CMD descriptor can exceed the same encoded response limit.
  const flightBase = `http://${await docker("port", name, "50051/tcp")}`;
  flightSession = http2.connect(flightBase);
  flightSession.on("error", () => {});
  await new Promise((resolve, reject) => { flightSession.once("remoteSettings", resolve); flightSession.once("error", reject); });
  const descriptor = Buffer.concat([Buffer.from([8, 2]), protoBytes(0x12, Buffer.from(JSON.stringify({catalog:"local", database:"public", sql:wide})))]);
  const info = flightSession.request({":method":"POST", ":path":"/arrow.flight.protocol.FlightService/GetFlightInfo", "content-type":"application/grpc", te:"trailers"});
  let grpcStatus;
  info.on("response", headers => { grpcStatus = headers["grpc-status"] ?? grpcStatus; });
  info.on("trailers", headers => { grpcStatus = headers["grpc-status"] ?? grpcStatus; });
  info.on("data", () => {});
  const infoFinished = new Promise((resolve, reject) => { info.once("end", resolve); info.once("error", reject); });
  info.end(grpcFrame(descriptor));
  await Promise.race([infoFinished, sleep(5000).then(() => { throw new Error("FlightInfo response timed out"); })]);
  assert.equal(String(grpcStatus), "8");
  flightSession.destroy();
  flightSession = undefined;
  await waitFor(async () => { const snapshot = JSON.parse((await request("/v1/admin")).text); return snapshot.pending_cursors === 0 && snapshot.engines[0].active_queries === 0; }, "oversized FlightInfo releases its cursor");

  const flightPreview = await query("SELECT n FROM generate_series(1, 1000000) AS t(n)");
  assert.equal(flightPreview.status, 202);
  const ticket = JSON.parse(flightPreview.text).flight_ticket;
  stalledFlightSession = http2.connect(flightBase, {settings: {initialWindowSize: 0}});
  stalledFlightSession.on("error", () => {});
  await new Promise((resolve, reject) => { stalledFlightSession.once("remoteSettings", resolve); stalledFlightSession.once("error", reject); });
  const get = stalledFlightSession.request({":method":"POST", ":path":"/arrow.flight.protocol.FlightService/DoGet", "content-type":"application/grpc", te:"trailers"});
  get.on("error", () => {});
  get.end(grpcFrame(protoBytes(0x0a, Buffer.from(ticket))));
  await waitFor(async () => {
    const snapshot = JSON.parse((await request("/v1/admin")).text);
    return snapshot.pending_cursors === 0 && snapshot.engines[0].active_queries === 0 && snapshot.result_memory.reserved_bytes === 0 && stalledFlightSession.destroyed;
  }, "Flight zero-window flow control releases cursor capacity and result bytes");
  stalledFlightSession.destroy();
  stalledFlightSession = undefined;
  console.log("Flight metadata publication and zero-window delivery also release their resources");

  const initial = await query("SELECT n FROM generate_series(1, 10) AS t(n)");
  assert.equal(initial.status, 202);
  const cursor = JSON.parse(initial.text).cursor_url;
  const pending = [query("SELECT 1 AS n"), query("SELECT 2 AS n")];
  for (const promise of pending) promise.catch(() => {});
  await waitFor(async () => {
    const result = await request("/v1/admin");
    return result.status === 200 && JSON.parse(result.text).admission.queued === 2;
  }, "all submission permits held by queued queries");
  const beforeRejection = JSON.parse((await request("/engines")).text).workload.counters;
  assert.equal((await query("SELECT 3 AS n")).status, 429);
  const afterRejection = JSON.parse((await request("/engines")).text).workload.counters;
  assert.equal(afterRejection.submitted - beforeRejection.submitted, 1);
  assert.equal(afterRejection.capacity_rejected - beforeRejection.capacity_rejected, 1);
  assert.equal(afterRejection.ingress_query_rejected - beforeRejection.ingress_query_rejected, 1);
  const result = await request(cursor);
  assert.equal(result.status, 200);
  assert.equal(result.text.trim().split("\n").length, 10);
  for (const response of await Promise.all(pending)) assert.equal(response.status, 200);
  console.log("Cursor redemption and admin telemetry remain available under full submission pressure");

  const beforeEncoding = JSON.parse((await request("/v1/admin")).text).traffic;
  const column = "a".repeat(2950);
  const oversized = await query(`SELECT 1 AS "${column}"`);
  assert.equal(oversized.status, 202, oversized.text.slice(0, 100));
  const promoted = await request(JSON.parse(oversized.text).cursor_url);
  assert.equal(promoted.status, 200);
  assert.equal(JSON.parse(promoted.text)[column], 1);
  const afterEncoding = JSON.parse((await request("/v1/admin")).text).traffic;
  const http = (traffic) => traffic.delivery.find(({ channel }) => channel === "http");
  assert.equal(afterEncoding.completed - beforeEncoding.completed, 1);
  assert.equal(http(afterEncoding).completed - http(beforeEncoding).completed, 1);
  assert.equal(http(afterEncoding).interrupted - http(beforeEncoding).interrupted, 0);
  const chunked = await query("SELECT n FROM generate_series(1, 5000) AS t(n)");
  assert.equal(chunked.status, 202);
  const streamed = await request(JSON.parse(chunked.text).cursor_url);
  assert.equal(streamed.status, 200);
  const values = streamed.text.trim().split("\n").map(line => JSON.parse(line).n);
  assert.deepEqual(values, Array.from({length: 5000}, (_, index) => index + 1));
  console.log("Envelope overflow promotes the same query to a cursor and oversized batches stream in fitting chunks");

  const dictionarySql = "SELECT arrow_cast(concat('key', CAST(n AS VARCHAR)), 'Dictionary(Int32, Utf8)') AS d FROM generate_series(1,5000) AS t(n)";
  const dictionaryPreview = await query(dictionarySql);
  assert.equal(dictionaryPreview.status, 202);
  const dictionary = await fetch(`${base}${JSON.parse(dictionaryPreview.text).cursor_url.replace("format=ndjson", "format=arrow")}`);
  assert.equal(dictionary.status, 200);
  assert.ok((await dictionary.arrayBuffer()).byteLength > 5000);
  const dictionaryFlight = await query(dictionarySql);
  assert.equal(dictionaryFlight.status, 202);
  flightSession = http2.connect(flightBase);
  flightSession.on("error", () => {});
  const dictionaryGet = flightSession.request({":method":"POST", ":path":"/arrow.flight.protocol.FlightService/DoGet", "content-type":"application/grpc", te:"trailers"});
  let dictionaryStatus;
  let dictionaryBytes = 0;
  dictionaryGet.on("response", headers => { dictionaryStatus = headers["grpc-status"] ?? dictionaryStatus; });
  dictionaryGet.on("trailers", headers => { dictionaryStatus = headers["grpc-status"] ?? dictionaryStatus; });
  dictionaryGet.on("data", bytes => { dictionaryBytes += bytes.length; });
  const dictionaryFinished = new Promise((resolve, reject) => { dictionaryGet.once("end", resolve); dictionaryGet.once("error", reject); });
  dictionaryGet.end(grpcFrame(protoBytes(0x0a, Buffer.from(JSON.parse(dictionaryFlight.text).flight_ticket))));
  await Promise.race([dictionaryFinished, sleep(15_000).then(() => { throw new Error("Dictionary Flight result timed out"); })]);
  assert.equal(String(dictionaryStatus), "0");
  assert.ok(dictionaryBytes > 5000);
  flightSession.destroy();
  flightSession = undefined;
  console.log("Oversized dictionary-backed Arrow batches complete on HTTP and Flight");

  const preview = await query(`SELECT repeat('"', 3900) AS s`);
  assert.equal(preview.status, 202, preview.text.slice(0, 200));
  const drainCursor = JSON.parse(preview.text).cursor_url;
  const queryId = JSON.parse(preview.text).query_id;
  await waitFor(async () => {
    const snapshot = JSON.parse((await request("/v1/admin")).text);
    return snapshot.pending_cursors === 1 && snapshot.engines[0].active_queries === 0;
  }, "completed execution with an unclaimed result cursor");
  const detail = await request(`/v1/admin/queries/${queryId}`);
  assert.equal(detail.status, 200);
  assert.equal(JSON.parse(detail.text).query.status, "completed");
  assert.equal(JSON.parse(detail.text).query.delivery_status, "awaiting_cursor");
  await docker("kill", "--signal", "TERM", name);
  await waitFor(async () => (await request("/health")).status === 503, "draining readiness");
  const delivered = await fetch(`${base}${drainCursor.replace("format=ndjson", "format=arrow")}`);
  assert.equal(delivered.status, 200);
  assert.ok((await delivered.arrayBuffer()).byteLength > 3900);
  assert.equal(await docker("wait", name), "0");
  console.log("Graceful shutdown preserves a pending result after execution has finished");
} finally {
  for (const socket of stalledSockets) socket.destroy();
  stalledSession?.destroy();
  flightSession?.destroy();
  stalledFlightSession?.destroy();
  await docker("rm", "-f", name).catch(() => {});
}
