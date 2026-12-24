import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";

const execute = promisify(execFile);
const image = process.argv[2] ?? "probe-ci:local";
const prefix = `probe-rabbit-smoke-${randomUUID().slice(0, 8)}`;
const broker = `${prefix}-broker`;
const probe = `${prefix}-probe`;
const requests = [];
let baseUrl;

async function docker(...args) {
  const { stdout } = await execute("docker", args, { timeout: 90_000 });
  return stdout.trim();
}

async function waitFor(check, description, timeout = 20_000) {
  const deadline = Date.now() + timeout;
  let lastError;
  do {
    try {
      if (await check()) return;
    } catch (error) {
      lastError = error;
    }
    await delay(150);
  } while (Date.now() < deadline);
  throw new Error(`Timed out waiting for ${description}`, { cause: lastError });
}

async function request(path, options = {}) {
  const response = await fetch(`${baseUrl}${path}`, {
    ...options,
    signal: options.signal ?? AbortSignal.timeout(15_000),
  });
  return { status: response.status, body: await response.text() };
}

function query(sql, signal) {
  return request("/v1/query", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ catalog: "local", database: "public", sql }),
    signal,
  });
}

function queued(sql = "SELECT 42 AS n") {
  const controller = new AbortController();
  const result = query(sql, AbortSignal.any([controller.signal, AbortSignal.timeout(90_000)]));
  // The request may fail before the test reaches its assertion.
  result.catch(() => {});
  requests.push(controller);
  return { cancel: () => controller.abort(), result };
}

async function poolDepth() {
  const reply = await request("/engines");
  assert.equal(reply.status, 200);
  return JSON.parse(reply.body).admission.queued;
}

const waitDepth = (count) => waitFor(async () => (await poolDepth()) === count, `queue depth ${count}`);

async function brokerDepth() {
  const output = await docker("exec", "--user", "rabbitmq", broker, "rabbitmqctl", "-q",
    "list_queues", "--vhost", "probe", "--no-table-headers", "name", "messages_ready", "messages_unacknowledged");
  const queue = output.match(/^amq\.gen-\S+\s+(\d+)\s+(\d+)\s*$/m);
  assert.ok(queue, `Missing admission queue: ${output}`);
  return { ready: Number(queue[1]), unacknowledged: Number(queue[2]) };
}

async function waitBrokerDepth(unacknowledged) {
  await waitFor(async () => {
    const depth = await brokerDepth();
    return depth.ready === 0 && depth.unacknowledged === unacknowledged;
  }, `${unacknowledged} live broker tickets`);
}

async function brokerReady() {
  await waitFor(async () => {
    await docker("exec", "--user", "rabbitmq", broker, "rabbitmq-diagnostics", "-q", "check_port_connectivity");
    return true;
  }, "RabbitMQ", 60_000);
}

async function cursor(sql) {
  const response = await query(sql);
  assert.equal(response.status, 202, response.body);
  const value = JSON.parse(response.body);
  assert.ok(value.cursor_url);
  return value.cursor_url;
}

async function drain(url) {
  const response = await request(url);
  assert.equal(response.status, 200, response.body);
  assert.ok(response.body.length > 0);
}

async function verifyCancellationAndFifo() {
  const holder = await cursor("SELECT n FROM generate_series(1, 100) AS t(n)");
  const head = queued("SELECT n FROM generate_series(1, 5) AS t(n)");
  await waitDepth(1);
  for (let index = 0; index < 6; index++) {
    const abandoned = queued();
    await waitDepth(2);
    await waitBrokerDepth(2);
    abandoned.cancel();
    await assert.rejects(abandoned.result);
    await waitDepth(1);
    await waitBrokerDepth(1);
  }

  const fresh = queued();
  await waitDepth(2);
  const overflow = await query("SELECT 43 AS n");
  assert.equal(overflow.status, 429, overflow.body);

  // A HEAD request must not consume the cursor holding the first engine slot.
  assert.equal((await request(holder, { method: "HEAD" })).status, 405);
  await drain(holder);
  const headResponse = await head.result;
  assert.equal(headResponse.status, 202, headResponse.body);
  await waitDepth(1);
  await drain(JSON.parse(headResponse.body).cursor_url);
  const freshResponse = await fresh.result;
  assert.equal(freshResponse.status, 200, freshResponse.body);
  assert.deepEqual(JSON.parse(freshResponse.body).rows, [{ n: 42 }]);
  await waitDepth(0);
  await waitBrokerDepth(0);
  console.log("RabbitMQ cancellation, FIFO admission, overflow, and cursor HEAD verified.");
}

async function verifyReconnect() {
  const holder = await cursor("SELECT n FROM generate_series(1, 100) AS t(n)");
  const lost = queued();
  await waitDepth(1);
  await docker("stop", "-t", "3", broker);
  const lostResponse = await lost.result;
  assert.equal(lostResponse.status, 503, lostResponse.body);
  await waitDepth(0);

  await docker("start", broker);
  await brokerReady();
  const reconnected = queued();
  await waitDepth(1);
  await drain(holder);
  const response = await reconnected.result;
  assert.equal(response.status, 200, response.body);
  await waitDepth(0);
  console.log("RabbitMQ disconnect and subsequent reconnect verified.");
}

try {
  await docker("network", "create", prefix);
  await docker("run", "-d", "--name", broker, "--network", prefix,
    "-e", "RABBITMQ_DEFAULT_USER=probe", "-e", "RABBITMQ_DEFAULT_PASS=probe-smoke",
    "-e", "RABBITMQ_DEFAULT_VHOST=probe", "rabbitmq:4.2");
  await brokerReady();
  await docker("run", "-d", "--name", probe, "--network", prefix, "-p", "127.0.0.1::8080",
    "-e", "PROBE_HTTP_ADDR=0.0.0.0:8080", "-e", "PROBE_POOL_SIZE=1",
    "-e", "PROBE_ENGINE_CONCURRENCY=1", "-e", "PROBE_ENGINE_CPU_THREADS=1",
    "-e", "PROBE_BACKEND_CPU_THRESHOLD=1", "-e", "PROBE_BACKEND_MEMORY_THRESHOLD=1",
    "-e", "PROBE_QUEUE_CAPACITY=2", "-e", "PROBE_INLINE_ROWS=2", "-e", "PROBE_CURSOR_TTL_SECONDS=120",
    "-e", "PROBE_ADMISSION_QUEUE_BACKEND=rabbitmq",
    "-e", `PROBE_RABBITMQ_URL=amqp://probe:probe-smoke@${broker}:5672/probe`, image);
  baseUrl = `http://${await docker("port", probe, "8080/tcp")}`;
  await waitFor(async () => (await request("/health")).status === 200, "Probe", 30_000);
  await verifyCancellationAndFifo();
  await verifyReconnect();
} catch (error) {
  for (const container of [probe, broker]) {
    try { console.error(await docker("logs", "--tail", "30", container)); } catch { /* Startup may have failed before creation. */ }
  }
  throw error;
} finally {
  for (const controller of requests) controller.abort();
  await docker("rm", "-f", "-v", probe, broker).catch((error) => console.warn(error.message));
  await docker("network", "rm", prefix).catch((error) => console.warn(error.message));
}
