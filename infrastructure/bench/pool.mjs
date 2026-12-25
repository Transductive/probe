import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { promisify } from "node:util";

const exec = promisify(execFile);
const project = `probe-pool-bench-${randomUUID().slice(0, 8)}`;
const fixture = fileURLToPath(new URL("../smoke/compose.yaml", import.meta.url));
const catalogs = fileURLToPath(new URL("../smoke/catalogs.json", import.meta.url));
const image = process.argv[2] ?? process.env.PROBE_BENCH_IMAGE ?? "probe-probe";
const engines = (process.env.PROBE_BENCH_ENGINES ?? "1,2,3,4").split(",").map(Number);
const concurrency = Number(process.env.PROBE_BENCH_CONCURRENCY ?? 8);
const seconds = Number(process.env.PROBE_BENCH_SECONDS ?? 10);
const warmupSeconds = Number(process.env.PROBE_BENCH_WARMUP_SECONDS ?? 2);
const cpus = Number(process.env.PROBE_BENCH_CPUS ?? 6);
const memory = process.env.PROBE_BENCH_MEMORY ?? "4g";
const threads = Number(process.env.PROBE_BENCH_ENGINE_THREADS ?? 2);
const sql = process.env.PROBE_BENCH_SQL ?? "SELECT id, region FROM events WHERE region = 'hot'";

if (![...engines, concurrency, seconds, threads].every((n) => Number.isInteger(n) && n > 0)
  || !Number.isFinite(cpus) || cpus <= 0 || !Number.isFinite(warmupSeconds) || warmupSeconds < 0) {
  throw new Error("Invalid benchmark engine counts, concurrency, duration, warmup, or CPU budget");
}

async function docker(...args) {
  const { stdout } = await exec("docker", args, { timeout: 600_000, maxBuffer: 4 * 1024 * 1024 });
  return stdout.trim();
}

const compose = (...args) => docker("compose", "-p", project, "-f", fixture, ...args);

async function ready(url) {
  const deadline = Date.now() + 45_000;
  while (Date.now() < deadline) {
    try {
      const response = await fetch(`${url}/health`, { signal: AbortSignal.timeout(2000) });
      if (response.ok) return;
    } catch { /* Wait for initialization. */ }
    await delay(250);
  }
  throw new Error("Probe did not become ready");
}

function percentile(values, p) {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return Number(sorted[Math.max(0, Math.ceil(sorted.length * p) - 1)].toFixed(2));
}

function rounded(value) { return Number(value.toFixed(2)); }

async function sampleResources(url) {
  const response = await fetch(`${url}/engines`, { signal: AbortSignal.timeout(3000) });
  if (!response.ok) return null;
  const pool = await response.json();
  const cpu = pool.resources?.cpu_constraints?.find((constraint) => constraint.scope === "cgroup") ?? pool.resources?.cpu;
  return {
    cpu: cpu?.used_cores ?? null,
    cpu_scope: cpu?.scope ?? null,
    memory: pool.resources?.memory?.pressure_bytes ?? null,
    memory_scope: pool.resources?.memory?.scope ?? null,
    container_memory: pool.resources?.cgroup?.current_bytes ?? null,
    container_memory_limit: pool.resources?.cgroup?.limit_bytes ?? null,
    rss: pool.resources?.process?.rss_bytes ?? null,
    spill: pool.resources?.storage?.spill_bytes ?? null,
    queued: pool.admission.queued,
    active: pool.engines.reduce((sum, engine) => sum + engine.active_queries, 0),
  };
}

async function window(url, duration, measure) {
  const latency = [];
  const firstByte = [];
  const failures = {};
  const failureReasons = {};
  const samples = [];
  let transferred = 0;
  let finished = false;
  const start = performance.now();
  const deadline = start + duration * 1000;

  async function worker(id) {
    while (performance.now() < deadline) {
      const initiated = performance.now();
      let status = "transport_error";
      try {
        const response = await fetch(`${url}/v1/query`, {
          method: "POST",
          headers: { "content-type": "application/json", "x-probe-client-id": `bench-${id}` },
          body: JSON.stringify({ catalog: "polaris", database: "smoke", sql, response_type: "ndjson", stream: true }),
          signal: AbortSignal.timeout(90_000),
        });
        status = String(response.status);
        if (!response.ok) {
          const message = (await response.text()).slice(0, 256);
          failures[status] = (failures[status] ?? 0) + 1;
          const reason = `${status}: ${message}`;
          failureReasons[reason] = (failureReasons[reason] ?? 0) + 1;
          continue;
        }
        let total = 0;
        let first = null;
        for await (const chunk of response.body) {
          if (first === null) first = performance.now() - initiated;
          total += chunk.byteLength;
        }
        transferred += total;
        latency.push(performance.now() - initiated);
        firstByte.push(first ?? performance.now() - initiated);
      } catch (error) {
        const reason = status === "200" ? "interrupted_stream" : status;
        failures[reason] = (failures[reason] ?? 0) + 1;
        const message = `${reason}: ${String(error?.message ?? error).slice(0, 256)}`;
        failureReasons[message] = (failureReasons[message] ?? 0) + 1;
      }
    }
  }

  async function monitor() {
    while (!finished) {
      try {
        const sample = await sampleResources(url);
        if (sample) samples.push(sample);
      } catch { /* Record only successful telemetry observations. */ }
      await delay(250);
    }
  }

  const monitoring = measure ? monitor() : Promise.resolve();
  try {
    await Promise.all(Array.from({ length: concurrency }, (_, index) => worker(index)));
  } finally {
    finished = true;
  }
  const elapsed = (performance.now() - start) / 1000;
  await monitoring;
  const average = (key) => {
    const values = samples.map((sample) => sample[key]).filter((value) => value !== null);
    return values.length ? rounded(values.reduce((sum, value) => sum + value, 0) / values.length) : null;
  };
  const peak = (key) => {
    const values = samples.map((sample) => sample[key]).filter((value) => value !== null);
    return values.length ? Math.max(...values) : null;
  };
  const scopes = (key) => [...new Set(samples.map((sample) => sample[key]).filter((value) => value !== null))];
  return {
    elapsed_seconds: rounded(elapsed), completed: latency.length, failures, failure_reasons: failureReasons,
    queries_per_second: rounded(latency.length / elapsed),
    output_mib_per_second: rounded(transferred / 1024 ** 2 / elapsed),
    latency_ms: { p50: percentile(latency, 0.5), p95: percentile(latency, 0.95), p99: percentile(latency, 0.99) },
    first_byte_ms: { p50: percentile(firstByte, 0.5), p95: percentile(firstByte, 0.95) },
    resource_samples: samples.length, mean_cpu_cores: average("cpu"), cpu_scopes: scopes("cpu_scope"),
    peak_memory_pressure_bytes: peak("memory"), memory_pressure_scopes: scopes("memory_scope"),
    peak_container_memory_bytes: peak("container_memory"), measured_container_memory_limit_bytes: peak("container_memory_limit"),
    peak_rss_bytes: peak("rss"), peak_spill_bytes: peak("spill"), peak_queue_depth: peak("queued"), peak_active: peak("active"),
  };
}

const results = [];
try {
  if (process.env.PROBE_BENCH_SKIP_FIXTURE_BUILD !== "1") await compose("build", "bootstrap", "seed");
  await compose("up", "-d", "--no-build", "seed");
  await compose("wait", "seed");
  for (const count of engines) {
    const name = `${project}-engines-${count}`;
    try {
      await docker("run", "-d", "--name", name, "--network", `${project}_default`,
        "--cpus", String(cpus), "--memory", memory, "-p", "127.0.0.1::8080",
        "--mount", `type=bind,source=${catalogs},target=/etc/probe/catalogs.json,readonly`,
        "-e", "PROBE_CATALOG_CONFIG=/etc/probe/catalogs.json", "-e", "PROBE_HTTP_ADDR=0.0.0.0:8080",
        "-e", `PROBE_POOL_SIZE=${count}`, "-e", `PROBE_ENGINE_CPU_THREADS=${threads}`, image);
      const url = `http://${await docker("port", name, "8080/tcp")}`;
      await ready(url);
      if (warmupSeconds) await window(url, warmupSeconds, false);
      const measured = { engines: count, ...await window(url, seconds, true) };
      results.push(measured);
      console.log(`${count} engines: ${measured.queries_per_second} queries/s, p95 ${measured.latency_ms.p95} ms, ${JSON.stringify(measured.failures)} failures`);
    } catch (error) {
      try { console.error(await docker("logs", "--tail", "40", name)); } catch { /* Container not started. */ }
      throw error;
    } finally {
      await docker("rm", "-f", "-v", name).catch((error) => console.warn(error.message));
    }
  }
  const report = { image, image_id: await docker("image", "inspect", "--format", "{{.Id}}", image), catalog: "polaris", database: "smoke", sql, container_cpus: cpus, container_memory: memory, threads_per_engine: threads, concurrency, duration_seconds: seconds, warmup_seconds: warmupSeconds, results };
  console.table(results.map((row) => ({ engines: row.engines, queries_per_second: row.queries_per_second, p95_ms: row.latency_ms.p95, cpu_cores: row.mean_cpu_cores, queue_peak: row.peak_queue_depth, container_memory_mib: row.peak_container_memory_bytes === null ? null : rounded(row.peak_container_memory_bytes / 1024 ** 2), rss_mib: row.peak_rss_bytes === null ? null : rounded(row.peak_rss_bytes / 1024 ** 2) })));
  if (process.env.PROBE_BENCH_OUTPUT) await writeFile(process.env.PROBE_BENCH_OUTPUT, JSON.stringify(report, null, 2));
  else console.log(JSON.stringify(report, null, 2));
} finally {
  await compose("down", "--volumes", "--remove-orphans");
}
