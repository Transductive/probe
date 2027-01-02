import {
  Activity,
  ArrowDownToLine,
  ArrowLeftRight,
  Braces,
  CheckCircle2,
  CircleDot,
  Cpu,
  Database,
  GitBranch,
  Globe,
  HardDrive,
  Info,
  Layers3,
  MemoryStick,
  Server,
} from "lucide-react";
import type { CSSProperties } from "react";
import { isQueryActive } from "./types";
import type {
  AdminSnapshot,
  Engine,
  ObservedFlowEvent,
  QueryActivity,
} from "./types";
import "./queryFlow.css";

export const transports = [
  {
    id: "http",
    title: "HTTP / SQL",
    icon: Globe,
    formats: "JSON · NDJSON · Arrow IPC",
  },
  { id: "graphql", title: "GraphQL", icon: Braces, formats: "JSON" },
  {
    id: "graphql_subscription",
    title: "Subscriptions",
    icon: Activity,
    formats: "JSON batches",
  },
  {
    id: "flight",
    title: "Arrow Flight",
    icon: ArrowLeftRight,
    formats: "gRPC · Arrow",
  },
] as const;

export const activeStatuses = [
  "received",
  "queued",
  "planning",
  "streaming",
  "awaiting_cursor",
];
const format = new Intl.NumberFormat("en-US");
const compact = new Intl.NumberFormat("en-US", {
  notation: "compact",
  maximumFractionDigits: 1,
});
export const formatEnumLabel = (value: string) =>
  value
    .split("_")
    .map((word, index) =>
      index > 0 && word === "with" ? word : word.charAt(0).toUpperCase() + word.slice(1),
    )
    .join(" ");
const percent = (value: number | null) =>
  value === null
    ? "—"
    : `${(value * 100).toFixed(value < 0.01 && value > 0 ? 1 : 0)}%`;
const resourceBytes = (value: number | null | undefined) => {
  if (value == null) return "—";
  if (value === 0) return "0 B";
  const units = ["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
  const unit = Math.min(units.length - 1, Math.max(0, Math.floor(Math.log(value) / Math.log(1024))));
  const amount = value / 1024 ** unit;
  return `${amount.toFixed(unit > 0 && amount < 10 ? 1 : 0)} ${units[unit]}`;
};
const resourceLimit = (value: number) => value >= 2 ** 64 ? "Unlimited" : resourceBytes(value);
export const engineName = (id: number) =>
  `Engine ${String(id + 1).padStart(2, "0")}`;
const belongsToEngine = (activity: QueryActivity, engine: Engine) =>
  activity.engine_uuid ? activity.engine_uuid === engine.uuid : activity.engine_id === engine.id;
export const baseTransport = (id: string) => id.replace(/_schema$/, "");
export const transportName = (id: string) => {
  const name = transports.find((transport) => transport.id === baseTransport(id))?.title ?? id;
  return id.endsWith("_schema") ? `${name} · Schema Only` : name;
};
const PULSE_MS = 3800;

export function eventLabel(event: ObservedFlowEvent) {
  if (event.kind === "batch")
    return `${format.format(event.batches)} Batch${event.batches === 1 ? "" : "es"} Produced`;
  if (event.kind === "delivery")
    return `${transportName(event.channel)} Output`;
  if (event.query.delivery_status === "interrupted" || event.query.delivery_status === "abandoned")
    return `Delivery ${formatEnumLabel(event.query.delivery_status)}`;
  if (event.query.status === "completed" && event.query.delivery_status && event.query.delivery_status !== "not_started")
    return event.query.delivery_status === "completed" ? "Delivery Completed" : `Execution Completed · Delivery ${formatEnumLabel(event.query.delivery_status)}`;
  if (event.query.status === "planning") return "Assigned";
  if (event.query.status === "awaiting_cursor") return "Cursor Pending";
  return formatEnumLabel(event.query.status);
}

function distinctQueries(
  events: ObservedFlowEvent[],
  predicate: (event: ObservedFlowEvent) => boolean,
) {
  const seen = new Set<string>();
  return events
    .filter((event) => {
      if (!predicate(event) || seen.has(event.query.id)) return false;
      seen.add(event.query.id);
      return true;
    })
    .slice(0, 3);
}

function QueryTile({
  query,
  onInspect,
  className = "",
  style,
}: {
  query: QueryActivity;
  onInspect: (id: string) => void;
  className?: string;
  style?: CSSProperties;
}) {
  return (
    <button
      type="button"
      className={`tree-query-tile ${className}`}
      style={style}
      data-query-id={query.id}
      title={`Inspect ${query.id} · ${formatEnumLabel(query.status)}`}
      aria-label={`Inspect Query ${query.id}`}
      onClick={() => onInspect(query.id)}
      onContextMenu={(event) => {
        event.preventDefault();
        onInspect(query.id);
      }}
    >
      <span className="tree-tile-dot" />
      {query.id.slice(0, 8)}
    </button>
  );
}

function eventTone(event: ObservedFlowEvent) {
  if (event.query.delivery_status === "interrupted" || event.query.delivery_status === "abandoned")
    return "error";
  if (event.kind === "delivery" || event.query.status === "completed")
    return "success";
  if (
    event.kind === "state" &&
    ["failed", "rejected", "cancelled"].includes(event.query.status)
  )
    return "error";
  if (
    event.kind === "state" &&
    ["queued", "awaiting_cursor"].includes(event.query.status)
  )
    return "waiting";
  return "activity";
}

function Utilization({
  label,
  value,
  threshold,
  details,
}: {
  label: string;
  value: number | null;
  threshold: number;
  details?: string;
}) {
  return (
    <div className="utilization">
      <div className="util-label">
        <span>{label}</span>
        <strong>{percent(value)}</strong>
      </div>
      <div className="meter">
        <i
          className={value !== null && value >= threshold ? "warning" : ""}
          style={{
            width: `${Math.max(0, Math.min(100, (value || 0) * 100))}%`,
          }}
        />
        <b style={{ left: `${threshold * 100}%` }} />
      </div>
      {details && <small>{details}</small>}
    </div>
  );
}

function ResourceReading({ label, value, title }: { label: string; value: string; title?: string }) {
  return (
    <div className="resource-reading" title={title}>
      <dt>{label}</dt>
      <dd>{value}</dd>
    </div>
  );
}

function EngineStorage({ engine }: { engine: Engine }) {
  const storage = engine.storage;
  return (
    <section className="engine-storage" aria-label={`${engineName(engine.id)} Memory and Disk`}>
      <div className="resource-section-title"><MemoryStick size={13} /> Engine Memory &amp; Caches</div>
      <dl className="engine-resource-readings">
        <ResourceReading label="Result Buffers" value={resourceBytes(engine.buffered_result_bytes)} />
        {storage?.io_limit ? <ResourceReading label="Storage I/O" value={`${storage.io_in_flight ?? 0} / ${storage.io_limit}`} /> : null}
        {storage?.io_waiting !== undefined && <ResourceReading label="Storage I/O Waiting" value={format.format(storage.io_waiting)} />}
        {storage && ([
          ["File Metadata", storage.metadata_cache],
          ["Statistics", storage.statistics_cache],
          ["File Listings", storage.file_list_cache],
        ] as const).map(([label, cache]) => (
          <ResourceReading key={label} label={label}
            value={cache.limit_bytes ? `${resourceBytes(cache.bytes)} / ${resourceLimit(cache.limit_bytes)}` : resourceBytes(cache.bytes)}
            title={`${format.format(cache.entries)} cached entries; ${cache.limit_bytes ? `${resourceLimit(cache.limit_bytes)} limit` : "No advertised cache limit"}`} />
        ))}
      </dl>
      <div className="engine-spill">
        <div className="resource-section-title"><HardDrive size={13} /> DataFusion Spill Disk</div>
        {storage ? (
          <>
            <dl className="engine-resource-readings">
              <ResourceReading label="Used / Limit" value={storage.spilling_enabled ? `${resourceBytes(storage.spill_bytes)} / ${resourceLimit(storage.spill_limit_bytes)}` : "Disabled"} />
              <ResourceReading label="Active Spill Files" value={format.format(storage.spill_files)} />
            </dl>
            {storage.spilling_enabled && storage.spill_limit_bytes > 0 && storage.spill_limit_bytes < 2 ** 64 && (
              <div className="resource-meter" role="meter" aria-label="Spill Disk Used" aria-valuemin={0} aria-valuemax={100} aria-valuenow={Math.min(100, storage.spill_bytes / storage.spill_limit_bytes * 100)}>
                <i style={{ width: `${Math.min(100, storage.spill_bytes / storage.spill_limit_bytes * 100)}%` }} />
              </div>
            )}
          </>
        ) : <span className="resource-unavailable">Storage Telemetry Unavailable</span>}
      </div>
    </section>
  );
}

function EngineCard({
  engine,
  snapshot,
  pulse,
  latest,
  onInspect,
}: {
  engine: Engine;
  snapshot: AdminSnapshot;
  pulse?: ObservedFlowEvent;
  latest?: ObservedFlowEvent;
  onInspect: (id: string) => void;
}) {
  const live = engine.active_queries > 0;
  const sampling = snapshot.admission.enabled && engine.awaiting_cpu_sample;
  const backendBlocked = snapshot.admission.enabled && snapshot.resources?.saturated;
  const activeQueries = (
    snapshot.traffic.active ?? snapshot.traffic.recent
  ).filter(
    (query) =>
      belongsToEngine(query, engine) && activeStatuses.includes(query.status),
  );
  return (
    <article
      className={`engine-card tree-engine ${live ? "engine-active" : ""} ${engine.saturated ? "engine-saturated" : ""} ${pulse ? "tree-pulse" : ""}`}
      data-engine-id={engine.id}
      data-engine-uuid={engine.uuid}
      data-flow-active={!!pulse}
    >
      <div className="engine-top">
        <div className="engine-icon">
          <Cpu size={19} />
        </div>
        <div>
          <h3>{engineName(engine.id)}</h3>
          <span className="mono small muted" title={engine.uuid}>
            DataFusion · {engine.cpu_threads} workers · {engine.uuid?.slice(0, 8)}
          </span>
        </div>
        <span
          className={`tag ${engine.saturated || sampling || backendBlocked ? "amber" : live ? "teal" : ""}`}
        >
          <i />
          {backendBlocked ? "Pool Blocked" : engine.saturated ? "Saturated" : sampling ? "Sampling CPU" : live ? "Active" : "Ready"}
        </span>
      </div>
      <div className="engine-meters">
        <Utilization
          label="CPU"
          value={engine.cpu_utilization}
          threshold={snapshot.admission.cpu_threshold}
        />
        <Utilization
          label="Reserved"
          value={engine.memory_utilization}
          threshold={snapshot.admission.memory_threshold}
          details={`${resourceBytes(engine.memory_reserved_bytes)} / ${resourceBytes(engine.memory_limit_bytes)}`}
        />
      </div>
      <div className="engine-footer">
        <span>
          <b>{engine.active_queries}</b> /{" "}
          {snapshot.admission.concurrency_per_engine} query limit
        </span>
        <span>
          <b>{format.format(engine.total_queries)}</b> admitted
        </span>
      </div>
      {engine.saturation_reasons.length > 0 && (
        <div className="saturation-note">
          Pressure: {engine.saturation_reasons.map(
            (reason) => reason === "cpu" ? "CPU" : reason === "concurrency" ? "Query Limit" : formatEnumLabel(reason),
          ).join(", ")}
        </div>
      )}
      <div className={`tree-engine-event ${pulse ? "accent" : "muted"}`}>
        {activeQueries.length ? (
          <div className="tree-tile-row">
            {activeQueries.map((query) => (
              <QueryTile key={query.id} query={query} onInspect={onInspect} />
            ))}
          </div>
        ) : latest ? (
          <>
            <QueryTile query={latest.query} onInspect={onInspect} />
            <span>{eventLabel(latest)}</span>
          </>
        ) : (
          <span>Awaiting Activity</span>
        )}
      </div>
    </article>
  );
}

function PoolResources({ snapshot }: { snapshot: AdminSnapshot }) {
  const resources = snapshot.resources;
  if (!resources) return <div className="pool-resource-unavailable">Shared Pool Telemetry Unavailable</div>;
  const { cpu, memory, process, cgroup, storage } = resources;
  const memoryViews = [
    ["Rust Heap Live", process.rust_heap_live_bytes],
    ["Process RSS", process.rss_bytes],
    ["Anonymous RSS", process.anonymous_rss_bytes],
    ["File-Mapped RSS", process.file_rss_bytes],
    ["Shared RSS", process.shared_rss_bytes],
    ["Container Memory", cgroup?.current_bytes],
    ["OS File Cache", cgroup?.file_cache_bytes],
    ["Process Swap", process.swap_bytes],
  ] as const;
  const cacheBytes = storage.metadata_cache.bytes + storage.statistics_cache.bytes + storage.file_list_cache.bytes;
  const cacheLimit = storage.metadata_cache.limit_bytes + storage.statistics_cache.limit_bytes + storage.file_list_cache.limit_bytes;
  return (
    <section className="pool-resources" aria-label="Shared Pool Resources">
      <div className="pool-resource-pane">
        <div className="resource-section-title"><Cpu size={14} /> Backend Capacity</div>
        <div className="pool-resource-meters">
          <Utilization label="Aggregate CPU" value={cpu?.utilization ?? null} threshold={resources.cpu_threshold}
            details={cpu ? `${cpu.used_cores.toFixed(2)} / ${cpu.limit_cores.toFixed(2)} cores · ${formatEnumLabel(cpu.scope)}` : "Awaiting Sample"} />
          <Utilization label="Memory Pressure" value={memory?.utilization ?? null} threshold={resources.memory_threshold}
            details={memory ? `${resourceBytes(memory.pressure_bytes)} / ${resourceBytes(memory.limit_bytes)} · ${formatEnumLabel(memory.scope)}` : "Unavailable"} />
        </div>
        <span className={`tag ${snapshot.admission.enabled && resources.saturated ? "amber" : "teal"}`}>
          {!snapshot.admission.enabled ? "Bypassed" : resources.saturated ? "Admission Blocked" : "Headroom Available"}
        </span>
      </div>
      <div className="pool-resource-pane pool-memory-pane">
        <div className="resource-section-title"><MemoryStick size={14} /> Shared Process &amp; OS Memory <Info size={12} className="resource-info" aria-label="Memory views overlap. The Rust heap, mapped pages, caches and reservations have different accounting and should not be added together." /></div>
        <dl className="pool-memory-details">
          {memoryViews.map(([label, value]) => <ResourceReading key={label} label={label} value={resourceBytes(value)} />)}
          {snapshot.query_cache?.enabled && <>
            <ResourceReading label="Query Cache Memory" value={`${resourceBytes(snapshot.query_cache.memory_bytes)} / ${resourceLimit(snapshot.query_cache.memory_limit_bytes)}`} />
            <ResourceReading label="Query Cache Disk Limit" value={snapshot.query_cache.disk_limit_bytes ? resourceLimit(snapshot.query_cache.disk_limit_bytes) : "Disabled"} />
            <ResourceReading label="Query Cache Hits / Misses" value={`${format.format(snapshot.query_cache.hits)} / ${format.format(snapshot.query_cache.misses)}`} />
            <ResourceReading label="Cached Queries / Batches" value={`${format.format(snapshot.query_cache.tracked_entries)} / ${format.format(snapshot.query_cache.tracked_batches ?? 0)}`} />
          </>}
        </dl>
        <div className="resource-note" title="Rust heap reports live allocator requests. RSS, mapped pages and the OS file cache are measured using different accounting; exact off-heap bytes are unavailable.">Shared Heap &amp; Off-Heap Views · Overlapping Measurements</div>
      </div>
      <div className="pool-resource-pane">
        <div className="resource-section-title"><HardDrive size={14} /> DataFusion Pool Totals</div>
        <dl className="engine-resource-readings pool-total-readings">
          <ResourceReading label="Reserved Memory" value={`${resourceBytes(resources.datafusion_reserved_bytes)} / ${resourceLimit(resources.datafusion_memory_limit_bytes)}`} />
          <ResourceReading label="Result Buffers" value={resourceBytes(resources.buffered_result_bytes)} />
          {snapshot.result_memory && <ResourceReading label="Shared Result Budget" value={`${resourceBytes(snapshot.result_memory.reserved_bytes)} / ${resourceLimit(snapshot.result_memory.limit_bytes)}`} />}
          <ResourceReading label="Memory Caches" value={`${resourceBytes(cacheBytes)} / ${resourceLimit(cacheLimit)}`} />
          <ResourceReading label="Pool Spill / Budget" value={storage.spilling_enabled ? `${resourceBytes(storage.spill_bytes)} / ${resourceLimit(resources.disk?.spill_budget_bytes ?? storage.spill_limit_bytes)}` : "Disabled"} />
          {resources.disk && <>
            <ResourceReading label="Spill Headroom" value={resourceBytes(resources.disk.spill_headroom_bytes)} />
            {resources.disk.spill_admission_limit_bytes !== undefined && <ResourceReading label="Spill Admission Limit" value={resourceBytes(resources.disk.spill_admission_limit_bytes)} />}
            {resources.disk.spill_admission_headroom_bytes !== undefined && <ResourceReading label="Spill Admission Headroom" value={resourceBytes(resources.disk.spill_admission_headroom_bytes)} />}
            <ResourceReading label="Filesystem Available" value={`${resourceBytes(resources.disk.filesystem_available_bytes)} / ${resourceBytes(resources.disk.filesystem_capacity_bytes)}`} />
            <ResourceReading label="Minimum Free Space" value={resourceBytes(resources.disk.minimum_free_bytes)} />
          </>}
          <ResourceReading label="Active Spill Files" value={format.format(storage.spill_files)} />
          {storage.io_limit ? <ResourceReading label="Pool Storage I/O" value={`${storage.io_in_flight ?? 0} / ${storage.io_limit}`} /> : null}
          {storage.io_waiting !== undefined && <ResourceReading label="Storage I/O Waiting" value={format.format(storage.io_waiting)} />}
          {storage.io_shared_waiting !== undefined && <ResourceReading label="Shared Storage Waiting" value={format.format(storage.io_shared_waiting)} />}
          {storage.io_circuits_open !== undefined && <ResourceReading label="Open Storage Circuits" value={format.format(storage.io_circuits_open)} />}
        </dl>
      </div>
    </section>
  );
}

// The path centers line up with the engine and output card columns. Events
// animate only the observed branch; active reservations keep their route lit.
function Branches({
  branches,
  reverse = false,
  label,
  height = 42,
  onInspect,
}: {
  branches: { key: string; pulses: ObservedFlowEvent[]; active?: boolean }[];
  reverse?: boolean;
  label: string;
  height?: number;
  onInspect: (id: string) => void;
}) {
  return (
    <div className="tree-branch-map" style={{ height }}>
      <svg
        className="tree-branches"
        height={height}
        viewBox={`0 0 1000 ${height}`}
        preserveAspectRatio="none"
        aria-hidden="true"
      >
        {branches.map((branch, index) => {
          const x = ((index + 0.5) * 1000) / branches.length;
          const middle = height / 2;
          const path = reverse
            ? `M ${x} 0 V ${middle} H 500 V ${height}`
            : `M 500 0 V ${middle} H ${x} V ${height}`;
          return (
            <path
              key={branch.key}
              className="tree-edge"
              d={path}
              data-flow-branch={`${label}:${branch.key}`}
            />
          );
        })}
        {branches.map((branch, index) => {
          if (!branch.pulses.length && !branch.active) return null;
          const x = ((index + 0.5) * 1000) / branches.length;
          const middle = height / 2;
          const path = reverse
            ? `M ${x} 0 V ${middle} H 500 V ${height}`
            : `M 500 0 V ${middle} H ${x} V ${height}`;
          return (
            <path
              key={branch.key}
              className="tree-edge tree-edge-active"
              d={path}
              data-flow-highlight={`${label}:${branch.key}`}
            />
          );
        })}
      </svg>
      {branches.flatMap((branch, index) => {
        const x = ((index + 0.5) * 100) / branches.length;
        return branch.pulses.map((pulse, lane) => (
          <QueryTile
            key={`${branch.key}-${pulse.sequence}`}
            query={pulse.query}
            onInspect={onInspect}
            className="tree-moving-tile"
            style={
              {
                "--from-x": `${reverse ? x : 50}%`,
                "--to-x": `${reverse ? 50 : x}%`,
                "--lane": `${(lane - (branch.pulses.length - 1) / 2) * 68}px`,
                "--delay": `${lane * 70}ms`,
              } as CSSProperties
            }
          />
        ));
      })}
    </div>
  );
}

function EventTrail({
  events,
  onInspect,
}: {
  events: ObservedFlowEvent[];
  onInspect: (id: string) => void;
}) {
  return (
    <div className="tree-event-trail">
      <div className="tree-event-title">
        <Activity size={16} />
        <h3>Live Events</h3>
      </div>
      {events.length ? (
        <ol className="tree-event-list">
          {events
            .slice(0, 8)
            .reverse()
            .map((event) => (
              <li
                key={event.sequence}
                className={`tree-event ${eventTone(event)}`}
                data-event-kind={event.kind}
                data-event-status={event.query.status}
              >
                <div>
                  <i />
                  <strong>{eventLabel(event)}</strong>
                  <time>
                    {new Date(event.observedAt).toLocaleTimeString([], {
                      hour12: false,
                    })}
                  </time>
                </div>
                <QueryTile query={event.query} onInspect={onInspect} />
                <small>
                  {event.query.cache_hit ? "Result Cache" : event.query.engine_id !== null
                    ? engineName(event.query.engine_id)
                    : transportName(event.query.transport)}
                  {event.kind !== "state"
                    ? ` · ${format.format(event.rows)} rows`
                    : ""}
                </small>
              </li>
            ))}
        </ol>
      ) : (
        <div className="tree-empty-events">
          Waiting for incoming queries. Run a sample to watch the path.
        </div>
      )}
    </div>
  );
}

export default function QueryFlow({
  snapshot,
  events,
  connected,
  updatedAt,
  onInspect,
}: {
  snapshot: AdminSnapshot;
  events: ObservedFlowEvent[];
  connected: boolean;
  updatedAt?: Date;
  onInspect: (id: string) => void;
}) {
  const { admission, engines, traffic } = snapshot;
  const recent = connected
    ? events.filter((event) => Date.now() - event.observedAt < PULSE_MS)
    : [];
  const state = (status: string) =>
    recent.find(
      (event) => event.kind === "state" && event.query.status === status,
    );
  const ingress = state("received");
  const admissionEvent = recent.find(
    (event) =>
      event.kind === "state" && !event.query.cache_hit &&
      ["received", "queued", "planning", "rejected"].includes(
        event.query.status,
      ),
  );
  const deliveryEvent = recent.find((event) => event.kind === "delivery");
  const routeBranches = engines.map((engine) => ({
    key: engine.uuid ?? String(engine.id),
    pulses: distinctQueries(
      recent,
      (event) =>
        event.kind === "state" &&
        event.query.status === "planning" &&
        belongsToEngine(event.query, engine),
    ),
    active: connected && engine.active_queries > 0,
  }));
  const egressBranches = engines.map((engine) => ({
    key: engine.uuid ?? String(engine.id),
    pulses: distinctQueries(
      recent,
      (event) =>
        event.kind === "delivery" && belongsToEngine(event.query, engine),
    ),
  }));
  const outputBranches = transports.map((transport) => ({
    key: transport.id,
    pulses: distinctQueries(
      recent,
      (event) => event.kind === "delivery" && event.channel === transport.id,
    ),
  }));
  const delivery = traffic.delivery ?? [];
  const deliveredRows = delivery.reduce((sum, item) => sum + item.rows, 0);
  const deliveredBatches = delivery.reduce(
    (sum, item) => sum + item.batches,
    0,
  );
  const activeQueries = (traffic.active ?? traffic.recent).filter(isQueryActive);
  const awaitingDelivery = activeQueries.filter((query) => !activeStatuses.includes(query.status));
  const queued = activeQueries.filter((query) => query.status === "queued");
  const cached = activeQueries.filter((query) => query.cache_hit);
  const cacheHits = snapshot.query_cache?.enabled ? snapshot.query_cache.hits : 0;
  return (
    <section className="flow-panel">
      <div className="section-toolbar">
        <div>
          <h2>
            <GitBranch size={19} /> Query Flow
          </h2>
          <div className="muted small">
            Ingress → Admission → Execution → Result Delivery
          </div>
        </div>
        <span className="live-label">
          <i className={connected ? "status-dot" : "offline-dot"} />
          {connected ? "Live · SSE" : "Reconnecting"} ·{" "}
          {updatedAt?.toLocaleTimeString([], { hour12: false })}
        </span>
      </div>
      <div className="flow-canvas tree-canvas">
        <div
          className="flow-tree"
          style={{ minWidth: Math.max(760, engines.length * 260 + 24) }}
        >
          <article
            className={`tree-node tree-root ${ingress ? "tree-pulse" : ""}`}
            data-flow-stage="ingress"
          >
            <div className="tree-node-heading">
              <div className="tree-heading-label">
                <ArrowDownToLine size={17} />
                <h3>Ingress</h3>
                <span className="tree-subtitle">Query Requests</span>
              </div>
              <div className="tree-heading-total">
                <strong>{format.format((snapshot.workload ? snapshot.workload.counters.submitted + (snapshot.workload.metadata?.submitted ?? 0) : traffic.submitted) + cacheHits)}</strong>
                <span>Received</span>
                {snapshot.workload?.counters.ingress_query_rejected !== undefined && <small>{format.format(snapshot.workload.counters.ingress_query_rejected)} Rejected at Ingress</small>}
                {snapshot.workload?.metadata && <small>{format.format(snapshot.workload.metadata.active)} Metadata Active · {format.format(snapshot.workload.metadata.queued)} Queued</small>}
              </div>
            </div>
            <div className="tree-ingress-ports">
              {transports.map(({ id, title: name, icon: Icon }) => {
                const active = activeQueries.filter(
                  (query) => baseTransport(query.transport) === id,
                ).length;
                const pulse = recent.some(
                  (event) =>
                    event.kind === "state" &&
                    event.query.status === "received" &&
                    baseTransport(event.query.transport) === id,
                );
                return (
                  <div
                    key={id}
                    className={`tree-ingress-port ${pulse ? "tree-port-pulse" : ""}`}
                  >
                    <Icon size={15} />
                    <span>{name}</span>
                    <b className={active ? "accent" : "muted"}>
                      {active} active
                    </b>
                  </div>
                );
              })}
            </div>
            {snapshot.query_cache?.enabled && <div className="tree-cache-replay">
              <span>Result Cache · {format.format(cacheHits)} Hits</span>
              {cached.length > 0 && <div className="tree-tile-row">{cached.map((query) => <QueryTile key={query.id} query={query} onInspect={onInspect} />)}</div>}
            </div>}
          </article>
          <Branches
            label="ingress"
            height={36}
            branches={[
              {
                key: "admission",
                pulses: distinctQueries(
                  recent,
                  (event) =>
                    event.kind === "state" && event.query.status === "received" && !event.query.cache_hit,
                ),
              },
            ]}
            onInspect={onInspect}
          />
          <article
            className={`tree-node tree-root tree-admission ${admissionEvent ? "tree-pulse" : ""}`}
            data-flow-stage="admission"
          >
            <div className="tree-node-heading">
              <div className="tree-heading-label">
                <Layers3 size={17} />
                <h3>Admission</h3>
                <span className={`tag ${admission.enabled ? "teal" : ""}`}>
                  {admission.enabled ? "Enabled" : "Bypassed"}
                </span>
              </div>
              <div className="tree-heading-total">
                <strong>
                  {admission.queued}
                  <small> / {admission.queue_capacity}</small>
                </strong>
                <span>queued</span>
              </div>
            </div>
            <div className="tree-admission-detail">
              <div className="tree-queue">
                <div className="meter queue-meter">
                  <i
                    style={{
                      width: `${admission.queue_capacity ? (admission.queued / admission.queue_capacity) * 100 : 0}%`,
                    }}
                  />
                </div>
                <div
                  className="queue-slots"
                  aria-label={`${admission.queued} requests queued`}
                >
                  {Array.from({ length: 12 }, (_, index) => (
                    <i
                      key={index}
                      className={
                        index <
                        Math.ceil(
                          (admission.queued /
                            Math.max(1, admission.queue_capacity)) *
                            12,
                        )
                          ? "filled"
                          : ""
                      }
                    />
                  ))}
                </div>
              </div>
              <div>
                <small>Saturation Policy</small>
                <b>
                  {formatEnumLabel(admission.saturation_policy)}
                  {admission.enabled && admission.queue_backend === "rabbitmq" && " · RabbitMQ"}
                </b>
              </div>
              <div>
                <small>Routing</small>
                <b>{formatEnumLabel(snapshot.policy)}</b>
              </div>
              <div>
                <small>Rejected</small>
                <b>{format.format(admission.rejected)}</b>
              </div>
              {admission.client_queue_capacity !== undefined && <div>
                <small>Queue Limit Per Client</small>
                <b>{format.format(admission.client_queue_capacity)}</b>
              </div>}
            </div>
            {queued.length > 0 && (
              <div className="tree-tile-row tree-queued-tiles">
                {queued.map((query) => (
                  <QueryTile
                    key={query.id}
                    query={query}
                    onInspect={onInspect}
                  />
                ))}
              </div>
            )}
          </article>
          <div className="tree-pool-link" aria-hidden="true" />
          <section className="tree-engine-pool" aria-label="DataFusion Engine Pool Resource Boundary">
            <div className="tree-execution-label">
              <div className="tree-heading-label">
                <Server size={16} />
                <h3>DataFusion Engine Pool</h3>
              </div>
              <div className="tree-pool-location">
                <b>Local Node 01</b>
                <span>{snapshot.node_count} Node · {engines.length} Engines</span>
                <span className="tag">Standalone</span>
              </div>
            </div>
            <PoolResources snapshot={snapshot} />
            <Branches label="route" branches={routeBranches} onInspect={onInspect} />
            <div
              className="tree-engine-grid"
              style={{ gridTemplateColumns: `repeat(${engines.length}, minmax(0, 1fr))` }}
            >
              {engines.map((engine) => (
                <section className="tree-engine-envelope" key={engine.uuid ?? engine.id} aria-label={`${engineName(engine.id)} Resource Boundary`}>
                  <EngineCard
                    engine={engine}
                    snapshot={snapshot}
                    pulse={recent.find((event) => belongsToEngine(event.query, engine))}
                    latest={events.find((event) => belongsToEngine(event.query, engine))}
                    onInspect={onInspect}
                  />
                  <EngineStorage engine={engine} />
                </section>
              ))}
            </div>
            <Branches label="deliver" branches={egressBranches} reverse onInspect={onInspect} />
          </section>
          <div className="tree-pool-link" aria-hidden="true" />
          <article
            className={`tree-node tree-root tree-results ${deliveryEvent ? "tree-pulse" : ""}`}
            data-flow-stage="egress"
          >
            <div className="tree-heading-label">
              <Database size={17} />
              <h3>Results</h3>
            </div>
            <div>
              <strong>{compact.format(deliveredRows)}</strong>
              <small>Rows Emitted</small>
            </div>
            <div>
              <strong>{format.format(deliveredBatches)}</strong>
              <small>Batches Emitted</small>
            </div>
            <div>
              <strong>{format.format(traffic.completed)}</strong>
              <small>Execution Completed</small>
            </div>
            <div>
              <strong className={snapshot.pending_cursors ? "amber-text" : ""}>
                {snapshot.pending_cursors}
              </strong>
              <small>Pending Cursors</small>
            </div>
          </article>
          {awaitingDelivery.length > 0 && <div className="tree-tile-row tree-delivery-tiles">{awaitingDelivery.map((query) => <QueryTile key={query.id} query={query} onInspect={onInspect} />)}</div>}
          <Branches
            label="output"
            branches={outputBranches}
            onInspect={onInspect}
          />
          <div className="tree-output-grid">
            {transports.map(({ id, title: name, icon: Icon, formats }) => {
              const stats = delivery.find((item) => item.channel === id);
              const pulse = outputBranches.find((branch) => branch.key === id)
                ?.pulses[0];
              const latest = events.find(
                (event) => event.kind === "delivery" && event.channel === id,
              );
              return (
                <article
                  className={`tree-node tree-output ${pulse ? "tree-pulse" : ""}`}
                  key={id}
                  data-output-channel={id}
                  data-flow-active={!!pulse}
                >
                  <div className="tree-heading-label">
                    <Icon size={16} />
                    <h3>{name}</h3>
                  </div>
                  <div className="tree-output-count">
                    <strong>{compact.format(stats?.rows ?? 0)}</strong>
                    <span>rows</span>
                    <b>{format.format(stats?.batches ?? 0)} batches</b>
                  </div>
                  <small className="muted">{formats}</small>
                  {stats?.completed !== undefined && <small className="muted">{format.format(stats.completed)} Complete · {format.format(stats.interrupted ?? 0)} Interrupted</small>}
                  {latest && (
                    <div className="tree-output-event">
                      <QueryTile query={latest.query} onInspect={onInspect} />
                    </div>
                  )}
                </article>
              );
            })}
          </div>
        </div>
      </div>
      <EventTrail events={events} onInspect={onInspect} />
      <div className="flow-footer">
        <span>
          <CircleDot size={13} /> Engine Pressure:{" "}
          <b>{percent(admission.cpu_threshold)}</b> CPU ·{" "}
          <b>{percent(admission.memory_threshold)}</b> memory ·{" "}
          {admission.concurrency_per_engine} query limit/engine
        </span>
        <span>
          <i className="mini-line" /> Observed Query Path
        </span>
      </div>
    </section>
  );
}
