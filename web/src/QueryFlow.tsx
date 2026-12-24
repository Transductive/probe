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
  Layers3,
  Server,
} from "lucide-react";
import type { CSSProperties } from "react";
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
const title = (value: string) =>
  value.replaceAll("_", " ").replace(/^./, (c) => c.toUpperCase());
const percent = (value: number | null) =>
  value === null
    ? "—"
    : `${(value * 100).toFixed(value < 0.01 && value > 0 ? 1 : 0)}%`;
const mib = (value: number) =>
  `${(value / 1048576).toFixed(value < 1048576 ? 1 : 0)} MiB`;
export const engineName = (id: number) =>
  `Engine ${String(id + 1).padStart(2, "0")}`;
export const transportName = (id: string) =>
  transports.find((transport) => transport.id === id)?.title ?? id;
const PULSE_MS = 3800;

export function eventLabel(event: ObservedFlowEvent) {
  if (event.kind === "batch")
    return `${format.format(event.batches)} batch${event.batches === 1 ? "" : "es"} produced`;
  if (event.kind === "delivery")
    return `${transportName(event.channel)} output`;
  if (event.query.status === "planning") return "Assigned";
  if (event.query.status === "awaiting_cursor") return "Cursor pending";
  return title(event.query.status);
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
      title={`Inspect ${query.id} · ${title(query.status)}`}
      aria-label={`Inspect query ${query.id}`}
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
  const activeQueries = (
    snapshot.traffic.active ?? snapshot.traffic.recent
  ).filter(
    (query) =>
      query.engine_id === engine.id && activeStatuses.includes(query.status),
  );
  return (
    <article
      className={`engine-card tree-engine ${live ? "engine-active" : ""} ${engine.saturated ? "engine-saturated" : ""} ${pulse ? "tree-pulse" : ""}`}
      data-engine-id={engine.id}
      data-flow-active={!!pulse}
    >
      <div className="engine-top">
        <div className="engine-icon">
          <Cpu size={19} />
        </div>
        <div>
          <h3>{engineName(engine.id)}</h3>
          <span className="mono small muted">
            DataFusion · {engine.cpu_threads} workers
          </span>
        </div>
        <span
          className={`tag ${engine.saturated ? "amber" : live ? "teal" : ""}`}
        >
          <i />
          {engine.saturated ? "Saturated" : live ? "Active" : "Ready"}
        </span>
      </div>
      <div className="engine-meters">
        <Utilization
          label="CPU"
          value={engine.cpu_utilization}
          threshold={snapshot.admission.cpu_threshold}
        />
        <Utilization
          label="Memory"
          value={engine.memory_utilization}
          threshold={snapshot.admission.memory_threshold}
          details={`${mib(engine.memory_reserved_bytes)} / ${mib(engine.memory_limit_bytes)}`}
        />
      </div>
      <div className="engine-footer">
        <span>
          <b>{engine.active_queries}</b> /{" "}
          {snapshot.admission.concurrency_per_engine} active
        </span>
        <span>
          <b>{format.format(engine.total_queries)}</b> admitted
        </span>
      </div>
      {engine.saturation_reasons.length > 0 && (
        <div className="saturation-note">
          Pressure: {engine.saturation_reasons.join(", ")}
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
          <span>Awaiting activity</span>
        )}
      </div>
    </article>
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
        <h3>Live events</h3>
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
                  {event.query.engine_id !== null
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
      event.kind === "state" &&
      ["received", "queued", "planning", "rejected"].includes(
        event.query.status,
      ),
  );
  const deliveryEvent = recent.find((event) => event.kind === "delivery");
  const routeBranches = engines.map((engine) => ({
    key: String(engine.id),
    pulses: distinctQueries(
      recent,
      (event) =>
        event.kind === "state" &&
        event.query.status === "planning" &&
        event.query.engine_id === engine.id,
    ),
    active: connected && engine.active_queries > 0,
  }));
  const egressBranches = engines.map((engine) => ({
    key: String(engine.id),
    pulses: distinctQueries(
      recent,
      (event) =>
        event.kind === "delivery" && event.query.engine_id === engine.id,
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
  const activeQueries = (traffic.active ?? traffic.recent).filter((query) =>
    activeStatuses.includes(query.status),
  );
  const queued = activeQueries.filter((query) => query.status === "queued");
  return (
    <section className="flow-panel">
      <div className="section-toolbar">
        <div>
          <h2>
            <GitBranch size={19} /> Query flow
          </h2>
          <div className="muted small">
            Ingress → admission → execution → result delivery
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
          style={{ minWidth: Math.max(720, engines.length * 218) }}
        >
          <article
            className={`tree-node tree-root ${ingress ? "tree-pulse" : ""}`}
            data-flow-stage="ingress"
          >
            <div className="tree-node-heading">
              <div className="tree-heading-label">
                <ArrowDownToLine size={17} />
                <h3>Ingress</h3>
                <span className="tree-subtitle">API requests</span>
              </div>
              <div className="tree-heading-total">
                <strong>{format.format(traffic.submitted)}</strong>
                <span>received</span>
              </div>
            </div>
            <div className="tree-ingress-ports">
              {transports.map(({ id, title: name, icon: Icon }) => {
                const active = activeQueries.filter(
                  (query) => query.transport === id,
                ).length;
                const pulse = recent.some(
                  (event) =>
                    event.kind === "state" &&
                    event.query.status === "received" &&
                    event.query.transport === id,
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
                    event.kind === "state" && event.query.status === "received",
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
                <small>Saturation policy</small>
                <b>{title(admission.saturation_policy)}</b>
              </div>
              <div>
                <small>Routing</small>
                <b>{title(snapshot.policy)}</b>
              </div>
              <div>
                <small>Rejected</small>
                <b>{format.format(admission.rejected)}</b>
              </div>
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
          <div className="tree-execution-label">
            <Server size={15} />
            <b>Local node 01</b>
            <span>
              {snapshot.node_count} node · {engines.length} engines
            </span>
            <span className="tag">Standalone</span>
          </div>
          <Branches
            label="route"
            branches={routeBranches}
            onInspect={onInspect}
          />
          <div
            className="tree-engine-grid"
            style={{
              gridTemplateColumns: `repeat(${engines.length}, minmax(0, 1fr))`,
            }}
          >
            {engines.map((engine) => (
              <EngineCard
                key={engine.id}
                engine={engine}
                snapshot={snapshot}
                pulse={recent.find(
                  (event) => event.query.engine_id === engine.id,
                )}
                latest={events.find(
                  (event) => event.query.engine_id === engine.id,
                )}
                onInspect={onInspect}
              />
            ))}
          </div>
          <Branches
            label="deliver"
            branches={egressBranches}
            reverse
            onInspect={onInspect}
          />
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
              <small>rows emitted</small>
            </div>
            <div>
              <strong>{format.format(deliveredBatches)}</strong>
              <small>batches emitted</small>
            </div>
            <div>
              <strong>{format.format(traffic.completed)}</strong>
              <small>completed</small>
            </div>
            <div>
              <strong className={snapshot.pending_cursors ? "amber-text" : ""}>
                {snapshot.pending_cursors}
              </strong>
              <small>cursors pending</small>
            </div>
          </article>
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
          <CircleDot size={13} /> Engine pressure:{" "}
          <b>{percent(admission.cpu_threshold)}</b> CPU ·{" "}
          <b>{percent(admission.memory_threshold)}</b> memory ·{" "}
          {admission.concurrency_per_engine} active/engine
        </span>
        <span>
          <i className="mini-line" /> Observed query path
        </span>
      </div>
    </section>
  );
}
