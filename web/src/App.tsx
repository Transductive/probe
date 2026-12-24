import { lazy, Suspense, useEffect, useState } from "react";
import {
  Activity,
  ArrowDownToLine,
  ArrowLeftRight,
  ArrowRight,
  BookOpen,
  Braces,
  ChartNoAxesCombined,
  CheckCircle2,
  CircleAlert,
  CircleDot,
  Cpu,
  Code2,
  Database,
  ExternalLink,
  GitBranch,
  Globe,
  Layers3,
  ListFilter,
  Network,
  Play,
  Server,
  Workflow,
} from "lucide-react";
import type { AdminSnapshot, Engine, QueryActivity } from "./types";

const HttpDocs = lazy(() => import("./HttpDocs"));
const GraphqlDocs = lazy(() => import("./GraphqlDocs"));
const CatalogExplorer = lazy(() => import("./CatalogExplorer"));
const SqlWorkspace = lazy(() => import("./SqlWorkspace"));
const transports = [
  { id: "http", title: "HTTP / SQL", icon: Globe },
  { id: "graphql", title: "GraphQL", icon: Braces },
  { id: "graphql_subscription", title: "Subscriptions", icon: Activity },
  { id: "flight", title: "Arrow Flight", icon: ArrowLeftRight },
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
const activeStatuses = [
  "received",
  "queued",
  "planning",
  "streaming",
  "awaiting_cursor",
];

function useRoute() {
  const [path, setPath] = useState(() => location.hash.slice(1) || "/");
  useEffect(() => {
    const update = () => setPath(location.hash.slice(1) || "/");
    window.addEventListener("hashchange", update);
    return () => window.removeEventListener("hashchange", update);
  }, []);
  return path;
}

function useSnapshot() {
  const [snapshot, setSnapshot] = useState<AdminSnapshot>();
  const [error, setError] = useState("");
  const [updatedAt, setUpdatedAt] = useState<Date>();
  useEffect(() => {
    let timer: number;
    const controller = new AbortController();
    async function poll() {
      try {
        const response = await fetch("/v1/admin", {
          signal: controller.signal,
          cache: "no-store",
        });
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        setSnapshot(await response.json());
        setUpdatedAt(new Date());
        setError("");
      } catch (err) {
        if (!controller.signal.aborted)
          setError(err instanceof Error ? err.message : "Connection failed");
      } finally {
        if (!controller.signal.aborted) timer = window.setTimeout(poll, 600);
      }
    }
    void poll();
    return () => {
      controller.abort();
      clearTimeout(timer);
    };
  }, []);
  return { snapshot, error, updatedAt };
}

function NavLink({
  to,
  path,
  icon: Icon,
  children,
}: {
  to: string;
  path: string;
  icon: typeof Activity;
  children: React.ReactNode;
}) {
  return (
    <a
      className={`nav-link ${path === to ? "selected" : ""}`}
      href={`#${to}`}
      aria-current={path === to ? "page" : undefined}
      aria-label={typeof children === "string" ? children : undefined}
      title={typeof children === "string" ? children : undefined}
    >
      <Icon size={17} />
      <span>{children}</span>
    </a>
  );
}

function Sidebar({ path }: { path: string }) {
  return (
    <aside className="sidebar">
      <a className="brand" href="#/" aria-label="Probe query console">
        <div className="brand-mark">
          <span />
          <span />
          <span />
        </div>
        <div>
          probe<span className="brand-dot">.</span>
          <small>TRANSDUCTIVE</small>
        </div>
      </a>
      <nav aria-label="Main navigation">
        <div className="nav-label">Workspace</div>
        <NavLink to="/" path={path} icon={Workflow}>
          Query console
        </NavLink>
        <NavLink to="/sql" path={path} icon={Code2}>
          SQL workspace
        </NavLink>
        <NavLink to="/catalogs" path={path} icon={Database}>
          Catalog explorer
        </NavLink>
        <div className="nav-label docs-label">API reference</div>
        <NavLink to="/docs" path={path} icon={BookOpen}>
          Documentation
        </NavLink>
        <NavLink to="/docs/http" path={path} icon={Globe}>
          HTTP · Swagger
        </NavLink>
        <NavLink to="/docs/graphql" path={path} icon={Braces}>
          GraphQL · GraphiQL
        </NavLink>
        <NavLink to="/docs/flight" path={path} icon={ArrowLeftRight}>
          Arrow Flight
        </NavLink>
        <div className="nav-label docs-label">Observability</div>
        <a
          className="nav-link"
          href="http://localhost:3000/d/probe-query-engine/probe-query-engine"
          target="_blank"
          rel="noreferrer"
        >
          <ChartNoAxesCombined size={17} />
          <span>Grafana</span>
          <ExternalLink size={13} className="external" />
        </a>
      </nav>
      <div className="sidebar-bottom">
        <span className="status-dot" />{" "}
        <div>
          Local environment<small>Probe query service</small>
        </div>
      </div>
    </aside>
  );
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
}: {
  engine: Engine;
  snapshot: AdminSnapshot;
}) {
  const live = engine.active_queries > 0;
  return (
    <article
      className={`engine-card ${live ? "engine-active" : ""} ${engine.saturated ? "engine-saturated" : ""}`}
    >
      <div className="engine-top">
        <div className="engine-icon">
          <Cpu size={19} />
        </div>
        <div>
          <h3>Engine {String(engine.id + 1).padStart(2, "0")}</h3>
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
    </article>
  );
}

function Connector({ active = false }: { active?: boolean }) {
  return (
    <div className={`connector ${active ? "flowing" : ""}`} aria-hidden="true">
      <div />
      <ArrowRight size={15} />
    </div>
  );
}

function QueryRow({ query }: { query: QueryActivity }) {
  const tone =
    query.status === "completed"
      ? "teal"
      : ["failed", "rejected"].includes(query.status)
        ? "red"
        : ["queued", "awaiting_cursor"].includes(query.status)
          ? "amber"
          : activeStatuses.includes(query.status)
            ? "blue"
            : "";
  return (
    <tr>
      <td>
        <div className="query-id mono">{query.id.slice(0, 8)}</div>
        <small>
          {new Date(query.received_at_ms).toLocaleTimeString([], {
            hour12: false,
          })}
        </small>
      </td>
      <td>
        {transports.find((t) => t.id === query.transport)?.title ||
          query.transport}
      </td>
      <td>
        <span className="namespace">
          {query.catalog}
          <span>/</span>
          {query.database}
        </span>
      </td>
      <td>
        <span className={`tag ${tone}`}>
          <i />
          {title(query.status)}
        </span>
      </td>
      <td>
        {query.engine_id === null
          ? "—"
          : `Engine ${String(query.engine_id + 1).padStart(2, "0")}`}
      </td>
      <td className="numeric">
        {query.queue_ms === null ? "—" : `${query.queue_ms} ms`}
      </td>
      <td className="numeric">{format.format(query.rows)}</td>
      <td className="numeric">
        {query.duration_ms === null
          ? `${Math.max(0, Date.now() - query.received_at_ms)} ms`
          : `${query.duration_ms} ms`}
      </td>
    </tr>
  );
}

function Dashboard({
  snapshot,
  error,
  updatedAt,
}: {
  snapshot?: AdminSnapshot;
  error: string;
  updatedAt?: Date;
}) {
  const [transport, setTransport] = useState("all");
  const [running, setRunning] = useState(false);
  const [sampleMessage, setSampleMessage] = useState("");
  async function runSample() {
    setRunning(true);
    setSampleMessage("");
    try {
      const response = await fetch("/v1/query", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          catalog: "local",
          database: "public",
          sql: "SELECT n FROM generate_series(1, 20000) AS t(n)",
        }),
      });
      if (!response.ok) throw new Error(`Query returned ${response.status}`);
      const result = await response.json();
      if (result.cursor_url) {
        const stream = await fetch(result.cursor_url);
        if (!stream.ok) throw new Error(`Cursor returned ${stream.status}`);
        const reader = stream.body!.getReader();
        try {
          while (!(await reader.read()).done) {
            /* drain batches */
          }
        } finally {
          reader.releaseLock();
        }
      }
      setSampleMessage("Sample query completed");
    } catch (err) {
      setSampleMessage(
        err instanceof Error ? err.message : "Sample query failed",
      );
    } finally {
      setRunning(false);
    }
  }
  if (!snapshot)
    return (
      <div className="page">
        <div className="page-heading">
          <h1>Query console</h1>
        </div>
        <div className="empty-state">
          {error ? `Unable to reach Probe: ${error}` : "Connecting to Probe…"}
        </div>
      </div>
    );
  const { admission, engines, traffic } = snapshot;
  const active = engines.reduce(
    (sum, engine) => sum + engine.active_queries,
    0,
  );
  const recent = traffic.recent.filter(
    (q) => transport === "all" || q.transport === transport,
  );
  const recentIncoming = traffic.recent.some(
    (q) => Date.now() - q.received_at_ms < 1500,
  );
  const recentOutput = traffic.recent.some(
    (q) => q.rows > 0 && Date.now() - q.updated_at_ms < 1500,
  );
  const queueActive = admission.queued > 0;
  return (
    <div className="page">
      <div className="page-heading">
        <div>
          <div className="eyebrow">
            <Network size={14} /> Runtime overview
          </div>
          <h1>Query console</h1>
          <p>
            Follow SQL from admission to engine execution and streamed results.
          </p>
        </div>
        <button
          className="primary-button"
          disabled={running || !!error}
          onClick={runSample}
        >
          <Play size={16} />
          {running ? "Running…" : "Run sample query"}
        </button>
      </div>
      {sampleMessage && (
        <div className="inline-notice" role="status">
          {sampleMessage}
        </div>
      )}
      {error && (
        <div className="inline-notice error" role="alert">
          <CircleAlert size={16} /> Telemetry disconnected · showing the last
          snapshot ({error})
        </div>
      )}
      <section className="stats" aria-label="Query totals">
        <div className="stat">
          <div>
            <ArrowDownToLine size={16} /> Received
          </div>
          <strong>{format.format(traffic.submitted)}</strong>
          <small>Since service start</small>
        </div>
        <div className="stat">
          <div>
            <Layers3 size={16} /> Queue depth
          </div>
          <strong>
            {admission.queued}
            <span> / {admission.queue_capacity}</span>
          </strong>
          <small>
            {admission.enabled
              ? title(admission.saturation_policy)
              : "Admission off"}
          </small>
        </div>
        <div className="stat">
          <div>
            <Cpu size={16} /> Running
          </div>
          <strong>
            {active}
            <span> / {engines.length * admission.concurrency_per_engine}</span>
          </strong>
          <small>{admission.saturated_engines} engines saturated</small>
        </div>
        <div className="stat">
          <div>
            <CheckCircle2 size={16} /> Completed
          </div>
          <strong>{format.format(traffic.completed)}</strong>
          <small>
            {format.format(
              traffic.failed + traffic.rejected + traffic.cancelled,
            )}{" "}
            unsuccessful
          </small>
        </div>
        <div className="stat">
          <div>
            <Database size={16} /> Rows produced
          </div>
          <strong>{compact.format(traffic.rows)}</strong>
          <small>{format.format(traffic.batches)} record batches</small>
        </div>
      </section>
      <section className="flow-panel">
        <div className="section-toolbar">
          <div>
            <h2>
              <GitBranch size={19} /> Query flow
            </h2>
            <div className="muted small">Admission → DataFusion → delivery</div>
          </div>
          <span className="live-label">
            <i className={error ? "offline-dot" : "status-dot"} />
            {error ? "Stale" : "Live"} ·{" "}
            {updatedAt?.toLocaleTimeString([], { hour12: false })}
          </span>
        </div>
        <div className="flow-canvas">
          <div className="flow-grid">
            <div className="stage ingress">
              <div className="stage-label">INGRESS</div>
              <article className="flow-card">
                <h3>API requests</h3>
                <div className="ingress-total mono">
                  {format.format(traffic.submitted)} <small>received</small>
                </div>
                {transports.map(({ id, title: label, icon: Icon }) => {
                  const matching = traffic.recent.filter(
                    (q) => q.transport === id,
                  );
                  const count = matching.filter((q) =>
                    activeStatuses.includes(q.status),
                  ).length;
                  return (
                    <div className="transport-line" key={id}>
                      <Icon size={15} />
                      <span>{label}</span>
                      <b className={count ? "accent" : "muted"}>{count}</b>
                    </div>
                  );
                })}
                <div className="card-note">Active recent requests</div>
              </article>
            </div>
            <Connector active={recentIncoming || active > 0 || queueActive} />
            <div className="stage admission">
              <div className="stage-label">ADMISSION</div>
              <article className="flow-card">
                <div className="card-heading">
                  <Layers3 size={17} />
                  <h3>Admission queue</h3>
                </div>
                <div className="queue-depth">
                  {admission.queued}
                  <small>/{admission.queue_capacity}</small>
                </div>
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
                <div className="key-value">
                  <span>Admission</span>
                  <b className={admission.enabled ? "accent" : ""}>
                    {admission.enabled ? "Enabled" : "Bypassed"}
                  </b>
                </div>
                <div className="key-value">
                  <span>Saturation</span>
                  <b>{title(admission.saturation_policy)}</b>
                </div>
                <div className="key-value">
                  <span>Routing</span>
                  <b>{title(snapshot.policy)}</b>
                </div>
                <div className="key-value">
                  <span>Rejected</span>
                  <b>{admission.rejected}</b>
                </div>
              </article>
            </div>
            <Connector active={active > 0} />
            <div className="stage workers">
              <div className="stage-label">EXECUTION</div>
              <div className="cluster">
                <div className="cluster-top">
                  <div>
                    <Server size={16} />
                    <b>Local node 01</b>
                    <span className="tag">Standalone</span>
                  </div>
                  <span className="mono small muted">
                    {snapshot.node_count} node · {engines.length} engines
                  </span>
                </div>
                <div className="engine-grid">
                  {engines.map((engine) => (
                    <EngineCard
                      key={engine.id}
                      engine={engine}
                      snapshot={snapshot}
                    />
                  ))}
                </div>
              </div>
            </div>
            <Connector active={recentOutput || active > 0} />
            <div className="stage output">
              <div className="stage-label">EGRESS</div>
              <article className="flow-card">
                <div className="card-heading">
                  <Database size={17} />
                  <h3>Results</h3>
                </div>
                <div className="ingress-total mono">
                  {compact.format(traffic.rows)} <small>rows produced</small>
                </div>
                <div className="key-value">
                  <span>Record batches</span>
                  <b>{format.format(traffic.batches)}</b>
                </div>
                <div className="key-value">
                  <span>Completed</span>
                  <b className="accent">{format.format(traffic.completed)}</b>
                </div>
                <div className="key-value">
                  <span>Cursors pending</span>
                  <b className={snapshot.pending_cursors ? "amber-text" : ""}>
                    {snapshot.pending_cursors}
                  </b>
                </div>
                <div className="output-formats">
                  <span>JSON</span>
                  <span>NDJSON</span>
                  <span>Arrow IPC</span>
                  <span>GraphQL</span>
                  <span>Flight</span>
                </div>
              </article>
            </div>
          </div>
        </div>
        <div className="flow-footer">
          <span>
            <CircleDot size={13} /> Engine pressure:{" "}
            <b>{percent(admission.cpu_threshold)}</b> CPU ·{" "}
            <b>{percent(admission.memory_threshold)}</b> memory ·{" "}
            {admission.concurrency_per_engine} active/engine
          </span>
          <span>
            <i className="mini-line" /> Active data path
          </span>
        </div>
      </section>
      <section className="activity-panel">
        <div className="section-toolbar">
          <div>
            <h2>
              <Activity size={19} /> Query activity
            </h2>
            <p className="muted small">
              Recent query lifecycle · last {traffic.recent.length} requests
            </p>
          </div>
          <label className="filter">
            <ListFilter size={15} />
            <select
              value={transport}
              onChange={(e) => setTransport(e.target.value)}
              aria-label="Filter query transport"
            >
              <option value="all">All transports</option>
              {transports.map((t) => (
                <option key={t.id} value={t.id}>
                  {t.title}
                </option>
              ))}
            </select>
          </label>
        </div>
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Query ID</th>
                <th>Transport</th>
                <th>Catalog / Database</th>
                <th>Status</th>
                <th>Engine</th>
                <th>Admission</th>
                <th className="numeric">Rows</th>
                <th className="numeric">Duration</th>
              </tr>
            </thead>
            <tbody>
              {recent.map((query) => (
                <QueryRow key={query.id} query={query} />
              ))}
            </tbody>
          </table>
          {recent.length === 0 && (
            <div className="empty-state">
              <Activity size={27} />
              <b>No recent queries</b>
              <span>
                Submit a query through any API, or run a sample to see it flow
                through Probe.
              </span>
            </div>
          )}
        </div>
      </section>
    </div>
  );
}

function Docs() {
  return (
    <div className="page docs-page">
      <div className="page-heading">
        <div>
          <div className="eyebrow">
            <BookOpen size={14} /> API reference
          </div>
          <h1>Developer documentation</h1>
          <p>Three interfaces share the same read-only query engine.</p>
        </div>
      </div>
      <div className="docs-grid">
        {[
          {
            path: "/docs/http",
            icon: Globe,
            title: "HTTP / SQL",
            meta: "OpenAPI 3.1 · Swagger UI",
            description:
              "Submit SQL, manage Iceberg catalogs, consume cursors, and inspect engine admission.",
          },
          {
            path: "/docs/graphql",
            icon: Braces,
            title: "GraphQL",
            meta: "GraphQL SDL · GraphiQL",
            description:
              "Explore the schema, execute queries, and subscribe to record batches.",
          },
          {
            path: "/docs/flight",
            icon: ArrowLeftRight,
            title: "Arrow Flight",
            meta: "Protobuf · gRPC",
            description:
              "Read the Flight contract and stream native Arrow record batches.",
          },
        ].map((doc) => (
          <a href={`#${doc.path}`} className="doc-card" key={doc.path}>
            <doc.icon size={26} />
            <h2>{doc.title}</h2>
            <span className="mono small accent">{doc.meta}</span>
            <p>{doc.description}</p>
            <span className="doc-open">
              Open reference <ArrowRight size={16} />
            </span>
          </a>
        ))}
      </div>
    </div>
  );
}

function FlightDocs() {
  return (
    <div className="page docs-page">
      <div className="page-heading">
        <div>
          <a className="back-link" href="#/docs">
            API reference
          </a>
          <h1>Arrow Flight</h1>
          <p>Native Arrow record batches over gRPC · port 50051.</p>
        </div>
        <a className="outline-button" href="/docs/flight/Flight.proto" download>
          Download .proto <ArrowDownToLine size={16} />
        </a>
      </div>
      <section className="flight-guide">
        <h2>Query workflow</h2>
        <ol>
          <li>
            <b>GetFlightInfo</b> — send a command descriptor containing UTF-8
            JSON with <code>catalog</code>, <code>database</code>, and{" "}
            <code>sql</code>.
          </li>
          <li>
            <b>DoGet</b> — pass the returned ticket to stream Arrow IPC schema
            and record batches. A cursor returned by HTTP or GraphQL can also be
            redeemed here.
          </li>
          <li>
            <b>GetSchema</b> — obtain the result schema without consuming the
            row stream.
          </li>
        </ol>
        <p>
          DoPut is denied. DoExchange, PollFlightInfo and DoAction are
          unsupported. Admission rejection returns{" "}
          <code>RESOURCE_EXHAUSTED</code>; a claimed or expired ticket returns{" "}
          <code>NOT_FOUND</code>.
        </p>
        <h3>PyArrow example</h3>
        <pre>{`import json\nimport pyarrow.flight as flight\n\nclient = flight.connect("grpc://localhost:50051")\ncommand = json.dumps({"catalog": "local", "database": "public", "sql": "SELECT 42 AS n"}).encode()\ninfo = client.get_flight_info(flight.FlightDescriptor.for_command(command))\nfor chunk in client.do_get(info.endpoints[0].ticket):\n    print(chunk.data)`}</pre>
        <h3>Rust example</h3>
        <pre>{`use arrow_flight::{FlightClient, FlightDescriptor};\nuse futures::TryStreamExt;\nuse tonic::transport::Channel;\n\nlet channel = Channel::from_static("http://localhost:50051").connect().await?;\nlet mut client = FlightClient::new(channel);\nlet command = serde_json::json!({\n    "catalog": "local", "database": "public", "sql": "SELECT 42 AS n"\n});\nlet info = client.get_flight_info(FlightDescriptor::new_cmd(command.to_string())).await?;\nlet mut batches = client.do_get(info.endpoint[0].ticket.clone().unwrap()).await?;\nwhile let Some(batch) = batches.try_next().await? {\n    println!("{} rows", batch.num_rows());\n}`}</pre>
      </section>
      <section className="reference-panel">
        <h2>Flight protocol reference</h2>
        <p className="small muted">
          Generated from Apache Arrow Rust 58.4.2's Flight.proto using
          protoc-gen-doc. The generic contract includes optional operations that
          Probe does not implement.
        </p>
        <iframe
          title="Arrow Flight Protobuf reference"
          src="/docs/flight/reference.html"
        />
      </section>
    </div>
  );
}

export default function App() {
  const route = useRoute();
  const [path, search] = route.split("?", 2);
  const telemetry = useSnapshot();
  const doc = path.startsWith("/docs");
  const catalogExplorer = path === "/catalogs";
  const sqlWorkspace = path === "/sql";
  return (
    <div className="app-shell">
      <Sidebar path={path} />
      <div className="main-area">
        <header className="topbar">
          <span>
            <Workflow size={16} /> Probe <span className="slash">/</span>{" "}
            {doc
              ? "API reference"
              : catalogExplorer
                ? "Catalog explorer"
                : sqlWorkspace
                  ? "SQL workspace"
                  : "Runtime"}
          </span>
          <div className="header-status">
            <i className={telemetry.error ? "offline-dot" : "status-dot"} />
            {telemetry.error
              ? "Disconnected"
              : telemetry.snapshot
                ? "Operational"
                : "Connecting"}
            <span className="header-divider" />{" "}
            <span className="mono small">v0.1.0</span>
          </div>
        </header>
        <main>
          <Suspense fallback={<div className="empty-state">Loading…</div>}>
            {path === "/docs/http" ? (
              <HttpDocs />
            ) : path === "/docs/graphql" ? (
              <GraphqlDocs />
            ) : path === "/docs/flight" ? (
              <FlightDocs />
            ) : doc ? (
              <Docs />
            ) : catalogExplorer ? (
              <CatalogExplorer />
            ) : sqlWorkspace ? (
              <SqlWorkspace key={route} search={search ?? ""} />
            ) : (
              <Dashboard {...telemetry} />
            )}
          </Suspense>
        </main>
      </div>
    </div>
  );
}
