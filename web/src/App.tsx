import { lazy, Suspense, useEffect, useState } from "react";
import { version } from "../package.json";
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
  Cpu,
  Code2,
  Database,
  ExternalLink,
  Globe,
  Layers3,
  ListFilter,
  Network,
  Play,
  Workflow,
} from "lucide-react";
import type { QueryActivity } from "./types";
import { requestJson } from "./catalogApi";
import QueryFlow, {
  activeStatuses,
  baseTransport,
  formatEnumLabel,
  transports,
} from "./QueryFlow";
import QueryInspector from "./QueryInspector";
import { useTelemetry } from "./useTelemetry";

const HttpDocs = lazy(() => import("./HttpDocs"));
const GraphqlDocs = lazy(() => import("./GraphqlDocs"));
const CatalogExplorer = lazy(() => import("./CatalogExplorer"));
const SqlWorkspace = lazy(() => import("./SqlWorkspace"));
const format = new Intl.NumberFormat("en-US");
const compact = new Intl.NumberFormat("en-US", {
  notation: "compact",
  maximumFractionDigits: 1,
});
function useRoute() {
  const [path, setPath] = useState(() => location.hash.slice(1) || "/");
  useEffect(() => {
    const update = () => setPath(location.hash.slice(1) || "/");
    window.addEventListener("hashchange", update);
    return () => window.removeEventListener("hashchange", update);
  }, []);
  return path;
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

function Sidebar({ path, grafanaUrl }: { path: string; grafanaUrl?: string }) {
  return (
    <aside className="sidebar">
      <a className="brand" href="#/" aria-label="Probe Query Console">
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
      <nav aria-label="Main Navigation">
        <div className="nav-label">Workspace</div>
        <NavLink to="/" path={path} icon={Workflow}>
          Query Console
        </NavLink>
        <NavLink to="/sql" path={path} icon={Code2}>
          SQL Workspace
        </NavLink>
        <NavLink to="/catalogs" path={path} icon={Database}>
          Catalog Explorer
        </NavLink>
        <div className="nav-label docs-label">API Reference</div>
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
        {grafanaUrl && (
          <>
            <div className="nav-label docs-label">Observability</div>
            <a
              className="nav-link"
              href={grafanaUrl}
              target="_blank"
              rel="noreferrer"
            >
              <ChartNoAxesCombined size={17} />
              <span>Grafana</span>
              <ExternalLink size={13} className="external" />
            </a>
          </>
        )}
      </nav>
      <div className="sidebar-bottom">
        <span className="status-dot" />{" "}
        <div>
          Local Environment<small>Probe Query Service</small>
        </div>
      </div>
    </aside>
  );
}

function QueryRow({
  query,
  onInspect,
}: {
  query: QueryActivity;
  onInspect: (id: string) => void;
}) {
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
    <tr
      onContextMenu={(event) => {
        event.preventDefault();
        onInspect(query.id);
      }}
    >
      <td>
        <button
          type="button"
          className="query-id mono tree-query-link"
          onClick={() => onInspect(query.id)}
          aria-label={`Inspect Query ${query.id}`}
        >
          {query.id.slice(0, 8)}
        </button>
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
          {formatEnumLabel(query.status)}
        </span>
        {query.metadata_only ? <small>Schema Only</small> : query.delivery_status && query.delivery_status !== "not_started" && <small>Delivery {formatEnumLabel(query.delivery_status)}</small>}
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
  events,
  connected,
}: ReturnType<typeof useTelemetry>) {
  const [transport, setTransport] = useState("all");
  const [running, setRunning] = useState(false);
  const [sampleMessage, setSampleMessage] = useState("");
  const [inspected, setInspected] = useState<string>();
  async function runSample() {
    setRunning(true);
    setSampleMessage("");
    try {
      const response = await fetch("/v1/query", {
        method: "POST",
        headers: {
          "content-type": "application/json",
          "x-probe-client-id": "probe-console",
        },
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
          <h1>Query Console</h1>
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
    (q) => transport === "all" || baseTransport(q.transport) === transport,
  );
  return (
    <div className="page">
      <div className="page-heading">
        <div>
          <div className="eyebrow">
            <Network size={14} /> Runtime Overview
          </div>
          <h1>Query Console</h1>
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
          {running ? "Running…" : "Run Sample Query"}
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
      <section className="stats" aria-label="Query Totals">
        <div className="stat">
          <div>
            <ArrowDownToLine size={16} /> Received
          </div>
          <strong>{format.format(traffic.submitted)}</strong>
          <small>Since Service Start</small>
        </div>
        <div className="stat">
          <div>
            <Layers3 size={16} /> Queue Depth
          </div>
          <strong>
            {admission.queued}
            <span> / {admission.queue_capacity}</span>
          </strong>
          <small>
            {admission.enabled
              ? formatEnumLabel(admission.saturation_policy)
              : "Admission Off"}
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
          <small>
            {admission.saturated_engines} saturated
            {!!admission.sampling_engines && ` · ${admission.sampling_engines} sampling CPU`}
          </small>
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
            <Database size={16} /> Rows Produced
          </div>
          <strong>{compact.format(traffic.rows)}</strong>
          <small>{format.format(traffic.batches)} record batches</small>
        </div>
      </section>
      <QueryFlow
        snapshot={snapshot}
        events={events}
        connected={connected}
        updatedAt={updatedAt}
        onInspect={setInspected}
      />
      <section className="activity-panel">
        <div className="section-toolbar">
          <div>
            <h2>
              <Activity size={19} /> Query Activity
            </h2>
            <p className="muted small">
              {traffic.history ? `Retained ${traffic.history.retained_completed} / ${traffic.history.capacity} · ${traffic.history.ttl_seconds === null ? "Size-Based Retention" : `TTL ${traffic.history.ttl_seconds}s`}` : `Recent Query Lifecycle · Last ${traffic.recent.length} Requests`}
            </p>
          </div>
          <label className="filter">
            <ListFilter size={15} />
            <select
              value={transport}
              onChange={(e) => setTransport(e.target.value)}
              aria-label="Filter Query Transport"
            >
              <option value="all">All Transports</option>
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
                <QueryRow
                  key={query.id}
                  query={query}
                  onInspect={setInspected}
                />
              ))}
            </tbody>
          </table>
          {recent.length === 0 && (
            <div className="empty-state">
              <Activity size={27} />
              <b>No Recent Queries</b>
              <span>
                Submit a query through any API, or run a sample to see it flow
                through Probe.
              </span>
            </div>
          )}
        </div>
      </section>
      {inspected && (
        <QueryInspector
          key={inspected}
          id={inspected}
          query={
            traffic.active?.find((query) => query.id === inspected) ??
            traffic.recent.find((query) => query.id === inspected)
          }
          events={events}
          onClose={() => setInspected(undefined)}
        />
      )}
    </div>
  );
}

function Docs() {
  return (
    <div className="page docs-page">
      <div className="page-heading">
        <div>
          <div className="eyebrow">
            <BookOpen size={14} /> API Reference
          </div>
          <h1>Developer Documentation</h1>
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
              Open Reference <ArrowRight size={16} />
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
            API Reference
          </a>
          <h1>Arrow Flight</h1>
          <p>Native Arrow record batches over gRPC · port 50051.</p>
        </div>
        <a className="outline-button" href="/docs/flight/Flight.proto" download>
          Download .proto <ArrowDownToLine size={16} />
        </a>
      </div>
      <section className="flight-guide">
        <h2>Query Workflow</h2>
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
        <h3>PyArrow Example</h3>
        <pre>{`import json\nimport pyarrow.flight as flight\n\nclient = flight.connect("grpc://localhost:50051")\ncommand = json.dumps({"catalog": "local", "database": "public", "sql": "SELECT 42 AS n"}).encode()\ninfo = client.get_flight_info(flight.FlightDescriptor.for_command(command))\nfor chunk in client.do_get(info.endpoints[0].ticket):\n    print(chunk.data)`}</pre>
        <h3>Rust Example</h3>
        <pre>{`use arrow_flight::{FlightClient, FlightDescriptor};\nuse futures::TryStreamExt;\nuse tonic::transport::Channel;\n\nlet channel = Channel::from_static("http://localhost:50051").connect().await?;\nlet mut client = FlightClient::new(channel);\nlet command = serde_json::json!({\n    "catalog": "local", "database": "public", "sql": "SELECT 42 AS n"\n});\nlet info = client.get_flight_info(FlightDescriptor::new_cmd(command.to_string())).await?;\nlet mut batches = client.do_get(info.endpoint[0].ticket.clone().unwrap()).await?;\nwhile let Some(batch) = batches.try_next().await? {\n    println!("{} rows", batch.num_rows());\n}`}</pre>
      </section>
      <section className="reference-panel">
        <h2>Flight Protocol Reference</h2>
        <p className="small muted">
          Generated from Apache Arrow Rust 58.4.2's Flight.proto using
          protoc-gen-doc. The generic contract includes optional operations that
          Probe does not implement.
        </p>
        <iframe
          title="Arrow Flight Protobuf Reference"
          src="/docs/flight/reference.html"
        />
      </section>
    </div>
  );
}

export default function App() {
  const route = useRoute();
  const [grafanaUrl, setGrafanaUrl] = useState<string>();
  useEffect(() => {
    const controller = new AbortController();
    requestJson<{ grafana_url: string | null }>("/v1/admin/config", {
      signal: controller.signal,
    })
      .then(({ grafana_url }) => setGrafanaUrl(grafana_url ?? undefined))
      .catch(() => setGrafanaUrl(undefined));
    return () => controller.abort();
  }, []);
  const [path, search] = route.split("?", 2);
  const doc = path.startsWith("/docs");
  const catalogExplorer = path === "/catalogs";
  const sqlWorkspace = path === "/sql";
  const telemetry = useTelemetry(!doc && !catalogExplorer && !sqlWorkspace);
  return (
    <div className="app-shell">
      <Sidebar path={path} grafanaUrl={grafanaUrl} />
      <div className="main-area">
        <header className="topbar">
          <span>
            <Workflow size={16} /> Probe <span className="slash">/</span>{" "}
            {doc
              ? "API Reference"
              : catalogExplorer
                ? "Catalog Explorer"
                : sqlWorkspace
                  ? "SQL Workspace"
                  : "Runtime"}
          </span>
          <div className="header-status">
            <i className={telemetry.error ? "offline-dot" : "status-dot"} />
            {telemetry.error
              ? "Disconnected"
              : telemetry.connected
                ? "Operational"
                : "Connecting"}
            <span className="header-divider" />{" "}
            <span className="mono small">v{version}</span>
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
