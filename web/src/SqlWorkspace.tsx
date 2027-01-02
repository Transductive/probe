import { useEffect, useRef, useState } from "react";
import {
  ArrowDownToLine,
  ArrowLeft,
  ArrowRight,
  ArrowUpRight,
  CheckCircle2,
  CircleAlert,
  Clock3,
  Code2,
  Cpu,
  Database,
  FileCode,
  Layers3,
  LoaderCircle,
  Play,
  RefreshCw,
  ShieldCheck,
  Square,
  Table2,
  Terminal,
} from "lucide-react";
import SqlEditor, { type SqlEditorHandle } from "./SqlEditor";
import {
  catalogsUrl,
  databasesUrl,
  tablesUrl,
  type CatalogSummary,
} from "./catalogApi";
import { useCollection } from "./useCollection";
import {
  downloadBlob,
  exportQueryToFile,
  ndjsonDownload,
  streamQuery,
  type ExportFormat,
  type ResultProgress,
  type SqlQuery,
} from "./sqlResults";
import "./sql.css";

const sampleSql = `SELECT
  n AS id,
  n * n AS square,
  CASE WHEN n % 2 = 0 THEN 'even' ELSE 'odd' END AS parity
FROM generate_series(1, 100) AS t(n);\n`;
let draft: SqlQuery = { catalog: "local", database: "public", sql: sampleSql };

function tableQuery(name: string) {
  return `SELECT *\nFROM "${name.replaceAll('"', '""')}"\nLIMIT 100;\n`;
}

type Status =
  "ready" | "running" | "streaming" | "complete" | "cancelled" | "failed";
interface RunState {
  status: Status;
  query?: SqlQuery;
  data?: ResultProgress;
  arrow?: Blob | null;
  error?: string;
  elapsed: number;
}
const labels: Record<Status, string> = {
  ready: "Ready",
  running: "Submitting",
  streaming: "Streaming",
  complete: "Completed",
  cancelled: "Cancelled",
  failed: "Failed",
};
const number = new Intl.NumberFormat("en-US");
const milliseconds = (value: number) =>
  value >= 1000 ? `${(value / 1000).toFixed(2)} s` : `${Math.round(value)} ms`;
const size = (value: number) =>
  value >= 1048576
    ? `${(value / 1048576).toFixed(1)} MiB`
    : `${(value / 1024).toFixed(1)} KiB`;

function ResultGrid({
  result,
  page,
  setPage,
}: {
  result: RunState;
  page: number;
  setPage: (page: number) => void;
}) {
  const data = result.data;
  if (!data) {
    return (
      <div className="sql-result-empty">
        {result.status === "running" ? (
          <LoaderCircle size={28} className="sql-spinner" />
        ) : (
          <Table2 size={30} />
        )}
        <b>
          {result.status === "running"
            ? "Waiting for query results"
            : result.status === "failed"
              ? "Query failed"
              : result.status === "cancelled"
                ? "Query cancelled"
                : "Run a query to see results"}
        </b>
        {result.status === "ready" && (
          <span>Record batches and query metrics appear here.</span>
        )}
      </div>
    );
  }
  const pageSize = Math.max(
    1,
    Math.min(100, Math.floor(8000 / Math.max(1, data.columns.length))),
  );
  const pages = Math.max(1, Math.ceil(data.preview.length / pageSize));
  const current = Math.min(page, pages - 1);
  const start = current * pageSize;
  const rows = data.preview.slice(start, start + pageSize);
  return (
    <>
      <div
        className="sql-grid-scroll"
        role="region"
        aria-label="Query Results Grid"
        tabIndex={0}
      >
        <table className="sql-grid">
          <thead>
            <tr>
              <th className="sql-row-number">#</th>
              {data.columns.map((column, index) => (
                <th
                  key={index}
                  title={`${column.name} · ${column.type}${column.nullable ? " · nullable" : ""}`}
                >
                  <strong>{column.name}</strong>
                  <small>{column.type}</small>
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {rows.map((row, index) => (
              <tr key={start + index}>
                <td className="sql-row-number">
                  {number.format(start + index + 1)}
                </td>
                {row.map((cell, column) => (
                  <td
                    key={column}
                    className={cell === null ? "sql-null" : ""}
                    title={cell === null ? "NULL" : cell}
                  >
                    {cell === null ? "NULL" : cell}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
        {data.preview.length === 0 && (
          <div className="sql-result-empty compact">
            {result.status === "streaming" ? (
              <LoaderCircle size={22} className="sql-spinner" />
            ) : (
              <Table2 size={23} />
            )}
            {result.status === "streaming"
              ? "Waiting for rows…"
              : "No rows returned."}
          </div>
        )}
      </div>
      <div className="sql-grid-footer">
        <span>
          {data.preview.length > 0
            ? `Showing ${number.format(start + 1)}–${number.format(start + rows.length)} of ${number.format(data.preview.length)} preview rows`
            : "0 preview rows"}
          {data.rows > data.preview.length && (
            <span className="muted">
              {" "}
              · {number.format(data.rows)} total rows
            </span>
          )}
        </span>
        {pages > 1 && (
          <div className="sql-pagination">
            <button
              type="button"
              className="sql-icon-button"
              aria-label="Previous Result Page"
              disabled={current === 0}
              onClick={() => setPage(current - 1)}
            >
              <ArrowLeft size={14} />
            </button>
            <span>
              {current + 1} / {pages}
            </span>
            <button
              type="button"
              className="sql-icon-button"
              aria-label="Next Result Page"
              disabled={current === pages - 1}
              onClick={() => setPage(current + 1)}
            >
              <ArrowRight size={14} />
            </button>
          </div>
        )}
      </div>
    </>
  );
}

export default function SqlWorkspace({ search }: { search: string }) {
  const params = new URLSearchParams(search);
  const [sql, setSql] = useState(() =>
    params.has("table") ? tableQuery(params.get("table")!) : draft.sql,
  );
  const [catalogChoice, setCatalogChoice] = useState(
    params.get("catalog") ?? draft.catalog,
  );
  const [databaseChoice, setDatabaseChoice] = useState({
    catalog: params.get("catalog") ?? draft.catalog,
    name: params.get("database") ?? draft.database,
  });
  const [revision, setRevision] = useState(0);
  const [cacheMode, setCacheMode] = useState(draft.cache?.bypass ? "bypass" : draft.cache?.ttl_seconds ? "populate" : "existing");
  const [cacheTtl, setCacheTtl] = useState(String(draft.cache?.ttl_seconds ?? 300));
  const [selected, setSelected] = useState(false);
  const [result, setResult] = useState<RunState>({
    status: "ready",
    elapsed: 0,
  });
  const [operation, setOperation] = useState<"query" | "export" | null>(null);
  const [exportMessage, setExportMessage] = useState("");
  const [exportError, setExportError] = useState("");
  const [nativeNdjson, setNativeNdjson] = useState(false);
  const [page, setPage] = useState(0);
  const editor = useRef<SqlEditorHandle>(null);
  const active = useRef<AbortController | null>(null);

  const catalogs = useCollection<{ catalogs: CatalogSummary[] }>(
    catalogsUrl,
    revision,
  );
  const catalogList = catalogs.data?.catalogs ?? [];
  const catalog =
    catalogList.find((item) => item.name === catalogChoice)?.name ??
    catalogList[0]?.name;
  const databases = useCollection<{ databases: string[] }>(
    catalog ? databasesUrl(catalog) : undefined,
    revision,
  );
  const databaseList = databases.data?.databases ?? [];
  const database =
    (databaseChoice.catalog === catalog
      ? databaseList.find((name) => name === databaseChoice.name)
      : undefined) ?? databaseList[0];
  const tables = useCollection<{ tables: string[] }>(
    catalog && database ? tablesUrl(catalog, database) : undefined,
    revision,
  );
  const metadataError = catalogs.error || databases.error || tables.error;
  const ttlValid = Number.isSafeInteger(Number(cacheTtl)) && Number(cacheTtl) > 0;
  const cache = cacheMode === "bypass" ? { bypass: true }
    : cacheMode === "populate" && ttlValid ? { ttl_seconds: Number(cacheTtl) } : undefined;

  useEffect(() => {
    draft = {
      catalog: catalog ?? catalogChoice,
      database: database ?? databaseChoice.name,
      sql,
      cache: cacheMode === "bypass" ? { bypass: true } : cacheMode === "populate" && ttlValid ? { ttl_seconds: Number(cacheTtl) } : undefined,
    };
  }, [catalog, database, catalogChoice, databaseChoice.name, sql, cacheMode, cacheTtl, ttlValid]);

  useEffect(() => () => active.current?.abort(), []);

  function openTable(name: string) {
    setSql(tableQuery(name));
    setSelected(false);
    editor.current?.focus();
  }

  async function run() {
    if (active.current || !catalog || !database || (cacheMode === "populate" && !ttlValid)) return;
    const statement = editor.current?.query() ?? sql;
    if (!statement.trim()) return;
    const query: SqlQuery = { catalog, database, sql: statement, cache };
    const controller = new AbortController();
    active.current = controller;
    setOperation("query");
    setResult({ status: "running", query, elapsed: 0 });
    setPage(0);
    setExportError("");
    setExportMessage("");
    setNativeNdjson(false);
    const start = performance.now();
    const elapsed = () => performance.now() - start;
    const timer = window.setInterval(
      () => setResult((previous) => ({ ...previous, elapsed: elapsed() })),
      150,
    );
    try {
      const streamed = await streamQuery(query, controller.signal, (data) =>
        setResult({
          status: "streaming",
          query,
          data,
          elapsed: elapsed(),
        }),
      );
      const { arrow, ...data } = streamed;
      setResult({ status: "complete", query, data, arrow, elapsed: elapsed() });
    } catch (err) {
      setResult((previous) => ({
        ...previous,
        status: controller.signal.aborted ? "cancelled" : "failed",
        error: controller.signal.aborted
          ? undefined
          : err instanceof Error
            ? err.message
            : "Query failed.",
        elapsed: elapsed(),
      }));
    } finally {
      window.clearInterval(timer);
      active.current = null;
      setOperation(null);
    }
  }

  async function download(format: ExportFormat) {
    if (active.current || result.status !== "complete" || !result.query) return;
    const controller = new AbortController();
    active.current = controller;
    setOperation("export");
    setExportError("");
    setExportMessage("");
    const filename = `probe-${result.data?.queryId.slice(0, 8) || "result"}.${format === "arrow" ? "arrow" : "ndjson"}`;
    const directFile = !result.arrow || (format === "ndjson" && nativeNdjson);
    try {
      if (directFile) {
        await exportQueryToFile(
          result.query,
          format,
          controller.signal,
          filename,
        );
        setExportMessage(
          `Saved ${format === "arrow" ? "Arrow IPC" : "NDJSON"} export.`,
        );
      } else if (result.arrow) {
        const blob =
          format === "arrow"
            ? result.arrow
            : await ndjsonDownload(result.arrow, controller.signal);
        controller.signal.throwIfAborted();
        downloadBlob(blob, filename);
        setExportMessage(
          `Downloaded ${format === "arrow" ? "Arrow IPC" : "NDJSON"} result.`,
        );
      }
    } catch (err) {
      if (
        controller.signal.aborted ||
        (err instanceof DOMException && err.name === "AbortError")
      )
        setExportMessage("Export cancelled.");
      else {
        const message = err instanceof Error ? err.message : "Export failed.";
        if (message.includes("64 MiB")) setNativeNdjson(true);
        setExportError(message);
      }
    } finally {
      active.current = null;
      setOperation(null);
    }
  }

  const canRun = !!catalog && !!database && !!sql.trim() && !operation && (cacheMode !== "populate" || ttlValid);
  const canExport = result.status === "complete" && !operation;
  const data = result.data;
  const statusIcon =
    result.status === "complete" ? (
      <CheckCircle2 size={15} />
    ) : result.status === "failed" ? (
      <CircleAlert size={15} />
    ) : result.status === "running" || result.status === "streaming" ? (
      <LoaderCircle size={14} className="sql-spinner" />
    ) : result.status === "cancelled" ? (
      <Square size={13} />
    ) : (
      <span className="sql-status-dot" />
    );
  return (
    <div className="page sql-page">
      <div className="page-heading">
        <div>
          <div className="eyebrow">
            <Terminal size={14} /> Query Workspace
          </div>
          <h1>SQL Workspace</h1>
          <p>Run SQL against Iceberg and inspect streamed Arrow results.</p>
        </div>
        <span className="sql-read-only">
          <ShieldCheck size={16} /> Read-Only Queries
        </span>
      </div>
      <div className="sql-layout">
        <aside className="sql-context">
          <header className="sql-context-header">
            <h2>
              <Database size={17} /> Query Context
            </h2>
            <button
              type="button"
              className="sql-icon-button"
              title="Refresh Catalog Metadata"
              aria-label="Refresh Catalog Metadata"
              onClick={() => setRevision((value) => value + 1)}
            >
              <RefreshCw size={15} />
            </button>
          </header>
          <div className="sql-context-fields">
            <label className="sql-select-field">
              <span>Catalog</span>
              <select
                aria-label="Catalog"
                value={catalog ?? ""}
                disabled={catalogs.loading || !catalogList.length}
                onChange={(event) => {
                  setCatalogChoice(event.target.value);
                  setDatabaseChoice({ catalog: event.target.value, name: "" });
                }}
              >
                {!catalogList.length && (
                  <option value="">
                    {catalogs.loading ? "Loading…" : "No Catalogs"}
                  </option>
                )}
                {catalogList.map((item) => (
                  <option key={item.name} value={item.name}>
                    {item.name}
                  </option>
                ))}
              </select>
            </label>
            <label className="sql-select-field">
              <span>Database</span>
              <select
                aria-label="Database"
                value={database ?? ""}
                disabled={databases.loading || !databaseList.length}
                onChange={(event) =>
                  setDatabaseChoice({
                    catalog: catalog!,
                    name: event.target.value,
                  })
                }
              >
                {!databaseList.length && (
                  <option value="">
                    {databases.loading ? "Loading…" : "No Databases"}
                  </option>
                )}
                {databaseList.map((name) => (
                  <option key={name} value={name}>
                    {name}
                  </option>
                ))}
              </select>
            </label>
            <label className="sql-select-field">
              <span>Query Cache</span>
              <select aria-label="Query Cache" value={cacheMode} onChange={(event) => setCacheMode(event.target.value)}>
                <option value="existing">Use Existing Cache</option>
                <option value="populate">Cache On Miss</option>
                <option value="bypass">Bypass Cache</option>
              </select>
            </label>
            {cacheMode === "populate" && (
              <label className="sql-select-field">
                <span>Cache TTL (Seconds)</span>
                <input type="number" min={1} step={1} value={cacheTtl} onChange={(event) => setCacheTtl(event.target.value)} aria-invalid={!ttlValid} />
              </label>
            )}
            {metadataError && (
              <div className="sql-context-error" role="alert">
                <CircleAlert size={15} /> {metadataError}
              </div>
            )}
          </div>
          <div className="sql-context-tables">
            <h3>
              <Table2 size={15} /> Tables{" "}
              <span>{tables.data?.tables.length ?? "—"}</span>
            </h3>
            {tables.loading ? (
              <div className="sql-context-empty">
                <LoaderCircle size={15} className="sql-spinner" /> Loading
                tables…
              </div>
            ) : tables.data?.tables.length ? (
              <ul className="sql-table-list">
                {tables.data.tables.map((name) => (
                  <li key={name}>
                    <button
                      type="button"
                      onClick={() => openTable(name)}
                      title={`Generate Query for ${name}`}
                    >
                      <Table2 size={15} />
                      <span>{name}</span>
                      <ArrowUpRight size={13} />
                    </button>
                  </li>
                ))}
              </ul>
            ) : (
              <div className="sql-context-empty">
                {database
                  ? "No registered tables in this database."
                  : "Select a database to browse tables."}
              </div>
            )}
          </div>
          <a className="sql-explorer-link" href="#/catalogs">
            Catalog Explorer <ArrowUpRight size={14} />
          </a>
        </aside>
        <div className="sql-workbench">
          <section className="sql-editor-panel" aria-label="SQL Query Editor">
            <header className="sql-panel-header">
              <div className="sql-panel-title">
                <FileCode size={18} />
                <h2>Query</h2>
                <span className="sql-language">SQL</span>
              </div>
              <div className="sql-toolbar-actions">
                <button
                  className="primary-button"
                  type="button"
                  disabled={!canRun}
                  onClick={() => void run()}
                >
                  <Play size={15} /> {selected ? "Run Selection" : "Run Query"}
                </button>
                <button
                  className="outline-button sql-cancel"
                  type="button"
                  disabled={!operation}
                  onClick={() => active.current?.abort()}
                >
                  <Square size={14} /> Cancel
                </button>
              </div>
            </header>
            <SqlEditor
              ref={editor}
              value={sql}
              onChange={setSql}
              onRun={() => void run()}
              onSelection={setSelected}
            />
            <footer className="sql-editor-footer">
              <span>
                <Code2 size={14} /> {catalog ?? "—"}{" "}
                <span className="muted">/</span> {database ?? "—"}
              </span>
              <span>
                <kbd>Ctrl</kbd> + <kbd>Enter</kbd> Run
                {selected ? " Selection" : ""}
              </span>
            </footer>
          </section>
          <section className="sql-results-panel" aria-label="Query Results">
            <header className="sql-panel-header sql-results-header">
              <div className="sql-panel-title">
                <Table2 size={18} />
                <h2>Results</h2>
                <span className={`sql-status ${result.status}`} role="status">
                  {statusIcon}
                  {labels[result.status]}
                </span>
              </div>
              <div className="sql-toolbar-actions">
                <button
                  type="button"
                  className="outline-button"
                  disabled={!canExport}
                  onClick={() => void download("arrow")}
                  title={
                    result.arrow === null
                      ? "Re-run the last query and save directly to a file"
                      : "Download Arrow IPC result"
                  }
                >
                  <ArrowDownToLine size={15} />{" "}
                  {result.arrow === null ? "Save Arrow (Rerun)" : "Arrow IPC"}
                </button>
                <button
                  type="button"
                  className="outline-button"
                  disabled={!canExport}
                  onClick={() => void download("ndjson")}
                  title={
                    result.arrow === null || nativeNdjson
                      ? "Re-run the last query and save directly to a file"
                      : "Download NDJSON result"
                  }
                >
                  <ArrowDownToLine size={15} />{" "}
                  {result.arrow === null || nativeNdjson
                    ? "Save NDJSON (Rerun)"
                    : "NDJSON"}
                </button>
              </div>
            </header>
            <div className="sql-metrics">
              <div>
                <span>
                  <Table2 size={14} /> Rows
                </span>
                <strong>{data ? number.format(data.rows) : "—"}</strong>
              </div>
              <div>
                <span>
                  <Clock3 size={14} /> Elapsed
                </span>
                <strong>
                  {result.status === "ready"
                    ? "—"
                    : milliseconds(result.elapsed)}
                </strong>
              </div>
              <div>
                <span>
                  <Cpu size={14} /> Engine
                </span>
                <strong title={[data?.engineUuid, data?.backendUuid].filter(Boolean).join(" · ") || undefined}>
                  {data?.cacheHit ? "Cache Hit" : data?.engineId != null
                    ? `Engine ${String(data.engineId + 1).padStart(2, "0")}`
                    : "—"}
                </strong>
              </div>
              <div>
                <span>
                  <Layers3 size={14} /> Batches
                </span>
                <strong>{data ? number.format(data.batches) : "—"}</strong>
              </div>
              <div>
                <span>
                  <ArrowDownToLine size={14} /> Received
                </span>
                <strong>{data ? size(data.bytes) : "—"}</strong>
              </div>
            </div>
            {result.error && (
              <div className="sql-error" role="alert">
                <CircleAlert size={16} />
                <span>{result.error}</span>
              </div>
            )}
            {exportError && (
              <div className="sql-error" role="alert">
                <CircleAlert size={16} />
                <span>{exportError}</span>
              </div>
            )}
            {(exportMessage || operation === "export") && (
              <div className="sql-export-status" role="status">
                {operation === "export" && (
                  <LoaderCircle size={15} className="sql-spinner" />
                )}
                {operation === "export" ? "Preparing export…" : exportMessage}
              </div>
            )}
            {result.status === "complete" && result.arrow === null && (
              <div className="sql-export-status">
                Result exceeds the 64 MiB download buffer. Save options re-run
                this query and stream directly to a file.
              </div>
            )}
            <ResultGrid result={result} page={page} setPage={setPage} />
            {result.query && (
              <div className="sql-result-identity">
                <span className="mono">
                  {result.query.catalog} / {result.query.database}
                </span>
                {data?.queryId && (
                  <span className="mono" title={data.queryId}>
                    Query {data.queryId.slice(0, 8)}
                  </span>
                )}
              </div>
            )}
          </section>
        </div>
      </div>
    </div>
  );
}
