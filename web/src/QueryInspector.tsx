import { useEffect, useRef, useState } from "react";
import {
  Activity,
  CircleAlert,
  Code2,
  Copy,
  LoaderCircle,
  Square,
  X,
} from "lucide-react";
import { requestJson } from "./catalogApi";
import { isQueryActive } from "./types";
import type {
  ObservedFlowEvent,
  QueryActivity,
  QueryDetail,
  QueryProfile,
  SlotPhase,
} from "./types";
import {
  engineName,
  eventLabel,
  formatEnumLabel,
  transportName,
} from "./QueryFlow";

const number = new Intl.NumberFormat("en-US");
const metricNumber = (value: number | null) => value === null ? "—" : number.format(value);
function bytes(value: number | null) {
  if (value === null) return "—";
  if (value >= 1024 ** 3) return `${(value / 1024 ** 3).toFixed(2)} GiB`;
  if (value >= 1024 ** 2) return `${(value / 1024 ** 2).toFixed(2)} MiB`;
  if (value >= 1024) return `${(value / 1024).toFixed(2)} KiB`;
  return `${number.format(value)} B`;
}

function ExecutionProfile({ profile }: { profile: QueryProfile }) {
  const scanBytes = profile.iceberg_scans.filter((scan) => scan.bytes_read !== null).map((scan) => scan.bytes_read!);
  return <section className="query-inspector-section">
    <div className="query-inspector-section-heading">
      <h3>Execution Profile</h3>
      <span className="tag blue">{profile.finalized ? "Final" : "Live"}</span>
    </div>
    {!!profile.iceberg_scans.length && <>
      <div className="query-profile-total">Iceberg Storage Read <strong>{scanBytes.length ? bytes(scanBytes.reduce((sum, value) => sum + value, 0)) : "—"}</strong></div>
      <h4>Iceberg Snapshots</h4>
      {profile.iceberg_scans.map((scan) => <details className="query-profile-operator" key={scan.operator_id} open>
        <summary>{scan.catalog}.{scan.database}.{scan.table}</summary>
        <dl className="query-client-details">
          <div><dt>Snapshot ID</dt><dd className="mono">{scan.snapshot_id ?? "Empty Table"}</dd></div>
          <div><dt>Table UUID</dt><dd className="mono">{scan.table_uuid}</dd></div>
          <div><dt>Snapshot Data Files</dt><dd>{metricNumber(scan.snapshot_data_files)}</dd></div>
          <div><dt>Files Selected</dt><dd>{number.format(scan.files_selected)}</dd></div>
          <div><dt>Files Pruned</dt><dd>{metricNumber(scan.files_pruned)}</dd></div>
          <div><dt>Selected File Size</dt><dd>{bytes(scan.selected_file_bytes)}</dd></div>
          <div><dt>Storage Bytes Read</dt><dd>{bytes(scan.bytes_read)}</dd></div>
          <div><dt>Scan Wait</dt><dd>{number.format(scan.read_wait_ms)} ms</dd></div>
        </dl>
      </details>)}
    </>}
    <details className="query-profile-operator" open>
      <summary>Physical Plan</summary>
      <pre><code>{profile.physical_plan}</code></pre>
    </details>
    <h4>Operator Metrics</h4>
    {profile.operators.map((operator) => <details className="query-profile-operator" key={operator.id}>
      <summary><span className="mono muted">#{operator.id}</span> {operator.name} <small className="muted">{operator.metrics.length} Metrics</small></summary>
      {operator.metrics.length > 0 ? <dl className="query-inspector-metrics">
        {operator.metrics.map((metric) => <div key={metric.name}><dt>{formatEnumLabel(metric.name)}</dt><dd className="mono">{metric.display}</dd></div>)}
      </dl> : <p className="muted small">Operator metrics unavailable.</p>}
    </details>)}
    {profile.truncated && <p className="small muted">Profile reached its bounded retention limit.</p>}
  </section>;
}
const slotPhases: Record<SlotPhase, string> = {
  planning: "Planning",
  execution: "Execution",
  cursor_wait: "Cursor Wait",
  delivery_wait: "Delivery Wait",
};
const time = (value: number) =>
  new Date(value).toLocaleTimeString([], {
    hour12: false,
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    fractionalSecondDigits: 3,
  });
export default function QueryInspector({
  id,
  query,
  events,
  onClose,
}: {
  id: string;
  query?: QueryActivity;
  events: ObservedFlowEvent[];
  onClose: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [detail, setDetail] = useState<QueryDetail>();
  const [error, setError] = useState("");
  const [copied, setCopied] = useState(false);
  const [cancelling, setCancelling] = useState(false);
  const [cancelError, setCancelError] = useState("");

  useEffect(() => {
    const element = dialog.current;
    element?.showModal();
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    async function refresh() {
      try {
        const result = await requestJson<QueryDetail>(`/v1/admin/queries/${encodeURIComponent(id)}`, { signal: controller.signal });
        if (controller.signal.aborted) return;
        setDetail(result);
        setError("");
        if (isQueryActive(result.query) || result.query.cache?.status === "pending") timer = setTimeout(() => void refresh(), 1000);
      } catch (err) {
        if (controller.signal.aborted) return;
        setError(err instanceof Error ? err.message : "Unable to load query details.");
        timer = setTimeout(() => void refresh(), 2000);
      }
    }
    void refresh();
    return () => {
      controller.abort();
      clearTimeout(timer);
      element?.close();
    };
  }, [id]);

  const activity =
    query && (!detail || query.updated_at_ms >= detail.query.updated_at_ms)
      ? query
      : detail?.query;
  const slot = activity?.slot;
  const canCancel = !!activity && isQueryActive(activity);
  const timeline = events
    .filter((event) => event.query.id === id)
    .slice(0, 16)
    .reverse();

  async function copySql() {
    if (!detail) return;
    try {
      await navigator.clipboard.writeText(detail.sql);
      setCopied(true);
    } catch {
      setCopied(false);
    }
  }

  async function cancelQuery() {
    setCancelling(true);
    setCancelError("");
    try {
      await requestJson(`/v1/admin/queries/${encodeURIComponent(id)}/cancel`, { method: "POST" });
    } catch (error) {
      setCancelError(error instanceof Error ? error.message : "Cancellation Failed");
      setCancelling(false);
    }
  }

  return (
    <dialog
      className="query-inspector"
      ref={dialog}
      aria-labelledby="query-inspector-title"
      onCancel={(event) => {
        event.preventDefault();
        onClose();
      }}
    >
      <header className="query-inspector-header">
        <div>
          <h2 id="query-inspector-title">
            <Activity size={19} /> Query Inspector
          </h2>
          <p className="mono" title={id}>
            {id}
          </p>
        </div>
        <button
          type="button"
          className="query-inspector-close"
          aria-label="Close Query Inspector"
          onClick={onClose}
        >
          <X size={20} />
        </button>
      </header>
      <div className="query-inspector-body">
        {activity && (
          <>
            <div className="query-inspector-status">
              <span
                className={`tag ${activity.status === "completed" ? "teal" : ["failed", "rejected"].includes(activity.status) ? "red" : ["queued", "awaiting_cursor"].includes(activity.status) ? "amber" : "blue"}`}
              >
                <i />
                Execution {formatEnumLabel(activity.status)}
              </span>
              {activity.metadata_only ? <span className="tag"><i /> Schema Only</span> : activity.delivery_status && <span className={`tag ${activity.delivery_status === "completed" ? "teal" : ["interrupted", "abandoned"].includes(activity.delivery_status) ? "red" : "amber"}`}><i /> Delivery {formatEnumLabel(activity.delivery_status)}</span>}
              {activity.cache && <span className={`tag ${["hit", "stored"].includes(activity.cache.status) ? "teal" : activity.cache.status === "rejected" || activity.cache.status === "pending" ? "amber" : ""}`}><i /> Cache {formatEnumLabel(activity.cache.status)}</span>}
              <span className="mono muted">
                {activity.catalog} / {activity.database}
              </span>
              {activity.stop_reason && (
                <span className="muted">{formatEnumLabel(activity.stop_reason)}</span>
              )}
              {canCancel && <button className="outline-button sql-cancel" disabled={cancelling} onClick={() => void cancelQuery()}><Square size={13} /> {cancelling ? "Cancelling…" : "Cancel Query"}</button>}
            </div>
            <dl className="query-inspector-metrics">
              <div>
                <dt>Origin</dt>
                <dd>{transportName(activity.transport)}</dd>
              </div>
              <div>
                <dt>Engine</dt>
                <dd title={activity.engine_uuid ?? undefined}>
                  {activity.cache_hit ? "Result Cache" : activity.engine_id === null
                    ? "Unassigned"
                    : engineName(activity.engine_id)}
                  {activity.engine_uuid && <small className="mono muted"> · {activity.engine_uuid.slice(0, 8)}</small>}
                </dd>
              </div>
              {activity.cache && <>
                <div><dt>Cache Population</dt><dd>{formatEnumLabel(activity.cache.status)}</dd></div>
                {activity.cache.requested_ttl_seconds !== null && <div><dt>Requested Cache TTL</dt><dd>{number.format(activity.cache.requested_ttl_seconds)} s</dd></div>}
                {activity.cache.reason && <div><dt>Cache Rejection Reason</dt><dd>{formatEnumLabel(activity.cache.reason)}</dd></div>}
              </>}
              {activity.backend_uuid && <div><dt>Backend UUID</dt><dd className="mono" title={activity.backend_uuid}>{activity.backend_uuid}</dd></div>}
              {activity.engine_uuid && <div><dt>Engine UUID</dt><dd className="mono" title={activity.engine_uuid}>{activity.engine_uuid}</dd></div>}
              {detail?.trace_id && <div><dt>Trace ID{detail.trace_sampled ? "" : " (Unsampled)"}</dt><dd className="mono" title={detail.trace_id}>{detail.trace_id}</dd></div>}
              <div>
                <dt>Admission Wait</dt>
                <dd>
                  {activity.queue_ms === null ? "—" : `${activity.queue_ms} ms`}
                </dd>
              </div>
              <div>
                <dt>Duration</dt>
                <dd>
                  {activity.duration_ms === null
                    ? `${Math.max(0, Date.now() - activity.received_at_ms)} ms`
                    : `${activity.duration_ms} ms`}
                </dd>
              </div>
              <div>
                <dt>Rows Produced</dt>
                <dd>{number.format(activity.rows)}</dd>
              </div>
              <div>
                <dt>Batches Produced</dt>
                <dd>{number.format(activity.batches)}</dd>
              </div>
              <div>
                <dt>Rows Emitted</dt>
                <dd>{number.format(activity.delivered_rows)}</dd>
              </div>
              <div>
                <dt>Batches Emitted</dt>
                <dd>{number.format(activity.delivered_batches)}</dd>
              </div>
              <div>
                <dt>Output Channel</dt>
                <dd>
                  {activity.delivery_channel
                    ? transportName(activity.delivery_channel)
                    : "—"}
                </dd>
              </div>
              <div>
                <dt>Received</dt>
                <dd>{time(activity.received_at_ms)}</dd>
              </div>
            </dl>
            {slot && (
              <section className="query-inspector-section">
                <div className="query-inspector-section-heading">
                  <h3>Engine Slot Time</h3>
                  {slot.phase && (
                    <span className="tag blue">{slotPhases[slot.phase]}</span>
                  )}
                </div>
                <dl className="query-inspector-metrics">
                  {Object.entries(slotPhases).map(([phase, label]) => (
                    <div key={phase}>
                      <dt>{label}</dt>
                      <dd>{number.format(slot[`${phase as SlotPhase}_ms`])} ms</dd>
                    </div>
                  ))}
                </dl>
              </section>
            )}
          </>
        )}
        {cancelError && <div className="query-inspector-error" role="alert"><CircleAlert size={17} />{cancelError}</div>}
        {error ? (
          <div className="query-inspector-error" role="alert">
            <CircleAlert size={17} />
            {error}
          </div>
        ) : !detail ? (
          <div className="query-inspector-loading">
            <LoaderCircle size={18} className="tree-spinner" /> Loading original
            query…
          </div>
        ) : (
          <>
            <section className="query-inspector-section">
              <div className="query-inspector-section-heading">
                <h3>Client</h3>
              </div>
              <dl className="query-client-details">
                <div>
                  <dt>Client ID (Reported)</dt>
                  <dd>{detail.client.client_id ?? "Not provided"}</dd>
                </div>
                <div>
                  <dt>Peer Address</dt>
                  <dd className="mono">
                    {detail.client.remote_addr ?? "Unavailable"}
                  </dd>
                </div>
                <div>
                  <dt>User Agent</dt>
                  <dd>{detail.client.user_agent ?? "Not provided"}</dd>
                </div>
              </dl>
            </section>
            <section className="query-inspector-section">
              <div className="query-inspector-section-heading">
                <h3>
                  <Code2 size={16} /> Original SQL
                </h3>
                <button
                  className="outline-button"
                  type="button"
                  onClick={() => void copySql()}
                >
                  <Copy size={14} />
                  {copied ? "Copied" : "Copy SQL"}
                </button>
              </div>
              <pre>
                <code>{detail.sql}</code>
              </pre>
              {detail.sql_truncated && (
                <p className="small muted">
                  Showing the first 64 KiB of the original SQL.
                </p>
              )}
            </section>
            {detail.profile && <ExecutionProfile profile={detail.profile} />}
          </>
        )}
        {timeline.length > 0 && (
          <section className="query-inspector-section">
            <div className="query-inspector-section-heading">
              <h3>Observed Lifecycle</h3>
            </div>
            <ol className="query-inspector-timeline">
              {timeline.map((event) => (
                <li key={event.sequence}>
                  <time className="mono">{time(event.observedAt)}</time>
                  <strong>{eventLabel(event)}</strong>
                  {event.kind !== "state" && (
                    <span className="mono muted">
                      {number.format(event.rows)} rows
                    </span>
                  )}
                </li>
              ))}
            </ol>
          </section>
        )}
      </div>
    </dialog>
  );
}
