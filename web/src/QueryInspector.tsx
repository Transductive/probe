import { useEffect, useRef, useState } from "react";
import {
  Activity,
  CircleAlert,
  Code2,
  Copy,
  LoaderCircle,
  X,
} from "lucide-react";
import { requestJson } from "./catalogApi";
import type { ObservedFlowEvent, QueryActivity, QueryDetail } from "./types";
import { engineName, eventLabel, transportName } from "./QueryFlow";

const number = new Intl.NumberFormat("en-US");
const time = (value: number) =>
  new Date(value).toLocaleTimeString([], {
    hour12: false,
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    fractionalSecondDigits: 3,
  });
const status = (value: string) =>
  value.replaceAll("_", " ").replace(/^./, (char) => char.toUpperCase());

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

  useEffect(() => {
    const element = dialog.current;
    element?.showModal();
    const controller = new AbortController();
    requestJson<QueryDetail>(`/v1/admin/queries/${encodeURIComponent(id)}`, {
      signal: controller.signal,
    })
      .then(setDetail)
      .catch((err: unknown) => {
        if (!controller.signal.aborted)
          setError(
            err instanceof Error
              ? err.message
              : "Unable to load query details.",
          );
      });
    return () => {
      controller.abort();
      element?.close();
    };
  }, [id]);

  const activity =
    query && (!detail || query.updated_at_ms >= detail.query.updated_at_ms)
      ? query
      : detail?.query;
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
            <Activity size={19} /> Query inspector
          </h2>
          <p className="mono" title={id}>
            {id}
          </p>
        </div>
        <button
          type="button"
          className="query-inspector-close"
          aria-label="Close query inspector"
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
                {status(activity.status)}
              </span>
              <span className="mono muted">
                {activity.catalog} / {activity.database}
              </span>
            </div>
            <dl className="query-inspector-metrics">
              <div>
                <dt>Origin</dt>
                <dd>{transportName(activity.transport)}</dd>
              </div>
              <div>
                <dt>Engine</dt>
                <dd>
                  {activity.engine_id === null
                    ? "Unassigned"
                    : engineName(activity.engine_id)}
                </dd>
              </div>
              <div>
                <dt>Admission wait</dt>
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
                <dt>Rows produced</dt>
                <dd>{number.format(activity.rows)}</dd>
              </div>
              <div>
                <dt>Batches produced</dt>
                <dd>{number.format(activity.batches)}</dd>
              </div>
              <div>
                <dt>Rows emitted</dt>
                <dd>{number.format(activity.delivered_rows)}</dd>
              </div>
              <div>
                <dt>Batches emitted</dt>
                <dd>{number.format(activity.delivered_batches)}</dd>
              </div>
              <div>
                <dt>Output channel</dt>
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
          </>
        )}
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
                  <dt>Client ID (reported)</dt>
                  <dd>{detail.client.client_id ?? "Not provided"}</dd>
                </div>
                <div>
                  <dt>Peer address</dt>
                  <dd className="mono">
                    {detail.client.remote_addr ?? "Unavailable"}
                  </dd>
                </div>
                <div>
                  <dt>User agent</dt>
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
          </>
        )}
        {timeline.length > 0 && (
          <section className="query-inspector-section">
            <div className="query-inspector-section-heading">
              <h3>Observed lifecycle</h3>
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
