import { useState, type ReactNode } from "react";
import {
  ChevronRight,
  CircleAlert,
  Database,
  ArrowUpRight,
  FolderOpen,
  Layers3,
  LoaderCircle,
  Plus,
  RefreshCw,
  Search,
  Table2,
  Trash2,
  type LucideIcon,
} from "lucide-react";
import CatalogDialog from "./CatalogDialog";
import {
  catalogsUrl,
  databasesUrl,
  requestJson,
  tablesUrl,
  type CatalogSummary,
  type CreateTarget,
} from "./catalogApi";
import "./catalogs.css";
import { useCollection, type Resource } from "./useCollection";

const kindLabels: Record<CatalogSummary["kind"], string> = {
  local: "Local Development",
  rest: "Iceberg REST",
  glue: "AWS Glue",
};

const sourceLabels: Record<CatalogSummary["source"], string> = {
  builtin: "Built-in",
  boot: "Boot",
  runtime: "Runtime",
};

function Panel({
  title,
  icon: Icon,
  count,
  scope,
  action,
  children,
}: {
  title: string;
  icon: LucideIcon;
  count?: number;
  scope?: string;
  action?: ReactNode;
  children: ReactNode;
}) {
  return (
    <section className="catalog-panel" aria-label={title}>
      <header className="catalog-panel-header">
        <div className="catalog-panel-title">
          <Icon size={17} />
          <div>
            <h2>{title}</h2>
            {scope && (
              <span className="mono small muted catalog-scope">{scope}</span>
            )}
          </div>
          {count !== undefined && (
            <span className="catalog-count">{count}</span>
          )}
        </div>
        {action}
      </header>
      {children}
    </section>
  );
}

function CollectionStatus({
  resource,
  loadingLabel,
  emptyLabel,
  empty,
  retry,
}: {
  resource: Resource<unknown>;
  loadingLabel: string;
  emptyLabel: string;
  empty: boolean;
  retry: () => void;
}) {
  if (resource.loading)
    return (
      <div className="catalog-panel-empty" role="status">
        <LoaderCircle size={20} className="catalog-spinner" />
        <span>{loadingLabel}</span>
      </div>
    );
  if (resource.error)
    return (
      <div className="catalog-panel-empty catalog-panel-error" role="alert">
        <CircleAlert size={22} />
        <span>{resource.error}</span>
        <button type="button" className="outline-button" onClick={retry}>
          <RefreshCw size={14} /> Retry
        </button>
      </div>
    );
  if (empty) return <div className="catalog-panel-empty">{emptyLabel}</div>;
  return null;
}

export default function CatalogExplorer() {
  const [revision, setRevision] = useState(0);
  const [catalogChoice, setCatalogChoice] = useState<string>();
  const [databaseChoice, setDatabaseChoice] = useState<{
    catalog: string;
    name: string;
  }>();
  const [tableFilter, setTableFilter] = useState("");
  const [dialog, setDialog] = useState<CreateTarget>();
  const [notice, setNotice] = useState("");
  const [removing, setRemoving] = useState(false);

  const catalogs = useCollection<{ catalogs: CatalogSummary[] }>(
    catalogsUrl,
    revision,
  );
  const catalogList = catalogs.data?.catalogs ?? [];
  const catalog =
    catalogList.find((item) => item.name === catalogChoice) ?? catalogList[0];
  const databases = useCollection<{ databases: string[] }>(
    catalog && catalog.ready !== false ? databasesUrl(catalog.name) : undefined,
    revision,
  );
  const databaseList = databases.data?.databases ?? [];
  const database =
    (databaseChoice?.catalog === catalog?.name
      ? databaseList.find((name) => name === databaseChoice?.name)
      : undefined) ?? databaseList[0];
  const tables = useCollection<{ tables: string[] }>(
    catalog && database ? tablesUrl(catalog.name, database) : undefined,
    revision,
  );
  const tableList = tables.data?.tables ?? [];
  const filteredTables = tableList.filter((name) =>
    name.toLowerCase().includes(tableFilter.trim().toLowerCase()),
  );
  const writable = !!catalog && catalog.kind !== "local" && catalog.ready !== false;

  async function removeCatalog() {
    if (!catalog || catalog.source !== "runtime" || removing) return;
    if (!window.confirm(`Remove the Probe registration for "${catalog.name}"? Its Iceberg data will be retained.`)) return;
    setRemoving(true);
    try {
      await requestJson<void>(`${catalogsUrl}/${encodeURIComponent(catalog.name)}`, { method: "DELETE" });
      setNotice(`Catalog "${catalog.name}" Removed.`);
      setCatalogChoice(undefined);
      setDatabaseChoice(undefined);
      refresh();
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Catalog Removal Failed.");
    } finally {
      setRemoving(false);
    }
  }

  function refresh() {
    setRevision((value) => value + 1);
  }

  function selectCatalog(name: string) {
    setCatalogChoice(name);
    setDatabaseChoice(undefined);
    setTableFilter("");
  }

  function selectDatabase(name: string) {
    if (!catalog) return;
    setDatabaseChoice({ catalog: catalog.name, name });
    setTableFilter("");
  }

  function saved(name: string) {
    if (!dialog) return;
    if (dialog.kind === "catalog") {
      selectCatalog(name);
      setNotice(`Catalog "${name}" registered.`);
    } else if (dialog.kind === "database") {
      setCatalogChoice(dialog.catalog);
      setDatabaseChoice({ catalog: dialog.catalog, name });
      setTableFilter("");
      setNotice(`Database "${name}" created.`);
    } else {
      setCatalogChoice(dialog.catalog);
      setDatabaseChoice({ catalog: dialog.catalog, name: dialog.database });
      setTableFilter("");
      setNotice(`Table "${name}" added.`);
    }
    setDialog(undefined);
    refresh();
  }

  return (
    <div className="page catalog-page">
      <div className="page-heading">
        <div>
          <div className="eyebrow">
            <Database size={14} /> Metadata
          </div>
          <h1>Catalog Explorer</h1>
          <p>Browse and manage Iceberg catalogs, databases and tables.</p>
        </div>
        <div className="catalog-actions">
          <button type="button" className="outline-button" onClick={refresh}>
            <RefreshCw
              size={16}
              className={catalogs.loading ? "catalog-spinner" : ""}
            />{" "}
            Refresh
          </button>
          <button
            type="button"
            className="primary-button"
            onClick={() => setDialog({ kind: "catalog" })}
          >
            <Plus size={17} /> Add Catalog
          </button>
        </div>
      </div>
      {notice && (
        <div className="inline-notice" role="status">
          {notice}
        </div>
      )}
      <div className="catalog-browser">
        <Panel
          title="Catalogs"
          icon={Layers3}
          count={catalogs.data?.catalogs.length}
          action={catalog?.source === "runtime" && (
            <button type="button" className="catalog-add-button" disabled={removing} onClick={() => void removeCatalog()} title="Remove Selected Catalog Registration">
              <Trash2 size={15} /> <span>Remove</span>
            </button>
          )}
        >
          <CollectionStatus
            resource={catalogs}
            loadingLabel="Loading catalogs…"
            emptyLabel="No catalogs registered."
            empty={catalogList.length === 0}
            retry={refresh}
          />
          <ul className="catalog-list">
            {catalogList.map((item) => (
              <li key={item.name}>
                <button
                  type="button"
                  className={`catalog-row catalog-selectable ${item.name === catalog?.name ? "selected" : ""}`}
                  aria-pressed={item.name === catalog?.name}
                  onClick={() => selectCatalog(item.name)}
                >
                  <span className="catalog-row-icon">
                    <Database size={18} />
                  </span>
                  <span className="catalog-row-main">
                    <strong title={item.name}>{item.name}</strong>
                    <small>{kindLabels[item.kind]}{item.ready === false ? " · Reconnecting" : item.circuit ? ` · ${({ closed: "Circuit Closed", open: "Circuit Open", half_open: "Half-Open", disabled: "Breaker Disabled" })[item.circuit.state]}` : ""}{item.storage_circuit?.state === "open" ? " · Storage Circuit Open" : ""}</small>
                  </span>
                  <span className="catalog-source">
                    {sourceLabels[item.source]}
                  </span>
                  <ChevronRight size={15} className="catalog-chevron" />
                </button>
              </li>
            ))}
          </ul>
        </Panel>
        <Panel
          title="Databases"
          icon={FolderOpen}
          scope={catalog?.name}
          count={databases.data?.databases.length}
          action={
            <button
              type="button"
              className="catalog-add-button"
              disabled={!writable}
              onClick={() =>
                catalog &&
                setDialog({ kind: "database", catalog: catalog.name })
              }
              aria-label="Add Database"
              title={
                writable
                  ? "Add Database"
                  : "Select an Iceberg catalog to add a database"
              }
            >
              <Plus size={15} /> <span>Add</span>
            </button>
          }
        >
          <CollectionStatus
            resource={databases}
            loadingLabel="Loading databases…"
            emptyLabel={
              catalog?.ready === false ? "Catalog Unavailable. Automatic Reconnection Is In Progress." : catalog ? "No databases in this catalog." : "Select a catalog."
            }
            empty={databaseList.length === 0}
            retry={refresh}
          />
          <ul className="catalog-list">
            {databaseList.map((name) => (
              <li key={name}>
                <button
                  type="button"
                  className={`catalog-row catalog-selectable ${name === database ? "selected" : ""}`}
                  aria-pressed={name === database}
                  onClick={() => selectDatabase(name)}
                >
                  <span className="catalog-row-icon">
                    <FolderOpen size={17} />
                  </span>
                  <span className="catalog-row-main">
                    <strong title={name}>{name}</strong>
                  </span>
                  <ChevronRight size={15} className="catalog-chevron" />
                </button>
              </li>
            ))}
          </ul>
          {catalog?.kind === "local" && (
            <div className="catalog-panel-note">
              Built-in development catalog · read-only
            </div>
          )}
          {catalog?.circuit && (
            <div className="catalog-panel-note">
              Metadata Calls {catalog.circuit.in_flight} / {catalog.circuit.max_in_flight} · Failures {catalog.circuit.consecutive_failures} / {catalog.circuit.failure_threshold}
              {catalog.circuit.state === "open" && ` · Retry In ${Math.ceil((catalog.circuit.retry_after_ms ?? 0) / 1000)}s`}
            </div>
          )}
          {catalog?.storage_circuit && (
            <div className="catalog-panel-note">
              Storage Calls {catalog.storage_circuit.in_flight} / {catalog.storage_circuit.max_in_flight} · {({ closed: "Circuit Closed", open: "Circuit Open", half_open: "Half-Open", disabled: "Breaker Disabled" })[catalog.storage_circuit.state]}
              {catalog.storage_circuit.state === "open" && ` · Retry In ${Math.ceil((catalog.storage_circuit.retry_after_ms ?? 0) / 1000)}s`}
            </div>
          )}
        </Panel>
        <Panel
          title="Tables"
          icon={Table2}
          scope={
            catalog && database ? `${catalog.name} / ${database}` : undefined
          }
          count={tables.data?.tables.length}
          action={
            <button
              type="button"
              className="catalog-add-button"
              disabled={!writable || !database}
              aria-label="Add Table"
              title={
                writable && database
                  ? "Add Table"
                  : "Select a database in an Iceberg catalog to add a table"
              }
              onClick={() =>
                catalog &&
                database &&
                setDialog({ kind: "table", catalog: catalog.name, database })
              }
            >
              <Plus size={15} /> <span>Add</span>
            </button>
          }
        >
          {tableList.length > 0 && (
            <label className="catalog-search">
              <Search size={16} />
              <input
                value={tableFilter}
                onChange={(event) => setTableFilter(event.target.value)}
                aria-label="Filter Tables"
                placeholder="Filter Tables"
              />
            </label>
          )}
          <CollectionStatus
            resource={tables}
            loadingLabel="Loading tables…"
            emptyLabel={
              database ? "No tables in this database." : "Select a database."
            }
            empty={tableList.length === 0}
            retry={refresh}
          />
          <ul className="catalog-list">
            {filteredTables.map((name) => (
              <li key={name}>
                <a
                  className="catalog-row catalog-selectable"
                  href={`#/sql?${new URLSearchParams({ catalog: catalog!.name, database: database!, table: name })}`}
                  aria-label={`Query Table ${name}`}
                  title="Open Table in SQL Workspace"
                >
                  <span className="catalog-row-icon">
                    <Table2 size={17} />
                  </span>
                  <span className="catalog-row-main">
                    <strong title={name}>{name}</strong>
                  </span>
                  <ArrowUpRight size={15} className="catalog-chevron" />
                </a>
              </li>
            ))}
          </ul>
          {tableList.length > 0 && filteredTables.length === 0 && (
            <div className="catalog-panel-empty">No matching tables.</div>
          )}
        </Panel>
      </div>
      {dialog && (
        <CatalogDialog
          target={dialog}
          onClose={() => setDialog(undefined)}
          onSaved={saved}
        />
      )}
    </div>
  );
}
