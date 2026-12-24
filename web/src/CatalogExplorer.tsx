import { useEffect, useState, type ReactNode } from "react";
import {
  ChevronRight,
  CircleAlert,
  Database,
  FolderOpen,
  Layers3,
  LoaderCircle,
  Plus,
  RefreshCw,
  Search,
  Table2,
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

interface Resource<T> {
  data?: T;
  error?: string;
  loading: boolean;
}

function useCollection<T>(
  url: string | undefined,
  revision: number,
): Resource<T> {
  const [state, setState] = useState<
    Resource<T> & { url: string; revision: number }
  >();
  useEffect(() => {
    if (!url) return;
    const controller = new AbortController();
    setState({ url, revision, loading: true });
    requestJson<T>(url, { signal: controller.signal })
      .then((data) => {
        if (!controller.signal.aborted)
          setState({ url, revision, data, loading: false });
      })
      .catch((err: unknown) => {
        if (!controller.signal.aborted)
          setState({
            url,
            revision,
            error: err instanceof Error ? err.message : "Unable to load.",
            loading: false,
          });
      });
    return () => controller.abort();
  }, [url, revision]);
  if (!url) return { loading: false };
  return state?.url === url && state.revision === revision
    ? state
    : { loading: true };
}

const kindLabels: Record<CatalogSummary["kind"], string> = {
  local: "Local development",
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

  const catalogs = useCollection<{ catalogs: CatalogSummary[] }>(
    catalogsUrl,
    revision,
  );
  const catalogList = catalogs.data?.catalogs ?? [];
  const catalog =
    catalogList.find((item) => item.name === catalogChoice) ?? catalogList[0];
  const databases = useCollection<{ databases: string[] }>(
    catalog ? databasesUrl(catalog.name) : undefined,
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
  const writable = !!catalog && catalog.kind !== "local";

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
          <h1>Catalog explorer</h1>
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
            <Plus size={17} /> Add catalog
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
                    <small>{kindLabels[item.kind]}</small>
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
              aria-label="Add database"
              title={
                writable
                  ? "Add database"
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
              catalog ? "No databases in this catalog." : "Select a catalog."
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
              aria-label="Add table"
              title={
                writable && database
                  ? "Add table"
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
                aria-label="Filter tables"
                placeholder="Filter tables"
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
                <div className="catalog-row">
                  <span className="catalog-row-icon">
                    <Table2 size={17} />
                  </span>
                  <span className="catalog-row-main">
                    <strong title={name}>{name}</strong>
                  </span>
                </div>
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
