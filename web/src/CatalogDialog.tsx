import { useEffect, useRef, useState, type FormEvent } from "react";
import { CircleAlert, LoaderCircle, Plus, X } from "lucide-react";
import {
  catalogsUrl,
  databasesUrl,
  requestJson,
  tablesUrl,
  type CreateTarget,
} from "./catalogApi";

const exampleSchema = JSON.stringify(
  {
    type: "struct",
    "schema-id": 0,
    fields: [{ id: 1, name: "id", required: true, type: "long" }],
  },
  null,
  2,
);

function field(form: FormData, name: string): string {
  return String(form.get(name) ?? "").trim();
}

function jsonObject(text: string, label: string): Record<string, unknown> {
  try {
    const value: unknown = JSON.parse(text);
    if (typeof value === "object" && value !== null && !Array.isArray(value))
      return value as Record<string, unknown>;
  } catch {
    // Show a field-specific error for invalid JSON or unexpected types.
  }
  throw new Error(`${label} must be a valid JSON object.`);
}

function properties(form: FormData): Record<string, string> {
  const text = field(form, "properties");
  if (!text) return {};
  const value = jsonObject(text, "Properties");
  if (Object.values(value).some((item) => typeof item !== "string"))
    throw new Error("Property values must be JSON strings.");
  return value as Record<string, string>;
}

function validateName(name: string) {
  if (
    !name ||
    name === "." ||
    name === ".." ||
    /[\/\u0000-\u001f\u007f]/.test(name)
  )
    throw new Error(
      "Enter a nonempty name without slashes or control characters.",
    );
}

function PropertiesField() {
  return (
    <label className="catalog-field">
      <span>
        Additional Properties <small>optional</small>
      </span>
      <textarea
        name="properties"
        rows={4}
        placeholder={'{"key": "value"}'}
        autoComplete="off"
        spellCheck={false}
      />
      <small className="muted">
        Iceberg property names and string values in JSON.
      </small>
    </label>
  );
}

export default function CatalogDialog({
  target,
  onClose,
  onSaved,
}: {
  target: CreateTarget;
  onClose: () => void;
  onSaved: (name: string) => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [kind, setKind] = useState<"rest" | "glue">("rest");
  const [tableMode, setTableMode] = useState<"create" | "register">("create");
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const heading =
    target.kind === "catalog"
      ? "Add Catalog"
      : target.kind === "database"
        ? "Add Database"
        : "Add Table";
  const action =
    target.kind === "catalog"
      ? "Register Catalog"
      : target.kind === "database"
        ? "Create Database"
        : tableMode === "register"
          ? "Register Table"
          : "Create Table";

  useEffect(() => {
    const element = dialog.current;
    element?.showModal();
    return () => element?.close();
  }, []);

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (saving) return;
    setError("");
    setSaving(true);
    const form = new FormData(event.currentTarget);
    try {
      const name = field(form, "name");
      validateName(name);
      let url: string;
      let payload: Record<string, unknown>;
      if (target.kind === "catalog") {
        const config = properties(form);
        const warehouse = field(form, "warehouse");
        if (warehouse) config.warehouse = warehouse;
        if (kind === "rest") config.uri = field(form, "uri");
        else {
          const region = field(form, "region");
          if (region) config.region_name = region;
          const account = field(form, "catalog_id");
          if (account) config.catalog_id = account;
        }
        url = catalogsUrl;
        payload = { name, kind, properties: config };
      } else if (target.kind === "database") {
        url = databasesUrl(target.catalog);
        payload = { name, properties: properties(form) };
      } else {
        url = tablesUrl(target.catalog, target.database);
        if (tableMode === "register") {
          payload = {
            name,
            metadata_location: field(form, "metadata_location"),
          };
        } else {
          payload = {
            name,
            schema: jsonObject(field(form, "schema"), "Iceberg schema"),
            properties: properties(form),
          };
          const location = field(form, "location");
          if (location) payload.location = location;
          const partition = field(form, "partition_spec");
          if (partition)
            payload.partition_spec = jsonObject(partition, "Partition spec");
          const sort = field(form, "sort_order");
          if (sort) payload.sort_order = jsonObject(sort, "Sort order");
        }
      }
      const result = await requestJson<{ name: string }>(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(payload),
      });
      onSaved(result.name);
    } catch (err) {
      setError(err instanceof Error ? err.message : "Unable to save.");
      setSaving(false);
    }
  }

  return (
    <dialog
      className="catalog-dialog"
      ref={dialog}
      aria-labelledby="catalog-dialog-title"
      onCancel={(event) => {
        event.preventDefault();
        if (!saving) onClose();
      }}
    >
      <form onSubmit={submit}>
        <header className="catalog-dialog-header">
          <div>
            <h2 id="catalog-dialog-title">{heading}</h2>
            {target.kind !== "catalog" && (
              <p className="mono">
                {target.catalog}
                {target.kind === "table" && ` / ${target.database}`}
              </p>
            )}
          </div>
          <button
            type="button"
            className="catalog-icon-button"
            aria-label="Close Dialog"
            onClick={onClose}
            disabled={saving}
          >
            <X size={20} />
          </button>
        </header>
        <fieldset className="catalog-form-fields" disabled={saving}>
          <label className="catalog-field">
            <span>Name</span>
            <input
              name="name"
              required
              autoFocus
              autoComplete="off"
              placeholder={
                target.kind === "catalog"
                  ? "lakehouse"
                  : target.kind === "database"
                    ? "analytics"
                    : "events"
              }
            />
          </label>
          {target.kind === "catalog" && (
            <>
              <label className="catalog-field">
                <span>Catalog Type</span>
                <select
                  value={kind}
                  onChange={(event) =>
                    setKind(event.target.value as "rest" | "glue")
                  }
                >
                  <option value="rest">Iceberg REST</option>
                  <option value="glue">AWS Glue</option>
                </select>
              </label>
              {kind === "rest" ? (
                <label className="catalog-field">
                  <span>REST Endpoint</span>
                  <input
                    name="uri"
                    type="url"
                    required
                    placeholder="http://iceberg:8181"
                  />
                </label>
              ) : (
                <div className="catalog-form-grid">
                  <label className="catalog-field">
                    <span>
                      AWS Region <small>optional</small>
                    </span>
                    <input
                      name="region"
                      placeholder="us-east-1"
                      autoComplete="off"
                    />
                  </label>
                  <label className="catalog-field">
                    <span>
                      Catalog ID <small>optional</small>
                    </span>
                    <input
                      name="catalog_id"
                      placeholder="AWS account ID"
                      autoComplete="off"
                    />
                  </label>
                </div>
              )}
              <label className="catalog-field">
                <span>
                  Warehouse {kind === "rest" && <small>optional</small>}
                </span>
                <input
                  name="warehouse"
                  required={kind === "glue"}
                  placeholder="s3://my-warehouse"
                  autoComplete="off"
                />
              </label>
              <details className="catalog-advanced">
                <summary>Connection Properties</summary>
                <PropertiesField />
              </details>
            </>
          )}
          {target.kind === "database" && <PropertiesField />}
          {target.kind === "table" && (
            <>
              <label className="catalog-field">
                <span>Table Operation</span>
                <select
                  value={tableMode}
                  onChange={(event) =>
                    setTableMode(event.target.value as "create" | "register")
                  }
                >
                  <option value="create">Create Empty Iceberg Table</option>
                  <option value="register">
                    Register Existing Iceberg Table
                  </option>
                </select>
              </label>
              {tableMode === "register" ? (
                <label className="catalog-field">
                  <span>Metadata Location</span>
                  <input
                    name="metadata_location"
                    required
                    placeholder="s3://warehouse/events/metadata/00001.metadata.json"
                    autoComplete="off"
                  />
                  <small className="muted">
                    Path to the existing Iceberg metadata JSON file.
                  </small>
                </label>
              ) : (
                <>
                  <label className="catalog-field">
                    <span>Iceberg Schema (JSON)</span>
                    <textarea
                      name="schema"
                      rows={10}
                      required
                      defaultValue={exampleSchema}
                      spellCheck={false}
                    />
                    <small className="muted">
                      Include field IDs, names, required flags and Iceberg
                      types.
                    </small>
                  </label>
                  <details className="catalog-advanced">
                    <summary>
                      Storage, partitioning and table properties
                    </summary>
                    <label className="catalog-field">
                      <span>
                        Table Location <small>optional</small>
                      </span>
                      <input
                        name="location"
                        placeholder="s3://warehouse/analytics/events"
                        autoComplete="off"
                      />
                    </label>
                    <label className="catalog-field">
                      <span>
                        Partition Spec (JSON) <small>optional</small>
                      </span>
                      <textarea
                        name="partition_spec"
                        rows={3}
                        placeholder={'{"fields": []}'}
                        spellCheck={false}
                      />
                    </label>
                    <label className="catalog-field">
                      <span>
                        Sort Order (JSON) <small>optional</small>
                      </span>
                      <textarea
                        name="sort_order"
                        rows={3}
                        placeholder={'{"order-id": 0, "fields": []}'}
                        spellCheck={false}
                      />
                    </label>
                    <PropertiesField />
                  </details>
                </>
              )}
            </>
          )}
        </fieldset>
        {error && (
          <div className="catalog-form-error" role="alert">
            <CircleAlert size={17} />
            <span>{error}</span>
          </div>
        )}
        <footer className="catalog-dialog-footer">
          <button
            type="button"
            className="outline-button"
            onClick={onClose}
            disabled={saving}
          >
            Cancel
          </button>
          <button type="submit" className="primary-button" disabled={saving}>
            {saving ? (
              <LoaderCircle size={16} className="catalog-spinner" />
            ) : (
              <Plus size={16} />
            )}
            {saving ? "Saving…" : action}
          </button>
        </footer>
      </form>
    </dialog>
  );
}
