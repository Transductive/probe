export interface CatalogSummary {
  name: string;
  kind: "local" | "rest" | "glue";
  source: "builtin" | "boot" | "runtime";
  ready?: boolean;
  circuit?: CatalogCircuit;
  storage_circuit?: CatalogCircuit;
}

export interface CatalogCircuit {
    state: "closed" | "open" | "half_open" | "disabled";
    consecutive_failures: number;
    retry_after_ms: number | null;
    in_flight: number;
    max_in_flight: number;
    failure_threshold: number;
}

export type CreateTarget =
  | { kind: "catalog" }
  | { kind: "database"; catalog: string }
  | { kind: "table"; catalog: string; database: string };

export const catalogsUrl = "/v1/catalogs";

export function databasesUrl(catalog: string) {
  return `${catalogsUrl}/${encodeURIComponent(catalog)}/databases`;
}

export function tablesUrl(catalog: string, database: string) {
  return `${databasesUrl(catalog)}/${encodeURIComponent(database)}/tables`;
}

export async function requestJson<T>(
  url: string,
  options?: RequestInit,
): Promise<T> {
  const response = await fetch(url, { cache: "no-store", ...options });
  if (!response.ok) {
    const text = await response.text();
    let message = text;
    try {
      const error = JSON.parse(text) as { error?: string };
      if (typeof error.error === "string") message = error.error;
    } catch {
      // Axum body validation errors may be returned as plain text.
    }
    throw new Error(message.slice(0, 500) || `HTTP ${response.status}`);
  }
  if (response.status === 204) return undefined as T;
  return response.json() as Promise<T>;
}
