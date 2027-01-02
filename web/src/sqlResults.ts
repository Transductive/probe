import {
  DataType,
  DateUnit,
  RecordBatchReader,
  TimeUnit,
  Vector,
  type Field,
} from "apache-arrow";

export type SqlQuery = { catalog: string; database: string; sql: string; cache?: { ttl_seconds?: number; bypass?: boolean } };
export type ExportFormat = "arrow" | "ndjson";
export interface ResultColumn {
  name: string;
  type: string;
  nullable: boolean;
}
export interface ResultProgress {
  columns: ResultColumn[];
  preview: (string | null)[][];
  rows: number;
  batches: number;
  bytes: number;
  queryId: string;
  engineId: number | null;
  engineUuid: string | null;
  backendUuid: string | null;
  cacheHit: boolean;
}
export interface StreamResult extends ResultProgress {
  arrow: Blob | null;
}

export const PREVIEW_ROWS = 1000;
export const EXPORT_LIMIT = 64 * 1024 * 1024;
const ARROW_TYPE = "application/vnd.apache.arrow.stream";
const NDJSON_TYPE = "application/x-ndjson";

export async function queryResponse(
  query: SqlQuery,
  format: ExportFormat,
  signal: AbortSignal,
) {
  const response = await fetch("/v1/query", {
    method: "POST",
    headers: {
      "content-type": "application/json",
      "x-probe-client-id": "probe-sql-workspace",
    },
    body: JSON.stringify({ ...query, response_type: format, stream: true }),
    signal,
  });
  if (!response.ok) {
    const text = await response.text();
    let message = text;
    try {
      const body = JSON.parse(text) as { error?: string };
      if (typeof body.error === "string") message = body.error;
    } catch {
      // The HTTP API may return a plain-text validation error.
    }
    throw new Error(message || `HTTP ${response.status}`);
  }
  if (
    response.status !== 200 ||
    !response.body ||
    !response.headers
      .get("content-type")
      ?.includes(format === "arrow" ? ARROW_TYPE : NDJSON_TYPE)
  ) {
    await response.body?.cancel();
    throw new Error("Probe did not return the requested result stream.");
  }
  return response;
}

function decimalValue(value: unknown, scale: number): string {
  const raw = String(value);
  const negative = raw.startsWith("-");
  let digits = negative ? raw.slice(1) : raw;
  if (scale < 0 && digits !== "0") digits += "0".repeat(-scale);
  if (scale > 0) {
    digits = digits.padStart(scale + 1, "0");
    digits = `${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
  }
  return negative ? `-${digits}` : digits;
}

function hex(value: Uint8Array): string {
  return Array.from(value, (byte) => byte.toString(16).padStart(2, "0")).join(
    "",
  );
}

function mapEntry(key: string, value: string, used: Set<string>): string {
  // Encoded string, decimal and large-integer keys already carry their exact
  // text in JSON quotes. Other types use their readable JSON representation.
  const name = key.startsWith('"') ? JSON.parse(key) as string : key;
  let unique = name;
  let suffix = 2;
  while (used.has(unique)) unique = `${name}_${suffix++}`;
  used.add(unique);
  return `${JSON.stringify(unique)}:${value}`;
}

// Preserve integral and decimal precision when encoding JSON; Arrow remains the
// lossless typed representation. Arrow's nested vectors are traversed in order.
function encodeValue(value: unknown, type?: DataType): string {
  if (value === null || value === undefined) return "null";
  if (type && DataType.isDictionary(type))
    return encodeValue(value, type.dictionary);
  if (type && DataType.isDecimal(type)) return JSON.stringify(decimalValue(value, type.scale));
  if (type && (DataType.isTimestamp(type) || DataType.isDate(type))) {
    const date = new Date(Number(value));
    if (Number.isFinite(date.getTime()))
      return JSON.stringify(
        DataType.isDate(type) && type.unit === DateUnit.DAY
          ? date.toISOString().slice(0, 10)
          : date.toISOString(),
      );
  }
  if (typeof value === "bigint") {
    const limit = BigInt(Number.MAX_SAFE_INTEGER);
    return value < -limit || value > limit ? JSON.stringify(value.toString()) : value.toString();
  }
  if (typeof value === "number" && !Number.isFinite(value)) return JSON.stringify(String(value));
  if (value instanceof Uint8Array) return JSON.stringify(hex(value));
  if (Vector.isVector(value)) {
    const vector = value as Vector;
    return `[${Array.from({ length: vector.length }, (_, index) => encodeVectorValue(vector, index)).join(",")}]`;
  }
  if (type && DataType.isStruct(type)) {
    const record = value as Record<string, unknown>;
    const names = jsonColumnNames(type.children);
    return `{${type.children.map((field, column) => `${JSON.stringify(names[column])}:${encodeValue(record[field.name], field.type)}`).join(",")}}`;
  }
  if (type && DataType.isMap(type)) {
    const [keyField, valueField] = type.children[0].type.children;
    const used = new Set<string>();
    return `{${Array.from(value as Iterable<[unknown, unknown]>, ([key, item]) => mapEntry(encodeValue(key, keyField.type), encodeValue(item, valueField.type), used)).join(",")}}`;
  }
  if (Array.isArray(value))
    return `[${value.map((item) => encodeValue(item)).join(",")}]`;
  if (ArrayBuffer.isView(value) && !(value instanceof DataView))
    return `[${Array.from(value as unknown as ArrayLike<unknown>, (item) => encodeValue(item)).join(",")}]`;
  if (typeof value === "object")
    return `{${Object.entries(value)
      .map(([key, item]) => `${JSON.stringify(key)}:${encodeValue(item)}`)
      .join(",")}}`;
  return JSON.stringify(value) ?? "null";
}

function encodeVectorValue(vector: Vector | null, index: number): string {
  if (!vector || !vector.isValid(index)) return "null";
  const type = vector.type as DataType;
  if (DataType.isDictionary(type)) {
    let offset = index;
    for (const data of vector.data) {
      if (offset >= data.length) { offset -= data.length; continue; }
      return encodeVectorValue(data.dictionary ?? null, Number(data.values[offset]));
    }
  }
  if (DataType.isTimestamp(type)) {
    // Read the original 64-bit timestamp so fractional seconds survive JSON export.
    let offset = index;
    for (const data of vector.data) {
      if (offset >= data.length) {
        offset -= data.length;
        continue;
      }
      const raw = data.values[offset] as bigint;
      const digits =
        type.unit === TimeUnit.SECOND
          ? 0
          : type.unit === TimeUnit.MILLISECOND
            ? 3
            : type.unit === TimeUnit.MICROSECOND
              ? 6
              : 9;
      const divisor = BigInt(10) ** BigInt(digits);
      let seconds = raw / divisor;
      let fraction = raw % divisor;
      if (fraction < 0) {
        seconds -= BigInt(1);
        fraction += divisor;
      }
      const date = new Date(Number(seconds) * 1000);
      if (!Number.isFinite(date.getTime()))
        return JSON.stringify(raw.toString());
      return JSON.stringify(
        date
          .toISOString()
          .replace(
            ".000Z",
            digits ? `.${fraction.toString().padStart(digits, "0")}Z` : "Z",
          ),
      );
    }
  }
  if (DataType.isStruct(type)) {
    const names = jsonColumnNames(type.children);
    return `{${type.children.map((_, column) => `${JSON.stringify(names[column])}:${encodeVectorValue(vector.getChildAt(column), index)}`).join(",")}}`;
  }
  if (DataType.isMap(type)) {
    let offset = index;
    for (const data of vector.data) {
      if (offset >= data.length) { offset -= data.length; continue; }
      const entries = data.children[0];
      const keys = new Vector([entries.children[0]]);
      const values = new Vector([entries.children[1]]);
      const used = new Set<string>();
      const fields: string[] = [];
      for (let entry = data.valueOffsets[offset]; entry < data.valueOffsets[offset + 1]; entry++) {
        fields.push(mapEntry(encodeVectorValue(keys, entry), encodeVectorValue(values, entry), used));
      }
      return `{${fields.join(",")}}`;
    }
  }
  return encodeValue(vector.get(index), type);
}

function formatCell(vector: Vector | null, index: number): string | null {
  if (!vector || !vector.isValid(index)) return null;
  const value = vector.get(index);
  if (value === null || value === undefined) return null;
  if (typeof value === "string")
    return value.length > 256 ? `${value.slice(0, 256)}…` : value;
  if (value instanceof Uint8Array)
    return `0x${hex(value.subarray(0, 64))}${value.length > 64 ? "…" : ""}`;
  if (Vector.isVector(value) && (value as Vector).length > 20) {
    const vector = value as Vector;
    return `[${Array.from({ length: 20 }, (_, offset) => encodeVectorValue(vector, offset)).join(",")}, …]`.slice(
      0,
      257,
    );
  }
  const text = encodeVectorValue(vector, index);
  const display =
    text.startsWith('"') && text.endsWith('"')
      ? (JSON.parse(text) as string)
      : text;
  return display.length > 256 ? `${display.slice(0, 256)}…` : display;
}

function columns(fields: Field[]): ResultColumn[] {
  return fields.map((field) => ({
    name: field.name,
    type: field.type.toString(),
    nullable: field.nullable,
  }));
}

export async function streamQuery(
  query: SqlQuery,
  signal: AbortSignal,
  onProgress: (progress: ResultProgress) => void,
): Promise<StreamResult> {
  const response = await queryResponse(query, "arrow", signal);
  const engine = response.headers.get("x-probe-engine-id");
  const progress: ResultProgress = {
    columns: [],
    preview: [],
    rows: 0,
    batches: 0,
    bytes: 0,
    queryId: response.headers.get("x-probe-query-id") ?? "",
    engineId: engine === null ? null : Number(engine),
    engineUuid: response.headers.get("x-probe-engine-uuid"),
    backendUuid: response.headers.get("x-probe-backend-uuid"),
    cacheHit: response.headers.get("x-probe-cache-hit") === "true",
  };
  let parts: Uint8Array<ArrayBuffer>[] | null = [];
  const tail = new Uint8Array(8);
  const body = response.body!.pipeThrough(
    new TransformStream<Uint8Array, Uint8Array>({
      transform(chunk, controller) {
        progress.bytes += chunk.byteLength;
        if (parts && progress.bytes <= EXPORT_LIMIT) parts.push(chunk.slice());
        else parts = null;
        if (chunk.length >= tail.length)
          tail.set(chunk.subarray(chunk.length - tail.length));
        else {
          tail.copyWithin(0, chunk.length);
          tail.set(chunk, tail.length - chunk.length);
        }
        controller.enqueue(chunk);
      },
    }),
  );
  const reader = await RecordBatchReader.from(body);
  try {
    await reader.open();
    if (!reader.schema)
      throw new Error("The Arrow stream did not include a schema.");
    progress.columns = columns(reader.schema.fields);
    onProgress({ ...progress, preview: [] });
    const previewLimit = Math.min(
      PREVIEW_ROWS,
      Math.max(1, Math.floor(50000 / Math.max(1, progress.columns.length))),
    );
    let lastUpdate = performance.now();
    for await (const batch of reader) {
      signal.throwIfAborted();
      progress.rows += batch.numRows;
      if (batch.numRows > 0) progress.batches++;
      const vectors = batch.schema.fields.map((_, index) =>
        batch.getChildAt(index),
      );
      for (
        let row = 0;
        row < batch.numRows && progress.preview.length < previewLimit;
        row++
      ) {
        progress.preview.push(vectors.map((vector) => formatCell(vector, row)));
      }
      if (performance.now() - lastUpdate >= 85) {
        onProgress({ ...progress, preview: [...progress.preview] });
        lastUpdate = performance.now();
        await new Promise<void>((resolve) => setTimeout(resolve, 0));
      }
    }
    signal.throwIfAborted();
    // The Rust IPC writer emits the continuation marker and a zero-length
    // message at EOF. Reject a partial stream even if the reader reached EOF.
    if (!tail.every((byte, index) => byte === (index < 4 ? 255 : 0)))
      throw new Error(
        "The Arrow result stream ended before its completion marker.",
      );
    return {
      ...progress,
      preview: [...progress.preview],
      arrow: parts ? new Blob(parts, { type: ARROW_TYPE }) : null,
    };
  } finally {
    await reader.cancel();
  }
}

function ndjsonRow(vectors: (Vector | null)[], keys: string[], row: number) {
  return `{${keys.map((key, column) => `${key}:${encodeVectorValue(vectors[column], row)}`).join(",")}}\n`;
}

function jsonColumnNames(fields: Field[]): string[] {
  const originals = new Set(fields.map((field) => field.name));
  const occurrences = new Map<string, number>();
  return fields.map(({ name }) => {
    let occurrence = (occurrences.get(name) ?? 0) + 1;
    if (occurrence === 1) {
      occurrences.set(name, occurrence);
      return name;
    }
    while (originals.has(`${name}_${occurrence}`)) occurrence++;
    occurrences.set(name, occurrence);
    return `${name}_${occurrence}`;
  });
}

export async function ndjsonDownload(
  arrow: Blob,
  signal: AbortSignal,
): Promise<Blob> {
  const reader = await RecordBatchReader.from(arrow.stream());
  const parts: Uint8Array<ArrayBuffer>[] = [];
  const encoder = new TextEncoder();
  let bytes = 0;
  try {
    for await (const batch of reader) {
      const vectors = batch.schema.fields.map((_, index) =>
        batch.getChildAt(index),
      );
      const keys = jsonColumnNames(batch.schema.fields).map((name) => JSON.stringify(name));
      for (let offset = 0; offset < batch.numRows;) {
        signal.throwIfAborted();
        let text = "";
        const end = Math.min(batch.numRows, offset + 256);
        while (offset < end && text.length < 256 * 1024)
          text += ndjsonRow(vectors, keys, offset++);
        const data = encoder.encode(text);
        bytes += data.byteLength;
        if (bytes > EXPORT_LIMIT)
          throw new Error(
            "NDJSON exceeds the 64 MiB download buffer. Run a native file export for this query.",
          );
        parts.push(data);
      }
      await new Promise<void>((resolve) => setTimeout(resolve, 0));
    }
  } finally {
    await reader.cancel();
  }
  return new Blob(parts, { type: NDJSON_TYPE });
}

export function downloadBlob(blob: Blob, filename: string) {
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  document.body.append(link);
  link.click();
  link.remove();
  window.setTimeout(() => URL.revokeObjectURL(url), 1000);
}

interface SaveFileHandle {
  createWritable(): Promise<WritableStream<Uint8Array>>;
}

// This is supported by Chromium on localhost and other secure contexts.
export async function exportQueryToFile(
  query: SqlQuery,
  format: ExportFormat,
  signal: AbortSignal,
  filename: string,
) {
  const picker = (
    window as Window & {
      showSaveFilePicker?: (options: {
        suggestedName: string;
      }) => Promise<SaveFileHandle>;
    }
  ).showSaveFilePicker;
  if (!picker)
    throw new Error(
      "This browser does not support streamed file exports. Use the HTTP streaming API or a Chromium browser.",
    );
  const handle = await picker.call(window, { suggestedName: filename });
  signal.throwIfAborted();
  const response = await queryResponse(query, format, signal);
  const writer = await handle.createWritable();
  await response.body!.pipeTo(writer, { signal });
}
