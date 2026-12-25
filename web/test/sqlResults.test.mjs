import assert from "node:assert/strict";
import test from "node:test";
import { Decimal, Field, Float64, Int32, Int64, Map_, RecordBatch, Schema, Struct, Table, Utf8, makeData, tableToIPC, vectorFromArray } from "apache-arrow";
import { ndjsonDownload } from "../src/sqlResults.ts";

test("Arrow download preserves nested duplicate fields and special numbers", async () => {
  const nested = new Struct([new Field("n", new Int32()), new Field("n", new Int32()), new Field("n_2", new Int32())]);
  const decimal = new Decimal(1, 10);
  const schema = new Schema([new Field("s", nested), new Field("n", new Int64()), new Field("f", new Float64()), new Field("d", decimal)]);
  const integers = [1, 2, 3].map(value => vectorFromArray([value], new Int32()).data[0]);
  const struct = makeData({ type: nested, length: 1, children: integers });
  const data = makeData({ type: new Struct(schema.fields), length: 1, children: [struct, vectorFromArray([9007199254740993n], new Int64()).data[0], vectorFromArray([NaN], new Float64()).data[0], makeData({ type: decimal, length: 1, data: new Uint32Array([1234, 0, 0, 0]) })] });
  const batch = new RecordBatch(schema, data);
  const ipc = tableToIPC(new Table(schema, [batch]), "stream");
  const result = await ndjsonDownload(new Blob([ipc]), new AbortController().signal);
  assert.deepEqual(JSON.parse(await result.text()), { s: { n: 1, n_3: 2, n_2: 3 }, n: "9007199254740993", f: "NaN", d: "123.4" });
});

test("Arrow download stringifies typed map keys with exact decimal and integer values", async () => {
  const decimal = new Decimal(2, 10);
  const map = (keyType, keys) => {
    const entry = new Struct([new Field("key", keyType, false), new Field("value", new Utf8())]);
    const type = new Map_(new Field("entries", entry, false));
    const children = makeData({ type: entry, length: 1, children: [keys, vectorFromArray(["value"], new Utf8()).data[0]] });
    return { type, data: makeData({ type, length: 1, valueOffsets: new Int32Array([0, 1]), child: children }) };
  };
  const integerMap = map(new Int64(), vectorFromArray([9007199254740993n], new Int64()).data[0]);
  const decimalMap = map(decimal, makeData({ type: decimal, length: 1, data: new Uint32Array([12345, 0, 0, 0]) }));
  const schema = new Schema([new Field("i", integerMap.type), new Field("d", decimalMap.type)]);
  const data = makeData({ type: new Struct(schema.fields), length: 1, children: [integerMap.data, decimalMap.data] });
  const batch = new RecordBatch(schema, data);
  const ipc = tableToIPC(new Table(schema, [batch]), "stream");
  const result = await ndjsonDownload(new Blob([ipc]), new AbortController().signal);
  assert.deepEqual(JSON.parse(await result.text()), { i: { "9007199254740993": "value" }, d: { "123.45": "value" } });
});
