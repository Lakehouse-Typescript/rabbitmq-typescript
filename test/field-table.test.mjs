import assert from "node:assert/strict";
import test from "node:test";
import {
  AmqpProtocolError,
  decodeFieldTable,
  encodeFieldTable,
} from "../dist/index.js";

function roundTrip(entries, options) {
  const encoded = encodeFieldTable(entries, options);
  const decoded = decodeFieldTable(encoded, 0, options);
  assert.equal(decoded.bytesRead, encoded.byteLength);
  return decoded.entries;
}

test("encodes empty tables and preserves field order and duplicate names", () => {
  assert.equal(encodeFieldTable([]).toString("hex"), "00000000");
  const entries = [
    ["first", { type: "bool", value: true }],
    ["first", { type: "longstr", value: Buffer.from([0xff, 0x00]) }],
  ];

  assert.deepEqual(roundTrip(entries), entries);
});

test("encodes long strings using the AMQP field table wire format", () => {
  const entries = [["name", { type: "longstr", value: "x" }]];

  assert.equal(encodeFieldTable(entries).toString("hex"), "0000000b046e616d65530000000178");
  assert.deepEqual(roundTrip(entries), [["name", { type: "longstr", value: Buffer.from("x") }]]);
});

test("round trips signed and unsigned integer field values", () => {
  const entries = [
    ["byte", { type: "byte", value: -128 }],
    ["ubyte", { type: "unsignedByte", value: 255 }],
    ["short", { type: "short", value: -32_768 }],
    ["ushort", { type: "unsignedShort", value: 65_535 }],
    ["int", { type: "signedInt", value: -2_147_483_648 }],
    ["uint", { type: "unsignedInt", value: 4_294_967_295 }],
    ["long", { type: "long", value: -(1n << 63n) }],
    ["time", { type: "timestamp", value: (1n << 64n) - 1n }],
  ];

  assert.deepEqual(roundTrip(entries), entries);
});

test("round trips numeric, decimal, binary, and void values", () => {
  const entries = [
    ["float", { type: "float", value: 1.25 }],
    ["double", { type: "double", value: -123.5 }],
    ["decimal", { type: "decimal", scale: 2, value: 1250 }],
    ["binary", { type: "binary", value: Buffer.from([0, 0xff, 0x80]) }],
    ["void", { type: "void" }],
  ];

  assert.deepEqual(roundTrip(entries), entries);
});

test("round trips nested tables and arrays", () => {
  const entries = [
    ["nested", {
      type: "table",
      value: [["enabled", { type: "bool", value: true }]],
    }],
    ["values", {
      type: "array",
      value: [
        { type: "longstr", value: "one" },
        { type: "unsignedInt", value: 2 },
        { type: "table", value: [["ok", { type: "bool", value: false }]] },
        { type: "array", value: [{ type: "void" }] },
      ],
    }],
  ];

  assert.deepEqual(
    roundTrip(entries),
    [
      ["nested", { type: "table", value: [["enabled", { type: "bool", value: true }]] }],
      ["values", {
        type: "array",
        value: [
          { type: "longstr", value: Buffer.from("one") },
          { type: "unsignedInt", value: 2 },
          { type: "table", value: [["ok", { type: "bool", value: false }]] },
          { type: "array", value: [{ type: "void" }] },
        ],
      }],
    ],
  );
});

test("decodes RabbitMQ signed 64-bit table values for both long tags", () => {
  const body = Buffer.from([
    0x01, 0x61, 0x6c, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe,
    0x01, 0x62, 0x4c, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02,
  ]);
  const encoded = Buffer.alloc(4 + body.byteLength);
  encoded.writeUInt32BE(body.byteLength, 0);
  body.copy(encoded, 4);

  assert.deepEqual(decodeFieldTable(encoded).entries, [
    ["a", { type: "long", value: -2n }],
    ["b", { type: "long", value: 2n }],
  ]);
});

test("reports bytes consumed when a method payload follows the table", () => {
  const table = encodeFieldTable([["x", { type: "bool", value: true }]]);
  const payload = Buffer.concat([table, Buffer.from([0xaa, 0xbb])]);
  const decoded = decodeFieldTable(payload);

  assert.equal(decoded.bytesRead, table.byteLength);
  assert.deepEqual(payload.subarray(decoded.bytesRead), Buffer.from([0xaa, 0xbb]));
});

test("rejects invalid field names, value ranges, and nesting depth", () => {
  assert.throws(
    () => encodeFieldTable([["x".repeat(256), { type: "void" }]]),
    /limited to 255 UTF-8 bytes/,
  );
  assert.throws(
    () => encodeFieldTable([["x", { type: "byte", value: 128 }]]),
    /outside its wire range/,
  );
  assert.throws(
    () => encodeFieldTable([["x", { type: "table", value: [["y", { type: "void" }]] }]], { maxDepth: 0 }),
    /nesting exceeds/,
  );
});

test("rejects truncated tables, invalid UTF-8 names, and unknown type tags", () => {
  assert.throws(() => decodeFieldTable(Buffer.from([0, 0, 0])), /length is truncated/);
  assert.throws(() => decodeFieldTable(Buffer.from([0, 0, 0, 5, 1, 0x78])), /body is truncated/);
  assert.throws(() => decodeFieldTable(Buffer.from([0, 0, 0, 3, 1, 0xff, 0x56])), /not valid UTF-8/);
  assert.throws(() => decodeFieldTable(Buffer.from([0, 0, 0, 3, 1, 0x78, 0x01])), AmqpProtocolError);
});

test("enforces byte and aggregate entry limits", () => {
  const encoded = encodeFieldTable([["x", { type: "void" }]]);
  assert.throws(() => decodeFieldTable(encoded, 0, { maxBytes: 4 }), /byte limit/);
  assert.throws(() => decodeFieldTable(encoded, 0, { maxEntries: 0 }), /entry limit/);
  assert.throws(() => encodeFieldTable([["x", { type: "void" }]], { maxBytes: 5 }), /byte limit/);
  assert.throws(() => encodeFieldTable([["x", { type: "void" }]], { maxEntries: 0 }), /entry limit/);
});

test("integer and decimal headers reject values that Buffer writers silently round", () => {
  for (const type of ["byte", "unsignedByte", "short", "unsignedShort", "signedInt", "unsignedInt"]) {
    for (const value of [0.5, NaN, Infinity]) {
      assert.throws(() => encodeFieldTable([["id", { type, value }]]), AmqpProtocolError);
    }
  }
  for (const [scale, value] of [[1.5, 123], [NaN, 123], [2, 123.9], [2, NaN]]) {
    assert.throws(() => encodeFieldTable([["price", { type: "decimal", scale, value }]]), AmqpProtocolError);
  }
  const valid = [["price", { type: "decimal", scale: 4, value: -1230 }]];
  assert.deepEqual(roundTrip(valid), valid);
});

test("nested binary headers preserve sliced bytes, container lengths and an exact signed ID", () => {
  const bytes = Uint8Array.of(42, 255, 0, 128, 42).subarray(1, 4);
  const entries = [
    ["id", { type: "long", value: 9007199254740993n }],
    ["parts", { type: "array", value: [
      { type: "table", value: [["doc", { type: "binary", value: bytes }]] },
      { type: "array", value: [] },
    ] }],
  ];
  const expected = Buffer.from(
    "0000002d0269646c00200000000000010570617274734100000016460000000c03646f637800000003ff00804100000000",
    "hex",
  );
  assert.throws(() => encodeFieldTable(entries, { maxBytes: expected.length - 1 }), /byte limit/);
  const encoded = encodeFieldTable(entries, { maxBytes: expected.length });
  bytes.fill(0);
  assert.deepEqual(encoded, expected);
  const input = Uint8Array.of(90, 90, ...encoded, 90).subarray(1);
  const decoded = decodeFieldTable(input, 1, { maxBytes: expected.length });
  input.fill(0);
  assert.equal(decoded.bytesRead, expected.length);
  assert.equal(decoded.entries[0][1].value, 9007199254740993n);
  assert.deepEqual(encodeFieldTable(decoded.entries), expected);
});
