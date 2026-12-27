import assert from "node:assert/strict";
import test from "node:test";
import {
  FrameType,
  createContentFrames,
  decodeContentHeader,
  encodeContentHeader,
} from "../dist/index.js";

test("encodes an empty AMQP basic content header", () => {
  const encoded = encodeContentHeader({
    classId: 60,
    weight: 0,
    bodySize: 0n,
    properties: {},
  });

  assert.equal(encoded.toString("hex"), "003c000000000000000000000000");
  assert.deepEqual(decodeContentHeader(encoded), {
    classId: 60,
    weight: 0,
    bodySize: 0n,
    properties: {},
  });
});

test("round trips all basic message properties in specification order", () => {
  const properties = {
    contentType: "application/json",
    contentEncoding: "utf-8",
    headers: [
      ["attempt", { type: "unsignedInt", value: 3 }],
      ["trace", { type: "longstr", value: Buffer.from([0, 0xff]) }],
    ],
    deliveryMode: 2,
    priority: 7,
    correlationId: "corr-1",
    replyTo: "reply",
    expiration: "30000",
    messageId: "message-1",
    timestamp: 1_700_000_000n,
    type: "event",
    userId: "producer",
    appId: "sample",
    clusterId: "cluster-a",
  };
  const encoded = encodeContentHeader({
    classId: 60,
    weight: 0,
    bodySize: 123n,
    properties,
  });

  assert.equal(encoded.readUInt16BE(12), 0xfffc);
  assert.deepEqual(decodeContentHeader(encoded), {
    classId: 60,
    weight: 0,
    bodySize: 123n,
    properties: {
      ...properties,
      headers: [
        ["attempt", { type: "unsignedInt", value: 3 }],
        ["trace", { type: "longstr", value: Buffer.from([0, 0xff]) }],
      ],
    },
  });
});

test("chunks message bodies to fit the negotiated frame maximum", () => {
  const frames = createContentFrames(
    4,
    Buffer.from("abcdefghijklmnopqrstuvwxy"),
    { deliveryMode: 2 },
    { maxFrameSize: 23 },
  );

  assert.deepEqual(frames.map((frame) => [frame.type, frame.channel, frame.payload.byteLength]), [
    [FrameType.Header, 4, 15],
    [FrameType.Body, 4, 15],
    [FrameType.Body, 4, 10],
  ]);
  assert.equal(decodeContentHeader(frames[0].payload).bodySize, 25n);
  assert.equal(Buffer.concat(frames.slice(1).map((frame) => frame.payload)).toString(), "abcdefghijklmnopqrstuvwxy");
});

test("emits a header frame for empty bodies", () => {
  const frames = createContentFrames(1, Buffer.alloc(0));

  assert.equal(frames.length, 1);
  assert.equal(frames[0].type, FrameType.Header);
  assert.equal(decodeContentHeader(frames[0].payload).bodySize, 0n);
});

test("rejects unsupported header classes, flags, ranges, and truncated properties", () => {
  assert.throws(
    () => encodeContentHeader({ classId: 10, weight: 0, bodySize: 0n, properties: {} }),
    /class id 60/,
  );
  assert.throws(
    () => encodeContentHeader({ classId: 60, weight: 1, bodySize: 0n, properties: {} }),
    /weight must be 0/,
  );
  assert.throws(
    () => encodeContentHeader({ classId: 60, weight: 0, bodySize: -1n, properties: {} }),
    /unsigned 64-bit bigint/,
  );
  assert.throws(() => decodeContentHeader(Buffer.alloc(13)), /truncated/);

  const continuation = Buffer.from("003c000000000000000000000001", "hex");
  assert.throws(() => decodeContentHeader(continuation), /continuations are unsupported/);
});

test("rejects malformed and trailing property bytes", () => {
  const trailing = Buffer.from("003c00000000000000000000000000", "hex");
  assert.throws(() => decodeContentHeader(trailing), /Trailing bytes/);

  const truncatedContentType = Buffer.from("003c000000000000000000008000", "hex");
  assert.throws(() => decodeContentHeader(truncatedContentType), /truncated/);
});

test("keeps leading U+FEFF in AMQP message IDs and header names", () => {
  const properties = {
    messageId: "\uFEFF123",
    headers: [["\uFEFFid", { type: "unsignedInt", value: 42 }]],
  };
  const bytes = encodeContentHeader({ classId: 60, weight: 0, bodySize: 0n, properties });
  assert.deepEqual(decodeContentHeader(bytes).properties, properties);
});
