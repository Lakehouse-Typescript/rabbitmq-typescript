import assert from "node:assert/strict";
import test from "node:test";
import {
  AMQP_METHOD_COUNT,
  AmqpProtocolError,
  decodeMethod,
  encodeMethod,
  getMethodName,
  methodHasContent,
} from "../dist/index.js";

test("loads 69 AMQP 0-9-1 methods and RabbitMQ framing extensions", () => {
  assert.equal(AMQP_METHOD_COUNT, 69);
  assert.equal(getMethodName(10, 10), "connection.start");
  assert.equal(getMethodName(30, 10), "access.request");
  assert.equal(getMethodName(30, 11), "access.request-ok");
  assert.equal(getMethodName(60, 200), "basic.credit");
  assert.equal(getMethodName(60, 201), "basic.credit-ok");
  assert.equal(getMethodName(60, 202), "basic.credit-drained");
  assert.equal(getMethodName(60, 40), "basic.publish");
  assert.equal(getMethodName(60, 120), "basic.nack");
  assert.equal(getMethodName(999, 999), undefined);
});

test("encodes and decodes RabbitMQ-framed basic credit methods", () => {
  const credit = encodeMethod("basic.credit", {
    "consumer-tag": "worker",
    credit: 12,
    drain: true,
  });
  const creditOk = encodeMethod("basic.credit-ok", { available: 7 });
  const creditDrained = encodeMethod("basic.credit-drained", {
    "consumer-tag": "worker",
    "credit-drained": 5,
  });

  assert.equal(credit.readUInt16BE(0), 60);
  assert.equal(credit.readUInt16BE(2), 200);
  assert.deepEqual(decodeMethod(credit).args, {
    "consumer-tag": "worker",
    credit: 12,
    drain: true,
  });
  assert.deepEqual(decodeMethod(creditOk).args, { available: 7 });
  assert.deepEqual(decodeMethod(creditDrained).args, {
    "consumer-tag": "worker",
    "credit-drained": 5,
  });
});

test("encodes and decodes RabbitMQ's legacy access request methods", () => {
  const request = encodeMethod("access.request", {
    realm: "/data",
    exclusive: false,
    passive: true,
    active: true,
    write: true,
    read: true,
  });
  const reply = encodeMethod("access.request-ok", { ticket: 1 });

  assert.equal(request.readUInt16BE(0), 30);
  assert.equal(request.readUInt16BE(2), 10);
  assert.deepEqual(decodeMethod(request).args, {
    realm: "/data",
    exclusive: false,
    passive: true,
    active: true,
    write: true,
    read: true,
  });
  assert.deepEqual(decodeMethod(reply).args, { ticket: 1 });
});

test("encodes and decodes connection.start with table and long strings", () => {
  const args = {
    "version-major": 0,
    "version-minor": 9,
    "server-properties": [["product", { type: "longstr", value: "rabbitmq-typescript" }]],
    mechanisms: Buffer.from("PLAIN"),
    locales: Buffer.from("en_US"),
  };
  const encoded = encodeMethod("connection.start", args);
  const decoded = decodeMethod(encoded);

  assert.equal(encoded.readUInt16BE(0), 10);
  assert.equal(encoded.readUInt16BE(2), 10);
  assert.equal(decoded.name, "connection.start");
  assert.equal(decoded.hasContent, false);
  assert.deepEqual(decoded.args, {
    "version-major": 0,
    "version-minor": 9,
    "server-properties": [["product", { type: "longstr", value: Buffer.from("rabbitmq-typescript") }]],
    mechanisms: Buffer.from("PLAIN"),
    locales: Buffer.from("en_US"),
  });
});

test("packs AMQP method bit fields least-significant bit first", () => {
  const encoded = encodeMethod("exchange.declare", {
    "reserved-1": 0,
    exchange: "events",
    type: "direct",
    passive: false,
    durable: true,
    "auto-delete": false,
    internal: false,
    "no-wait": true,
    arguments: [],
  });
  const decoded = decodeMethod(encoded);

  assert.equal(encoded[encoded.length - 5], 0x12);
  assert.equal(decoded.args.durable, true);
  assert.equal(decoded.args["no-wait"], true);
  assert.equal(decoded.args.passive, false);
});

test("fills reserved fields with their protocol defaults", () => {
  const open = encodeMethod("connection.open", { "virtual-host": "/" });
  const channelOpen = encodeMethod("channel.open", {});

  assert.deepEqual(decodeMethod(open).args, {
    "virtual-host": "/",
    "reserved-1": "",
    "reserved-2": false,
  });
  assert.deepEqual(decodeMethod(channelOpen).args, { "reserved-1": "" });
});

test("reports methods that carry content frames", () => {
  assert.equal(methodHasContent("basic.publish"), true);
  assert.equal(methodHasContent("basic.return"), true);
  assert.equal(methodHasContent("basic.deliver"), true);
  assert.equal(methodHasContent("basic.get-ok"), true);
  assert.equal(methodHasContent("queue.declare"), false);
});

test("encodes acknowledgements with an exact 64-bit delivery tag", () => {
  const encoded = encodeMethod("basic.ack", {
    "delivery-tag": 0x0102_0304_0506_0708n,
    multiple: true,
  });

  assert.equal(encoded.toString("hex"), "003c0050010203040506070801");
  assert.deepEqual(decodeMethod(encoded).args, {
    "delivery-tag": 0x0102_0304_0506_0708n,
    multiple: true,
  });
});

test("rejects missing, extra, and wrongly typed method fields", () => {
  assert.throws(() => encodeMethod("connection.open", {}), /Missing field/);
  assert.throws(() => encodeMethod("channel.open", { unknown: "value" }), /Unknown field/);
  assert.throws(
    () => encodeMethod("basic.ack", { "delivery-tag": 1n, multiple: 1 }),
    /must be boolean/,
  );
  assert.throws(() => encodeMethod("missing.method", {}), AmqpProtocolError);
});

test("rejects unknown identifiers, truncated fields, and trailing bytes", () => {
  assert.throws(() => decodeMethod(Buffer.alloc(3)), /shorter than its method identifier/);
  assert.throws(() => decodeMethod(Buffer.from([0x03, 0xe7, 0x03, 0xe7])), /Unknown AMQP method id/);
  assert.throws(
    () => decodeMethod(Buffer.from([0x00, 0x14, 0x00, 0x0b, 0x00, 0x00])),
    /truncated/,
  );
  assert.throws(
    () => decodeMethod(Buffer.from([0x00, 0x14, 0x00, 0x0a, 0x00, 0x00])),
    /Trailing bytes/,
  );
});
