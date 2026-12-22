import assert from "node:assert/strict";
import test from "node:test";
import {
  AMQP10_AMQP_HEADER,
  AMQP10_SASL_HEADER,
  AMQP10_PERFORMATIVE_DESCRIPTORS,
  AMQP10_MESSAGE_SECTION_DESCRIPTORS,
  Amqp10FrameDecoder,
  Amqp10ProtocolError,
  decodeAmqp10Frame,
  decodeAmqp10ProtocolHeader,
  decodeAmqp10Performative,
  decodeAmqp10Value,
  encodeAmqp10Frame,
  encodeAmqp10Message,
  encodeAmqp10MessageSection,
  encodeAmqp10ProtocolHeader,
  encodeAmqp10Performative,
  encodeAmqp10Value,
  isAmqp10ProtocolHeader,
  isAmqp10SaslProtocolHeader,
  decodeAmqp10Message,
  parseRabbitMqAmqp10SourceAddress,
  parseRabbitMqAmqp10TargetAddress,
  setAmqp10MessageAnnotations,
} from "../dist/index.js";
import {
  decodeRabbitMqAmqp10Message,
  encodeRabbitMqAmqp10Message,
} from "../dist/broker/amqp10-message.js";

test("encodes the AMQP 1.0 and SASL protocol headers", () => {
  const amqpHeader = encodeAmqp10ProtocolHeader(AMQP10_AMQP_HEADER);
  const saslHeader = encodeAmqp10ProtocolHeader(AMQP10_SASL_HEADER);

  assert.equal(amqpHeader.toString("hex"), "414d515000010000");
  assert.equal(saslHeader.toString("hex"), "414d515003010000");
  assert.deepEqual(decodeAmqp10ProtocolHeader(amqpHeader), AMQP10_AMQP_HEADER);
  assert.equal(isAmqp10ProtocolHeader(amqpHeader), true);
  assert.equal(isAmqp10SaslProtocolHeader(saslHeader), true);
  assert.equal(isAmqp10ProtocolHeader(Buffer.from("414d515000000901", "hex")), false);
  assert.throws(() => decodeAmqp10ProtocolHeader(Buffer.from("AMQP")), Amqp10ProtocolError);
});

test("encodes AMQP and SASL frames with the AMQP 1.0 frame header", () => {
  const frame = {
    type: 1,
    channel: 0,
    payload: Buffer.from([0x00, 0x53, 0x40, 0x45]),
  };
  const encoded = encodeAmqp10Frame(frame);

  assert.equal(encoded.toString("hex"), "0000000c0201000000534045");
  assert.deepEqual(decodeAmqp10Frame(encoded), {
    ...frame,
    extendedHeader: Buffer.alloc(0),
  });
});

test("decodes frames incrementally across every byte boundary", () => {
  const input = encodeAmqp10Frame({
    type: 0,
    channel: 5,
    extendedHeader: Buffer.from([1, 2, 3, 4]),
    payload: Buffer.from([0, 1, 2, 3]),
  });
  const decoder = new Amqp10FrameDecoder();
  const frames = [];

  for (const byte of input) frames.push(...decoder.push(Buffer.from([byte])));
  decoder.finish();
  assert.deepEqual(frames, [{
    type: 0,
    channel: 5,
    extendedHeader: Buffer.from([1, 2, 3, 4]),
    payload: Buffer.from([0, 1, 2, 3]),
  }]);
});

test("decodes multiple AMQP 1.0 frames from one chunk", () => {
  const first = encodeAmqp10Frame({ type: 0, channel: 1, payload: Buffer.from([1]) });
  const second = encodeAmqp10Frame({ type: 1, channel: 0, payload: Buffer.from([2, 3]) });
  const decoder = new Amqp10FrameDecoder();

  assert.deepEqual(decoder.push(Buffer.concat([first, second])), [
    { type: 0, channel: 1, extendedHeader: Buffer.alloc(0), payload: Buffer.from([1]) },
    { type: 1, channel: 0, extendedHeader: Buffer.alloc(0), payload: Buffer.from([2, 3]) },
  ]);
  decoder.finish();
});

test("rejects malformed AMQP 1.0 frame sizes, offsets, and types", () => {
  const valid = encodeAmqp10Frame({ type: 0, channel: 0, payload: Buffer.alloc(0) });
  const tooSmall = Buffer.from(valid);
  tooSmall.writeUInt32BE(7, 0);
  const badOffset = Buffer.from(valid);
  badOffset[4] = 1;
  const unknownType = Buffer.from(valid);
  unknownType[5] = 2;

  assert.throws(() => decodeAmqp10Frame(tooSmall), /smaller than the 8-byte/);
  assert.throws(() => decodeAmqp10Frame(badOffset), /data offset must be at least 2/);
  assert.throws(() => decodeAmqp10Frame(unknownType), /Unknown AMQP 1.0 frame type/);
  assert.throws(() => decodeAmqp10Frame(Buffer.concat([valid, valid])), /Trailing bytes/);
  const oversized = encodeAmqp10Frame({ type: 0, channel: 0, payload: Buffer.from([1]) });
  assert.throws(() => decodeAmqp10Frame(oversized, { maxFrameSize: 8 }), /exceeds configured maximum/);
});

test("reports truncated AMQP 1.0 frames and poisons a malformed decoder", () => {
  const decoder = new Amqp10FrameDecoder();
  const frame = encodeAmqp10Frame({ type: 0, channel: 1, payload: Buffer.from([1, 2]) });

  decoder.push(frame.subarray(0, 7));
  assert.throws(() => decoder.finish(), /incomplete AMQP 1.0 frame/);
  assert.throws(() => decoder.push(frame), /failed state/);

  const malformed = new Amqp10FrameDecoder();
  assert.throws(() => malformed.push(Buffer.from("0000000702000000", "hex")), /smaller than the 8-byte/);
  assert.throws(() => malformed.push(Buffer.alloc(0)), /failed state/);
});

test("round-trips the AMQP 1.0 scalar and compound value types", () => {
  const values = [
    { type: "null" },
    { type: "boolean", value: true },
    { type: "ubyte", value: 255 },
    { type: "byte", value: -128 },
    { type: "ushort", value: 65535 },
    { type: "short", value: -32768 },
    { type: "uint", value: 4_000_000_000 },
    { type: "int", value: -2_000_000_000 },
    { type: "ulong", value: 18_446_744_073_709_551_615n },
    { type: "long", value: -9_223_372_036_854_775_808n },
    { type: "char", value: 0x1f642 },
    { type: "timestamp", value: -1_700_000_000_000n },
    { type: "float", value: 1.25 },
    { type: "double", value: -3.5 },
    { type: "decimal32", value: Buffer.from("01020304", "hex") },
    { type: "decimal64", value: Buffer.from("0102030405060708", "hex") },
    { type: "decimal128", value: Buffer.from("000102030405060708090a0b0c0d0e0f", "hex") },
    { type: "uuid", value: Buffer.from("00112233445566778899aabbccddeeff", "hex") },
    { type: "binary", value: Buffer.from([0, 1, 2, 255]) },
    { type: "string", value: "hello 🌍" },
    { type: "symbol", value: "amqp:accepted:list" },
    { type: "list", value: [{ type: "uint", value: 0 }, { type: "string", value: "item" }] },
    { type: "map", value: [[{ type: "symbol", value: "key" }, { type: "boolean", value: false }]] },
    {
      type: "described",
      descriptor: { type: "ulong", value: 0x10n },
      value: { type: "list", value: [{ type: "string", value: "container" }] },
    },
  ];

  for (const value of values) {
    assert.deepEqual(decodeAmqp10Value(encodeAmqp10Value(value)), value);
  }
});

test("round-trips symbol, integer, and empty AMQP 1.0 arrays", () => {
  const values = [
    {
      type: "array",
      elementType: "symbol",
      value: [{ type: "symbol", value: "PLAIN" }, { type: "symbol", value: "EXTERNAL" }],
    },
    {
      type: "array",
      elementType: "uint",
      value: [{ type: "uint", value: 0 }, { type: "uint", value: 0x1234_5678 }],
    },
    { type: "array", elementType: "symbol", value: [] },
  ];

  for (const value of values) {
    assert.deepEqual(decodeAmqp10Value(encodeAmqp10Value(value)), value);
  }
});

test("decodes compact AMQP 1.0 array constructors", () => {
  const uint0 = decodeAmqp10Value(Buffer.from("e0020243", "hex"));
  const smallUint = decodeAmqp10Value(Buffer.from("e00402520102", "hex"));
  const constantBoolean = decodeAmqp10Value(Buffer.from("e0020241", "hex"));
  const binary8 = decodeAmqp10Value(Buffer.from("e00501a002abcd", "hex"));

  assert.deepEqual(uint0, {
    type: "array",
    elementType: "uint",
    value: [{ type: "uint", value: 0 }, { type: "uint", value: 0 }],
  });
  assert.deepEqual(smallUint, {
    type: "array",
    elementType: "uint",
    value: [{ type: "uint", value: 1 }, { type: "uint", value: 2 }],
  });
  assert.deepEqual(constantBoolean, {
    type: "array",
    elementType: "boolean",
    value: [{ type: "boolean", value: true }, { type: "boolean", value: true }],
  });
  assert.deepEqual(binary8, {
    type: "array",
    elementType: "binary",
    value: [{ type: "binary", value: Buffer.from([0xab, 0xcd]) }],
  });
});

test("uses the expected SASL mechanisms encoding", () => {
  const fields = [{
    type: "array",
    elementType: "symbol",
    value: [{ type: "symbol", value: "PLAIN" }],
  }];

  assert.equal(
    encodeAmqp10Performative("sasl-mechanisms", fields).toString("hex"),
    "005340c00e01e00b01b300000005504c41494e",
  );
  assert.deepEqual(AMQP10_PERFORMATIVE_DESCRIPTORS["sasl-mechanisms"], 0x40);
  assert.deepEqual(decodeAmqp10Performative(encodeAmqp10Performative("sasl-mechanisms", fields)), {
    name: "sasl-mechanisms",
    descriptor: { type: "ulong", value: 0x40n },
    fields,
    payload: Buffer.alloc(0),
  });
});

test("decodes performatives while preserving trailing message payloads", () => {
  const open = encodeAmqp10Performative("open", [
    { type: "string", value: "client-container" },
  ], Buffer.from("message-payload"));

  assert.deepEqual(decodeAmqp10Performative(open), {
    name: "open",
    descriptor: { type: "ulong", value: 0x10n },
    fields: [{ type: "string", value: "client-container" }],
    payload: Buffer.from("message-payload"),
  });
  assert.equal(decodeAmqp10Performative(Buffer.from("00539945", "hex")).name, null);
  assert.throws(() => decodeAmqp10Performative(Buffer.from([0x45])), /begin with a described performative/);
  assert.throws(() => decodeAmqp10Performative(Buffer.from("00534040", "hex")), /performative value must be a list/);
});

test("rejects values outside AMQP 1.0 type constraints", () => {
  assert.throws(() => encodeAmqp10Value({ type: "ubyte", value: 256 }), RangeError);
  assert.throws(() => encodeAmqp10Value({ type: "char", value: 0xd800 }), RangeError);
  assert.throws(() => encodeAmqp10Value({ type: "symbol", value: "not-λ-ascii" }), RangeError);
  assert.throws(() => encodeAmqp10Value({
    type: "described",
    descriptor: { type: "uint", value: 0x40 },
    value: { type: "null" },
  }), /require an ulong or symbol descriptor/);
  assert.throws(() => encodeAmqp10Value({
    type: "array",
    elementType: "symbol",
    value: [{ type: "string", value: "mismatched" }],
  }), TypeError);
  assert.throws(() => decodeAmqp10Value(Buffer.from([0xff])), /Unsupported AMQP 1.0 type code/);
  assert.throws(() => decodeAmqp10Value(Buffer.from([0x00, 0x53])), /Truncated AMQP 1.0 value/);
  assert.throws(() => decodeAmqp10Value(Buffer.from("00524040", "hex")), /require an ulong or symbol descriptor/);
});

test("encodes and decodes AMQP 1.0 message sections while preserving their wire bytes", () => {
  const sections = [
    ["header", { type: "list", value: [{ type: "boolean", value: true }] }],
    ["properties", { type: "list", value: [{ type: "string", value: "message-1" }] }],
    ["application-properties", { type: "map", value: [[{ type: "string", value: "color" }, { type: "string", value: "blue" }]] }],
    ["data", { type: "binary", value: Buffer.from("first") }],
    ["data", { type: "binary", value: Buffer.from("second") }],
  ];
  const message = encodeAmqp10Message(sections);
  const decoded = decodeAmqp10Message(message);

  assert.deepEqual(decoded.raw, message);
  assert.deepEqual(decoded.header, [{ type: "boolean", value: true }]);
  assert.deepEqual(decoded.properties, [{ type: "string", value: "message-1" }]);
  assert.deepEqual(decoded.applicationProperties, [[
    { type: "string", value: "color" },
    { type: "string", value: "blue" },
  ]]);
  assert.deepEqual(decoded.bodySections, [
    { type: "binary", value: Buffer.from("first") },
    { type: "binary", value: Buffer.from("second") },
  ]);
  assert.equal(AMQP10_MESSAGE_SECTION_DESCRIPTORS.data, 0x75);
  assert.ok(encodeAmqp10MessageSection("data", { type: "binary", value: Buffer.from("body") }).length > 0);
});

test("validates AMQP 1.0 section ordering and body types", () => {
  const data = encodeAmqp10MessageSection("data", { type: "binary", value: Buffer.from("body") });
  const properties = encodeAmqp10MessageSection("properties", { type: "list", value: [] });
  const sequence = encodeAmqp10MessageSection("sequence", { type: "list", value: [] });
  const repeatedProperties = Buffer.concat([properties, properties]);

  assert.throws(() => decodeAmqp10Message(Buffer.concat([data, properties])), /out of order/);
  assert.throws(() => decodeAmqp10Message(repeatedProperties), /repeated/);
  assert.throws(() => decodeAmqp10Message(Buffer.concat([data, sequence])), /body section types cannot be mixed/);
  assert.throws(() => decodeAmqp10Message(encodeAmqp10MessageSection("data", { type: "string", value: "body" })), /must contain a binary/);
});

test("parses RabbitMQ AMQP 1.0 address v2 formats with percent-encoded path parts", () => {
  assert.deepEqual(parseRabbitMqAmqp10TargetAddress("/queues/orders%2Fready"), {
    kind: "queue",
    queue: "orders/ready",
  });
  assert.deepEqual(parseRabbitMqAmqp10SourceAddress("/queues/orders"), {
    kind: "queue",
    queue: "orders",
  });
  assert.deepEqual(parseRabbitMqAmqp10TargetAddress("/exchanges/amq.direct/key%2Fpart"), {
    kind: "exchange",
    exchange: "amq.direct",
    routingKey: "key/part",
  });
  assert.deepEqual(parseRabbitMqAmqp10TargetAddress(null), { kind: "anonymous" });
  assert.throws(() => parseRabbitMqAmqp10TargetAddress("/queues/%E0%A4%A"), /invalid percent-encoding/);
  assert.throws(() => parseRabbitMqAmqp10SourceAddress("/exchanges/amq.topic/key"), /source address/);
});

test("parses RabbitMQ AMQP 1.0 address v1 formats only when enabled", () => {
  const allowDeprecatedV1 = { allowDeprecatedV1: true };
  assert.deepEqual(parseRabbitMqAmqp10TargetAddress("/exchange/orders/ready", allowDeprecatedV1), {
    kind: "exchange",
    exchange: "orders",
    routingKey: "ready",
  });
  assert.deepEqual(parseRabbitMqAmqp10TargetAddress("/exchange/orders", allowDeprecatedV1), {
    kind: "exchange",
    exchange: "orders",
    routingKey: "",
    routingKeyFromSubject: true,
  });
  assert.deepEqual(parseRabbitMqAmqp10TargetAddress("/topic/orders.created", allowDeprecatedV1), {
    kind: "exchange",
    exchange: "amq.topic",
    routingKey: "orders.created",
  });
  assert.deepEqual(parseRabbitMqAmqp10TargetAddress("/amq/queue/existing", allowDeprecatedV1), {
    kind: "queue",
    queue: "existing",
  });
  assert.deepEqual(parseRabbitMqAmqp10TargetAddress("/queue/auto%2Fcreated", allowDeprecatedV1), {
    kind: "queue",
    queue: "auto/created",
    autoDeclare: true,
  });
  assert.deepEqual(parseRabbitMqAmqp10TargetAddress("/queue", allowDeprecatedV1), {
    kind: "exchange",
    exchange: "",
    routingKey: "",
    routingKeyFromSubject: true,
  });
  assert.deepEqual(parseRabbitMqAmqp10TargetAddress("legacy-queue", allowDeprecatedV1), {
    kind: "queue",
    queue: "legacy-queue",
    autoDeclare: true,
  });
  assert.deepEqual(parseRabbitMqAmqp10SourceAddress("/exchange/amq.topic/orders.*", allowDeprecatedV1), {
    kind: "exchange",
    exchange: "amq.topic",
    bindingKey: "orders.*",
  });
  assert.deepEqual(parseRabbitMqAmqp10SourceAddress("/amq/queue/existing", allowDeprecatedV1), {
    kind: "queue",
    queue: "existing",
  });
  assert.deepEqual(parseRabbitMqAmqp10SourceAddress("/queue/auto-created", allowDeprecatedV1), {
    kind: "queue",
    queue: "auto-created",
    autoDeclare: true,
  });
  assert.deepEqual(parseRabbitMqAmqp10SourceAddress("legacy-source", allowDeprecatedV1), {
    kind: "queue",
    queue: "legacy-source",
    autoDeclare: true,
  });
  assert.throws(() => parseRabbitMqAmqp10TargetAddress("/topic/orders.created"), /not enabled/);
  assert.throws(() => parseRabbitMqAmqp10SourceAddress("legacy-queue"), /not enabled/);
  assert.throws(() => parseRabbitMqAmqp10TargetAddress("/topic/", allowDeprecatedV1), /must not be empty/);
});

test("maps AMQP 1.0 message sections to RabbitMQ basic properties and preserves the original message", () => {
  const raw = encodeAmqp10Message([
    ["header", { type: "list", value: [
      { type: "boolean", value: true },
      { type: "ubyte", value: 7 },
      { type: "uint", value: 5_000 },
    ] }],
    ["message-annotations", { type: "map", value: [[
      { type: "symbol", value: "x-cc" },
      { type: "list", value: [{ type: "string", value: "priority.orders" }] },
    ]] }],
    ["properties", { type: "list", value: [
      { type: "string", value: "message-17" },
      { type: "binary", value: Buffer.from("guest") },
      { type: "string", value: "/queues/orders" },
      { type: "string", value: "subject" },
      { type: "string", value: "/queues/replies" },
      { type: "string", value: "correlation-17" },
      { type: "symbol", value: "text/plain" },
      { type: "symbol", value: "utf-8" },
      { type: "null" },
      { type: "timestamp", value: 1_700_000_000_000n },
      { type: "string", value: "orders-app" },
    ] }],
    ["application-properties", { type: "map", value: [[
      { type: "string", value: "source" },
      { type: "string", value: "service-a" },
    ]] }],
    ["data", { type: "binary", value: Buffer.from("payload") }],
  ]);
  const mapped = decodeRabbitMqAmqp10Message(decodeAmqp10Message(raw));

  assert.equal(mapped.body.toString(), "payload");
  assert.equal(mapped.properties.deliveryMode, 2);
  assert.equal(mapped.properties.priority, 7);
  assert.equal(mapped.properties.expiration, "5000");
  assert.equal(mapped.properties.messageId, "message-17");
  assert.equal(mapped.properties.userId, "guest");
  assert.equal(mapped.properties.replyTo, "replies");
  assert.equal(mapped.properties.correlationId, "correlation-17");
  assert.equal(mapped.properties.contentType, "text/plain");
  assert.equal(mapped.properties.timestamp, 1_700_000_000n);
  assert.equal(mapped.properties.appId, "orders-app");
  assert.deepEqual(mapped.properties.headers, [
    ["source", { type: "longstr", value: "service-a" }],
    ["CC", { type: "array", value: [{ type: "longstr", value: "priority.orders" }] }],
  ]);
  assert.deepEqual(mapped.raw, raw);
});

test("converts AMQP 0-9-1 messages to AMQP 1.0 sections and passes through original sections", () => {
  const brokerMessage = {
    body: Buffer.from("payload"),
    properties: {
      deliveryMode: 2,
      priority: 4,
      messageId: "urn:uuid:550e8400-e29b-41d4-a716-446655440000",
      correlationId: "corr-1",
      replyTo: "reply/queue",
      contentType: "application/json",
      type: "invoice",
      appId: "publisher",
      headers: [
        ["region", { type: "longstr", value: "eu-west" }],
        ["x-origin", { type: "longstr", value: "legacy" }],
      ],
    },
    exchange: "amq.direct",
    routingKey: "orders.created",
    redelivered: false,
  };
  const encoded = encodeRabbitMqAmqp10Message(brokerMessage);
  const decoded = decodeAmqp10Message(encoded);

  assert.equal(decoded.header?.[0]?.type, "boolean");
  assert.equal(decoded.header?.[0]?.value, true);
  assert.deepEqual(decoded.properties?.[0], {
    type: "uuid",
    value: Buffer.from("550e8400e29b41d4a716446655440000", "hex"),
  });
  assert.deepEqual(decoded.properties?.[4], { type: "string", value: "/queues/reply%2Fqueue" });
  assert.deepEqual(decoded.applicationProperties, [[
    { type: "string", value: "region" },
    { type: "string", value: "eu-west" },
  ]]);
  assert.deepEqual(decoded.annotations, [
    [{ type: "symbol", value: "x-exchange" }, { type: "string", value: "amq.direct" }],
    [{ type: "symbol", value: "x-routing-key" }, { type: "string", value: "orders.created" }],
    [{ type: "symbol", value: "x-basic-type" }, { type: "string", value: "invoice" }],
    [{ type: "symbol", value: "x-origin" }, { type: "string", value: "legacy" }],
  ]);
  assert.deepEqual(decoded.bodySections, [{ type: "binary", value: Buffer.from("payload") }]);

  assert.deepEqual(encodeRabbitMqAmqp10Message({ ...brokerMessage, amqp10Message: encoded }), encoded);
});

test("adds RabbitMQ routing annotations while preserving bare AMQP 1.0 sections", () => {
  const header = encodeAmqp10MessageSection("header", { type: "list", value: [{ type: "boolean", value: true }] });
  const annotations = encodeAmqp10MessageSection("message-annotations", { type: "map", value: [
    [{ type: "symbol", value: "x-exchange" }, { type: "string", value: "client-value" }],
    [{ type: "symbol", value: "x-origin" }, { type: "string", value: "service-a" }],
  ] });
  const bareMessage = encodeAmqp10Message([
    ["properties", { type: "list", value: [{ type: "string", value: "message-1" }] }],
    ["application-properties", { type: "map", value: [[
      { type: "string", value: "region" },
      { type: "string", value: "eu-west" },
    ]] }],
    ["data", { type: "binary", value: Buffer.from("signed-payload") }],
  ]);
  const original = Buffer.concat([header, annotations, bareMessage]);
  const decorated = setAmqp10MessageAnnotations(original, [
    [{ type: "symbol", value: "x-exchange" }, { type: "string", value: "amq.direct" }],
    [{ type: "symbol", value: "x-routing-key" }, { type: "string", value: "orders.created" }],
  ]);
  const decoded = decodeAmqp10Message(decorated);

  assert.deepEqual(decoded.annotations, [
    [{ type: "symbol", value: "x-origin" }, { type: "string", value: "service-a" }],
    [{ type: "symbol", value: "x-exchange" }, { type: "string", value: "amq.direct" }],
    [{ type: "symbol", value: "x-routing-key" }, { type: "string", value: "orders.created" }],
  ]);
  assert.deepEqual(decorated.subarray(decorated.byteLength - bareMessage.byteLength), bareMessage);
  assert.deepEqual(setAmqp10MessageAnnotations(decorated, [
    [{ type: "symbol", value: "x-exchange" }, { type: "string", value: "amq.direct" }],
    [{ type: "symbol", value: "x-routing-key" }, { type: "string", value: "orders.created" }],
  ]), decorated);
});
