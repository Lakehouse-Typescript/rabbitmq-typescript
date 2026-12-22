import assert from "node:assert/strict";
import test from "node:test";
import { encodeContentHeader } from "../dist/protocol/amqp091/content.js";
import { encodeAmqp10Message } from "../dist/protocol/amqp10/message.js";
import {
  matchesRabbitMqAmqp10SqlFilter,
  parseRabbitMqAmqp10SqlFilter,
} from "../dist/broker/amqp10-sql-filter.js";

const emptyContentHeader = encodeContentHeader({
  classId: 60,
  weight: 0,
  bodySize: 0n,
  properties: {},
}).toString("base64");

function sqlFilter(expression, descriptor = { type: "symbol", value: "amqp:sql-filter" }) {
  return {
    type: "described",
    descriptor,
    value: { type: "string", value: expression },
  };
}

function amqp10StoredMessage({ header, properties = [], applicationProperties = [] } = {}) {
  const sections = [];
  if (header !== undefined) sections.push(["header", { type: "list", value: header }]);
  if (properties.length > 0) sections.push(["properties", { type: "list", value: properties }]);
  if (applicationProperties.length > 0) {
    sections.push(["application-properties", { type: "map", value: applicationProperties }]);
  }
  sections.push(["data", { type: "binary", value: Buffer.from("payload") }]);
  return {
    contentHeader: emptyContentHeader,
    amqp10Message: encodeAmqp10Message(sections).toString("base64"),
  };
}

function messageProperties(overrides = {}) {
  const values = Array.from({ length: 13 }, () => ({ type: "null" }));
  for (const [index, value] of Object.entries(overrides)) values[Number(index)] = value;
  return values;
}

test("evaluates AMQP 1.0 SQL filters across header, properties, and application properties", () => {
  const message = amqp10StoredMessage({
    header: [
      { type: "boolean", value: true },
      { type: "ubyte", value: 3 },
    ],
    properties: messageProperties({
      3: { type: "string", value: "order_created" },
      5: { type: "string", value: "correlation-1" },
    }),
    applicationProperties: [
      [{ type: "string", value: "region" }, { type: "string", value: "EMEA" }],
      [{ type: "string", value: "retries" }, { type: "uint", value: 3 }],
      [{ type: "string", value: "active" }, { type: "boolean", value: true }],
    ],
  });
  const filter = parseRabbitMqAmqp10SqlFilter(sqlFilter(
    "h.priority >= 3 AND p.subject LIKE 'order_%' AND a.region IN ('EMEA', 'APAC') "
      + "AND a.retries + 1 = 4 AND a.active = TRUE",
  ));

  assert.ok(filter);
  assert.equal(matchesRabbitMqAmqp10SqlFilter(message, filter), true);
  assert.equal(matchesRabbitMqAmqp10SqlFilter(message, parseRabbitMqAmqp10SqlFilter(sqlFilter("p.subject = 'invoice'"))), false);
});

test("supports aliases, quoted identifiers, binary values, and property-section filters", () => {
  const message = amqp10StoredMessage({
    properties: messageProperties({
      0: { type: "string", value: "invoice's-1" },
      1: { type: "binary", value: Buffer.from("Jo") },
      3: { type: "string", value: "order_created" },
    }),
    applicationProperties: [
      [{ type: "string", value: "region-name" }, { type: "string", value: "EMEA" }],
      [{ type: "string", value: "legacy_key" }, { type: "boolean", value: true }],
    ],
  });
  const filter = parseRabbitMqAmqp10SqlFilter(sqlFilter(
    "p.message_id = 'invoice''s-1' AND p.user_id = 0x4A6F "
      + "AND [region-name] = 'EMEA' AND application_properties.legacy_key = TRUE",
  ));

  assert.ok(filter);
  assert.equal(matchesRabbitMqAmqp10SqlFilter(message, filter), true);
});

test("supports three-valued logic, arithmetic, numeric widths, and UTC", () => {
  const message = amqp10StoredMessage({
    properties: messageProperties({ 3: { type: "string", value: "orders" } }),
    applicationProperties: [[
      { type: "string", value: "sequence" },
      { type: "uint", value: 7 },
    ]],
  });
  const matches = (expression) => matchesRabbitMqAmqp10SqlFilter(
    message,
    parseRabbitMqAmqp10SqlFilter(sqlFilter(expression)),
  );

  assert.equal(matches("a.missing IS NULL AND (a.missing = 1 OR p.subject = 'orders')"), true);
  assert.equal(matches("a.missing = 1 AND p.subject = 'orders'"), false);
  assert.equal(matches("a.sequence = 7 AND a.sequence * 2 = 14"), true);
  assert.equal(matches("UTC() > 0"), true);
  assert.equal(matches("NOT (p.subject = 'invoices')"), true);
  assert.equal(matches("NOT 'not-a-boolean'"), false);
});

test("matches LIKE escapes and reports non-matching or oversized subjects safely", () => {
  const message = amqp10StoredMessage({
    applicationProperties: [[
      { type: "string", value: "subject" },
      { type: "string", value: "order_created" },
    ]],
  });
  const matches = (expression) => matchesRabbitMqAmqp10SqlFilter(
    message,
    parseRabbitMqAmqp10SqlFilter(sqlFilter(expression)),
  );

  assert.equal(matches("a.subject LIKE 'order!_%' ESCAPE '!'"), true);
  assert.equal(matches("a.subject LIKE 'order!-%' ESCAPE '!'"), false);
  assert.equal(matches("a.subject LIKE 'order%'"), true);

  const oversized = amqp10StoredMessage({
    applicationProperties: [[
      { type: "string", value: "subject" },
      { type: "string", value: "a".repeat(4_097) },
    ]],
  });
  const catchAll = parseRabbitMqAmqp10SqlFilter(sqlFilter("a.subject LIKE '%'"));
  assert.ok(catchAll);
  assert.equal(matchesRabbitMqAmqp10SqlFilter(oversized, catchAll), false);
});

test("evaluates SQL filters over AMQP 0-9-1 properties and headers", () => {
  const contentHeader = encodeContentHeader({
    classId: 60,
    weight: 0,
    bodySize: 0n,
    properties: {
      messageId: "invoice-1",
      timestamp: 1n,
      priority: 3,
      headers: [
        ["region", { type: "longstr", value: "EMEA" }],
        ["attempts", { type: "signedInt", value: 2 }],
      ],
    },
  }).toString("base64");
  const filter = parseRabbitMqAmqp10SqlFilter(sqlFilter(
    "header.priority >= 3 AND properties.message_id = 'invoice-1' "
      + "AND properties.creation_time = 1000 AND application_properties.region = 'EMEA' "
      + "AND attempts + 1 = 3",
  ));

  assert.ok(filter);
  assert.equal(matchesRabbitMqAmqp10SqlFilter({ contentHeader }, filter), true);
});

test("compares large AMQP integers without rounding them through JavaScript numbers", () => {
  const message = amqp10StoredMessage({
    applicationProperties: [[
      { type: "string", value: "sequence" },
      { type: "ulong", value: 9_007_199_254_740_993n },
    ]],
  });
  const exact = parseRabbitMqAmqp10SqlFilter(sqlFilter("a.sequence = 9007199254740993"));
  const rounded = parseRabbitMqAmqp10SqlFilter(sqlFilter("a.sequence = 9007199254740992.0"));

  assert.ok(exact);
  assert.ok(rounded);
  assert.equal(matchesRabbitMqAmqp10SqlFilter(message, exact), true);
  assert.equal(matchesRabbitMqAmqp10SqlFilter(message, rounded), false);
});

test("uses RabbitMQ's unwrapped AMQP scalar values and UTF-8 string ordering", () => {
  const message = amqp10StoredMessage({
    applicationProperties: [
      [{ type: "string", value: "letter" }, { type: "char", value: 65 }],
      [{ type: "string", value: "id" }, { type: "uuid", value: Buffer.from("00112233445566778899aabbccddeeff", "hex") }],
      [{ type: "string", value: "price" }, { type: "decimal32", value: Buffer.from("01020304", "hex") }],
      [{ type: "string", value: "label" }, { type: "string", value: "😀" }],
    ],
  });
  const filter = parseRabbitMqAmqp10SqlFilter(sqlFilter(
    "a.letter = 65 AND a.id = 0x00112233445566778899AABBCCDDEEFF "
      + "AND a.price = 0x01020304 AND a.label > ''",
  ));

  assert.ok(filter);
  assert.equal(matchesRabbitMqAmqp10SqlFilter(message, filter), true);
});

test("accepts symbolic and numeric SQL descriptors and omits invalid expressions", () => {
  assert.ok(parseRabbitMqAmqp10SqlFilter(sqlFilter("TRUE", { type: "ulong", value: 0x120n })));
  for (const expression of [
    "region = 'EMEA' and active = TRUE",
    "properties.unknown = 1",
    "EXISTS(region)",
    "a.region LIKE 'east!' ESCAPE '!'",
    "a.region LIKE 'east' ESCAPE 'too-long'",
    "a.region = NULL",
    "1 = 1 = 1",
    "UTC(1) > 0",
    "a.region = 1.2e3",
  ]) {
    assert.equal(parseRabbitMqAmqp10SqlFilter(sqlFilter(expression)), undefined, expression);
  }
  assert.equal(parseRabbitMqAmqp10SqlFilter({
    ...sqlFilter("TRUE"),
    descriptor: { type: "symbol", value: "amqp:properties-filter" },
  }), undefined);
  assert.equal(parseRabbitMqAmqp10SqlFilter(sqlFilter("A".repeat(4_097))), undefined);
  assert.equal(parseRabbitMqAmqp10SqlFilter(sqlFilter(Array.from({ length: 101 }, () => "TRUE").join(" OR "))), undefined);
});
