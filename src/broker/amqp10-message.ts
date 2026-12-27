import {
  encodeAmqp10Message,
  setAmqp10MessageAnnotations,
  type Amqp10Message,
  type Amqp10Value,
} from "../protocol/amqp10/index.js";
import type { AmqpBasicProperties } from "../protocol/amqp091/content.js";
import type { AmqpFieldEntry, AmqpFieldTable, AmqpFieldValue } from "../protocol/amqp091/field-table.js";
import type { BrokerMessage } from "./state.js";

const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export interface RabbitMqAmqp10MessageContent {
  readonly body: Buffer;
  readonly properties: AmqpBasicProperties;
  readonly raw: Buffer;
}

export function applyRabbitMqAmqp10ModifiedAnnotations(
  message: BrokerMessage,
  annotations: readonly (readonly [Amqp10Value, Amqp10Value])[],
): BrokerMessage {
  const updatedHeaders = new Map<string, AmqpFieldValue>();
  for (const [key, value] of annotations) {
    if (key.type !== "symbol" || !key.value.startsWith("x-")) continue;
    const converted = amqp10ValueToFieldValue(value);
    if (converted !== undefined) updatedHeaders.set(key.value, converted);
  }
  const headers = updatedHeaders.size === 0
    ? message.properties.headers
    : [
      ...(message.properties.headers ?? []).filter(([key]) => !updatedHeaders.has(key)),
      ...updatedHeaders,
    ];
  const raw = message.amqp10Message === undefined
    ? undefined
    : setAmqp10MessageAnnotations(
      message.amqp10Message,
      annotations.filter(([key]) => key.type === "symbol"),
    );
  return {
    ...message,
    properties: {
      ...message.properties,
      ...(headers === undefined ? {} : { headers }),
    },
    ...(raw === undefined ? {} : { amqp10Message: raw }),
  };
}

export function decodeRabbitMqAmqp10Message(message: Amqp10Message): RabbitMqAmqp10MessageContent {
  const properties: Record<string, unknown> = {};
  const headers: AmqpFieldEntry[] = [];
  const header = message.header ?? [];
  if (readBoolean(header[0])) properties.deliveryMode = 2;
  else if (header[0]?.type === "boolean") properties.deliveryMode = 1;
  const priority = header[1];
  if (priority?.type === "ubyte") properties.priority = priority.value;
  const ttl = header[2];
  if (ttl?.type === "uint") properties.expiration = String(ttl.value);

  const fields = message.properties ?? [];
  const messageId = fields[0];
  if (messageId !== undefined && messageId.type !== "null") {
    const mapped = mapAmqp10Identifier(messageId);
    if (mapped.property !== undefined) properties.messageId = mapped.property;
    if (mapped.header !== undefined) headers.push(["x-message-id", mapped.header]);
  }
  const userId = fields[1];
  if (userId?.type === "binary") {
    const value = decodeUtf8ShortString(userId.value);
    if (value !== undefined) properties.userId = value;
  }
  const to = fields[2];
  void to;
  const subject = fields[3];
  void subject;
  const replyTo = fields[4];
  if (replyTo?.type === "string") {
    const address = parseReplyToAddress(replyTo.value);
    if (address !== undefined) properties.replyTo = address;
  }
  const correlationId = fields[5];
  if (correlationId !== undefined && correlationId.type !== "null") {
    const mapped = mapAmqp10Identifier(correlationId);
    if (mapped.property !== undefined) properties.correlationId = mapped.property;
    if (mapped.header !== undefined) headers.push(["x-correlation-id", mapped.header]);
  }
  if (fields[6]?.type === "symbol" && Buffer.byteLength(fields[6].value, "utf8") <= 255) {
    properties.contentType = fields[6].value;
  }
  if (fields[7]?.type === "symbol" && Buffer.byteLength(fields[7].value, "utf8") <= 255) {
    properties.contentEncoding = fields[7].value;
  }
  const created = fields[9];
  if (created?.type === "timestamp") properties.timestamp = created.value / 1_000n;
  const groupId = fields[10];
  if (groupId?.type === "string" && Buffer.byteLength(groupId.value, "utf8") <= 255) properties.appId = groupId.value;

  for (const [key, value] of message.applicationProperties ?? []) {
    if (key.type !== "string") continue;
    const converted = amqp10ValueToFieldValue(value);
    if (converted !== undefined) headers.push([key.value, converted]);
  }
  for (const [key, value] of message.annotations ?? []) {
    if (key.type !== "symbol" || !key.value.startsWith("x-")) continue;
    if (key.value === "x-basic-type" && value.type === "string") {
      properties.type = value.value;
      continue;
    }
    if (key.value === "x-cc" || key.value.startsWith("x-cc-")) {
      const cc = readAmqp10RoutingKeys(value);
      if (cc.length > 0) {
        headers.push(["CC", { type: "array", value: cc.map((item) => ({ type: "longstr", value: item })) }]);
      }
      continue;
    }
    const converted = amqp10ValueToFieldValue(value);
    if (converted !== undefined) headers.push([key.value, converted]);
  }
  if (headers.length > 0) properties.headers = headers;
  if (message.bodySections.length === 0) {
    return { body: Buffer.alloc(0), properties: properties as AmqpBasicProperties, raw: Buffer.from(message.raw) };
  }
  const first = message.bodySections[0];
  if (message.bodySections.length === 1 && first?.type === "binary") {
    return { body: Buffer.from(first.value), properties: properties as AmqpBasicProperties, raw: Buffer.from(message.raw) };
  }
  properties.type = "amqp-1.0";
  return { body: Buffer.from(message.encodedBody), properties: properties as AmqpBasicProperties, raw: Buffer.from(message.raw) };
}

export function encodeRabbitMqAmqp10Message(
  message: {
    readonly body: Buffer;
    readonly properties: AmqpBasicProperties;
    readonly exchange: string;
    readonly routingKey: string;
    readonly redelivered: boolean;
    readonly amqp10Message?: Buffer;
  },
): Buffer {
  const routingAnnotations: Array<readonly [Amqp10Value, Amqp10Value]> = [
    [{ type: "symbol", value: "x-exchange" }, { type: "string", value: message.exchange }],
    [{ type: "symbol", value: "x-routing-key" }, { type: "string", value: message.routingKey }],
  ];
  if (message.amqp10Message !== undefined) {
    return setAmqp10MessageAnnotations(message.amqp10Message, routingAnnotations);
  }

  const durable = message.properties.deliveryMode === 2;
  const headerFields: Amqp10Value[] = [];
  putOptional(headerFields, 0, { type: "boolean", value: durable });
  putOptional(headerFields, 1, message.properties.priority === undefined
    ? undefined
    : { type: "ubyte", value: message.properties.priority });
  putOptional(headerFields, 2, message.properties.expiration === undefined || !/^\d+$/.test(message.properties.expiration)
    ? undefined
    : { type: "uint", value: safeUnsignedNumber(message.properties.expiration) });
  putOptional(headerFields, 3, { type: "boolean", value: !message.redelivered });

  const messageProperties: Amqp10Value[] = [];
  putOptional(messageProperties, 0, textOrUuid(message.properties.messageId));
  putOptional(messageProperties, 1, message.properties.userId === undefined
    ? undefined
    : { type: "binary", value: Buffer.from(message.properties.userId, "utf8") });
  putOptional(messageProperties, 4, message.properties.replyTo === undefined
    ? undefined
    : { type: "string", value: replyToAddress(message.properties.replyTo) });
  putOptional(messageProperties, 5, textOrUuid(message.properties.correlationId));
  putOptional(messageProperties, 6, message.properties.contentType === undefined
    ? undefined
    : { type: "symbol", value: message.properties.contentType });
  putOptional(messageProperties, 7, message.properties.contentEncoding === undefined
    ? undefined
    : { type: "symbol", value: message.properties.contentEncoding });
  putOptional(messageProperties, 8, undefined);
  putOptional(messageProperties, 9, message.properties.timestamp === undefined
    ? undefined
    : { type: "timestamp", value: message.properties.timestamp * 1_000n });
  putOptional(messageProperties, 10, message.properties.appId === undefined
    || Buffer.byteLength(message.properties.appId, "utf8") > 255
    ? undefined
    : { type: "string", value: message.properties.appId });

  const sections: Array<readonly ["header" | "properties" | "application-properties" | "message-annotations" | "data", Amqp10Value]> = [];
  if (headerFields.length > 0) sections.push(["header", { type: "list", value: headerFields }]);

  const appProperties: Array<readonly [Amqp10Value, Amqp10Value]> = [];
  const annotations: Array<readonly [Amqp10Value, Amqp10Value]> = [...routingAnnotations];
  if (message.properties.type !== undefined) {
    annotations.push([
      { type: "symbol", value: "x-basic-type" },
      { type: "string", value: message.properties.type },
    ]);
  }
  for (const [key, value] of message.properties.headers ?? []) {
    const converted = fieldValueToAmqp10Value(value);
    if (converted === undefined) continue;
    if (key.startsWith("x-")) annotations.push([{ type: "symbol", value: key }, converted]);
    else appProperties.push([{ type: "string", value: key }, converted]);
  }
  if (annotations.length > 0) sections.push(["message-annotations", { type: "map", value: annotations }]);
  if (messageProperties.length > 0) sections.push(["properties", { type: "list", value: messageProperties }]);
  if (appProperties.length > 0) sections.push(["application-properties", { type: "map", value: appProperties }]);
  sections.push(["data", { type: "binary", value: message.body }]);
  return encodeAmqp10Message(sections);
}

function mapAmqp10Identifier(value: Amqp10Value): { readonly property?: string; readonly header?: AmqpFieldValue } {
  if (value.type === "string") {
    const bytes = Buffer.byteLength(value.value, "utf8");
    return bytes <= 255
      ? { property: value.value }
      : { header: { type: "longstr", value: value.value } };
  }
  if (value.type === "ulong") return { property: value.value.toString() };
  if (value.type === "uuid" && value.value.byteLength === 16) {
    const hex = Buffer.from(value.value).toString("hex");
    return { property: "urn:uuid:" + [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join("-") };
  }
  if (value.type === "binary") return { header: { type: "binary", value: value.value } };
  return {};
}

function amqp10ValueToFieldValue(value: Amqp10Value): AmqpFieldValue | undefined {
  switch (value.type) {
    case "null": return { type: "void" };
    case "boolean": return { type: "bool", value: value.value };
    case "ubyte": return { type: "unsignedByte", value: value.value as number };
    case "byte": return { type: "byte", value: value.value as number };
    case "ushort": return { type: "unsignedShort", value: value.value as number };
    case "short": return { type: "short", value: value.value as number };
    case "uint": return { type: "unsignedInt", value: value.value as number };
    case "int": return { type: "signedInt", value: value.value as number };
    case "ulong": {
      const number = typeof value.value === "bigint" ? value.value : BigInt(value.value);
      return number <= 0x7fff_ffff_ffff_ffffn ? { type: "long", value: number } : undefined;
    }
    case "long": return { type: "long", value: typeof value.value === "bigint" ? value.value : BigInt(value.value) };
    case "timestamp": return { type: "timestamp", value: value.value / 1_000n };
    case "float": return Number.isFinite(value.value) ? { type: "float", value: value.value } : undefined;
    case "double": return Number.isFinite(value.value) ? { type: "double", value: value.value } : undefined;
    case "binary": return { type: "binary", value: value.value };
    case "string": return { type: "longstr", value: value.value };
    case "symbol": return { type: "longstr", value: value.value };
    case "list": return { type: "array", value: value.value.flatMap((item) => {
      const converted = amqp10ValueToFieldValue(item);
      return converted === undefined ? [] : [converted];
    }) };
    case "map": {
      const entries: AmqpFieldEntry[] = [];
      for (const [key, item] of value.value) {
        if (key.type !== "string") continue;
        const converted = amqp10ValueToFieldValue(item);
        if (converted !== undefined) entries.push([key.value, converted]);
      }
      return { type: "table", value: entries };
    }
    case "decimal32": return decodeDecimal32(value.value);
    case "decimal64":
    case "decimal128":
    case "char":
    case "uuid":
    case "array":
    case "described": return undefined;
  }
}

function fieldValueToAmqp10Value(value: AmqpFieldValue): Amqp10Value | undefined {
  switch (value.type) {
    case "longstr": {
      if (typeof value.value === "string") return { type: "string", value: value.value };
      try {
        return { type: "string", value: UTF8_DECODER.decode(value.value) };
      } catch {
        return { type: "binary", value: value.value };
      }
    }
    case "binary": return { type: "binary", value: typeof value.value === "string" ? Buffer.from(value.value) : value.value };
    case "bool": return { type: "boolean", value: value.value };
    case "byte": return { type: "byte", value: value.value };
    case "unsignedByte": return { type: "ubyte", value: value.value };
    case "short": return { type: "short", value: value.value };
    case "unsignedShort": return { type: "ushort", value: value.value };
    case "signedInt": return { type: "int", value: value.value };
    case "unsignedInt": return { type: "uint", value: value.value };
    case "long": return { type: "long", value: value.value };
    case "timestamp": return { type: "timestamp", value: value.value * 1_000n };
    case "float": return { type: "float", value: value.value };
    case "double": return { type: "double", value: value.value };
    case "decimal": return encodeDecimal32(value.scale, value.value);
    case "table": return {
      type: "map",
      value: value.value.flatMap(([key, item]) => {
        const converted = fieldValueToAmqp10Value(item);
        return converted === undefined ? [] : [[{ type: "string", value: key }, converted] as const];
      }),
    };
    case "array": return {
      type: "list",
      value: value.value.flatMap((item) => {
        const converted = fieldValueToAmqp10Value(item);
        return converted === undefined ? [] : [converted];
      }),
    };
    case "void": return { type: "null" };
  }
}

function readAmqp10RoutingKeys(value: Amqp10Value): string[] {
  const values = value.type === "array" || value.type === "list" ? value.value : [value];
  return values.flatMap((item) => item.type === "string" || item.type === "symbol" ? [item.value] : []);
}

function decodeDecimal32(value: Uint8Array): AmqpFieldValue | undefined {
  if (value.byteLength !== 4) return undefined;
  const bytes = Buffer.from(value);
  const scale = bytes.readInt8(0);
  const integer = bytes.readIntBE(1, 3);
  return { type: "decimal", scale, value: integer };
}

function encodeDecimal32(scale: number, value: number): Amqp10Value | undefined {
  if (!Number.isInteger(scale) || scale < -128 || scale > 127 || !Number.isInteger(value)
    || value < -0x80_0000 || value > 0x7f_ffff) return undefined;
  const bytes = Buffer.allocUnsafe(4);
  bytes.writeInt8(scale, 0);
  bytes.writeIntBE(value, 1, 3);
  return { type: "decimal32", value: bytes };
}

function textOrUuid(value: string | undefined): Amqp10Value | undefined {
  if (value === undefined) return undefined;
  const match = /^urn:uuid:([0-9a-f]{8})-([0-9a-f]{4})-([0-9a-f]{4})-([0-9a-f]{4})-([0-9a-f]{12})$/i.exec(value);
  if (match === null) return { type: "string", value };
  return { type: "uuid", value: Buffer.from(value.slice(9).replace(/-/g, ""), "hex") };
}

function parseReplyToAddress(value: string): string | undefined {
  if (value.startsWith("/queues/")) {
    try {
      return decodeURIComponent(value.slice("/queues/".length));
    } catch {
      return undefined;
    }
  }
  if (value.startsWith("/exchanges/")) return undefined;
  return value;
}

function replyToAddress(value: string): string {
  return value.startsWith("/") ? value : "/queues/" + encodeAddressPart(value);
}

function encodeAddressPart(value: string): string {
  return encodeURIComponent(value).replace(/[!'()*]/g, (character) => (
    "%" + character.charCodeAt(0).toString(16).toUpperCase()
  ));
}

function safeUnsignedNumber(value: string): number {
  const number = Number(value);
  if (!Number.isSafeInteger(number) || number < 0 || number > 0xffff_ffff) return 0xffff_ffff;
  return number;
}

function readBoolean(value: Amqp10Value | undefined): boolean {
  return value?.type === "boolean" && value.value;
}

function putOptional(values: Amqp10Value[], index: number, value: Amqp10Value | undefined): void {
  if (value === undefined) return;
  while (values.length < index) values.push({ type: "null" });
  values[index] = value;
}

function decodeUtf8ShortString(value: Uint8Array): string | undefined {
  if (value.byteLength > 255) return undefined;
  try {
    const decoded = UTF8_DECODER.decode(value);
    return decoded.includes("\0") ? undefined : decoded;
  } catch {
    return undefined;
  }
}
