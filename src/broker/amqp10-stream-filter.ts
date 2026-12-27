import { decodeContentHeader, type AmqpBasicProperties } from "../protocol/amqp091/content.js";
import type { AmqpFieldTable, AmqpFieldValue } from "../protocol/amqp091/field-table.js";
import { decodeAmqp10Message } from "../protocol/amqp10/message.js";
import type { Amqp10Value } from "../protocol/amqp10/value.js";

export interface RabbitMqAmqp10PropertyFilter {
  readonly section: "properties" | "application-properties";
  readonly entries: readonly RabbitMqAmqp10PropertyFilterEntry[];
}

interface RabbitMqAmqp10PropertyFilterEntry {
  readonly field: string;
  readonly match: RabbitMqAmqp10PropertyMatch;
}

type RabbitMqAmqp10PropertyMatch =
  | { readonly type: "any" }
  | { readonly type: "exact"; readonly value: Amqp10Value }
  | { readonly type: "prefix"; readonly value: string }
  | { readonly type: "suffix"; readonly value: string };

export interface RabbitMqAmqp10FilterMessage {
  readonly header?: readonly Amqp10Value[];
  readonly properties?: readonly Amqp10Value[];
  readonly applicationProperties?: readonly (readonly [Amqp10Value, Amqp10Value])[];
}

const MAX_FILTER_FIELDS = 16;
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export function parseRabbitMqAmqp10PropertyFilter(value: Amqp10Value): RabbitMqAmqp10PropertyFilter | undefined {
  if (value.type !== "described" || value.value.type !== "map" || value.value.value.length === 0) {
    return undefined;
  }
  if (value.value.value.length > MAX_FILTER_FIELDS) return undefined;

  const section = propertyFilterSection(value.descriptor);
  if (section === undefined) return undefined;
  const entries: RabbitMqAmqp10PropertyFilterEntry[] = [];
  for (const [key, reference] of value.value.value) {
    const field = section === "properties"
      ? key.type === "symbol" ? key.value : undefined
      : key.type === "string" ? key.value : undefined;
    if (field === undefined) return undefined;
    const match = section === "properties"
      ? parseMessagePropertyReference(field, reference)
      : parseApplicationPropertyReference(reference);
    if (match === undefined) return undefined;
    entries.push({ field, match });
  }
  return { section, entries };
}

export function matchesRabbitMqAmqp10PropertyFilters(
  message: { readonly amqp10Message?: string; readonly contentHeader: string },
  filters: readonly RabbitMqAmqp10PropertyFilter[],
): boolean {
  if (filters.length === 0) return true;
  const sections = readRabbitMqAmqp10FilterMessage(message);
  if (sections === undefined) return false;
  return filters.every((filter) => matchesPropertyFilter(sections, filter));
}

export function readRabbitMqAmqp10FilterMessage(
  message: { readonly amqp10Message?: string; readonly contentHeader: string },
): RabbitMqAmqp10FilterMessage | undefined {
  if (message.amqp10Message !== undefined) {
    try {
      const decoded = decodeAmqp10Message(Buffer.from(message.amqp10Message, "base64"));
      return {
        ...(decoded.header === undefined ? {} : { header: decoded.header }),
        ...(decoded.properties === undefined ? {} : { properties: decoded.properties }),
        ...(decoded.applicationProperties === undefined
          ? {}
          : { applicationProperties: decoded.applicationProperties }),
      };
    } catch {
      return undefined;
    }
  }
  try {
    const { properties } = decodeContentHeader(Buffer.from(message.contentHeader, "base64"));
    return {
      header: [
        properties.deliveryMode === undefined ? { type: "null" } : { type: "boolean", value: properties.deliveryMode === 2 },
        properties.priority === undefined ? { type: "null" } : { type: "ubyte", value: properties.priority },
      ],
      properties: basicPropertiesToAmqp10(properties),
      applicationProperties: fieldTableToAmqp10(properties.headers ?? []),
    };
  } catch {
    return undefined;
  }
}

function propertyFilterSection(descriptor: Amqp10Value): RabbitMqAmqp10PropertyFilter["section"] | undefined {
  if (descriptor.type === "symbol") {
    if (descriptor.value === "amqp:properties-filter") return "properties";
    if (descriptor.value === "amqp:application-properties-filter") return "application-properties";
    return undefined;
  }
  if (descriptor.type === "ulong") {
    if (BigInt(descriptor.value) === 0x173n) return "properties";
    if (BigInt(descriptor.value) === 0x174n) return "application-properties";
  }
  return undefined;
}

function parseMessagePropertyReference(field: string, value: Amqp10Value): RabbitMqAmqp10PropertyMatch | undefined {
  switch (field) {
    case "message-id":
    case "correlation-id":
      return value.type === "ulong"
        || value.type === "uuid"
        || value.type === "binary"
        || value.type === "string"
        ? parseStringMatch(value)
        : undefined;
    case "user-id":
      return value.type === "binary" ? { type: "exact", value } : undefined;
    case "to":
    case "subject":
    case "reply-to":
    case "group-id":
    case "reply-to-group-id":
      return value.type === "string" ? parseStringMatch(value) : undefined;
    case "content-type":
    case "content-encoding":
      return value.type === "symbol" ? { type: "exact", value } : undefined;
    case "absolute-expiry-time":
    case "creation-time":
      return value.type === "timestamp" ? { type: "exact", value } : undefined;
    case "group-sequence":
      return value.type === "uint" ? { type: "exact", value } : undefined;
    default:
      return undefined;
  }
}

function parseApplicationPropertyReference(value: Amqp10Value): RabbitMqAmqp10PropertyMatch | undefined {
  if (value.type === "null") return { type: "any" };
  if (value.type === "string") return parseStringMatch(value);
  return isSimpleValue(value) ? { type: "exact", value } : undefined;
}

function parseStringMatch(value: Amqp10Value): RabbitMqAmqp10PropertyMatch | undefined {
  if (value.type !== "string") return { type: "exact", value };
  if (value.value.startsWith("&s:")) return { type: "suffix", value: value.value.slice(3) };
  if (value.value.startsWith("&p:")) return { type: "prefix", value: value.value.slice(3) };
  if (value.value.startsWith("&&")) {
    return { type: "exact", value: { type: "string", value: value.value.slice(1) } };
  }
  if (value.value.startsWith("&")) return undefined;
  return { type: "exact", value };
}

function matchesPropertyFilter(message: RabbitMqAmqp10FilterMessage, filter: RabbitMqAmqp10PropertyFilter): boolean {
  if (filter.section === "properties") {
    return filter.entries.every(({ field, match }) => matchesProperty(field, match, message.properties));
  }
  return filter.entries.every(({ field, match }) => {
    const property = message.applicationProperties?.find(([key]) => key.type === "string" && key.value === field);
    return property !== undefined && matchesValue(match, property[1]);
  });
}

function matchesProperty(
  field: string,
  match: RabbitMqAmqp10PropertyMatch,
  properties: readonly Amqp10Value[] | undefined,
): boolean {
  if (match.type === "any") return true;
  const index = propertyIndex(field);
  const value = index === undefined ? undefined : properties?.[index];
  return value !== undefined && value.type !== "null" && matchesValue(match, value);
}

function propertyIndex(field: string): number | undefined {
  switch (field) {
    case "message-id": return 0;
    case "user-id": return 1;
    case "to": return 2;
    case "subject": return 3;
    case "reply-to": return 4;
    case "correlation-id": return 5;
    case "content-type": return 6;
    case "content-encoding": return 7;
    case "absolute-expiry-time": return 8;
    case "creation-time": return 9;
    case "group-id": return 10;
    case "group-sequence": return 11;
    case "reply-to-group-id": return 12;
    default: return undefined;
  }
}

function matchesValue(match: RabbitMqAmqp10PropertyMatch, actual: Amqp10Value): boolean {
  if (match.type === "any") return true;
  if (match.type === "prefix") {
    return actual.type === "string" && actual.value.startsWith(match.value);
  }
  if (match.type === "suffix") {
    return actual.type === "string" && actual.value.endsWith(match.value);
  }
  return amqp10ValuesEqual(match.value, actual);
}

function amqp10ValuesEqual(left: Amqp10Value, right: Amqp10Value): boolean {
  if (isNumericValue(left) && isNumericValue(right)) {
    if (isIntegerValue(left) && isIntegerValue(right)) return integerValue(left) === integerValue(right);
    return Number(numericValue(left)) === Number(numericValue(right));
  }
  if (left.type !== right.type) return false;
  if (left.type === "binary") {
    return right.type === "binary" && Buffer.from(left.value).equals(Buffer.from(right.value));
  }
  if (left.type === "uuid") {
    return right.type === "uuid" && Buffer.from(left.value).equals(Buffer.from(right.value));
  }
  if (left.type === "decimal32") {
    return right.type === "decimal32" && Buffer.from(left.value).equals(Buffer.from(right.value));
  }
  if (left.type === "decimal64") {
    return right.type === "decimal64" && Buffer.from(left.value).equals(Buffer.from(right.value));
  }
  if (left.type === "decimal128") {
    return right.type === "decimal128" && Buffer.from(left.value).equals(Buffer.from(right.value));
  }
  if (left.type === "string") {
    return right.type === "string" && left.value === right.value;
  }
  if (left.type === "symbol") {
    return right.type === "symbol" && left.value === right.value;
  }
  if (left.type === "null") return true;
  if (left.type === "list" || left.type === "map" || left.type === "array" || left.type === "described") return false;
  return "value" in right && left.value === right.value;
}

function isSimpleValue(value: Amqp10Value): boolean {
  return value.type !== "list" && value.type !== "map" && value.type !== "array" && value.type !== "described";
}

function isNumericValue(value: Amqp10Value): boolean {
  return value.type === "ubyte"
    || value.type === "byte"
    || value.type === "ushort"
    || value.type === "short"
    || value.type === "uint"
    || value.type === "int"
    || value.type === "ulong"
    || value.type === "long"
    || value.type === "float"
    || value.type === "double";
}

function isIntegerValue(value: Amqp10Value): boolean {
  return value.type === "ubyte"
    || value.type === "byte"
    || value.type === "ushort"
    || value.type === "short"
    || value.type === "uint"
    || value.type === "int"
    || value.type === "ulong"
    || value.type === "long";
}

function integerValue(value: Amqp10Value): bigint {
  return BigInt((value as { readonly value: number | bigint }).value);
}

function numericValue(value: Amqp10Value): number | bigint {
  return (value as { readonly value: number | bigint }).value;
}

function basicPropertiesToAmqp10(properties: AmqpBasicProperties): Amqp10Value[] {
  const result: Amqp10Value[] = Array.from({ length: 13 }, () => ({ type: "null" }));
  if (properties.messageId !== undefined) result[0] = { type: "string", value: properties.messageId };
  if (properties.userId !== undefined) result[1] = { type: "binary", value: Buffer.from(properties.userId) };
  if (properties.replyTo !== undefined) result[4] = { type: "string", value: properties.replyTo };
  if (properties.correlationId !== undefined) result[5] = { type: "string", value: properties.correlationId };
  if (properties.contentType !== undefined) result[6] = { type: "symbol", value: properties.contentType };
  if (properties.contentEncoding !== undefined) result[7] = { type: "symbol", value: properties.contentEncoding };
  if (properties.timestamp !== undefined) result[9] = { type: "timestamp", value: properties.timestamp * 1_000n };
  if (properties.appId !== undefined) result[10] = { type: "string", value: properties.appId };
  return result;
}

function fieldTableToAmqp10(table: AmqpFieldTable): (readonly [Amqp10Value, Amqp10Value])[] {
  const entries: (readonly [Amqp10Value, Amqp10Value])[] = [];
  for (const [key, value] of table) {
    const converted = fieldValueToAmqp10(value);
    if (converted !== undefined) entries.push([{ type: "string", value: key }, converted]);
  }
  return entries;
}

function fieldValueToAmqp10(value: AmqpFieldValue): Amqp10Value | undefined {
  switch (value.type) {
    case "longstr": {
      if (typeof value.value === "string") return { type: "string", value: value.value };
      try {
        return { type: "string", value: UTF8_DECODER.decode(value.value) };
      } catch {
        return { type: "binary", value: value.value };
      }
    }
    case "binary":
      return { type: "binary", value: typeof value.value === "string" ? Buffer.from(value.value) : value.value };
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
    case "void": return { type: "null" };
    case "decimal": return undefined;
    case "table":
    case "array": return undefined;
  }
}
