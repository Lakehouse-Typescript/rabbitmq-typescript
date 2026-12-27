import {
  decodeAmqp10Message,
  encodeAmqp10Message,
  type Amqp10ArrayElementType,
  type Amqp10Value,
} from "../protocol/amqp10/index.js";
import type { AmqpFieldTable, AmqpFieldValue } from "../protocol/amqp091/field-table.js";
import { BrokerOperationError, type BrokerState, type ExchangeRecord } from "./state.js";
import { erlangPhash2Range32, type ErlangHashTerm } from "./consistent-hash.js";

const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export interface RabbitMqAmqp10ManagementContext {
  readonly broker: BrokerState;
  readonly connectionId: string;
  readonly virtualHost: string;
  readonly requireAnyResourcePermission: (resourceType: "exchange" | "queue", name: string) => void;
  readonly requireResourcePermission: (
    permission: "configure" | "write" | "read",
    resourceType: "exchange" | "queue",
    name: string,
  ) => void;
  readonly requireTopicPermission: (
    permission: "write" | "read",
    exchangeName: string,
    routingKey: string,
  ) => void;
  readonly updateCredential?: (credential: Buffer) => Promise<boolean>;
}

interface ManagementResponse {
  readonly status: string;
  readonly body: Amqp10Value;
}

class ManagementRequestError extends Error {
  constructor(message: string, readonly status: number) {
    super(message);
    this.name = "ManagementRequestError";
  }
}

const NULL: Amqp10Value = { type: "null" };
const MANAGEMENT_URI_BASE = "http://rabbitmq.local";

export async function handleRabbitMqAmqp10ManagementRequest(
  requestBytes: Uint8Array,
  context: RabbitMqAmqp10ManagementContext,
): Promise<Buffer> {
  let messageId: Amqp10Value | undefined;
  let response: ManagementResponse;
  try {
    const message = decodeAmqp10Message(requestBytes);
    const properties = message.properties ?? [];
    messageId = properties[0];
    const target = properties[2];
    const method = properties[3];
    const replyTo = properties[4];
    if (target?.type !== "string" || method?.type !== "string" || replyTo?.type !== "string") {
      throw new ManagementRequestError("Request properties must include to, subject, and reply-to", 400);
    }
    if (replyTo.value !== "$me") {
      throw new ManagementRequestError("Request reply-to must be $me", 400);
    }
    if (message.bodySectionType !== undefined && message.bodySectionType !== "value") {
      throw new ManagementRequestError("Request body must use an AMQP value section", 400);
    }
    const body = message.bodySectionType === "value" ? message.bodySections[0] ?? NULL : NULL;
    response = await handleRequest(method.value, target.value, body, context);
  } catch (error) {
    const status = error instanceof ManagementRequestError
      ? error.status
      : error instanceof BrokerOperationError
        ? managementStatusForBrokerError(error)
        : typeof error === "object" && error !== null && "replyCode" in error && typeof error.replyCode === "number"
          ? managementStatusForReplyCode(error.replyCode)
        : 400;
    const description = error instanceof Error ? error.message : String(error);
    response = { status: String(status), body: { type: "string", value: description } };
  }

  const properties: Amqp10Value[] = [NULL, NULL, NULL, { type: "string", value: response.status }, NULL];
  if (messageId !== undefined && messageId.type !== "null") properties.push(messageId);
  return encodeAmqp10Message([
    ["properties", { type: "list", value: properties }],
    ["application-properties", {
      type: "map",
      value: [[{ type: "string", value: "http:response" }, { type: "string", value: "1.1" }]],
    }],
    ["value", response.body],
  ]);
}

async function handleRequest(
  method: string,
  target: string,
  body: Amqp10Value,
  context: RabbitMqAmqp10ManagementContext,
): Promise<ManagementResponse> {
  let uri: URL;
  try {
    uri = new URL(target, MANAGEMENT_URI_BASE);
  } catch {
    throw new ManagementRequestError("Invalid request target", 400);
  }
  let segments: string[];
  try {
    const encodedSegments = uri.pathname.split("/").slice(1);
    const isBindingDelete = method === "DELETE"
      && encodedSegments.length === 2
      && encodedSegments[0] === "bindings";
    segments = encodedSegments.map((segment, index) => (
      isBindingDelete && index === 1 ? segment : decodeURIComponent(segment)
    ));
  } catch {
    throw new ManagementRequestError("Invalid request target encoding", 400);
  }
  const response = await routeRequest(method, segments, uri, body, context);
  return response;
}

async function routeRequest(
  method: string,
  segments: readonly string[],
  uri: URL,
  body: Amqp10Value,
  context: RabbitMqAmqp10ManagementContext,
): Promise<ManagementResponse> {
  const [resource, name, suffix] = segments;
  if (resource === "queues" && typeof name === "string" && segments.length === 2) {
    if (method === "GET") return readQueue(name, context);
    if (method === "PUT") return declareQueue(name, body, context);
    if (method === "DELETE") return deleteQueue(name, context);
  }
  if (resource === "queues" && typeof name === "string" && suffix === "messages" && segments.length === 3) {
    if (method === "DELETE") return purgeQueue(name, context);
  }
  if (resource === "exchanges" && typeof name === "string" && segments.length === 2) {
    if (method === "PUT") return declareExchange(name, body, context);
    if (method === "DELETE") return deleteExchange(name, context);
  }
  if (resource === "bindings" && segments.length === 1) {
    if (method === "POST") return bind(body, context);
    if (method === "GET") return readBindings(uri, context);
  }
  if (resource === "bindings" && typeof name === "string" && segments.length === 2 && method === "DELETE") {
    return deleteBinding(name, context);
  }
  if (resource === "auth" && name === "tokens" && segments.length === 2 && method === "PUT") {
    if (body.type !== "binary") throw new ManagementRequestError("Token must be an AMQP binary value", 400);
    const updated = await context.updateCredential?.(Buffer.from(body.value));
    if (updated !== true) throw new ManagementRequestError("Credential update was refused", 401);
    return noContent("204");
  }
  throw new ManagementRequestError("Not Found", 404);
}

async function readQueue(name: string, context: RabbitMqAmqp10ManagementContext): Promise<ManagementResponse> {
  context.requireAnyResourcePermission("queue", name);
  const connectionId = nameOfQueueOwner(context.broker, name, context.connectionId);
  const queue = context.broker.getQueue(name, connectionId);
  const stats = await context.broker.queueStats(name, connectionId);
  const entries: Array<readonly [string, Amqp10Value]> = [
    ["message_count", { type: "ulong", value: BigInt(stats.messageCount) }],
    ["consumer_count", { type: "uint", value: stats.consumerCount }],
    ["name", { type: "string", value: queue.name }],
    ["vhost", { type: "string", value: context.virtualHost }],
    ["durable", { type: "boolean", value: queue.options.durable }],
    ["auto_delete", { type: "boolean", value: queue.options.autoDelete }],
    ["exclusive", { type: "boolean", value: queue.options.exclusive }],
    ["type", { type: "string", value: queue.queueType }],
    ["arguments", fieldTableToAmqpMap(queue.options.arguments)],
  ];
  const leader = queue.quorumLeaderId ?? queue.streamLeaderId;
  const replicas = queue.quorumMemberIds ?? queue.streamMemberIds;
  if (leader !== undefined) entries.push(["leader", { type: "string", value: leader }]);
  if (replicas !== undefined) {
    entries.push(["replicas", {
      type: "array",
      elementType: "string",
      value: replicas.map((replica) => ({ type: "string", value: replica })),
    }]);
  }
  return { status: "200", body: stringMap(entries) };
}

async function declareQueue(
  name: string,
  body: Amqp10Value,
  context: RabbitMqAmqp10ManagementContext,
): Promise<ManagementResponse> {
  const values = readStringMap(body, "queue declaration");
  assertKnownKeys(values, ["durable", "exclusive", "auto_delete", "arguments"], "queue declaration");
  const durable = readBoolean(values.get("durable"), true, "durable");
  const autoDelete = readBoolean(values.get("auto_delete"), false, "auto_delete");
  const exclusive = readBoolean(values.get("exclusive"), false, "exclusive");
  const argumentsTable = readArgumentTable(values.get("arguments"));
  context.requireResourcePermission("configure", "queue", name);
  const deadLetterExchange = tableString(argumentsTable, "x-dead-letter-exchange");
  if (deadLetterExchange !== undefined) {
    context.requireResourcePermission("read", "queue", name);
    context.requireResourcePermission("write", "exchange", deadLetterExchange);
    const deadLetterRoutingKey = tableString(argumentsTable, "x-dead-letter-routing-key");
    if (deadLetterRoutingKey !== undefined) {
      context.requireTopicPermission("write", deadLetterExchange, deadLetterRoutingKey);
    }
  }
  const existed = context.broker.hasQueue(name);
  await context.broker.declareQueue(name, {
    durable,
    exclusive,
    autoDelete,
    arguments: argumentsTable,
  }, context.connectionId, false);
  return { status: existed ? "200" : "201", body: await encodeQueueResponse(name, context) };
}

async function encodeQueueResponse(name: string, context: RabbitMqAmqp10ManagementContext): Promise<Amqp10Value> {
  const connectionId = nameOfQueueOwner(context.broker, name, context.connectionId);
  const queue = context.broker.getQueue(name, connectionId);
  const stats = await context.broker.queueStats(name, connectionId);
  const entries: Array<readonly [string, Amqp10Value]> = [
    ["message_count", { type: "ulong", value: BigInt(stats.messageCount) }],
    ["consumer_count", { type: "uint", value: stats.consumerCount }],
    ["name", { type: "string", value: queue.name }],
    ["vhost", { type: "string", value: context.virtualHost }],
    ["durable", { type: "boolean", value: queue.options.durable }],
    ["auto_delete", { type: "boolean", value: queue.options.autoDelete }],
    ["exclusive", { type: "boolean", value: queue.options.exclusive }],
    ["type", { type: "string", value: queue.queueType }],
    ["arguments", fieldTableToAmqpMap(queue.options.arguments)],
  ];
  const leader = queue.quorumLeaderId ?? queue.streamLeaderId;
  const replicas = queue.quorumMemberIds ?? queue.streamMemberIds;
  if (leader !== undefined) entries.push(["leader", { type: "string", value: leader }]);
  if (replicas !== undefined) {
    entries.push(["replicas", {
      type: "array",
      elementType: "string",
      value: replicas.map((replica) => ({ type: "string", value: replica })),
    }]);
  }
  return stringMap(entries);
}

async function deleteQueue(name: string, context: RabbitMqAmqp10ManagementContext): Promise<ManagementResponse> {
  context.requireResourcePermission("configure", "queue", name);
  const messageCount = await context.broker.deleteQueue(name, context.connectionId, false, false);
  return { status: "200", body: stringMap([["message_count", { type: "ulong", value: BigInt(messageCount) }]]) };
}

async function purgeQueue(name: string, context: RabbitMqAmqp10ManagementContext): Promise<ManagementResponse> {
  context.requireResourcePermission("read", "queue", name);
  const messageCount = await context.broker.purgeQueue(name, context.connectionId);
  return { status: "200", body: stringMap([["message_count", { type: "ulong", value: BigInt(messageCount) }]]) };
}

async function declareExchange(
  name: string,
  body: Amqp10Value,
  context: RabbitMqAmqp10ManagementContext,
): Promise<ManagementResponse> {
  const values = readStringMap(body, "exchange declaration");
  assertKnownKeys(values, ["type", "durable", "auto_delete", "internal", "arguments"], "exchange declaration");
  const type = readString(values.get("type"), "direct", "type");
  const durable = readBoolean(values.get("durable"), true, "durable");
  const autoDelete = readBoolean(values.get("auto_delete"), false, "auto_delete");
  const internal = readBoolean(values.get("internal"), false, "internal");
  const argumentsTable = readArgumentTable(values.get("arguments"));
  context.requireResourcePermission("configure", "exchange", name);
  const alternateExchange = tableString(argumentsTable, "alternate-exchange");
  if (alternateExchange !== undefined) {
    context.requireResourcePermission("read", "exchange", name);
    context.requireResourcePermission("write", "exchange", alternateExchange);
  }
  await context.broker.declareExchange(name, {
    type,
    durable,
    autoDelete,
    internal,
    arguments: argumentsTable,
  }, false);
  return noContent("204");
}

async function deleteExchange(name: string, context: RabbitMqAmqp10ManagementContext): Promise<ManagementResponse> {
  context.requireResourcePermission("configure", "exchange", name);
  await context.broker.deleteExchange(name, false);
  return noContent("204");
}

async function bind(body: Amqp10Value, context: RabbitMqAmqp10ManagementContext): Promise<ManagementResponse> {
  const values = readStringMap(body, "binding declaration");
  assertKnownKeys(values, ["source", "destination_queue", "destination_exchange", "binding_key", "arguments"], "binding declaration");
  const sourceName = readRequiredString(values.get("source"), "source");
  const bindingKey = readRequiredString(values.get("binding_key"), "binding_key");
  const argumentsTable = readArgumentTable(values.get("arguments"));
  const queueNameValue = values.get("destination_queue");
  const exchangeNameValue = values.get("destination_exchange");
  if ((queueNameValue === undefined) === (exchangeNameValue === undefined)) {
    throw new ManagementRequestError("Binding must include exactly one destination", 400);
  }
  if (queueNameValue !== undefined) {
    const destinationName = readRequiredString(queueNameValue, "destination_queue");
    checkBindingPermissions(sourceName, "queue", destinationName, bindingKey, context);
    await context.broker.bindQueue(destinationName, sourceName, bindingKey, argumentsTable, context.connectionId);
  } else {
    const destinationName = readRequiredString(exchangeNameValue, "destination_exchange");
    checkBindingPermissions(sourceName, "exchange", destinationName, bindingKey, context);
    await context.broker.bindExchange(destinationName, sourceName, bindingKey, argumentsTable);
  }
  return noContent("204");
}

async function readBindings(uri: URL, context: RabbitMqAmqp10ManagementContext): Promise<ManagementResponse> {
  const sourceName = uri.searchParams.get("src");
  const bindingKey = uri.searchParams.get("key");
  const queueName = uri.searchParams.get("dstq");
  const exchangeName = uri.searchParams.get("dste");
  if (sourceName === null || bindingKey === null || ((queueName === null) === (exchangeName === null))) {
    throw new ManagementRequestError("Binding read requires src, key, and exactly one of dstq or dste", 400);
  }
  const destinationKind = queueName === null ? "exchange" : "queue";
  const destinationName = queueName ?? exchangeName!;
  checkBindingPermissions(sourceName, destinationKind, destinationName, bindingKey, context);
  const source = context.broker.hasExchange(sourceName) ? context.broker.getExchange(sourceName) : undefined;
  const records = source === undefined
    ? []
    : bindingRecords(source, destinationKind, destinationName)
      .filter((binding) => binding.routingKey === bindingKey);
  return {
    status: "200",
    body: {
      type: "list",
      value: records.map((binding) => encodeBinding(binding)),
    },
  };
}

async function deleteBinding(segment: string, context: RabbitMqAmqp10ManagementContext): Promise<ManagementResponse> {
  const binding = decodeBindingPathSegment(segment);
  checkBindingPermissions(binding.source, binding.destinationKind, binding.destination, binding.key, context);
  const source = context.broker.hasExchange(binding.source) ? context.broker.getExchange(binding.source) : undefined;
  const found = source === undefined
    ? undefined
    : bindingRecords(source, binding.destinationKind, binding.destination).find((candidate) => (
      candidate.routingKey === binding.key
      && bindingArgumentsHash(candidate.arguments) === binding.argumentsHash
    ));
  if (found !== undefined) {
    if (binding.destinationKind === "queue") {
      await context.broker.unbindQueue(binding.destination, binding.source, binding.key, found.arguments, context.connectionId);
    } else {
      await context.broker.unbindExchange(binding.destination, binding.source, binding.key, found.arguments);
    }
  }
  return noContent("204");
}

function encodeBinding(
  binding: { readonly source: string; readonly destination: string; readonly destinationKind: "queue" | "exchange"; readonly routingKey: string; readonly arguments: AmqpFieldTable },
): Amqp10Value {
  const destinationKey = binding.destinationKind === "queue" ? "destination_queue" : "destination_exchange";
  const destinationKind = binding.destinationKind === "queue" ? "q" : "e";
  const hash = bindingArgumentsHash(binding.arguments);
  const location = "/bindings/src=" + quoteBinding(binding.source)
    + ";dst" + destinationKind + "=" + quoteBinding(binding.destination)
    + ";key=" + quoteBinding(binding.routingKey)
    + ";args=" + hash;
  return stringMap([
    ["source", { type: "string", value: binding.source }],
    [destinationKey, { type: "string", value: binding.destination }],
    ["binding_key", { type: "string", value: binding.routingKey }],
    ["arguments", fieldTableToAmqpMap(binding.arguments)],
    ["location", { type: "string", value: location }],
  ]);
}

function checkBindingPermissions(
  sourceName: string,
  destinationKind: "queue" | "exchange",
  destinationName: string,
  bindingKey: string,
  context: RabbitMqAmqp10ManagementContext,
): void {
  const destinationResource = destinationKind === "queue" ? "queue" : "exchange";
  context.requireResourcePermission("write", destinationResource, destinationName);
  context.requireResourcePermission("read", "exchange", sourceName);
  if (context.broker.hasExchange(sourceName) && context.broker.getExchange(sourceName).options.type === "topic") {
    context.requireTopicPermission("read", sourceName, bindingKey);
  }
}

function bindingRecords(
  source: ExchangeRecord,
  destinationKind: "queue" | "exchange",
  destinationName: string,
): Array<{ readonly source: string; readonly destination: string; readonly destinationKind: "queue" | "exchange"; readonly routingKey: string; readonly arguments: AmqpFieldTable }> {
  if (destinationKind === "queue") {
    return source.queueBindings
      .filter((binding) => binding.queueName === destinationName)
      .map((binding) => ({
        source: source.name,
        destination: binding.queueName,
        destinationKind,
        routingKey: binding.routingKey,
        arguments: binding.arguments,
      }));
  }
  return source.exchangeBindings
    .filter((binding) => binding.destination === destinationName)
    .map((binding) => ({
      source: source.name,
      destination: binding.destination,
      destinationKind,
      routingKey: binding.routingKey,
      arguments: binding.arguments,
    }));
}

function decodeBindingPathSegment(segment: string): {
  readonly source: string;
  readonly destinationKind: "queue" | "exchange";
  readonly destination: string;
  readonly key: string;
  readonly argumentsHash: string;
} {
  const match = /^src=([^;]+);dst([eq])=([^;]+);key=([^;]*);args=([A-Za-z0-9_-]*)$/u.exec(segment);
  if (match === null) throw new ManagementRequestError("Bad binding path segment", 400);
  try {
    return {
      source: decodeURIComponent(match[1]!),
      destinationKind: match[2] === "q" ? "queue" : "exchange",
      destination: decodeURIComponent(match[3]!),
      key: decodeURIComponent(match[4]!),
      argumentsHash: match[5]!,
    };
  } catch {
    throw new ManagementRequestError("Bad binding path encoding", 400);
  }
}

function bindingArgumentsHash(argumentsTable: AmqpFieldTable): string {
  if (argumentsTable.length === 0) return "";
  const hashBytes = Buffer.allocUnsafe(4);
  hashBytes.writeUInt32BE(erlangPhash2Range32(fieldTableToErlangTerm(argumentsTable)), 0);
  return hashBytes.toString("base64url");
}

function fieldTableToErlangTerm(table: AmqpFieldTable): ErlangHashTerm {
  return {
    kind: "list",
    value: table.map(([name, value]) => ({
      kind: "tuple",
      value: [
        { kind: "binary", value: Buffer.from(name, "utf8") },
        { kind: "atom", name: erlangFieldTypeName(value) },
        fieldValueToErlangTerm(value),
      ],
    })),
  };
}

function erlangFieldTypeName(value: AmqpFieldValue): string {
  switch (value.type) {
    case "unsignedByte": return "unsignedbyte";
    case "unsignedShort": return "unsignedshort";
    case "signedInt": return "signedint";
    case "unsignedInt": return "unsignedint";
    default: return value.type;
  }
}

function fieldValueToErlangTerm(value: AmqpFieldValue): ErlangHashTerm {
  switch (value.type) {
    case "longstr":
    case "binary": return { kind: "binary", value: typeof value.value === "string" ? Buffer.from(value.value, "utf8") : value.value };
    case "bool":
    case "byte":
    case "unsignedByte":
    case "short":
    case "unsignedShort":
    case "signedInt":
    case "unsignedInt":
    case "long":
    case "timestamp": return value.value;
    case "float":
    case "double": return { kind: "float", value: value.value };
    case "decimal": return { kind: "tuple", value: [value.scale, value.value] };
    case "table": return fieldTableToErlangTerm(value.value);
    case "array": return {
      kind: "list",
      value: value.value.map((item) => ({
        kind: "tuple",
        value: [
          { kind: "atom", name: erlangFieldTypeName(item) },
          fieldValueToErlangTerm(item),
        ],
      })),
    };
    case "void": return { kind: "atom", name: "undefined" };
  }
}

function quoteBinding(value: string): string {
  return encodeURIComponent(value)
    .replace(/[!'()*]/gu, (character) => "%" + character.charCodeAt(0).toString(16).toUpperCase())
    .replace(/~/gu, "%7E");
}

function readStringMap(value: Amqp10Value, description: string): Map<string, Amqp10Value> {
  if (value.type !== "map") throw new ManagementRequestError(description + " body must be a map", 400);
  const result = new Map<string, Amqp10Value>();
  for (const [key, item] of value.value) {
    if (key.type !== "string") throw new ManagementRequestError(description + " keys must be strings", 400);
    result.set(key.value, item);
  }
  return result;
}

function readRequiredString(value: Amqp10Value | undefined, name: string): string {
  if (value?.type !== "string") throw new ManagementRequestError(name + " must be a string", 400);
  return value.value;
}

function readString(value: Amqp10Value | undefined, fallback: string, name: string): string {
  return value === undefined ? fallback : readRequiredString(value, name);
}

function readBoolean(value: Amqp10Value | undefined, fallback: boolean, name: string): boolean {
  if (value === undefined) return fallback;
  if (value.type !== "boolean") throw new ManagementRequestError(name + " must be a boolean", 400);
  return value.value;
}

function readArgumentTable(value: Amqp10Value | undefined): AmqpFieldTable {
  if (value === undefined) return [];
  if (value.type !== "map") throw new ManagementRequestError("arguments must be an AMQP map", 400);
  return value.value.map(([key, item]) => {
    if (key.type !== "string" && key.type !== "symbol") {
      throw new ManagementRequestError("Argument names must be strings or symbols", 400);
    }
    return [key.value, amqpValueToFieldValue(item)] as const;
  });
}

function amqpValueToFieldValue(value: Amqp10Value): AmqpFieldValue {
  switch (value.type) {
    case "null": return { type: "void" };
    case "boolean": return { type: "bool", value: value.value };
    case "ubyte": return { type: "unsignedByte", value: asNumber(value.value) };
    case "byte": return { type: "byte", value: asNumber(value.value) };
    case "ushort": return { type: "unsignedShort", value: asNumber(value.value) };
    case "short": return { type: "short", value: asNumber(value.value) };
    case "uint": return { type: "unsignedInt", value: asNumber(value.value) };
    case "int": return { type: "signedInt", value: asNumber(value.value) };
    case "ulong": {
      const integer = typeof value.value === "bigint" ? value.value : BigInt(value.value);
      if (integer > 0x7fff_ffff_ffff_ffffn) throw new ManagementRequestError("Argument integer is outside the supported range", 400);
      return { type: "long", value: integer };
    }
    case "long": return { type: "long", value: typeof value.value === "bigint" ? value.value : BigInt(value.value) };
    case "timestamp": return { type: "timestamp", value: value.value / 1_000n };
    case "float":
    case "double":
      if (!Number.isFinite(value.value)) throw new ManagementRequestError("Argument number must be finite", 400);
      return { type: value.type, value: value.value };
    case "binary": return { type: "binary", value: Buffer.from(value.value) };
    case "string":
    case "symbol": return { type: "longstr", value: value.value };
    case "map": return {
      type: "table",
      value: value.value.map(([key, item]) => {
        if (key.type !== "string" && key.type !== "symbol") {
          throw new ManagementRequestError("Argument map keys must be strings or symbols", 400);
        }
        return [key.value, amqpValueToFieldValue(item)] as const;
      }),
    };
    case "list":
    case "array": return { type: "array", value: value.value.map(amqpValueToFieldValue) };
    case "decimal32": {
      if (value.value.byteLength !== 4) throw new ManagementRequestError("Decimal argument has an invalid encoding", 400);
      const encoded = Buffer.from(value.value);
      return { type: "decimal", scale: encoded.readUInt8(0), value: encoded.readIntBE(1, 3) };
    }
    case "decimal64":
    case "decimal128":
    case "char":
    case "uuid":
    case "described": throw new ManagementRequestError("Argument value type is not supported", 400);
  }
}

function asNumber(value: number | bigint): number {
  if (typeof value === "bigint") {
    const number = Number(value);
    if (!Number.isSafeInteger(number)) throw new ManagementRequestError("Argument integer is outside the supported range", 400);
    return number;
  }
  return value;
}

function fieldTableToAmqpMap(table: AmqpFieldTable): Amqp10Value {
  return {
    type: "map",
    value: table.map(([name, value]) => [{ type: "string", value: name }, fieldValueToAmqpValue(value)] as const),
  };
}

function fieldValueToAmqpValue(value: AmqpFieldValue): Amqp10Value {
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
    case "decimal": return { type: "decimal32", value: encodeDecimal32(value.scale, value.value) };
    case "table": return fieldTableToAmqpMap(value.value);
    case "array": {
      const items = value.value.map(fieldValueToAmqpValue);
      const elementType = items.length > 0 ? amqpArrayElementType(items[0]!) : "string";
      if (elementType !== undefined && items.every((item) => amqpArrayElementType(item) === elementType)) {
        return { type: "array", elementType, value: items };
      }
      return { type: "list", value: items };
    }
    case "void": return NULL;
  }
}

function encodeDecimal32(scale: number, number: number): Buffer {
  const buffer = Buffer.allocUnsafe(4);
  buffer.writeUInt8(scale, 0);
  buffer.writeIntBE(number, 1, 3);
  return buffer;
}

function stringMap(entries: readonly (readonly [string, Amqp10Value])[]): Amqp10Value {
  return {
    type: "map",
    value: entries.map(([key, value]) => [{ type: "string", value: key }, value] as const),
  };
}

function assertKnownKeys(values: ReadonlyMap<string, Amqp10Value>, keys: readonly string[], description: string): void {
  const allowed = new Set(keys);
  for (const key of values.keys()) {
    if (!allowed.has(key)) throw new ManagementRequestError("Unknown " + description + " field " + key, 400);
  }
}

function amqpArrayElementType(value: Amqp10Value): Amqp10ArrayElementType | undefined {
  switch (value.type) {
    case "ubyte":
    case "byte":
    case "ushort":
    case "short":
    case "uint":
    case "int":
    case "ulong":
    case "long":
    case "boolean":
    case "char":
    case "timestamp":
    case "float":
    case "double":
    case "decimal32":
    case "decimal64":
    case "decimal128":
    case "uuid":
    case "binary":
    case "string":
    case "symbol": return value.type;
    case "null":
    case "list":
    case "map":
    case "array":
    case "described": return undefined;
  }
}

function noContent(status: string): ManagementResponse {
  return { status, body: NULL };
}

function tableString(table: AmqpFieldTable, name: string): string | undefined {
  const entry = table.find(([entryName]) => entryName === name)?.[1];
  if (entry?.type !== "longstr") return undefined;
  return typeof entry.value === "string" ? entry.value : Buffer.from(entry.value).toString("utf8");
}

function nameOfQueueOwner(broker: BrokerState, queueName: string, connectionId: string): string {
  try {
    return broker.getQueue(queueName, connectionId).ownerConnectionId ?? connectionId;
  } catch (error) {
    if (error instanceof BrokerOperationError && error.replyCode === 405) return connectionId;
    throw error;
  }
}

function managementStatusForBrokerError(error: BrokerOperationError): number {
  return managementStatusForReplyCode(error.replyCode);
}

function managementStatusForReplyCode(replyCode: number): number {
  if (replyCode === 403 || replyCode === 530) return 403;
  if (replyCode === 404) return 404;
  if (replyCode === 406) return 409;
  if (replyCode === 405) return 405;
  if (replyCode === 541) return 503;
  return 400;
}
