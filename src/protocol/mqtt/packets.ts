import { MqttProtocolError } from "../../error-definitions.js";
import {
  MqttControlPacketType,
  MqttPacketReader,
  MqttPacketWriter,
  encodeMqttPacket,
  type MqttPacket,
} from "./packet.js";
import { validateMqttTopicName } from "./topic.js";

export type MqttProtocolLevel = 3 | 4 | 5;
export type MqttPropertyValue = number | string | Buffer | readonly [string, string];
export type MqttProperties = ReadonlyMap<number, readonly MqttPropertyValue[]>;

export interface MqttWill {
  readonly topic: string;
  readonly payload: Buffer;
  readonly qos: number;
  readonly retain: boolean;
  readonly properties: MqttProperties;
}

export interface MqttConnectPacket {
  readonly protocolLevel: MqttProtocolLevel;
  readonly clientId: string;
  readonly cleanStart: boolean;
  readonly keepAlive: number;
  readonly username?: string;
  readonly password?: Buffer;
  readonly will?: MqttWill;
  readonly properties: MqttProperties;
}

export interface MqttPublishPacket {
  readonly topic: string;
  readonly qos: number;
  readonly duplicate: boolean;
  readonly retain: boolean;
  readonly packetIdentifier?: number;
  readonly properties: MqttProperties;
  readonly payload: Buffer;
}

export interface MqttSubscription {
  readonly topicFilter: string;
  readonly qos: number;
  readonly noLocal: boolean;
  readonly retainAsPublished: boolean;
  readonly retainHandling: number;
}

export interface MqttSubscribePacket {
  readonly packetIdentifier: number;
  readonly subscriptions: readonly MqttSubscription[];
  readonly properties: MqttProperties;
}

export interface MqttUnsubscribePacket {
  readonly packetIdentifier: number;
  readonly topicFilters: readonly string[];
  readonly properties: MqttProperties;
}

export interface MqttAcknowledgementPacket {
  readonly type: MqttControlPacketType.Puback
    | MqttControlPacketType.Pubrec
    | MqttControlPacketType.Pubrel
    | MqttControlPacketType.Pubcomp;
  readonly packetIdentifier: number;
  readonly reasonCode: number;
  readonly properties: MqttProperties;
}

export interface MqttDisconnectPacket {
  readonly reasonCode: number;
  readonly properties: MqttProperties;
}

const PROPERTY_TYPES = new Map<number, "byte" | "uint16" | "uint32" | "varint" | "utf8" | "binary" | "pair">([
  [1, "byte"],
  [2, "uint32"],
  [3, "utf8"],
  [8, "utf8"],
  [9, "binary"],
  [11, "varint"],
  [17, "uint32"],
  [18, "utf8"],
  [19, "uint16"],
  [21, "utf8"],
  [22, "binary"],
  [23, "byte"],
  [24, "uint32"],
  [25, "byte"],
  [26, "utf8"],
  [28, "utf8"],
  [31, "utf8"],
  [33, "uint16"],
  [34, "uint16"],
  [35, "uint16"],
  [36, "byte"],
  [37, "byte"],
  [38, "pair"],
  [39, "uint32"],
  [40, "byte"],
  [41, "byte"],
  [42, "byte"],
]);

const CONNECT_PROPERTIES = new Set([17, 21, 22, 23, 25, 33, 34, 38, 39]);
const WILL_PROPERTIES = new Set([1, 2, 3, 8, 9, 24, 38]);
const PUBLISH_PROPERTIES = new Set([1, 2, 3, 8, 9, 11, 35, 38]);
const SUBSCRIBE_PROPERTIES = new Set([11, 38]);
const ACK_PROPERTIES = new Set([31, 38]);
const DISCONNECT_PROPERTIES = new Set([17, 28, 31, 38]);
const REPEATABLE_PROPERTIES = new Set([11, 38]);

export function decodeMqttConnect(packet: MqttPacket): MqttConnectPacket {
  requirePacketType(packet, MqttControlPacketType.Connect);
  const reader = new MqttPacketReader(packet.body);
  const protocolName = reader.readUtf8String();
  const protocolLevelValue = reader.readByte();
  if (!(
    (protocolName === "MQIsdp" && protocolLevelValue === 3)
    || (protocolName === "MQTT" && (protocolLevelValue === 4 || protocolLevelValue === 5))
  )) {
    throw new MqttProtocolError("MQTT CONNECT packet has an unsupported protocol name or level");
  }
  const protocolLevel = protocolLevelValue as MqttProtocolLevel;
  const connectFlags = reader.readByte();
  if ((connectFlags & 0x01) !== 0) {
    throw new MqttProtocolError("MQTT CONNECT packet has a non-zero reserved flag");
  }
  const cleanStart = (connectFlags & 0x02) !== 0;
  const willFlag = (connectFlags & 0x04) !== 0;
  const willQos = (connectFlags >>> 3) & 0x03;
  const willRetain = (connectFlags & 0x20) !== 0;
  const passwordFlag = (connectFlags & 0x40) !== 0;
  const usernameFlag = (connectFlags & 0x80) !== 0;
  if (!willFlag && (willQos !== 0 || willRetain)) {
    throw new MqttProtocolError("MQTT CONNECT packet sets Will options without a Will");
  }
  if (willQos === 3) {
    throw new MqttProtocolError("MQTT CONNECT packet uses the reserved Will QoS value");
  }
  if (passwordFlag && !usernameFlag) {
    throw new MqttProtocolError("MQTT CONNECT password flag requires the username flag");
  }
  const keepAlive = reader.readUInt16();
  const properties = protocolLevel === 5 ? readProperties(reader, CONNECT_PROPERTIES) : new Map();
  const clientId = reader.readUtf8String();
  let will: MqttWill | undefined;
  if (willFlag) {
    const willProperties = protocolLevel === 5 ? readProperties(reader, WILL_PROPERTIES) : new Map();
    const topic = reader.readUtf8String();
    validateMqttTopicName(topic);
    will = {
      topic,
      payload: reader.readBinaryData(),
      qos: willQos,
      retain: willRetain,
      properties: willProperties,
    };
  }
  const username = usernameFlag ? reader.readUtf8String() : undefined;
  const password = passwordFlag ? reader.readBinaryData() : undefined;
  reader.assertEnd();
  if (clientId.length === 0 && !cleanStart) {
    throw new MqttProtocolError("MQTT CONNECT packet requires a client identifier for a persistent session");
  }
  return {
    protocolLevel,
    clientId,
    cleanStart,
    keepAlive,
    ...(username === undefined ? {} : { username }),
    ...(password === undefined ? {} : { password }),
    ...(will === undefined ? {} : { will }),
    properties,
  };
}

export function decodeMqttPublish(packet: MqttPacket, protocolLevel: MqttProtocolLevel): MqttPublishPacket {
  requirePacketType(packet, MqttControlPacketType.Publish);
  const reader = new MqttPacketReader(packet.body);
  const topic = reader.readUtf8String();
  const qos = (packet.flags >>> 1) & 0x03;
  const packetIdentifier = qos === 0 ? undefined : readPacketIdentifier(reader);
  const properties = protocolLevel === 5 ? readProperties(reader, PUBLISH_PROPERTIES) : new Map();
  if (topic.length === 0) {
    if (protocolLevel !== 5 || !properties.has(35)) {
      throw new MqttProtocolError("MQTT PUBLISH packet has an empty topic without a topic alias");
    }
  } else {
    validateMqttTopicName(topic);
  }
  return {
    topic,
    qos,
    duplicate: (packet.flags & 0x08) !== 0,
    retain: (packet.flags & 0x01) !== 0,
    ...(packetIdentifier === undefined ? {} : { packetIdentifier }),
    properties,
    payload: reader.readRemaining(),
  };
}

export function decodeMqttSubscribe(packet: MqttPacket, protocolLevel: MqttProtocolLevel): MqttSubscribePacket {
  requirePacketType(packet, MqttControlPacketType.Subscribe);
  const reader = new MqttPacketReader(packet.body);
  const packetIdentifier = readPacketIdentifier(reader);
  const properties = protocolLevel === 5 ? readProperties(reader, SUBSCRIBE_PROPERTIES) : new Map();
  const subscriptions: MqttSubscription[] = [];
  while (reader.remainingBytes > 0) {
    const topicFilter = reader.readUtf8String();
    const options = reader.readByte();
    const qos = options & 0x03;
    const noLocal = (options & 0x04) !== 0;
    const retainAsPublished = (options & 0x08) !== 0;
    const retainHandling = (options >>> 4) & 0x03;
    if (qos === 3 || retainHandling === 3 || (options & 0xc0) !== 0) {
      throw new MqttProtocolError("MQTT SUBSCRIBE packet contains invalid subscription options");
    }
    if (protocolLevel !== 5 && (options & 0xfc) !== 0) {
      throw new MqttProtocolError("MQTT 3.x SUBSCRIBE packet contains reserved subscription flags");
    }
    subscriptions.push({ topicFilter, qos, noLocal, retainAsPublished, retainHandling });
  }
  if (subscriptions.length === 0) {
    throw new MqttProtocolError("MQTT SUBSCRIBE packet must contain at least one topic filter");
  }
  return { packetIdentifier, subscriptions, properties };
}

export function decodeMqttUnsubscribe(packet: MqttPacket, protocolLevel: MqttProtocolLevel): MqttUnsubscribePacket {
  requirePacketType(packet, MqttControlPacketType.Unsubscribe);
  const reader = new MqttPacketReader(packet.body);
  const packetIdentifier = readPacketIdentifier(reader);
  const properties = protocolLevel === 5 ? readProperties(reader, SUBSCRIBE_PROPERTIES) : new Map();
  const topicFilters: string[] = [];
  while (reader.remainingBytes > 0) topicFilters.push(reader.readUtf8String());
  if (topicFilters.length === 0) {
    throw new MqttProtocolError("MQTT UNSUBSCRIBE packet must contain at least one topic filter");
  }
  return { packetIdentifier, topicFilters, properties };
}

export function decodeMqttAcknowledgement(
  packet: MqttPacket,
  protocolLevel: MqttProtocolLevel,
): MqttAcknowledgementPacket {
  if (![MqttControlPacketType.Puback, MqttControlPacketType.Pubrec, MqttControlPacketType.Pubrel, MqttControlPacketType.Pubcomp].includes(packet.type)) {
    throw new MqttProtocolError("MQTT packet is not a publish acknowledgement");
  }
  const type = packet.type as MqttAcknowledgementPacket["type"];
  const reader = new MqttPacketReader(packet.body);
  const packetIdentifier = readPacketIdentifier(reader);
  const reasonCode = protocolLevel === 5 && reader.remainingBytes > 0 ? reader.readByte() : 0;
  const properties = protocolLevel === 5 && reader.remainingBytes > 0 ? readProperties(reader, ACK_PROPERTIES) : new Map();
  reader.assertEnd();
  return { type, packetIdentifier, reasonCode, properties };
}

export function decodeMqttDisconnect(packet: MqttPacket, protocolLevel: MqttProtocolLevel): MqttDisconnectPacket {
  requirePacketType(packet, MqttControlPacketType.Disconnect);
  const reader = new MqttPacketReader(packet.body);
  const reasonCode = protocolLevel === 5 && reader.remainingBytes > 0 ? reader.readByte() : 0;
  const properties = protocolLevel === 5 && reader.remainingBytes > 0
    ? readProperties(reader, DISCONNECT_PROPERTIES)
    : new Map();
  reader.assertEnd();
  return { reasonCode, properties };
}

export function encodeMqttConnack(
  protocolLevel: MqttProtocolLevel,
  sessionPresent: boolean,
  reasonCode: number,
  properties: readonly (readonly [number, MqttPropertyValue])[] = [],
  maxPacketSize?: number,
): Buffer {
  const writer = new MqttPacketWriter().writeByte(sessionPresent ? 1 : 0).writeByte(reasonCode);
  if (protocolLevel === 5) writer.writeRaw(encodeProperties(properties));
  return encodeMqttPacket(MqttControlPacketType.Connack, 0, writer.toBuffer(), maxPacketSize === undefined ? {} : { maxPacketSize });
}

export function encodeMqttAcknowledgement(
  type: MqttAcknowledgementPacket["type"],
  protocolLevel: MqttProtocolLevel,
  packetIdentifier: number,
  reasonCode = 0,
  properties: readonly (readonly [number, MqttPropertyValue])[] = [],
  maxPacketSize?: number,
): Buffer {
  validatePacketIdentifier(packetIdentifier);
  const writer = new MqttPacketWriter().writeUInt16(packetIdentifier);
  if (protocolLevel === 5 && (reasonCode !== 0 || properties.length > 0)) {
    writer.writeByte(reasonCode).writeRaw(encodeProperties(properties));
  }
  return encodeMqttPacket(
    type,
    type === MqttControlPacketType.Pubrel ? 2 : 0,
    writer.toBuffer(),
    maxPacketSize === undefined ? {} : { maxPacketSize },
  );
}

export function encodeMqttPublish(
  protocolLevel: MqttProtocolLevel,
  topic: string,
  payload: Uint8Array,
  qos: number,
  packetIdentifier: number | undefined,
  retain = false,
  duplicate = false,
  properties: readonly (readonly [number, MqttPropertyValue])[] = [],
  maxPacketSize?: number,
): Buffer {
  const hasTopicAlias = protocolLevel === 5 && properties.some(([identifier]) => identifier === 35);
  if (topic.length === 0) {
    if (!hasTopicAlias) throw new MqttProtocolError("MQTT PUBLISH packet has an empty topic without a topic alias");
  } else {
    validateMqttTopicName(topic);
  }
  if (!Number.isInteger(qos) || qos < 0 || qos > 2) {
    throw new RangeError("MQTT PUBLISH QoS must be 0, 1, or 2");
  }
  if (qos === 0 && packetIdentifier !== undefined) {
    throw new MqttProtocolError("MQTT QoS 0 PUBLISH packet must not have a packet identifier");
  }
  if (qos > 0 && packetIdentifier === undefined) {
    throw new MqttProtocolError("MQTT QoS 1 or 2 PUBLISH packet requires a packet identifier");
  }
  const writer = new MqttPacketWriter().writeUtf8String(topic);
  if (packetIdentifier !== undefined) {
    validatePacketIdentifier(packetIdentifier);
    writer.writeUInt16(packetIdentifier);
  }
  if (protocolLevel === 5) writer.writeRaw(encodeProperties(properties));
  writer.writeRaw(payload);
  const flags = (duplicate ? 0x08 : 0) | (qos << 1) | (retain ? 1 : 0);
  return encodeMqttPacket(
    MqttControlPacketType.Publish,
    flags,
    writer.toBuffer(),
    maxPacketSize === undefined ? {} : { maxPacketSize },
  );
}

function readProperties(reader: MqttPacketReader, allowed: ReadonlySet<number>): MqttProperties {
  const propertyLength = reader.readVariableByteInteger();
  const propertiesReader = new MqttPacketReader(reader.readBytes(propertyLength));
  const properties = new Map<number, MqttPropertyValue[]>();
  while (propertiesReader.remainingBytes > 0) {
    const identifier = propertiesReader.readVariableByteInteger();
    const type = PROPERTY_TYPES.get(identifier);
    if (type === undefined || !allowed.has(identifier)) {
      throw new MqttProtocolError("MQTT property is unknown or invalid for this packet");
    }
    const values = properties.get(identifier) ?? [];
    if (values.length > 0 && !REPEATABLE_PROPERTIES.has(identifier)) {
      throw new MqttProtocolError("MQTT packet contains a repeated property");
    }
    const value = readPropertyValue(propertiesReader, type);
    if ((identifier === 33 || identifier === 39) && value === 0) {
      throw new MqttProtocolError("MQTT maximum property values must be non-zero");
    }
    if (identifier === 11 && value === 0) {
      throw new MqttProtocolError("MQTT subscription identifier must be non-zero");
    }
    if (identifier === 8 && typeof value === "string") validateMqttTopicName(value);
    values.push(value);
    properties.set(identifier, values);
  }
  return properties;
}

function readPropertyValue(reader: MqttPacketReader, type: NonNullable<ReturnType<typeof PROPERTY_TYPES.get>>): MqttPropertyValue {
  switch (type) {
    case "byte": return reader.readByte();
    case "uint16": return reader.readUInt16();
    case "uint32": return reader.readUInt32();
    case "varint": return reader.readVariableByteInteger();
    case "utf8": return reader.readUtf8String();
    case "binary": return reader.readBinaryData();
    case "pair": return [reader.readUtf8String(), reader.readUtf8String()];
  }
}

function encodeProperties(properties: readonly (readonly [number, MqttPropertyValue])[]): Buffer {
  const body = new MqttPacketWriter();
  const seen = new Set<number>();
  for (const [identifier, value] of properties) {
    const type = PROPERTY_TYPES.get(identifier);
    if (type === undefined) throw new RangeError("MQTT property identifier is unknown");
    if (seen.has(identifier) && !REPEATABLE_PROPERTIES.has(identifier)) {
      throw new MqttProtocolError("MQTT property is repeated");
    }
    seen.add(identifier);
    body.writeVariableByteInteger(identifier);
    writePropertyValue(body, type, value);
  }
  const encodedBody = body.toBuffer();
  return new MqttPacketWriter().writeVariableByteInteger(encodedBody.byteLength).writeRaw(encodedBody).toBuffer();
}

function writePropertyValue(writer: MqttPacketWriter, type: NonNullable<ReturnType<typeof PROPERTY_TYPES.get>>, value: MqttPropertyValue): void {
  switch (type) {
    case "byte": {
      if (typeof value !== "number") throw new TypeError("MQTT byte property requires a number");
      writer.writeByte(value);
      return;
    }
    case "uint16": {
      if (typeof value !== "number") throw new TypeError("MQTT two-byte property requires a number");
      writer.writeUInt16(value);
      return;
    }
    case "uint32": {
      if (typeof value !== "number") throw new TypeError("MQTT four-byte property requires a number");
      writer.writeUInt32(value);
      return;
    }
    case "varint": {
      if (typeof value !== "number") throw new TypeError("MQTT variable byte property requires a number");
      writer.writeVariableByteInteger(value);
      return;
    }
    case "utf8": {
      if (typeof value !== "string") throw new TypeError("MQTT UTF-8 property requires a string");
      writer.writeUtf8String(value);
      return;
    }
    case "binary": {
      if (!Buffer.isBuffer(value) && !(value instanceof Uint8Array)) {
        throw new TypeError("MQTT binary property requires bytes");
      }
      writer.writeBinaryData(value);
      return;
    }
    case "pair": {
      if (!Array.isArray(value) || value.length !== 2 || value.some((item) => typeof item !== "string")) {
        throw new TypeError("MQTT user property requires a string pair");
      }
      writer.writeUtf8String(value[0]!).writeUtf8String(value[1]!);
      return;
    }
  }
}

function readPacketIdentifier(reader: MqttPacketReader): number {
  const packetIdentifier = reader.readUInt16();
  validatePacketIdentifier(packetIdentifier);
  return packetIdentifier;
}

function validatePacketIdentifier(packetIdentifier: number): void {
  if (!Number.isInteger(packetIdentifier) || packetIdentifier < 1 || packetIdentifier > 0xffff) {
    throw new MqttProtocolError("MQTT packet identifier must be from 1 through 65535");
  }
}

function requirePacketType(packet: MqttPacket, expected: MqttControlPacketType): void {
  if (packet.type !== expected) {
    throw new MqttProtocolError("MQTT packet has an unexpected control packet type");
  }
}
