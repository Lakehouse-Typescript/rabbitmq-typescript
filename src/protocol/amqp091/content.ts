import {
  decodeFieldTable,
  encodeFieldTable,
  type AmqpFieldTable,
} from "./field-table.js";
import {
  DEFAULT_MAX_FRAME_SIZE,
  FrameType,
  encodeFrame,
  type AmqpFrame,
  type FrameCodecOptions,
} from "./frame.js";

const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export interface AmqpBasicProperties {
  readonly contentType?: string;
  readonly contentEncoding?: string;
  readonly headers?: AmqpFieldTable;
  readonly deliveryMode?: number;
  readonly priority?: number;
  readonly correlationId?: string;
  readonly replyTo?: string;
  readonly expiration?: string;
  readonly messageId?: string;
  readonly timestamp?: bigint;
  readonly type?: string;
  readonly userId?: string;
  readonly appId?: string;
  readonly clusterId?: string;
}

export interface AmqpContentHeader {
  readonly classId: number;
  readonly weight: number;
  readonly bodySize: bigint;
  readonly properties: AmqpBasicProperties;
}

const BASIC_PROPERTY_ORDER = [
  "contentType",
  "contentEncoding",
  "headers",
  "deliveryMode",
  "priority",
  "correlationId",
  "replyTo",
  "expiration",
  "messageId",
  "timestamp",
  "type",
  "userId",
  "appId",
  "clusterId",
] as const;

type BasicPropertyName = (typeof BASIC_PROPERTY_ORDER)[number];
type BasicPropertyValue = string | number | bigint | AmqpFieldTable;

export function encodeContentHeader(header: AmqpContentHeader): Buffer {
  if (header.classId !== 60) {
    throw new RangeError("AMQP basic content headers require class id 60");
  }
  if (header.weight !== 0) {
    throw new RangeError("AMQP content header weight must be 0");
  }
  validateUnsignedInteger(header.classId, 0xffff, "class id");
  validateUnsignedInteger(header.weight, 0xffff, "weight");
  const bodySize = encodeUnsigned64(header.bodySize, "body size");

  let propertyFlags = 0;
  const values: Buffer[] = [];
  for (let index = 0; index < BASIC_PROPERTY_ORDER.length; index += 1) {
    const name = BASIC_PROPERTY_ORDER[index]!;
    const value = header.properties[name];
    if (value === undefined) {
      continue;
    }
    propertyFlags |= 1 << (15 - index);
    values.push(encodeBasicProperty(name, value));
  }

  const fixed = Buffer.allocUnsafe(14);
  fixed.writeUInt16BE(header.classId, 0);
  fixed.writeUInt16BE(header.weight, 2);
  fixed.writeBigUInt64BE(bodySize, 4);
  fixed.writeUInt16BE(propertyFlags, 12);
  return values.length === 0 ? fixed : Buffer.concat([fixed, ...values]);
}

export function decodeContentHeader(input: Uint8Array): AmqpContentHeader {
  const buffer = Buffer.isBuffer(input) ? input : Buffer.from(input);
  if (buffer.byteLength < 14) {
    throw new RangeError("AMQP content header is truncated");
  }
  const classId = buffer.readUInt16BE(0);
  const weight = buffer.readUInt16BE(2);
  const bodySize = buffer.readBigUInt64BE(4);
  const propertyFlags = buffer.readUInt16BE(12);
  if (classId !== 60) {
    throw new RangeError("AMQP basic content headers require class id 60");
  }
  if (weight !== 0) {
    throw new RangeError("AMQP content header weight must be 0");
  }
  if ((propertyFlags & 0x0001) !== 0) {
    throw new RangeError("AMQP basic content header property continuations are unsupported");
  }

  if ((propertyFlags & 0x0002) !== 0) {
    throw new RangeError("Unknown AMQP basic content property flag");
  }

  const cursor = { offset: 14 };
  const properties: Partial<Record<BasicPropertyName, BasicPropertyValue>> = {};
  for (let index = 0; index < BASIC_PROPERTY_ORDER.length && propertyFlags !== 0; index += 1) {
    const name = BASIC_PROPERTY_ORDER[index]!;
    if ((propertyFlags & (1 << (15 - index))) !== 0) {
      properties[name] = decodeBasicProperty(name, buffer, cursor);
    }
  }
  if (cursor.offset !== buffer.byteLength) {
    throw new RangeError("Trailing bytes after AMQP basic content properties");
  }
  return {
    classId,
    weight,
    bodySize,
    properties: properties as AmqpBasicProperties,
  };
}

export function createContentFrames(
  channel: number,
  body: Uint8Array,
  properties: AmqpBasicProperties = {},
  options: FrameCodecOptions = {},
): AmqpFrame[] {
  const maxFrameSize = options.maxFrameSize ?? DEFAULT_MAX_FRAME_SIZE;
  const headerPayload = encodeContentHeader({
    classId: 60,
    weight: 0,
    bodySize: BigInt(body.byteLength),
    properties,
  });
  const headerFrame = encodeFrame(
    { type: FrameType.Header, channel, payload: headerPayload },
    options,
  );
  const frames = [decodeEncodedFrame(headerFrame)];
  const maxPayloadSize = maxFrameSize === 0 ? DEFAULT_MAX_FRAME_SIZE - 8 : maxFrameSize - 8;
  if (maxPayloadSize < 1 && body.byteLength > 0) {
    throw new RangeError("maxFrameSize must leave room for an AMQP content body");
  }
  for (let offset = 0; offset < body.byteLength; offset += maxPayloadSize) {
    const payload = Buffer.from(body.subarray(offset, Math.min(offset + maxPayloadSize, body.byteLength)));
    frames.push({
      type: FrameType.Body,
      channel,
      payload,
    });
  }
  return frames;
}

function encodeBasicProperty(name: BasicPropertyName, value: BasicPropertyValue): Buffer {
  if (name === "headers") {
    if (!Array.isArray(value)) {
      throw new TypeError("AMQP basic headers must be a field table");
    }
    return encodeFieldTable(value as AmqpFieldTable);
  }
  if (name === "deliveryMode" || name === "priority") {
    validateUnsignedInteger(value, 0xff, name);
    const result = Buffer.allocUnsafe(1);
    result.writeUInt8(value as number);
    return result;
  }
  if (name === "timestamp") {
    const result = Buffer.allocUnsafe(8);
    result.writeBigUInt64BE(encodeUnsigned64(value, name));
    return result;
  }
  return encodeShortString(value, name);
}

function decodeBasicProperty(
  name: BasicPropertyName,
  buffer: Buffer,
  cursor: { offset: number },
): BasicPropertyValue {
  if (name === "headers") {
    const decoded = decodeFieldTable(buffer, cursor.offset);
    cursor.offset += decoded.bytesRead;
    return decoded.entries;
  }
  if (name === "deliveryMode" || name === "priority") {
    requireAvailable(buffer, cursor.offset, 1);
    return buffer.readUInt8(cursor.offset++);
  }
  if (name === "timestamp") {
    requireAvailable(buffer, cursor.offset, 8);
    const result = buffer.readBigUInt64BE(cursor.offset);
    cursor.offset += 8;
    return result;
  }
  return readShortString(buffer, cursor);
}

function encodeShortString(value: BasicPropertyValue, name: string): Buffer {
  if (typeof value !== "string") {
    throw new TypeError("AMQP basic property " + name + " must be a string");
  }
  const length = Buffer.byteLength(value, "utf8");
  if (length > 0xff) {
    throw new RangeError("AMQP short string " + name + " exceeds 255 bytes");
  }
  const result = Buffer.allocUnsafe(length + 1);
  result.writeUInt8(length);
  result.write(value, 1, length, "utf8");
  return result;
}

function readShortString(buffer: Buffer, cursor: { offset: number }): string {
  requireAvailable(buffer, cursor.offset, 1);
  const length = buffer.readUInt8(cursor.offset++);
  requireAvailable(buffer, cursor.offset, length);
  const bytes = buffer.subarray(cursor.offset, cursor.offset + length);
  cursor.offset += length;
  try {
    return UTF8_DECODER.decode(bytes);
  } catch {
    throw new RangeError("AMQP basic property string is not valid UTF-8");
  }
}

function encodeUnsigned64(value: BasicPropertyValue, name: string): bigint {
  if (typeof value !== "bigint" || value < 0n || value > 0xffff_ffff_ffff_ffffn) {
    throw new RangeError("AMQP " + name + " must be an unsigned 64-bit bigint");
  }
  return value;
}

function validateUnsignedInteger(value: BasicPropertyValue, max: number, name: string): void {
  if (typeof value !== "number" || !Number.isInteger(value) || value < 0 || value > max) {
    throw new RangeError("AMQP " + name + " must be an unsigned integer no greater than " + String(max));
  }
}

function requireAvailable(buffer: Buffer, offset: number, length: number): void {
  if (offset + length > buffer.byteLength) {
    throw new RangeError("AMQP content property is truncated");
  }
}

function decodeEncodedFrame(encoded: Buffer): AmqpFrame {
  const type = encoded.readUInt8(0);
  const channel = encoded.readUInt16BE(1);
  const payloadSize = encoded.readUInt32BE(3);
  return {
    type,
    channel,
    payload: Buffer.from(encoded.subarray(7, 7 + payloadSize)),
  };
}
