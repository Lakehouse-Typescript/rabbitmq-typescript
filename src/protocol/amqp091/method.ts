import {
  decodeFieldTable,
  encodeFieldTable,
  type AmqpFieldTable,
} from "./field-table.js";
import { AmqpProtocolError } from "./frame.js";
import { AMQP_METHOD_DEFINITIONS } from "./method-definitions.generated.js";

export type MethodWireType =
  | "bit"
  | "octet"
  | "short"
  | "long"
  | "longlong"
  | "shortstr"
  | "longstr"
  | "table"
  | "timestamp";

export interface MethodFieldDefinition {
  readonly name: string;
  readonly type: MethodWireType;
  readonly reserved: boolean;
}

export interface MethodDefinition {
  readonly classId: number;
  readonly methodId: number;
  readonly fields: readonly MethodFieldDefinition[];
  readonly hasContent: boolean;
}

export type AmqpMethodArgumentValue =
  | boolean
  | number
  | bigint
  | string
  | Uint8Array
  | AmqpFieldTable;

export interface DecodedAmqpMethod {
  readonly name: string;
  readonly classId: number;
  readonly methodId: number;
  readonly args: Readonly<Record<string, AmqpMethodArgumentValue>>;
  readonly hasContent: boolean;
}

interface MethodCursor {
  readonly buffer: Buffer;
  offset: number;
}

const definitionsByName = AMQP_METHOD_DEFINITIONS as unknown as Readonly<Record<string, MethodDefinition>>;
const definitionsById = new Map<string, string>();
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

for (const [name, definition] of Object.entries(definitionsByName)) {
  const key = makeIdKey(definition.classId, definition.methodId);
  if (definitionsById.has(key)) {
    throw new Error("Duplicate AMQP method id " + key);
  }
  definitionsById.set(key, name);
}

export const AMQP_METHOD_COUNT = Object.keys(definitionsByName).length;

export function getMethodDefinition(name: string): MethodDefinition {
  const definition = definitionsByName[name];
  if (definition === undefined) {
    throw new AmqpProtocolError("Unknown AMQP method " + name);
  }
  return definition;
}

export function getMethodName(classId: number, methodId: number): string | undefined {
  return definitionsById.get(makeIdKey(classId, methodId));
}

export function methodHasContent(name: string): boolean {
  return getMethodDefinition(name).hasContent;
}

export function encodeMethod(
  name: string,
  args: Readonly<Record<string, AmqpMethodArgumentValue>> = {},
): Buffer {
  const definition = getMethodDefinition(name);
  validateArgumentNames(name, definition, args);
  const chunks: Buffer[] = [];
  const classAndMethod = Buffer.allocUnsafe(4);
  classAndMethod.writeUInt16BE(definition.classId, 0);
  classAndMethod.writeUInt16BE(definition.methodId, 2);
  chunks.push(classAndMethod);

  let bitByte = 0;
  let bitCount = 0;
  for (const field of definition.fields) {
    const value = getArgument(name, field, args);
    if (field.type === "bit") {
      if (typeof value !== "boolean") {
        throw new AmqpProtocolError("AMQP method field " + name + "." + field.name + " must be boolean");
      }
      if (value) {
        bitByte |= 1 << bitCount;
      }
      bitCount += 1;
      if (bitCount === 8) {
        chunks.push(Buffer.from([bitByte]));
        bitByte = 0;
        bitCount = 0;
      }
      continue;
    }

    if (bitCount !== 0) {
      chunks.push(Buffer.from([bitByte]));
      bitByte = 0;
      bitCount = 0;
    }
    chunks.push(encodeField(field.type, value, name + "." + field.name));
  }
  if (bitCount !== 0) {
    chunks.push(Buffer.from([bitByte]));
  }
  return Buffer.concat(chunks);
}

export function decodeMethod(input: Uint8Array): DecodedAmqpMethod {
  const buffer = Buffer.isBuffer(input) ? input : Buffer.from(input);
  if (buffer.byteLength < 4) {
    throw new AmqpProtocolError("AMQP method frame payload is shorter than its method identifier");
  }
  const classId = buffer.readUInt16BE(0);
  const methodId = buffer.readUInt16BE(2);
  const name = getMethodName(classId, methodId);
  if (name === undefined) {
    throw new AmqpProtocolError("Unknown AMQP method id " + String(classId) + "." + String(methodId));
  }

  const definition = definitionsByName[name]!;
  const cursor: MethodCursor = { buffer, offset: 4 };
  const args: Record<string, AmqpMethodArgumentValue> = {};
  let bitByte = 0;
  let bitCount = 0;
  for (const field of definition.fields) {
    if (field.type === "bit") {
      if (bitCount === 0) {
        bitByte = readUInt8(cursor, buffer.byteLength);
      }
      args[field.name] = (bitByte & (1 << bitCount)) !== 0;
      bitCount = (bitCount + 1) % 8;
      continue;
    }
    bitCount = 0;
    args[field.name] = decodeField(field.type, cursor);
  }
  if (cursor.offset !== buffer.byteLength) {
    throw new AmqpProtocolError("Trailing bytes after AMQP method " + name);
  }

  return { name, classId, methodId, args, hasContent: definition.hasContent };
}

function validateArgumentNames(
  methodName: string,
  definition: MethodDefinition,
  args: Readonly<Record<string, AmqpMethodArgumentValue>>,
): void {
  const fields = new Set(definition.fields.map((field) => field.name));
  for (const name of Object.keys(args)) {
    if (!fields.has(name)) {
      throw new AmqpProtocolError("Unknown field " + methodName + "." + name);
    }
  }
}

function getArgument(
  methodName: string,
  field: MethodFieldDefinition,
  args: Readonly<Record<string, AmqpMethodArgumentValue>>,
): AmqpMethodArgumentValue {
  const value = args[field.name];
  if (value !== undefined) {
    return value;
  }
  if (!field.reserved) {
    throw new AmqpProtocolError("Missing field " + methodName + "." + field.name);
  }
  switch (field.type) {
    case "bit":
      return false;
    case "shortstr":
      return "";
    case "longstr":
      return Buffer.alloc(0);
    case "table":
      return [];
    case "octet":
    case "short":
    case "long":
      return 0;
    case "longlong":
    case "timestamp":
      return 0n;
  }
}

function encodeField(
  type: MethodWireType,
  value: AmqpMethodArgumentValue,
  fieldName: string,
): Buffer {
  switch (type) {
    case "octet":
      return encodeNumber(value, fieldName, 1);
    case "short":
      return encodeNumber(value, fieldName, 2);
    case "long":
      return encodeNumber(value, fieldName, 4);
    case "longlong":
    case "timestamp":
      return encodeBigInt(value, fieldName);
    case "shortstr":
      return encodeShortString(value, fieldName);
    case "longstr":
      return encodeLongString(value, fieldName);
    case "table":
      return encodeTable(value, fieldName);
    case "bit":
      throw new AmqpProtocolError("AMQP bit fields must be encoded as a group");
  }
}

function decodeField(type: MethodWireType, cursor: MethodCursor): AmqpMethodArgumentValue {
  switch (type) {
    case "octet":
      return readUInt8(cursor, cursor.buffer.byteLength);
    case "short":
      return readUInt16(cursor, cursor.buffer.byteLength);
    case "long":
      return readUInt32(cursor, cursor.buffer.byteLength);
    case "longlong":
    case "timestamp":
      return readUInt64(cursor, cursor.buffer.byteLength);
    case "shortstr":
      return readShortString(cursor);
    case "longstr":
      return readLongString(cursor);
    case "table": {
      const decoded = decodeFieldTable(cursor.buffer, cursor.offset);
      cursor.offset += decoded.bytesRead;
      return decoded.entries;
    }
    case "bit":
      throw new AmqpProtocolError("AMQP bit fields must be decoded as a group");
  }
}

function encodeNumber(
  value: AmqpMethodArgumentValue,
  fieldName: string,
  byteLength: 1 | 2 | 4,
): Buffer {
  if (typeof value !== "number" || !Number.isInteger(value)) {
    throw new AmqpProtocolError("AMQP method field " + fieldName + " must be an integer");
  }
  const buffer = Buffer.allocUnsafe(byteLength);
  try {
    if (byteLength === 1) {
      buffer.writeUInt8(value, 0);
    } else if (byteLength === 2) {
      buffer.writeUInt16BE(value, 0);
    } else {
      buffer.writeUInt32BE(value, 0);
    }
  } catch {
    throw new AmqpProtocolError("AMQP method field " + fieldName + " is outside its wire range");
  }
  return buffer;
}

function encodeBigInt(
  value: AmqpMethodArgumentValue,
  fieldName: string,
): Buffer {
  const integer = typeof value === "bigint"
    ? value
    : typeof value === "number" && Number.isSafeInteger(value)
      ? BigInt(value)
      : undefined;
  if (integer === undefined) {
    throw new AmqpProtocolError("AMQP method field " + fieldName + " must be an exact integer");
  }
  const buffer = Buffer.allocUnsafe(8);
  try {
    buffer.writeBigUInt64BE(integer, 0);
  } catch {
    throw new AmqpProtocolError("AMQP method field " + fieldName + " is outside its wire range");
  }
  return buffer;
}

function encodeShortString(value: AmqpMethodArgumentValue, fieldName: string): Buffer {
  const bytes = stringBytes(value, fieldName);
  if (bytes.byteLength > 0xff) {
    throw new AmqpProtocolError("AMQP short string " + fieldName + " exceeds 255 bytes");
  }
  const buffer = Buffer.allocUnsafe(bytes.byteLength + 1);
  buffer.writeUInt8(bytes.byteLength, 0);
  bytes.copy(buffer, 1);
  return buffer;
}

function encodeLongString(value: AmqpMethodArgumentValue, fieldName: string): Buffer {
  const bytes = stringBytes(value, fieldName);
  if (bytes.byteLength > 0xffff_ffff) {
    throw new AmqpProtocolError("AMQP long string " + fieldName + " exceeds its 32-bit wire length");
  }
  const buffer = Buffer.allocUnsafe(bytes.byteLength + 4);
  buffer.writeUInt32BE(bytes.byteLength, 0);
  bytes.copy(buffer, 4);
  return buffer;
}

function encodeTable(value: AmqpMethodArgumentValue, fieldName: string): Buffer {
  if (!Array.isArray(value)) {
    throw new AmqpProtocolError("AMQP method field " + fieldName + " must be a field table");
  }
  return encodeFieldTable(value as AmqpFieldTable);
}

function stringBytes(value: AmqpMethodArgumentValue, fieldName: string): Buffer {
  if (typeof value === "string") {
    return Buffer.from(value, "utf8");
  }
  if (value instanceof Uint8Array) {
    return Buffer.from(value);
  }
  throw new AmqpProtocolError("AMQP method field " + fieldName + " must be a string or byte array");
}

function readShortString(cursor: MethodCursor): string {
  const length = readUInt8(cursor, cursor.buffer.byteLength);
  const bytes = readBytes(cursor, cursor.buffer.byteLength, length);
  try {
    return UTF8_DECODER.decode(bytes);
  } catch {
    throw new AmqpProtocolError("AMQP short string is not valid UTF-8");
  }
}

function readLongString(cursor: MethodCursor): Buffer {
  const length = readUInt32(cursor, cursor.buffer.byteLength);
  return Buffer.from(readBytes(cursor, cursor.buffer.byteLength, length));
}

function readBytes(cursor: MethodCursor, end: number, length: number): Buffer {
  requireAvailable(cursor, end, length);
  const result = cursor.buffer.subarray(cursor.offset, cursor.offset + length);
  cursor.offset += length;
  return result;
}

function readUInt8(cursor: MethodCursor, end: number): number {
  requireAvailable(cursor, end, 1);
  return cursor.buffer.readUInt8(cursor.offset++);
}

function readUInt16(cursor: MethodCursor, end: number): number {
  requireAvailable(cursor, end, 2);
  const value = cursor.buffer.readUInt16BE(cursor.offset);
  cursor.offset += 2;
  return value;
}

function readUInt32(cursor: MethodCursor, end: number): number {
  requireAvailable(cursor, end, 4);
  const value = cursor.buffer.readUInt32BE(cursor.offset);
  cursor.offset += 4;
  return value;
}

function readUInt64(cursor: MethodCursor, end: number): bigint {
  requireAvailable(cursor, end, 8);
  const value = cursor.buffer.readBigUInt64BE(cursor.offset);
  cursor.offset += 8;
  return value;
}

function requireAvailable(cursor: MethodCursor, end: number, length: number): void {
  if (!Number.isSafeInteger(length) || length < 0 || cursor.offset + length > end) {
    throw new AmqpProtocolError("AMQP method field is truncated");
  }
}

function makeIdKey(classId: number, methodId: number): string {
  return String(classId) + ":" + String(methodId);
}
