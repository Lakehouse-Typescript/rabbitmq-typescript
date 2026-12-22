import { Amqp10ProtocolError } from '../../error-definitions.js';
export { Amqp10ProtocolError } from '../../error-definitions.js';

export type Amqp10IntegerType = "ubyte" | "byte" | "ushort" | "short" | "uint" | "int" | "ulong" | "long";
export type Amqp10ArrayElementType =
  | Amqp10IntegerType
  | "boolean"
  | "char"
  | "timestamp"
  | "float"
  | "double"
  | "decimal32"
  | "decimal64"
  | "decimal128"
  | "uuid"
  | "binary"
  | "string"
  | "symbol";

export type Amqp10Value =
  | { readonly type: "null" }
  | { readonly type: "boolean"; readonly value: boolean }
  | { readonly type: Amqp10IntegerType; readonly value: number | bigint }
  | { readonly type: "char"; readonly value: number }
  | { readonly type: "timestamp"; readonly value: bigint }
  | { readonly type: "float" | "double"; readonly value: number }
  | { readonly type: "decimal32" | "decimal64" | "decimal128"; readonly value: Uint8Array }
  | { readonly type: "uuid"; readonly value: Uint8Array }
  | { readonly type: "binary"; readonly value: Uint8Array }
  | { readonly type: "string" | "symbol"; readonly value: string }
  | { readonly type: "list"; readonly value: readonly Amqp10Value[] }
  | { readonly type: "map"; readonly value: readonly (readonly [Amqp10Value, Amqp10Value])[] }
  | {
    readonly type: "array";
    readonly elementType: Amqp10ArrayElementType;
    readonly value: readonly Amqp10Value[];
  }
  | { readonly type: "described"; readonly descriptor: Amqp10Value; readonly value: Amqp10Value };

const MAX_VALUE_DEPTH = 64;
const MAX_CONTAINER_COUNT = 1_000_000;
const MAX_ENCODED_SIZE = 0xffff_ffff;

const TYPE_CODE: Readonly<Record<Amqp10ArrayElementType, number>> = {
  ubyte: 0x50,
  byte: 0x51,
  ushort: 0x60,
  short: 0x61,
  uint: 0x70,
  int: 0x71,
  ulong: 0x80,
  long: 0x81,
  boolean: 0x56,
  char: 0x73,
  timestamp: 0x83,
  float: 0x72,
  double: 0x82,
  decimal32: 0x74,
  decimal64: 0x84,
  decimal128: 0x94,
  uuid: 0x98,
  binary: 0xb0,
  string: 0xb1,
  symbol: 0xb3,
};

const FIXED_WIDTH: Readonly<Partial<Record<Amqp10ArrayElementType, number>>> = {
  ubyte: 1,
  byte: 1,
  ushort: 2,
  short: 2,
  uint: 4,
  int: 4,
  ulong: 8,
  long: 8,
  boolean: 1,
  char: 4,
  timestamp: 8,
  float: 4,
  double: 8,
  decimal32: 4,
  decimal64: 8,
  decimal128: 16,
  uuid: 16,
};

export function encodeAmqp10Value(value: Amqp10Value): Buffer {
  const chunks: Buffer[] = [];
  appendValue(chunks, value, 0);
  return Buffer.concat(chunks);
}

export function decodeAmqp10Value(input: Uint8Array): Amqp10Value {
  const decoded = decodeAmqp10ValuePrefix(input);
  if (decoded.bytesRead !== input.byteLength) {
    throw new Amqp10ProtocolError("Trailing bytes after AMQP 1.0 value");
  }
  return decoded.value;
}

export function decodeAmqp10ValuePrefix(input: Uint8Array): { readonly value: Amqp10Value; readonly bytesRead: number } {
  const bytes = Buffer.isBuffer(input) ? input : Buffer.from(input);
  const cursor: Cursor = { bytes, offset: 0 };
  const value = readValue(cursor, 0);
  return { value, bytesRead: cursor.offset };
}

export function encodeAmqp10List(values: readonly Amqp10Value[]): Buffer {
  return encodeAmqp10Value({ type: "list", value: values });
}

export function decodeAmqp10List(input: Uint8Array): readonly Amqp10Value[] {
  const value = decodeAmqp10Value(input);
  if (value.type !== "list") {
    throw new Amqp10ProtocolError("Expected an AMQP 1.0 list value");
  }
  return value.value;
}

interface Cursor {
  readonly bytes: Buffer;
  offset: number;
}

function appendValue(chunks: Buffer[], value: Amqp10Value, depth: number): void {
  assertDepth(depth);
  switch (value.type) {
    case "null":
      chunks.push(Buffer.from([0x40]));
      return;
    case "boolean":
      chunks.push(Buffer.from([value.value ? 0x41 : 0x42]));
      return;
    case "ubyte":
      appendInteger(chunks, value.value, 0x50, 1, false);
      return;
    case "byte":
      appendInteger(chunks, value.value, 0x51, 1, true);
      return;
    case "ushort":
      appendInteger(chunks, value.value, 0x60, 2, false);
      return;
    case "short":
      appendInteger(chunks, value.value, 0x61, 2, true);
      return;
    case "uint":
      appendUInt(chunks, value.value, false);
      return;
    case "int":
      appendInt(chunks, value.value);
      return;
    case "ulong":
      appendULong(chunks, value.value);
      return;
    case "long":
      appendLong(chunks, value.value);
      return;
    case "char":
      appendScalar(chunks, value.value);
      return;
    case "timestamp":
      appendInteger(chunks, value.value, 0x83, 8, true);
      return;
    case "float": {
      assertFiniteOrInfiniteNumber(value.value, "float");
      const body = Buffer.allocUnsafe(5);
      body[0] = 0x72;
      body.writeFloatBE(value.value, 1);
      chunks.push(body);
      return;
    }
    case "double": {
      assertFiniteOrInfiniteNumber(value.value, "double");
      const body = Buffer.allocUnsafe(9);
      body[0] = 0x82;
      body.writeDoubleBE(value.value, 1);
      chunks.push(body);
      return;
    }
    case "decimal32":
      appendFixedBytes(chunks, value.value, 0x74, 4, "decimal32");
      return;
    case "decimal64":
      appendFixedBytes(chunks, value.value, 0x84, 8, "decimal64");
      return;
    case "decimal128":
      appendFixedBytes(chunks, value.value, 0x94, 16, "decimal128");
      return;
    case "uuid":
      appendFixedBytes(chunks, value.value, 0x98, 16, "uuid");
      return;
    case "binary":
      appendVariableBytes(chunks, value.value, 0xa0, 0xb0, "binary");
      return;
    case "string":
      appendString(chunks, value.value, 0xa1, 0xb1, "string");
      return;
    case "symbol":
      assertSymbol(value.value);
      appendString(chunks, value.value, 0xa3, 0xb3, "symbol");
      return;
    case "list":
      appendList(chunks, value.value, depth + 1);
      return;
    case "map":
      appendMap(chunks, value.value, depth + 1);
      return;
    case "array":
      appendArray(chunks, value.elementType, value.value, depth + 1);
      return;
    case "described":
      assertDescriptor(value.descriptor);
      chunks.push(Buffer.from([0x00]));
      appendValue(chunks, value.descriptor, depth + 1);
      appendValue(chunks, value.value, depth + 1);
      return;
  }
}

function appendInteger(
  chunks: Buffer[],
  value: number | bigint,
  code: number,
  width: number,
  signed: boolean,
): void {
  const body = Buffer.allocUnsafe(width + 1);
  body[0] = code;
  if (typeof value === "bigint") {
    if (width === 8) {
      if (signed) body.writeBigInt64BE(value, 1);
      else body.writeBigUInt64BE(value, 1);
    } else {
      throw new RangeError("Integer value does not fit the AMQP 1.0 type width");
    }
  } else {
    if (!Number.isSafeInteger(value)) {
      throw new RangeError("AMQP 1.0 integer values must be safe integers");
    }
    const min = signed ? -(2 ** (width * 8 - 1)) : 0;
    const max = signed ? 2 ** (width * 8 - 1) - 1 : 2 ** (width * 8) - 1;
    if (value < min || value > max) {
      throw new RangeError("Integer value does not fit the AMQP 1.0 type width");
    }
    if (width === 1) signed ? body.writeInt8(value, 1) : body.writeUInt8(value, 1);
    else if (width === 2) signed ? body.writeInt16BE(value, 1) : body.writeUInt16BE(value, 1);
    else if (width === 4) signed ? body.writeInt32BE(value, 1) : body.writeUInt32BE(value, 1);
    else throw new RangeError("Unsupported AMQP 1.0 integer width");
  }
  chunks.push(body);
}

function appendUInt(chunks: Buffer[], value: number | bigint, forceWide: boolean): void {
  const integer = typeof value === "bigint" ? value : asSafeBigInt(value);
  if (integer < 0n || integer > 0xffff_ffffn) {
    throw new RangeError("uint value must fit the unsigned 32-bit range");
  }
  if (integer === 0n && !forceWide) {
    chunks.push(Buffer.from([0x43]));
  } else if (integer <= 0xffn && !forceWide) {
    chunks.push(Buffer.from([0x52, Number(integer)]));
  } else {
    const body = Buffer.allocUnsafe(5);
    body[0] = 0x70;
    body.writeUInt32BE(Number(integer), 1);
    chunks.push(body);
  }
}

function appendInt(chunks: Buffer[], value: number | bigint): void {
  const integer = typeof value === "bigint" ? value : asSafeBigInt(value);
  if (integer < -0x8000_0000n || integer > 0x7fff_ffffn) {
    throw new RangeError("int value must fit the signed 32-bit range");
  }
  if (integer >= -0x80n && integer <= 0x7fn) {
    chunks.push(Buffer.from([0x54, Number(integer) & 0xff]));
  } else {
    const body = Buffer.allocUnsafe(5);
    body[0] = 0x71;
    body.writeInt32BE(Number(integer), 1);
    chunks.push(body);
  }
}

function appendULong(chunks: Buffer[], value: number | bigint): void {
  const integer = typeof value === "bigint" ? value : asSafeBigInt(value);
  if (integer < 0n || integer > 0xffff_ffff_ffff_ffffn) {
    throw new RangeError("ulong value must fit the unsigned 64-bit range");
  }
  if (integer === 0n) {
    chunks.push(Buffer.from([0x44]));
  } else if (integer <= 0xffn) {
    chunks.push(Buffer.from([0x53, Number(integer)]));
  } else {
    const body = Buffer.allocUnsafe(9);
    body[0] = 0x80;
    body.writeBigUInt64BE(integer, 1);
    chunks.push(body);
  }
}

function appendLong(chunks: Buffer[], value: number | bigint): void {
  const integer = typeof value === "bigint" ? value : asSafeBigInt(value);
  if (integer < -0x8000_0000_0000_0000n || integer > 0x7fff_ffff_ffff_ffffn) {
    throw new RangeError("long value must fit the signed 64-bit range");
  }
  if (integer >= -0x80n && integer <= 0x7fn) {
    chunks.push(Buffer.from([0x55, Number(integer) & 0xff]));
  } else {
    const body = Buffer.allocUnsafe(9);
    body[0] = 0x81;
    body.writeBigInt64BE(integer, 1);
    chunks.push(body);
  }
}

function appendScalar(chunks: Buffer[], codePoint: number): void {
  validateScalar(codePoint);
  const body = Buffer.allocUnsafe(5);
  body[0] = 0x73;
  body.writeUInt32BE(codePoint, 1);
  chunks.push(body);
}

function appendFixedBytes(chunks: Buffer[], input: Uint8Array, code: number, width: number, name: string): void {
  const value = Buffer.from(input);
  if (value.byteLength !== width) {
    throw new RangeError(name + " must contain exactly " + String(width) + " bytes");
  }
  chunks.push(Buffer.from([code]), value);
}

function appendVariableBytes(
  chunks: Buffer[],
  input: Uint8Array,
  smallCode: number,
  wideCode: number,
  name: string,
): void {
  const value = Buffer.from(input);
  if (value.byteLength <= 0xff) {
    chunks.push(Buffer.from([smallCode, value.byteLength]), value);
    return;
  }
  if (value.byteLength > MAX_ENCODED_SIZE) {
    throw new RangeError(name + " value is too large to encode");
  }
  const header = Buffer.allocUnsafe(5);
  header[0] = wideCode;
  header.writeUInt32BE(value.byteLength, 1);
  chunks.push(header, value);
}

function appendString(chunks: Buffer[], value: string, smallCode: number, wideCode: number, name: string): void {
  const bytes = encodeUtf8String(value, name);
  appendVariableBytes(chunks, bytes, smallCode, wideCode, name);
}

function appendList(chunks: Buffer[], values: readonly Amqp10Value[], depth: number): void {
  validateContainerCount(values.length, "list");
  if (values.length === 0) {
    chunks.push(Buffer.from([0x45]));
    return;
  }
  const body = encodeValues(values, depth);
  if (body.byteLength + 1 <= 0xff && values.length <= 0xff) {
    chunks.push(Buffer.from([0xc0, body.byteLength + 1, values.length]), body);
  } else {
    const header = Buffer.allocUnsafe(9);
    header[0] = 0xd0;
    header.writeUInt32BE(body.byteLength + 4, 1);
    header.writeUInt32BE(values.length, 5);
    chunks.push(header, body);
  }
}

function appendMap(chunks: Buffer[], entries: readonly (readonly [Amqp10Value, Amqp10Value])[], depth: number): void {
  validateContainerCount(entries.length * 2, "map");
  const values: Amqp10Value[] = [];
  for (const entry of entries) {
    if (entry.length !== 2) {
      throw new TypeError("AMQP 1.0 map entries must contain a key and value");
    }
    values.push(entry[0], entry[1]);
  }
  const body = encodeValues(values, depth);
  if (body.byteLength + 1 <= 0xff && values.length <= 0xff) {
    chunks.push(Buffer.from([0xc1, body.byteLength + 1, values.length]), body);
  } else {
    const header = Buffer.allocUnsafe(9);
    header[0] = 0xd1;
    header.writeUInt32BE(body.byteLength + 4, 1);
    header.writeUInt32BE(values.length, 5);
    chunks.push(header, body);
  }
}

function appendArray(
  chunks: Buffer[],
  elementType: Amqp10ArrayElementType,
  values: readonly Amqp10Value[],
  depth: number,
): void {
  validateContainerCount(values.length, "array");
  const constructor = arrayConstructor(elementType);
  const content: Buffer[] = [Buffer.from([constructor])];
  for (const value of values) {
    if (value.type !== elementType) {
      throw new TypeError("AMQP 1.0 array values must match the declared element type");
    }
    const encoded = encodeArrayElement(value, depth);
    content.push(encoded);
  }
  const body = Buffer.concat(content);
  if (body.byteLength + 1 <= 0xff && values.length <= 0xff) {
    chunks.push(Buffer.from([0xe0, body.byteLength + 1, values.length]), body);
  } else {
    const header = Buffer.allocUnsafe(9);
    header[0] = 0xf0;
    header.writeUInt32BE(body.byteLength + 4, 1);
    header.writeUInt32BE(values.length, 5);
    chunks.push(header, body);
  }
}

function arrayConstructor(elementType: Amqp10ArrayElementType): number {
  if (elementType === "uint") return 0x70;
  if (elementType === "ulong") return 0x80;
  if (elementType === "int") return 0x71;
  if (elementType === "long") return 0x81;
  if (elementType === "binary") return 0xb0;
  if (elementType === "string") return 0xb1;
  if (elementType === "symbol") return 0xb3;
  return TYPE_CODE[elementType];
}

function encodeArrayElement(value: Amqp10Value, depth: number): Buffer {
  if (value.type === "boolean") return Buffer.from([value.value ? 1 : 0]);
  if (value.type === "binary") return appendArrayVariable(value.value, "binary");
  if (value.type === "string") return appendArrayVariable(encodeUtf8String(value.value, "string"), "string");
  if (value.type === "symbol") {
    assertSymbol(value.value);
    return appendArrayVariable(Buffer.from(value.value, "ascii"), "symbol");
  }
  const chunks: Buffer[] = [];
  appendArrayElementBody(chunks, value, depth);
  return Buffer.concat(chunks);
}

function appendArrayElementBody(chunks: Buffer[], value: Amqp10Value, depth: number): void {
  switch (value.type) {
    case "ubyte": appendArrayInteger(chunks, value.value, 1, false); return;
    case "byte": appendArrayInteger(chunks, value.value, 1, true); return;
    case "ushort": appendArrayInteger(chunks, value.value, 2, false); return;
    case "short": appendArrayInteger(chunks, value.value, 2, true); return;
    case "uint": appendArrayInteger(chunks, value.value, 4, false); return;
    case "int": appendArrayInteger(chunks, value.value, 4, true); return;
    case "ulong": appendArrayInteger(chunks, value.value, 8, false); return;
    case "long": appendArrayInteger(chunks, value.value, 8, true); return;
    case "boolean": chunks.push(Buffer.from([value.value ? 1 : 0])); return;
    case "char": {
      validateScalar(value.value);
      const body = Buffer.allocUnsafe(4);
      body.writeUInt32BE(value.value, 0);
      chunks.push(body);
      return;
    }
    case "timestamp": appendArrayInteger(chunks, value.value, 8, true); return;
    case "float": {
      const body = Buffer.allocUnsafe(4);
      body.writeFloatBE(value.value, 0);
      chunks.push(body);
      return;
    }
    case "double": {
      const body = Buffer.allocUnsafe(8);
      body.writeDoubleBE(value.value, 0);
      chunks.push(body);
      return;
    }
    case "decimal32":
    case "decimal64":
    case "decimal128":
    case "uuid":
      if (value.value.byteLength !== FIXED_WIDTH[value.type]) {
        throw new RangeError(value.type + " has an invalid encoded width");
      }
      chunks.push(Buffer.from(value.value));
      return;
    case "binary":
    case "string":
    case "symbol":
      throw new TypeError("Variable-width array values require a 32-bit length prefix");
    case "null":
    case "list":
    case "map":
    case "array":
    case "described":
      throw new TypeError("Unsupported AMQP 1.0 array element type " + value.type);
  }
}

function appendArrayInteger(chunks: Buffer[], value: number | bigint, width: number, signed: boolean): void {
  const body = Buffer.allocUnsafe(width);
  if (width === 8) {
    const integer = typeof value === "bigint" ? value : asSafeBigInt(value);
    if (signed) body.writeBigInt64BE(integer, 0);
    else body.writeBigUInt64BE(integer, 0);
  } else {
    if (typeof value === "bigint" && (value < BigInt(Number.MIN_SAFE_INTEGER) || value > BigInt(Number.MAX_SAFE_INTEGER))) {
      throw new RangeError("AMQP 1.0 array integer value is out of range");
    }
    const integer = Number(value);
    if (!Number.isSafeInteger(integer)) throw new RangeError("AMQP 1.0 array integer value is out of range");
    if (width === 1) signed ? body.writeInt8(integer, 0) : body.writeUInt8(integer, 0);
    else if (width === 2) signed ? body.writeInt16BE(integer, 0) : body.writeUInt16BE(integer, 0);
    else signed ? body.writeInt32BE(integer, 0) : body.writeUInt32BE(integer, 0);
  }
  chunks.push(body);
}

function appendArrayVariable(value: Uint8Array, type: "binary" | "string" | "symbol"): Buffer {
  const bytes = Buffer.from(value);
  if (!Number.isSafeInteger(bytes.byteLength)) throw new RangeError("AMQP 1.0 array value is too large");
  if (type === "symbol" && bytes.some((byte) => byte > 0x7f)) {
    throw new RangeError("AMQP 1.0 symbols must contain only ASCII characters");
  }
  const header = Buffer.allocUnsafe(4);
  header.writeUInt32BE(bytes.byteLength, 0);
  return Buffer.concat([header, bytes]);
}

function encodeValues(values: readonly Amqp10Value[], depth: number): Buffer {
  const chunks: Buffer[] = [];
  for (const value of values) appendValue(chunks, value, depth);
  return Buffer.concat(chunks);
}

function readValue(cursor: Cursor, depth: number): Amqp10Value {
  assertDepth(depth);
  const code = readByte(cursor);
  switch (code) {
    case 0x00: {
      const descriptor = readValue(cursor, depth + 1);
      assertDescriptor(descriptor, true);
      return { type: "described", descriptor, value: readValue(cursor, depth + 1) };
    }
    case 0x40:
      return { type: "null" };
    case 0x41:
      return { type: "boolean", value: true };
    case 0x42:
      return { type: "boolean", value: false };
    case 0x43:
      return { type: "uint", value: 0 };
    case 0x44:
      return { type: "ulong", value: 0n };
    case 0x45:
      return { type: "list", value: [] };
    case 0x50:
      return { type: "ubyte", value: readUInt8(cursor) };
    case 0x51:
      return { type: "byte", value: readInt8(cursor) };
    case 0x52:
      return { type: "uint", value: readUInt8(cursor) };
    case 0x53:
      return { type: "ulong", value: BigInt(readUInt8(cursor)) };
    case 0x54:
      return { type: "int", value: readInt8(cursor) };
    case 0x55:
      return { type: "long", value: BigInt(readInt8(cursor)) };
    case 0x56: {
      const value = readUInt8(cursor);
      if (value > 1) throw new Amqp10ProtocolError("Invalid AMQP 1.0 boolean value");
      return { type: "boolean", value: value === 1 };
    }
    case 0x60:
      return { type: "ushort", value: readUInt16(cursor) };
    case 0x61:
      return { type: "short", value: readInt16(cursor) };
    case 0x70:
      return { type: "uint", value: readUInt32(cursor) };
    case 0x71:
      return { type: "int", value: readInt32(cursor) };
    case 0x72:
      return { type: "float", value: readFloat32(cursor) };
    case 0x73:
      return { type: "char", value: readScalar(cursor) };
    case 0x74:
      return { type: "decimal32", value: readBytes(cursor, 4) };
    case 0x80:
      return { type: "ulong", value: readUInt64(cursor) };
    case 0x81:
      return { type: "long", value: readInt64(cursor) };
    case 0x82:
      return { type: "double", value: readFloat64(cursor) };
    case 0x83:
      return { type: "timestamp", value: readInt64(cursor) };
    case 0x84:
      return { type: "decimal64", value: readBytes(cursor, 8) };
    case 0x94:
      return { type: "decimal128", value: readBytes(cursor, 16) };
    case 0x98:
      return { type: "uuid", value: readBytes(cursor, 16) };
    case 0xa0:
      return { type: "binary", value: readLengthBytes(cursor, 1) };
    case 0xa1:
      return { type: "string", value: readLengthString(cursor, 1) };
    case 0xa3:
      return { type: "symbol", value: readLengthString(cursor, 1, true) };
    case 0xb0:
      return { type: "binary", value: readLengthBytes(cursor, 4) };
    case 0xb1:
      return { type: "string", value: readLengthString(cursor, 4) };
    case 0xb3:
      return { type: "symbol", value: readLengthString(cursor, 4, true) };
    case 0xc0:
      return readList(cursor, 1, depth + 1);
    case 0xd0:
      return readList(cursor, 4, depth + 1);
    case 0xc1:
      return readMap(cursor, 1, depth + 1);
    case 0xd1:
      return readMap(cursor, 4, depth + 1);
    case 0xe0:
      return readArray(cursor, 1, depth + 1);
    case 0xf0:
      return readArray(cursor, 4, depth + 1);
    default:
      throw new Amqp10ProtocolError("Unsupported AMQP 1.0 type code 0x" + code.toString(16));
  }
}

function readList(cursor: Cursor, width: 1 | 4, depth: number): Amqp10Value {
  const size = width === 1 ? readUInt8(cursor) : readUInt32(cursor);
  const count = width === 1 ? readUInt8(cursor) : readUInt32(cursor);
  validateContainerCount(count, "list");
  const end = getContainerEnd(cursor, size, width);
  const value: Amqp10Value[] = [];
  for (let index = 0; index < count; index += 1) value.push(readValue(cursor, depth));
  ensureContainerEnd(cursor, end, "list");
  return { type: "list", value };
}

function readMap(cursor: Cursor, width: 1 | 4, depth: number): Amqp10Value {
  const size = width === 1 ? readUInt8(cursor) : readUInt32(cursor);
  const count = width === 1 ? readUInt8(cursor) : readUInt32(cursor);
  validateContainerCount(count, "map");
  if (count % 2 !== 0) throw new Amqp10ProtocolError("AMQP 1.0 map element count must be even");
  const end = getContainerEnd(cursor, size, width);
  const value: Array<readonly [Amqp10Value, Amqp10Value]> = [];
  for (let index = 0; index < count; index += 2) {
    value.push([readValue(cursor, depth), readValue(cursor, depth)]);
  }
  ensureContainerEnd(cursor, end, "map");
  return { type: "map", value };
}

function readArray(cursor: Cursor, width: 1 | 4, depth: number): Amqp10Value {
  const size = width === 1 ? readUInt8(cursor) : readUInt32(cursor);
  const count = width === 1 ? readUInt8(cursor) : readUInt32(cursor);
  validateContainerCount(count, "array");
  const end = getContainerEnd(cursor, size, width);
  const constructor = readByte(cursor);
  const elementType = arrayTypeForCode(constructor);
  const value: Amqp10Value[] = [];
  for (let index = 0; index < count; index += 1) {
    value.push(readArrayElement(cursor, elementType, constructor, depth));
  }
  ensureContainerEnd(cursor, end, "array");
  return { type: "array", elementType, value };
}

function readArrayElement(
  cursor: Cursor,
  type: Amqp10ArrayElementType,
  constructor: number,
  depth: number,
): Amqp10Value {
  switch (type) {
    case "ubyte": return { type, value: readUInt8(cursor) };
    case "byte": return { type, value: readInt8(cursor) };
    case "ushort": return { type, value: readUInt16(cursor) };
    case "short": return { type, value: readInt16(cursor) };
    case "uint":
      if (constructor === 0x43) return { type, value: 0 };
      if (constructor === 0x52) return { type, value: readUInt8(cursor) };
      return { type, value: readUInt32(cursor) };
    case "int": return { type, value: constructor === 0x54 ? readInt8(cursor) : readInt32(cursor) };
    case "ulong":
      if (constructor === 0x44) return { type, value: 0n };
      if (constructor === 0x53) return { type, value: BigInt(readUInt8(cursor)) };
      return { type, value: readUInt64(cursor) };
    case "long": return { type, value: constructor === 0x55 ? BigInt(readInt8(cursor)) : readInt64(cursor) };
    case "boolean": {
      if (constructor === 0x41) return { type, value: true };
      if (constructor === 0x42) return { type, value: false };
      const value = readUInt8(cursor);
      if (value > 1) throw new Amqp10ProtocolError("Invalid AMQP 1.0 boolean value");
      return { type, value: value === 1 };
    }
    case "char": return { type, value: readScalar(cursor) };
    case "timestamp": return { type, value: readInt64(cursor) };
    case "float": return { type, value: readFloat32(cursor) };
    case "double": return { type, value: readFloat64(cursor) };
    case "decimal32": return { type, value: readBytes(cursor, 4) };
    case "decimal64": return { type, value: readBytes(cursor, 8) };
    case "decimal128": return { type, value: readBytes(cursor, 16) };
    case "uuid": return { type, value: readBytes(cursor, 16) };
    case "binary": return { type, value: readLengthBytes(cursor, constructor === 0xa0 ? 1 : 4) };
    case "string": return { type, value: readLengthString(cursor, constructor === 0xa1 ? 1 : 4) };
    case "symbol": return { type, value: readLengthString(cursor, constructor === 0xa3 ? 1 : 4, true) };
  }
}

function arrayTypeForCode(code: number): Amqp10ArrayElementType {
  if (code === 0x41 || code === 0x42 || code === 0x56) return "boolean";
  if (code === 0x43 || code === 0x52 || code === 0x70) return "uint";
  if (code === 0x44 || code === 0x53 || code === 0x80) return "ulong";
  if (code === 0x54 || code === 0x71) return "int";
  if (code === 0x55 || code === 0x81) return "long";
  if (code === 0xa0 || code === 0xb0) return "binary";
  if (code === 0xa1 || code === 0xb1) return "string";
  if (code === 0xa3 || code === 0xb3) return "symbol";
  const type = (Object.keys(TYPE_CODE) as Amqp10ArrayElementType[])
    .find((candidate) => TYPE_CODE[candidate] === code);
  if (type === undefined) throw new Amqp10ProtocolError("Unsupported AMQP 1.0 array constructor 0x" + code.toString(16));
  return type;
}

function getContainerEnd(cursor: Cursor, size: number, width: 1 | 4): number {
  const minimumSize = width === 1 ? 1 : 4;
  if (size < minimumSize) throw new Amqp10ProtocolError("Invalid AMQP 1.0 compound value size");
  const end = cursor.offset + size - minimumSize;
  if (!Number.isSafeInteger(end) || end > cursor.bytes.byteLength) {
    throw new Amqp10ProtocolError("Truncated AMQP 1.0 compound value");
  }
  return end;
}

function ensureContainerEnd(cursor: Cursor, end: number, name: string): void {
  if (cursor.offset !== end) {
    throw new Amqp10ProtocolError("AMQP 1.0 " + name + " size does not match its element count");
  }
}

function readLengthBytes(cursor: Cursor, width: 1 | 4): Buffer {
  const size = width === 1 ? readUInt8(cursor) : readUInt32(cursor);
  return readBytes(cursor, size);
}

function readLengthString(cursor: Cursor, width: 1 | 4, symbol = false): string {
  const bytes = readLengthBytes(cursor, width);
  if (symbol && bytes.some((byte) => byte > 0x7f)) {
    throw new Amqp10ProtocolError("AMQP 1.0 symbol value contains a non-ASCII byte");
  }
  const value = bytes.toString(symbol ? "ascii" : "utf8");
  if (!symbol && Buffer.from(value, "utf8").compare(bytes) !== 0) {
    throw new Amqp10ProtocolError("Invalid UTF-8 in AMQP 1.0 string value");
  }
  if (symbol) assertSymbol(value);
  return value;
}

function readBytes(cursor: Cursor, count: number): Buffer {
  if (!Number.isSafeInteger(count) || count < 0 || cursor.offset + count > cursor.bytes.byteLength) {
    throw new Amqp10ProtocolError("Truncated AMQP 1.0 value");
  }
  const bytes = Buffer.from(cursor.bytes.subarray(cursor.offset, cursor.offset + count));
  cursor.offset += count;
  return bytes;
}

function readByte(cursor: Cursor): number {
  return readUInt8(cursor);
}

function readUInt8(cursor: Cursor): number {
  return readBytes(cursor, 1)[0]!;
}

function readInt8(cursor: Cursor): number {
  const bytes = readBytes(cursor, 1);
  return bytes.readInt8(0);
}

function readUInt16(cursor: Cursor): number {
  return readBytes(cursor, 2).readUInt16BE(0);
}

function readInt16(cursor: Cursor): number {
  return readBytes(cursor, 2).readInt16BE(0);
}

function readUInt32(cursor: Cursor): number {
  return readBytes(cursor, 4).readUInt32BE(0);
}

function readInt32(cursor: Cursor): number {
  return readBytes(cursor, 4).readInt32BE(0);
}

function readUInt64(cursor: Cursor): bigint {
  return readBytes(cursor, 8).readBigUInt64BE(0);
}

function readInt64(cursor: Cursor): bigint {
  return readBytes(cursor, 8).readBigInt64BE(0);
}

function readFloat32(cursor: Cursor): number {
  return readBytes(cursor, 4).readFloatBE(0);
}

function readFloat64(cursor: Cursor): number {
  return readBytes(cursor, 8).readDoubleBE(0);
}

function readScalar(cursor: Cursor): number {
  const value = readUInt32(cursor);
  if (value > 0x10ffff || (value >= 0xd800 && value <= 0xdfff)) {
    throw new Amqp10ProtocolError("Invalid AMQP 1.0 char value");
  }
  return value;
}

function assertDepth(depth: number): void {
  if (depth > MAX_VALUE_DEPTH) {
    throw new Amqp10ProtocolError("AMQP 1.0 value nesting limit exceeded");
  }
}

function validateContainerCount(count: number, name: string): void {
  if (!Number.isSafeInteger(count) || count < 0 || count > MAX_CONTAINER_COUNT) {
    throw new RangeError("AMQP 1.0 " + name + " element count is out of range");
  }
}

function assertSymbol(value: string): void {
  if (!/^[\x00-\x7f]*$/u.test(value)) {
    throw new RangeError("AMQP 1.0 symbols must contain only ASCII characters");
  }
}

function assertDescriptor(value: Amqp10Value, decoding = false): void {
  if (value.type !== "ulong" && value.type !== "symbol") {
    const message = "AMQP 1.0 described values require an ulong or symbol descriptor";
    if (decoding) throw new Amqp10ProtocolError(message);
    throw new TypeError(message);
  }
}

function encodeUtf8String(value: string, name: string): Buffer {
  const bytes = Buffer.from(value, "utf8");
  if (bytes.toString("utf8") !== value) {
    throw new RangeError(name + " contains invalid Unicode text");
  }
  return bytes;
}

function validateScalar(codePoint: number): void {
  if (
    !Number.isInteger(codePoint)
    || codePoint < 0
    || codePoint > 0x10ffff
    || (codePoint >= 0xd800 && codePoint <= 0xdfff)
  ) {
    throw new RangeError("char must be a valid Unicode scalar value");
  }
}

function assertFiniteOrInfiniteNumber(value: number, name: string): void {
  if (typeof value !== "number") {
    throw new RangeError(name + " value must be a number");
  }
}

function asSafeBigInt(value: number): bigint {
  if (!Number.isSafeInteger(value)) {
    throw new RangeError("AMQP 1.0 integer values must be safe integers");
  }
  return BigInt(value);
}
