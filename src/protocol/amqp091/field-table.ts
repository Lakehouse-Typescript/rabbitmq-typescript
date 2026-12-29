import { AmqpProtocolError } from "./frame.js";

export type AmqpFieldValue =
  | { readonly type: "longstr" | "binary"; readonly value: Uint8Array | string }
  | { readonly type: "bool"; readonly value: boolean }
  | { readonly type: "byte" | "unsignedByte" | "short" | "unsignedShort" | "signedInt" | "unsignedInt"; readonly value: number }
  | { readonly type: "long" | "timestamp"; readonly value: bigint }
  | { readonly type: "float" | "double"; readonly value: number }
  | { readonly type: "decimal"; readonly scale: number; readonly value: number }
  | { readonly type: "table"; readonly value: AmqpFieldTable }
  | { readonly type: "array"; readonly value: readonly AmqpFieldValue[] }
  | { readonly type: "void" };

export type AmqpFieldEntry = readonly [name: string, value: AmqpFieldValue];
export type AmqpFieldTable = readonly AmqpFieldEntry[];

export interface FieldTableCodecOptions {
  readonly maxBytes?: number;
  readonly maxDepth?: number;
  readonly maxEntries?: number;
}

export interface DecodedFieldTable {
  readonly entries: AmqpFieldTable;
  readonly bytesRead: number;
}

export const DEFAULT_FIELD_TABLE_MAX_BYTES = 16 * 1024 * 1024;
export const DEFAULT_FIELD_TABLE_MAX_DEPTH = 32;
export const DEFAULT_FIELD_TABLE_MAX_ENTRIES = 65_536;

const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

interface CodecLimits {
  readonly maxBytes: number;
  readonly maxDepth: number;
  readonly maxEntries: number;
}

interface EncodeContext {
  readonly limits: CodecLimits;
  entries: number;
}

interface DecodeContext {
  readonly buffer: Buffer;
  readonly limits: CodecLimits;
  offset: number;
  entries: number;
}

export function encodeFieldTable(
  table: AmqpFieldTable,
  options: FieldTableCodecOptions = {},
): Buffer {
  const context: EncodeContext = { limits: getLimits(options), entries: 0 };
  const writer = new BufferWriter(context.limits.maxBytes);
  encodeEntries(writer, table, context, 0);
  return writer.toBuffer();
}

export function decodeFieldTable(
  input: Uint8Array,
  offset = 0,
  options: FieldTableCodecOptions = {},
): DecodedFieldTable {
  const limits = getLimits(options);
  const buffer = Buffer.isBuffer(input) ? input : Buffer.from(input.buffer, input.byteOffset, input.byteLength);
  if (!Number.isSafeInteger(offset) || offset < 0 || offset > buffer.byteLength - 4) {
    throw new AmqpProtocolError("AMQP field table length is truncated");
  }

  const context: DecodeContext = { buffer, limits, offset, entries: 0 };
  const bodySize = readUInt32(context, buffer.byteLength);
  if (bodySize + 4 > limits.maxBytes) {
    throw new AmqpProtocolError("AMQP field table exceeds the configured byte limit");
  }
  const bodyEnd = context.offset + bodySize;
  if (bodyEnd > buffer.byteLength) {
    throw new AmqpProtocolError("AMQP field table body is truncated");
  }
  const entries = decodeEntries(context, bodyEnd, 0);
  return { entries, bytesRead: bodySize + 4 };
}

function encodeEntries(
  writer: BufferWriter,
  entries: AmqpFieldTable,
  context: EncodeContext,
  depth: number,
): void {
  ensureDepth(depth, context.limits);
  const finish = writer.beginContainer();
  for (const [name, value] of entries) {
    countEntry(context);
    const nameBytes = Buffer.from(name, "utf8");
    if (nameBytes.byteLength > 0xff) {
      throw new AmqpProtocolError("AMQP field table names are limited to 255 UTF-8 bytes");
    }
    writer.writeUInt8(nameBytes.byteLength);
    writer.write(nameBytes);
    encodeValue(writer, value, context, depth);
  }
  finish();
}

function encodeValue(
  writer: BufferWriter,
  value: AmqpFieldValue,
  context: EncodeContext,
  depth: number,
): void {
  switch (value.type) {
    case "longstr":
      writeStringValue(writer, 0x53, value.value);
      return;
    case "binary":
      writeStringValue(writer, 0x78, value.value);
      return;
    case "bool":
      writer.writeUInt8(0x74);
      writer.writeUInt8(value.value ? 1 : 0);
      return;
    case "byte":
      writer.writeUInt8(0x62);
      writer.writeInt8(value.value);
      return;
    case "unsignedByte":
      writer.writeUInt8(0x42);
      writer.writeUInt8(value.value);
      return;
    case "short":
      writer.writeUInt8(0x73);
      writer.writeInt16BE(value.value);
      return;
    case "unsignedShort":
      writer.writeUInt8(0x75);
      writer.writeUInt16BE(value.value);
      return;
    case "signedInt":
      writer.writeUInt8(0x49);
      writer.writeInt32BE(value.value);
      return;
    case "unsignedInt":
      writer.writeUInt8(0x69);
      writer.writeUInt32BE(value.value);
      return;
    case "long":
      writer.writeUInt8(0x6c);
      writer.writeInt64BE(value.value);
      return;
    case "timestamp":
      writer.writeUInt8(0x54);
      writer.writeUInt64BE(value.value);
      return;
    case "float":
      writer.writeUInt8(0x66);
      writer.writeFloatBE(value.value);
      return;
    case "double":
      writer.writeUInt8(0x64);
      writer.writeDoubleBE(value.value);
      return;
    case "decimal":
      writer.writeUInt8(0x44);
      writer.writeUInt8(value.scale);
      writer.writeInt32BE(value.value);
      return;
    case "table": {
      writer.writeUInt8(0x46);
      encodeEntries(writer, value.value, context, depth + 1);
      return;
    }
    case "array": {
      writer.writeUInt8(0x41);
      ensureDepth(depth + 1, context.limits);
      const finish = writer.beginContainer();
      for (const item of value.value) {
        countEntry(context);
        encodeValue(writer, item, context, depth + 1);
      }
      finish();
      return;
    }
    case "void":
      writer.writeUInt8(0x56);
      return;
    default:
      return assertNever(value);
  }
}

function decodeEntries(
  context: DecodeContext,
  end: number,
  depth: number,
): AmqpFieldTable {
  ensureDepth(depth, context.limits);
  const entries: AmqpFieldEntry[] = [];
  while (context.offset < end) {
    countEntry(context);
    const nameLength = readUInt8(context, end);
    const nameBytes = readBytes(context, end, nameLength);
    let name: string;
    try {
      name = UTF8_DECODER.decode(nameBytes);
    } catch {
      throw new AmqpProtocolError("AMQP field table name is not valid UTF-8");
    }
    entries.push([name, decodeValue(context, end, depth)]);
  }
  if (context.offset !== end) {
    throw new AmqpProtocolError("AMQP field table contains an invalid length");
  }
  return entries;
}

function decodeValue(
  context: DecodeContext,
  end: number,
  depth: number,
): AmqpFieldValue {
  const tag = readUInt8(context, end);
  switch (tag) {
    case 0x53:
      return { type: "longstr", value: readLongBytes(context, end) };
    case 0x78:
      return { type: "binary", value: readLongBytes(context, end) };
    case 0x74:
      return { type: "bool", value: readUInt8(context, end) !== 0 };
    case 0x62:
      return { type: "byte", value: readInt8(context, end) };
    case 0x42:
      return { type: "unsignedByte", value: readUInt8(context, end) };
    case 0x73:
      return { type: "short", value: readInt16(context, end) };
    case 0x75:
      return { type: "unsignedShort", value: readUInt16(context, end) };
    case 0x49:
      return { type: "signedInt", value: readInt32(context, end) };
    case 0x69:
      return { type: "unsignedInt", value: readUInt32(context, end) };
    case 0x6c:
    case 0x4c:
      return { type: "long", value: readInt64(context, end) };
    case 0x54:
      return { type: "timestamp", value: readUInt64(context, end) };
    case 0x66:
      return { type: "float", value: readFloat(context, end) };
    case 0x64:
      return { type: "double", value: readDouble(context, end) };
    case 0x44:
      return {
        type: "decimal",
        scale: readUInt8(context, end),
        value: readInt32(context, end),
      };
    case 0x46: {
      const nestedEnd = readNestedEnd(context, end);
      return { type: "table", value: decodeEntries(context, nestedEnd, depth + 1) };
    }
    case 0x41: {
      const nestedEnd = readNestedEnd(context, end);
      ensureDepth(depth + 1, context.limits);
      const values: AmqpFieldValue[] = [];
      while (context.offset < nestedEnd) {
        countEntry(context);
        values.push(decodeValue(context, nestedEnd, depth + 1));
      }
      return { type: "array", value: values };
    }
    case 0x56:
      return { type: "void" };
    default:
      throw new AmqpProtocolError("Unknown AMQP field table type tag " + String(tag));
  }
}

function readLongBytes(context: DecodeContext, end: number): Buffer {
  const length = readUInt32(context, end);
  return Buffer.from(readBytes(context, end, length));
}

function readNestedEnd(context: DecodeContext, end: number): number {
  const length = readUInt32(context, end);
  if (length > context.limits.maxBytes) {
    throw new AmqpProtocolError("Nested AMQP field value exceeds the configured byte limit");
  }
  const nestedEnd = context.offset + length;
  if (nestedEnd > end) {
    throw new AmqpProtocolError("Nested AMQP field value is truncated");
  }
  return nestedEnd;
}

function readBytes(context: DecodeContext, end: number, length: number): Buffer {
  requireAvailable(context, end, length);
  const bytes = context.buffer.subarray(context.offset, context.offset + length);
  context.offset += length;
  return bytes;
}

function readUInt8(context: DecodeContext, end: number): number {
  requireAvailable(context, end, 1);
  return context.buffer.readUInt8(context.offset++);
}

function readInt8(context: DecodeContext, end: number): number {
  requireAvailable(context, end, 1);
  return context.buffer.readInt8(context.offset++);
}

function readUInt16(context: DecodeContext, end: number): number {
  requireAvailable(context, end, 2);
  const value = context.buffer.readUInt16BE(context.offset);
  context.offset += 2;
  return value;
}

function readInt16(context: DecodeContext, end: number): number {
  requireAvailable(context, end, 2);
  const value = context.buffer.readInt16BE(context.offset);
  context.offset += 2;
  return value;
}

function readUInt32(context: DecodeContext, end: number): number {
  requireAvailable(context, end, 4);
  const value = context.buffer.readUInt32BE(context.offset);
  context.offset += 4;
  return value;
}

function readInt32(context: DecodeContext, end: number): number {
  requireAvailable(context, end, 4);
  const value = context.buffer.readInt32BE(context.offset);
  context.offset += 4;
  return value;
}

function readInt64(context: DecodeContext, end: number): bigint {
  requireAvailable(context, end, 8);
  const value = context.buffer.readBigInt64BE(context.offset);
  context.offset += 8;
  return value;
}

function readUInt64(context: DecodeContext, end: number): bigint {
  requireAvailable(context, end, 8);
  const value = context.buffer.readBigUInt64BE(context.offset);
  context.offset += 8;
  return value;
}

function readFloat(context: DecodeContext, end: number): number {
  requireAvailable(context, end, 4);
  const value = context.buffer.readFloatBE(context.offset);
  context.offset += 4;
  return value;
}

function readDouble(context: DecodeContext, end: number): number {
  requireAvailable(context, end, 8);
  const value = context.buffer.readDoubleBE(context.offset);
  context.offset += 8;
  return value;
}

function requireAvailable(context: DecodeContext, end: number, length: number): void {
  if (!Number.isSafeInteger(length) || length < 0 || context.offset + length > end) {
    throw new AmqpProtocolError("AMQP field table value is truncated");
  }
}

function getLimits(options: FieldTableCodecOptions): CodecLimits {
  const limits = {
    maxBytes: options.maxBytes ?? DEFAULT_FIELD_TABLE_MAX_BYTES,
    maxDepth: options.maxDepth ?? DEFAULT_FIELD_TABLE_MAX_DEPTH,
    maxEntries: options.maxEntries ?? DEFAULT_FIELD_TABLE_MAX_ENTRIES,
  };
  if (!Number.isSafeInteger(limits.maxBytes) || limits.maxBytes < 4) {
    throw new RangeError("maxBytes must be an integer of at least 4");
  }
  if (!Number.isSafeInteger(limits.maxDepth) || limits.maxDepth < 0) {
    throw new RangeError("maxDepth must be a non-negative integer");
  }
  if (!Number.isSafeInteger(limits.maxEntries) || limits.maxEntries < 0) {
    throw new RangeError("maxEntries must be a non-negative integer");
  }
  return limits;
}

function ensureDepth(depth: number, limits: CodecLimits): void {
  if (depth > limits.maxDepth) {
    throw new AmqpProtocolError("AMQP field table nesting exceeds the configured depth limit");
  }
}

function countEntry(context: EncodeContext | DecodeContext): void {
  context.entries += 1;
  if (context.entries > context.limits.maxEntries) {
    throw new AmqpProtocolError("AMQP field table exceeds the configured entry limit");
  }
}

function writeStringValue(
  writer: BufferWriter,
  tag: number,
  value: Uint8Array | string,
): void {
  const bytes = typeof value === "string" ? Buffer.from(value, "utf8") : value;
  if (bytes.byteLength > 0xffff_ffff) {
    throw new AmqpProtocolError("AMQP long string exceeds the 32-bit wire length");
  }
  writer.writeUInt8(tag);
  writer.writeUInt32BE(bytes.byteLength);
  writer.write(bytes);
}

function assertNever(value: never): never {
  throw new AmqpProtocolError("Unsupported AMQP field value " + String(value));
}

class BufferWriter {
  private readonly chunks: Uint8Array[] = [];
  private length = 0;

  constructor(private readonly maxBytes: number) {}

  // Keep a single chunk list for the entire table, including nested arrays.
  // Patch the length prefix in place and copy the payload only at toBuffer().
  beginContainer(): () => void {
    const prefix = Buffer.allocUnsafe(4);
    this.write(prefix);
    const start = this.length;
    return () => {
      const length = this.length - start;
      if (length > 0xffff_ffff) {
        throw new AmqpProtocolError("AMQP field table exceeds the 32-bit wire length");
      }
      prefix.writeUInt32BE(length);
    };
  }

  write(bytes: Uint8Array): void {
    this.ensureCapacity(bytes.byteLength);
    this.chunks.push(bytes);
    this.length += bytes.byteLength;
  }

  writeUInt8(value: number): void {
    this.writeInteger(value, 1, (buffer) => buffer.writeUInt8(value));
  }

  writeInt8(value: number): void {
    this.writeInteger(value, 1, (buffer) => buffer.writeInt8(value));
  }

  writeUInt16BE(value: number): void {
    this.writeInteger(value, 2, (buffer) => buffer.writeUInt16BE(value));
  }

  writeInt16BE(value: number): void {
    this.writeInteger(value, 2, (buffer) => buffer.writeInt16BE(value));
  }

  writeUInt32BE(value: number): void {
    this.writeInteger(value, 4, (buffer) => buffer.writeUInt32BE(value));
  }

  writeInt32BE(value: number): void {
    this.writeInteger(value, 4, (buffer) => buffer.writeInt32BE(value));
  }

  writeInt64BE(value: bigint): void {
    this.writeNumber(8, (buffer) => buffer.writeBigInt64BE(value));
  }

  writeUInt64BE(value: bigint): void {
    this.writeNumber(8, (buffer) => buffer.writeBigUInt64BE(value));
  }

  writeFloatBE(value: number): void {
    this.writeNumber(4, (buffer) => buffer.writeFloatBE(value));
  }

  writeDoubleBE(value: number): void {
    this.writeNumber(8, (buffer) => buffer.writeDoubleBE(value));
  }

  toBuffer(): Buffer {
    return Buffer.concat(this.chunks, this.length);
  }

  private writeInteger(value: number, size: number, write: (buffer: Buffer) => void): void {
    // Node's Buffer writers silently truncate fractions and coerce NaN to zero.
    if (!Number.isInteger(value)) {
      throw new AmqpProtocolError("AMQP integer field requires an integer");
    }
    this.writeNumber(size, write);
  }

  private writeNumber(size: number, write: (buffer: Buffer) => void): void {
    const buffer = Buffer.allocUnsafe(size);
    try {
      write(buffer);
    } catch {
      throw new AmqpProtocolError("AMQP field value is outside its wire range");
    }
    this.write(buffer);
  }

  private ensureCapacity(additionalBytes: number): void {
    if (this.length + additionalBytes > this.maxBytes) {
      throw new AmqpProtocolError("AMQP field table exceeds the configured byte limit");
    }
  }
}
