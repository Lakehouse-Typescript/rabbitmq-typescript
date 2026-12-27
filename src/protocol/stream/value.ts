import { RabbitMqStreamProtocolError } from "./frame.js";

const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export const MAX_RABBITMQ_STREAM_ARRAY_ELEMENTS = 1_000_000;

export class RabbitMqStreamWriter {
  private readonly chunks: Buffer[] = [];
  private totalLength = 0;

  writeInt8(value: number): this {
    validateIntegerRange(value, -0x80, 0x7f, "int8");
    const chunk = Buffer.allocUnsafe(1);
    chunk.writeInt8(value, 0);
    return this.append(chunk);
  }

  writeUint8(value: number): this {
    validateIntegerRange(value, 0, 0xff, "uint8");
    const chunk = Buffer.allocUnsafe(1);
    chunk.writeUInt8(value, 0);
    return this.append(chunk);
  }

  writeInt16(value: number): this {
    validateIntegerRange(value, -0x8000, 0x7fff, "int16");
    const chunk = Buffer.allocUnsafe(2);
    chunk.writeInt16BE(value, 0);
    return this.append(chunk);
  }

  writeUint16(value: number): this {
    validateIntegerRange(value, 0, 0xffff, "uint16");
    const chunk = Buffer.allocUnsafe(2);
    chunk.writeUInt16BE(value, 0);
    return this.append(chunk);
  }

  writeInt32(value: number): this {
    validateIntegerRange(value, -0x8000_0000, 0x7fff_ffff, "int32");
    const chunk = Buffer.allocUnsafe(4);
    chunk.writeInt32BE(value, 0);
    return this.append(chunk);
  }

  writeUint32(value: number): this {
    validateIntegerRange(value, 0, 0xffff_ffff, "uint32");
    const chunk = Buffer.allocUnsafe(4);
    chunk.writeUInt32BE(value, 0);
    return this.append(chunk);
  }

  writeInt64(value: bigint): this {
    validateBigIntRange(value, -(1n << 63n), (1n << 63n) - 1n, "int64");
    const chunk = Buffer.allocUnsafe(8);
    chunk.writeBigInt64BE(value, 0);
    return this.append(chunk);
  }

  writeUint64(value: bigint): this {
    validateBigIntRange(value, 0n, (1n << 64n) - 1n, "uint64");
    const chunk = Buffer.allocUnsafe(8);
    chunk.writeBigUInt64BE(value, 0);
    return this.append(chunk);
  }

  writeBytes(value: Uint8Array | null): this {
    if (value === null) return this.writeInt32(-1);
    if (value.byteLength > 0x7fff_ffff) {
      throw new RangeError("RabbitMQ Stream bytes exceed the int32 length limit");
    }
    this.writeInt32(value.byteLength);
    return this.append(Buffer.from(value));
  }

  writeString(value: string | null): this {
    if (value === null) return this.writeInt16(-1);
    const bytes = Buffer.from(value, "utf8");
    if (bytes.byteLength > 0x7fff) {
      throw new RangeError("RabbitMQ Stream string exceeds the int16 UTF-8 length limit");
    }
    this.writeInt16(bytes.byteLength);
    return this.append(bytes);
  }

  writeArray<T>(values: readonly T[], writeValue: (writer: RabbitMqStreamWriter, value: T) => void): this {
    validateArrayLength(values.length);
    this.writeInt32(values.length);
    for (const value of values) writeValue(this, value);
    return this;
  }

  toBuffer(): Buffer {
    return Buffer.concat(this.chunks, this.totalLength);
  }

  private append(chunk: Buffer): this {
    this.chunks.push(chunk);
    this.totalLength += chunk.byteLength;
    return this;
  }
}

export class RabbitMqStreamReader {
  private offset = 0;
  private readonly bytes: Buffer;

  constructor(input: Uint8Array, private readonly maxArrayElements = MAX_RABBITMQ_STREAM_ARRAY_ELEMENTS) {
    this.bytes = Buffer.from(input);
    validateArrayLength(this.maxArrayElements);
  }

  get remaining(): number {
    return this.bytes.byteLength - this.offset;
  }

  readInt8(): number {
    const value = this.takeBytes(1).readInt8(0);
    return value;
  }

  readUint8(): number {
    const value = this.takeBytes(1).readUInt8(0);
    return value;
  }

  readInt16(): number {
    const value = this.takeBytes(2).readInt16BE(0);
    return value;
  }

  readUint16(): number {
    const value = this.takeBytes(2).readUInt16BE(0);
    return value;
  }

  readInt32(): number {
    const value = this.takeBytes(4).readInt32BE(0);
    return value;
  }

  readUint32(): number {
    const value = this.takeBytes(4).readUInt32BE(0);
    return value;
  }

  readInt64(): bigint {
    const value = this.takeBytes(8).readBigInt64BE(0);
    return value;
  }

  readUint64(): bigint {
    const value = this.takeBytes(8).readBigUInt64BE(0);
    return value;
  }

  readBytes(): Buffer | null {
    const length = this.readInt32();
    if (length === -1) return null;
    if (length < 0) {
      throw new RabbitMqStreamProtocolError("RabbitMQ Stream bytes length must be -1 or non-negative");
    }
    return Buffer.from(this.takeBytes(length));
  }

  readString(): string | null {
    const length = this.readInt16();
    if (length === -1) return null;
    if (length < 0) {
      throw new RabbitMqStreamProtocolError("RabbitMQ Stream string length must be -1 or non-negative");
    }
    try {
      return UTF8_DECODER.decode(this.takeBytes(length));
    } catch (error) {
      if (error instanceof RabbitMqStreamProtocolError) throw error;
      throw new RabbitMqStreamProtocolError("RabbitMQ Stream string contains invalid UTF-8");
    }
  }

  readArray<T>(readValue: (reader: RabbitMqStreamReader) => T): T[] {
    const length = this.readInt32();
    if (length < 0) {
      throw new RabbitMqStreamProtocolError("RabbitMQ Stream array length must be non-negative");
    }
    if (length > this.maxArrayElements) {
      throw new RabbitMqStreamProtocolError(
        "RabbitMQ Stream array length " + String(length) + " exceeds configured maximum " + String(this.maxArrayElements),
      );
    }
    const values: T[] = [];
    for (let index = 0; index < length; index += 1) values.push(readValue(this));
    return values;
  }

  expectEnd(): void {
    if (this.remaining !== 0) {
      throw new RabbitMqStreamProtocolError("Trailing bytes after RabbitMQ Stream values");
    }
  }

  private takeBytes(length: number): Buffer {
    if (!Number.isSafeInteger(length) || length < 0 || length > this.remaining) {
      throw new RabbitMqStreamProtocolError("RabbitMQ Stream frame ended before a value was complete");
    }
    const start = this.offset;
    this.offset += length;
    return this.bytes.subarray(start, this.offset);
  }
}

function validateIntegerRange(value: number, minimum: number, maximum: number, type: string): void {
  if (!Number.isInteger(value) || value < minimum || value > maximum) {
    throw new RangeError("RabbitMQ Stream " + type + " value is outside its allowed range");
  }
}

function validateBigIntRange(value: bigint, minimum: bigint, maximum: bigint, type: string): void {
  if (value < minimum || value > maximum) {
    throw new RangeError("RabbitMQ Stream " + type + " value is outside its allowed range");
  }
}

function validateArrayLength(length: number): void {
  if (!Number.isSafeInteger(length) || length < 0 || length > 0x7fff_ffff) {
    throw new RangeError("RabbitMQ Stream array length is outside its allowed range");
  }
}
