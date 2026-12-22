import { MqttProtocolError } from "../../error-definitions.js";

export const MQTT_MAX_REMAINING_LENGTH = 268_435_455;
export const DEFAULT_MQTT_MAX_PACKET_SIZE = 16 * 1024 * 1024;

const MAX_PACKET_SIZE = MQTT_MAX_REMAINING_LENGTH + 5;
const utf8Decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

export enum MqttControlPacketType {
  Connect = 1,
  Connack = 2,
  Publish = 3,
  Puback = 4,
  Pubrec = 5,
  Pubrel = 6,
  Pubcomp = 7,
  Subscribe = 8,
  Suback = 9,
  Unsubscribe = 10,
  Unsuback = 11,
  Pingreq = 12,
  Pingresp = 13,
  Disconnect = 14,
  Auth = 15,
}

export interface MqttPacket {
  readonly type: MqttControlPacketType;
  readonly flags: number;
  readonly body: Buffer;
}

export interface MqttPacketCodecOptions {
  readonly maxPacketSize?: number;
}

export interface MqttVariableByteInteger {
  readonly value: number;
  readonly bytesRead: number;
}

export { MqttProtocolError } from "../../error-definitions.js";

export function encodeMqttVariableByteInteger(value: number): Buffer {
  validateMqttVariableByteInteger(value);
  const bytes: number[] = [];
  let remaining = value;
  do {
    let encoded = remaining % 128;
    remaining = Math.floor(remaining / 128);
    if (remaining > 0) encoded |= 0x80;
    bytes.push(encoded);
  } while (remaining > 0);
  return Buffer.from(bytes);
}

export function decodeMqttVariableByteInteger(
  input: Uint8Array,
  offset = 0,
): MqttVariableByteInteger | undefined {
  validateOffset(input.byteLength, offset);
  let value = 0;
  let multiplier = 1;
  const bytes = Buffer.isBuffer(input) ? input : Buffer.from(input);
  for (let index = 0; index < 4; index += 1) {
    const position = offset + index;
    if (position >= bytes.byteLength) return undefined;
    const encoded = bytes.readUInt8(position);
    value += (encoded & 0x7f) * multiplier;
    if ((encoded & 0x80) === 0) {
      const bytesRead = index + 1;
      if (bytesRead !== mqttVariableByteIntegerLength(value)) {
        throw new MqttProtocolError("MQTT variable byte integer does not use its minimum encoding length");
      }
      return { value, bytesRead };
    }
    if (index === 3) {
      throw new MqttProtocolError("MQTT variable byte integer exceeds four bytes");
    }
    multiplier *= 128;
  }
  throw new MqttProtocolError("Invalid MQTT variable byte integer");
}

export function encodeMqttPacket(
  type: MqttControlPacketType,
  flags: number,
  body: Uint8Array,
  options: MqttPacketCodecOptions = {},
): Buffer {
  validatePacketType(type);
  validatePacketFlags(type, flags);
  const payload = Buffer.isBuffer(body) ? body : Buffer.from(body);
  if (payload.byteLength > MQTT_MAX_REMAINING_LENGTH) {
    throw new RangeError("MQTT packet body exceeds the maximum remaining length");
  }
  const remainingLength = encodeMqttVariableByteInteger(payload.byteLength);
  const packetSize = 1 + remainingLength.byteLength + payload.byteLength;
  validateMaximumPacketSize(options.maxPacketSize);
  validatePacketSize(packetSize, options.maxPacketSize ?? DEFAULT_MQTT_MAX_PACKET_SIZE);
  const packet = Buffer.allocUnsafe(packetSize);
  packet.writeUInt8((type << 4) | flags, 0);
  remainingLength.copy(packet, 1);
  payload.copy(packet, 1 + remainingLength.byteLength);
  return packet;
}

export function decodeMqttPacket(
  input: Uint8Array,
  options: MqttPacketCodecOptions = {},
): MqttPacket {
  const decoder = new MqttPacketDecoder(options);
  const packets = decoder.push(input);
  decoder.finish();
  if (packets.length !== 1) {
    throw new MqttProtocolError(
      packets.length === 0 ? "Incomplete MQTT packet" : "Input contains more than one MQTT packet",
    );
  }
  return packets[0]!;
}

export class MqttPacketDecoder {
  private pending = Buffer.alloc(0);
  private failed = false;
  private finished = false;
  private maxPacketSize: number;

  constructor(options: MqttPacketCodecOptions = {}) {
    validateMaximumPacketSize(options.maxPacketSize);
    this.maxPacketSize = options.maxPacketSize ?? DEFAULT_MQTT_MAX_PACKET_SIZE;
  }

  push(chunk: Uint8Array): MqttPacket[] {
    this.assertWritable();
    if (chunk.byteLength === 0) return [];

    this.append(chunk);
    const packets: MqttPacket[] = [];
    let offset = 0;
    try {
      while (offset < this.pending.byteLength) {
        const parsed = parseMqttPacket(this.pending, offset, this.maxPacketSize);
        if (parsed === undefined) break;
        packets.push(parsed.packet);
        offset += parsed.bytesRead;
      }
    } catch (error) {
      this.fail();
      throw error;
    }
    this.pending = Buffer.from(this.pending.subarray(offset));
    return packets;
  }

  pushNext(chunk?: Uint8Array): MqttPacket | undefined {
    this.assertWritable();
    if (chunk !== undefined) this.append(chunk);
    if (this.pending.byteLength === 0) return undefined;
    try {
      const parsed = parseMqttPacket(this.pending, 0, this.maxPacketSize);
      if (parsed === undefined) return undefined;
      this.pending = Buffer.from(this.pending.subarray(parsed.bytesRead));
      return parsed.packet;
    } catch (error) {
      this.fail();
      throw error;
    }
  }

  setMaxPacketSize(maxPacketSize: number): void {
    this.assertWritable();
    validateMaximumPacketSize(maxPacketSize);
    this.maxPacketSize = maxPacketSize;
  }

  finish(): void {
    if (this.failed) {
      throw new MqttProtocolError("MQTT packet decoder is in a failed state");
    }
    if (this.pending.byteLength > 0) {
      this.fail();
      throw new MqttProtocolError("Connection ended with an incomplete MQTT packet");
    }
    this.finished = true;
  }

  private fail(): void {
    this.failed = true;
    this.pending = Buffer.alloc(0);
  }

  private append(chunk: Uint8Array): void {
    if (chunk.byteLength === 0) return;
    this.pending = this.pending.byteLength === 0
      ? Buffer.from(chunk)
      : Buffer.concat([this.pending, Buffer.from(chunk)]);
  }

  private assertWritable(): void {
    if (this.failed) {
      throw new MqttProtocolError("MQTT packet decoder is in a failed state");
    }
    if (this.finished) {
      throw new MqttProtocolError("MQTT packet decoder has already finished");
    }
  }
}

export class MqttPacketReader {
  private offset = 0;
  private readonly bytes: Buffer;

  constructor(input: Uint8Array) {
    this.bytes = Buffer.isBuffer(input) ? input : Buffer.from(input);
  }

  get remainingBytes(): number {
    return this.bytes.byteLength - this.offset;
  }

  readByte(): number {
    this.ensureAvailable(1);
    const value = this.bytes.readUInt8(this.offset);
    this.offset += 1;
    return value;
  }

  readUInt16(): number {
    this.ensureAvailable(2);
    const value = this.bytes.readUInt16BE(this.offset);
    this.offset += 2;
    return value;
  }

  readUInt32(): number {
    this.ensureAvailable(4);
    const value = this.bytes.readUInt32BE(this.offset);
    this.offset += 4;
    return value;
  }

  readVariableByteInteger(): number {
    const decoded = decodeMqttVariableByteInteger(this.bytes, this.offset);
    if (decoded === undefined) {
      throw new MqttProtocolError("MQTT variable byte integer is incomplete");
    }
    this.offset += decoded.bytesRead;
    return decoded.value;
  }

  readBytes(length: number): Buffer {
    validateLength(length, "MQTT byte field length");
    this.ensureAvailable(length);
    const value = Buffer.from(this.bytes.subarray(this.offset, this.offset + length));
    this.offset += length;
    return value;
  }

  readBinaryData(): Buffer {
    return this.readBytes(this.readUInt16());
  }

  readUtf8String(): string {
    const raw = this.readBinaryData();
    let value: string;
    try {
      value = utf8Decoder.decode(raw);
    } catch {
      throw new MqttProtocolError("MQTT UTF-8 string is not valid UTF-8");
    }
    if (!isValidMqttUtf8String(value)) {
      throw new MqttProtocolError("MQTT UTF-8 string contains a prohibited code point");
    }
    return value;
  }

  readRemaining(): Buffer {
    return this.readBytes(this.remainingBytes);
  }

  assertEnd(): void {
    if (this.remainingBytes !== 0) {
      throw new MqttProtocolError("Unexpected bytes remain in MQTT packet body");
    }
  }

  private ensureAvailable(length: number): void {
    if (length > this.remainingBytes) {
      throw new MqttProtocolError("MQTT packet body ended unexpectedly");
    }
  }
}

export class MqttPacketWriter {
  private readonly chunks: Buffer[] = [];
  private length = 0;

  writeByte(value: number): this {
    validateUnsignedInteger(value, 0xff, "MQTT byte");
    return this.writeRaw(Buffer.from([value]));
  }

  writeUInt16(value: number): this {
    validateUnsignedInteger(value, 0xffff, "MQTT two-byte integer");
    const bytes = Buffer.allocUnsafe(2);
    bytes.writeUInt16BE(value, 0);
    return this.writeRaw(bytes);
  }

  writeUInt32(value: number): this {
    validateUnsignedInteger(value, 0xffff_ffff, "MQTT four-byte integer");
    const bytes = Buffer.allocUnsafe(4);
    bytes.writeUInt32BE(value, 0);
    return this.writeRaw(bytes);
  }

  writeVariableByteInteger(value: number): this {
    return this.writeRaw(encodeMqttVariableByteInteger(value));
  }

  writeUtf8String(value: string): this {
    if (typeof value !== "string" || !isValidMqttUtf8String(value)) {
      throw new TypeError("MQTT UTF-8 string contains a prohibited code point");
    }
    return this.writeBinaryData(Buffer.from(value, "utf8"));
  }

  writeBinaryData(value: Uint8Array): this {
    const bytes = Buffer.isBuffer(value) ? value : Buffer.from(value);
    if (bytes.byteLength > 0xffff) {
      throw new RangeError("MQTT binary data exceeds 65535 bytes");
    }
    return this.writeUInt16(bytes.byteLength).writeRaw(bytes);
  }

  writeRaw(value: Uint8Array): this {
    const bytes = Buffer.from(value);
    this.chunks.push(bytes);
    this.length += bytes.byteLength;
    return this;
  }

  toBuffer(): Buffer {
    return Buffer.concat(this.chunks, this.length);
  }
}

export function encodeMqttUtf8String(value: string): Buffer {
  return new MqttPacketWriter().writeUtf8String(value).toBuffer();
}

interface ParsedMqttPacket {
  readonly packet: MqttPacket;
  readonly bytesRead: number;
}

function parseMqttPacket(
  bytes: Buffer,
  offset: number,
  maxPacketSize: number,
): ParsedMqttPacket | undefined {
  const available = bytes.byteLength - offset;
  if (available < 2) return undefined;

  const header = bytes.readUInt8(offset);
  const type = header >>> 4;
  const flags = header & 0x0f;
  validatePacketType(type);
  validatePacketFlags(type, flags);

  const decodedLength = decodeMqttVariableByteInteger(bytes, offset + 1);
  if (decodedLength === undefined) return undefined;
  const headerSize = 1 + decodedLength.bytesRead;
  const packetSize = headerSize + decodedLength.value;
  validatePacketSize(packetSize, maxPacketSize);
  if (available < packetSize) return undefined;

  return {
    packet: {
      type,
      flags,
      body: Buffer.from(bytes.subarray(offset + headerSize, offset + packetSize)),
    },
    bytesRead: packetSize,
  };
}

function validatePacketType(type: number): asserts type is MqttControlPacketType {
  if (!Number.isInteger(type) || type < MqttControlPacketType.Connect || type > MqttControlPacketType.Auth) {
    throw new MqttProtocolError("MQTT control packet type must be from 1 through 15");
  }
}

function validatePacketFlags(type: MqttControlPacketType, flags: number): void {
  if (!Number.isInteger(flags) || flags < 0 || flags > 0x0f) {
    throw new MqttProtocolError("MQTT control packet flags must be a four-bit integer");
  }
  if (type === MqttControlPacketType.Publish) {
    const qos = (flags >>> 1) & 0x03;
    if (qos === 3) {
      throw new MqttProtocolError("MQTT PUBLISH packet cannot use reserved QoS value 3");
    }
    return;
  }
  const expectedFlags = type === MqttControlPacketType.Pubrel
    || type === MqttControlPacketType.Subscribe
    || type === MqttControlPacketType.Unsubscribe
    ? 0x02
    : 0;
  if (flags !== expectedFlags) {
    throw new MqttProtocolError("MQTT control packet has invalid fixed-header flags");
  }
}

function validateMaximumPacketSize(maxPacketSize: number | undefined): void {
  if (
    maxPacketSize !== undefined
    && (!Number.isSafeInteger(maxPacketSize) || maxPacketSize < 2 || maxPacketSize > MAX_PACKET_SIZE)
  ) {
    throw new RangeError("maxPacketSize must be an integer from 2 through " + String(MAX_PACKET_SIZE));
  }
}

function validatePacketSize(packetSize: number, maximum: number): void {
  if (packetSize > maximum) {
    throw new MqttProtocolError(
      "MQTT packet size " + String(packetSize) + " exceeds configured maximum " + String(maximum),
    );
  }
}

function validateMqttVariableByteInteger(value: number): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > MQTT_MAX_REMAINING_LENGTH) {
    throw new RangeError("MQTT variable byte integer must be from 0 through " + String(MQTT_MAX_REMAINING_LENGTH));
  }
}

function mqttVariableByteIntegerLength(value: number): number {
  if (value < 128) return 1;
  if (value < 16_384) return 2;
  if (value < 2_097_152) return 3;
  return 4;
}

function validateOffset(length: number, offset: number): void {
  if (!Number.isSafeInteger(offset) || offset < 0 || offset > length) {
    throw new RangeError("MQTT byte offset is outside the input");
  }
}

function validateLength(length: number, name: string): void {
  if (!Number.isSafeInteger(length) || length < 0) {
    throw new RangeError(name + " must be a non-negative integer");
  }
}

function validateUnsignedInteger(value: number, maximum: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > maximum) {
    throw new RangeError(name + " must be an integer from 0 through " + String(maximum));
  }
}

function isValidMqttUtf8String(value: string): boolean {
  for (const character of value) {
    const codePoint = character.codePointAt(0)!;
    if (
      codePoint === 0
      || (codePoint >= 0xd800 && codePoint <= 0xdfff)
      || (codePoint >= 0xfdd0 && codePoint <= 0xfdef)
      || (codePoint & 0xffff) === 0xfffe
      || (codePoint & 0xffff) === 0xffff
    ) {
      return false;
    }
  }
  return true;
}
