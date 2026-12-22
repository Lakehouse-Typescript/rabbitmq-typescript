import { Amqp10ProtocolError } from "./value.js";

export const AMQP10_FRAME_HEADER_SIZE = 8;
export const AMQP10_MIN_FRAME_SIZE = 512;
export const AMQP10_FRAME_TYPE_AMQP = 0;
export const AMQP10_FRAME_TYPE_SASL = 1;
export const AMQP10_PROTOCOL_HEADER_SIZE = 8;

export interface Amqp10Frame {
  readonly type: typeof AMQP10_FRAME_TYPE_AMQP | typeof AMQP10_FRAME_TYPE_SASL;
  readonly channel: number;
  readonly payload: Buffer;
  readonly extendedHeader?: Uint8Array;
}

export interface Amqp10FrameCodecOptions {
  readonly maxFrameSize?: number;
}

export interface Amqp10ProtocolHeader {
  readonly protocolId: number;
  readonly major: number;
  readonly minor: number;
  readonly revision: number;
}

export const AMQP10_AMQP_HEADER: Amqp10ProtocolHeader = Object.freeze({
  protocolId: 0,
  major: 1,
  minor: 0,
  revision: 0,
});

export const AMQP10_SASL_HEADER: Amqp10ProtocolHeader = Object.freeze({
  protocolId: 3,
  major: 1,
  minor: 0,
  revision: 0,
});

export function encodeAmqp10ProtocolHeader(header: Amqp10ProtocolHeader): Buffer {
  validateProtocolHeader(header);
  return Buffer.from([
    0x41, 0x4d, 0x51, 0x50,
    header.protocolId,
    header.major,
    header.minor,
    header.revision,
  ]);
}

export function decodeAmqp10ProtocolHeader(input: Uint8Array): Amqp10ProtocolHeader {
  if (input.byteLength !== AMQP10_PROTOCOL_HEADER_SIZE) {
    throw new Amqp10ProtocolError("AMQP 1.0 protocol header must contain exactly 8 bytes");
  }
  const bytes = Buffer.from(input);
  if (bytes[0] !== 0x41 || bytes[1] !== 0x4d || bytes[2] !== 0x51 || bytes[3] !== 0x50) {
    throw new Amqp10ProtocolError("Invalid AMQP 1.0 protocol header signature");
  }
  return {
    protocolId: bytes[4]!,
    major: bytes[5]!,
    minor: bytes[6]!,
    revision: bytes[7]!,
  };
}

export function isAmqp10SaslProtocolHeader(input: Uint8Array): boolean {
  return matchesProtocolHeader(input, 3, 1, 0, 0);
}

export function isAmqp10ProtocolHeader(input: Uint8Array): boolean {
  return matchesProtocolHeader(input, 0, 1, 0, 0);
}

export function encodeAmqp10Frame(frame: Amqp10Frame, options: Amqp10FrameCodecOptions = {}): Buffer {
  validateFrameType(frame.type);
  validateChannel(frame.channel);
  validateMaxFrameSize(options.maxFrameSize);
  const payload = Buffer.from(frame.payload);
  const extendedHeader = Buffer.from(frame.extendedHeader ?? []);
  if (extendedHeader.byteLength % 4 !== 0) {
    throw new RangeError("AMQP 1.0 extended frame headers must be a multiple of 4 bytes");
  }
  const dataOffset = 2 + extendedHeader.byteLength / 4;
  if (dataOffset > 0xff) {
    throw new RangeError("AMQP 1.0 extended frame header is too large");
  }
  const frameSize = AMQP10_FRAME_HEADER_SIZE + extendedHeader.byteLength + payload.byteLength;
  validateFrameSize(frameSize, options.maxFrameSize ?? 0);
  const output = Buffer.allocUnsafe(frameSize);
  output.writeUInt32BE(frameSize, 0);
  output.writeUInt8(dataOffset, 4);
  output.writeUInt8(frame.type, 5);
  output.writeUInt16BE(frame.channel, 6);
  extendedHeader.copy(output, AMQP10_FRAME_HEADER_SIZE);
  payload.copy(output, AMQP10_FRAME_HEADER_SIZE + extendedHeader.byteLength);
  return output;
}

export function decodeAmqp10Frame(input: Uint8Array, options: Amqp10FrameCodecOptions = {}): Amqp10Frame {
  validateMaxFrameSize(options.maxFrameSize);
  const bytes = Buffer.from(input);
  const decoded = parseFrame(bytes, 0, options.maxFrameSize ?? 0);
  if (decoded === undefined) throw new Amqp10ProtocolError("Incomplete AMQP 1.0 frame");
  if (decoded.bytesRead !== bytes.byteLength) throw new Amqp10ProtocolError("Trailing bytes after AMQP 1.0 frame");
  return decoded.frame;
}

export class Amqp10FrameDecoder {
  private pending = Buffer.alloc(0);
  private failed = false;
  private finished = false;
  private maxFrameSize: number;

  constructor(options: Amqp10FrameCodecOptions = {}) {
    validateMaxFrameSize(options.maxFrameSize);
    this.maxFrameSize = options.maxFrameSize ?? 0;
  }

  setMaxFrameSize(maxFrameSize: number): void {
    validateMaxFrameSize(maxFrameSize);
    this.maxFrameSize = maxFrameSize;
  }

  push(chunk: Uint8Array): Amqp10Frame[] {
    if (this.failed) throw new Amqp10ProtocolError("AMQP 1.0 frame decoder is in a failed state");
    if (this.finished) throw new Amqp10ProtocolError("AMQP 1.0 frame decoder has already finished");
    if (chunk.byteLength === 0) return [];
    const bytes = this.pending.byteLength === 0
      ? Buffer.from(chunk)
      : Buffer.concat([this.pending, Buffer.from(chunk)]);
    const frames: Amqp10Frame[] = [];
    let offset = 0;
    try {
      while (offset < bytes.byteLength) {
        const decoded = parseFrame(bytes, offset, this.maxFrameSize);
        if (decoded === undefined) break;
        frames.push(decoded.frame);
        offset += decoded.bytesRead;
      }
    } catch (error) {
      this.failed = true;
      this.pending = Buffer.alloc(0);
      throw error;
    }
    this.pending = Buffer.from(bytes.subarray(offset));
    return frames;
  }

  finish(): void {
    if (this.failed) throw new Amqp10ProtocolError("AMQP 1.0 frame decoder is in a failed state");
    if (this.pending.byteLength !== 0) {
      this.failed = true;
      this.pending = Buffer.alloc(0);
      throw new Amqp10ProtocolError("Connection ended with an incomplete AMQP 1.0 frame");
    }
    this.finished = true;
  }
}

interface ParsedFrame {
  readonly frame: Amqp10Frame;
  readonly bytesRead: number;
}

function parseFrame(bytes: Buffer, offset: number, maxFrameSize: number): ParsedFrame | undefined {
  const available = bytes.byteLength - offset;
  if (available < AMQP10_FRAME_HEADER_SIZE) return undefined;
  const size = bytes.readUInt32BE(offset);
  const dataOffset = bytes.readUInt8(offset + 4);
  const type = bytes.readUInt8(offset + 5);
  const channel = bytes.readUInt16BE(offset + 6);
  if (size < AMQP10_FRAME_HEADER_SIZE) {
    throw new Amqp10ProtocolError("AMQP 1.0 frame size is smaller than the 8-byte frame header");
  }
  validateFrameSize(size, maxFrameSize);
  if (dataOffset < 2) {
    throw new Amqp10ProtocolError("AMQP 1.0 frame data offset must be at least 2");
  }
  const headerSize = dataOffset * 4;
  if (headerSize > size) {
    throw new Amqp10ProtocolError("AMQP 1.0 frame data offset exceeds frame size");
  }
  validateFrameType(type);
  if (available < size) return undefined;
  return {
    frame: {
      type,
      channel,
      extendedHeader: Buffer.from(bytes.subarray(offset + AMQP10_FRAME_HEADER_SIZE, offset + headerSize)),
      payload: Buffer.from(bytes.subarray(offset + headerSize, offset + size)),
    },
    bytesRead: size,
  };
}

function matchesProtocolHeader(input: Uint8Array, protocolId: number, major: number, minor: number, revision: number): boolean {
  if (input.byteLength !== AMQP10_PROTOCOL_HEADER_SIZE) return false;
  return input[0] === 0x41
    && input[1] === 0x4d
    && input[2] === 0x51
    && input[3] === 0x50
    && input[4] === protocolId
    && input[5] === major
    && input[6] === minor
    && input[7] === revision;
}

function validateProtocolHeader(header: Amqp10ProtocolHeader): void {
  for (const value of [header.protocolId, header.major, header.minor, header.revision]) {
    if (!Number.isInteger(value) || value < 0 || value > 0xff) {
      throw new RangeError("AMQP 1.0 protocol header fields must be bytes");
    }
  }
}

function validateFrameType(type: number): asserts type is 0 | 1 {
  if (type !== AMQP10_FRAME_TYPE_AMQP && type !== AMQP10_FRAME_TYPE_SASL) {
    throw new Amqp10ProtocolError("Unknown AMQP 1.0 frame type " + String(type));
  }
}

function validateChannel(channel: number): void {
  if (!Number.isInteger(channel) || channel < 0 || channel > 0xffff) {
    throw new RangeError("AMQP 1.0 channel must be an integer from 0 through 65535");
  }
}

function validateMaxFrameSize(maxFrameSize: number | undefined): void {
  if (maxFrameSize === undefined || maxFrameSize === 0) return;
  if (!Number.isSafeInteger(maxFrameSize) || maxFrameSize < AMQP10_FRAME_HEADER_SIZE || maxFrameSize > 0xffff_ffff) {
    throw new RangeError("maxFrameSize must be 0 or an integer from 8 through 4294967295");
  }
}

function validateFrameSize(frameSize: number, maxFrameSize: number): void {
  if (maxFrameSize !== 0 && frameSize > maxFrameSize) {
    throw new Amqp10ProtocolError(
      "AMQP 1.0 frame size " + String(frameSize) + " exceeds configured maximum " + String(maxFrameSize),
    );
  }
}
