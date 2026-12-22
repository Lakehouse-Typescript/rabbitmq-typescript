import { RabbitMqStreamProtocolError } from "../../error-definitions.js";
export { RabbitMqStreamProtocolError } from "../../error-definitions.js";

export const RABBITMQ_STREAM_FRAME_PREFIX_BYTES = 4;
export const RABBITMQ_STREAM_FRAME_HEADER_BYTES = 4;
export const RABBITMQ_STREAM_MIN_FRAME_SIZE = 4;
export const DEFAULT_RABBITMQ_STREAM_FRAME_MAX_BYTES = 1_048_576;

export interface RabbitMqStreamFrame {
  readonly key: number;
  readonly version: number;
  readonly payload: Buffer;
}

export interface RabbitMqStreamFrameCodecOptions {
  readonly maxFrameSize?: number;
}

export function encodeRabbitMqStreamFrame(
  frame: RabbitMqStreamFrame,
  options: RabbitMqStreamFrameCodecOptions = {},
): Buffer {
  validateFrameKey(frame.key);
  validateFrameVersion(frame.version);
  const maxFrameSize = validateMaxFrameSize(options.maxFrameSize);
  const payload = Buffer.from(frame.payload);
  const size = RABBITMQ_STREAM_FRAME_HEADER_BYTES + payload.byteLength;
  if (size > 0xffff_ffff) {
    throw new RangeError("RabbitMQ Stream frame exceeds the uint32 size limit");
  }
  validateFrameSize(size, maxFrameSize);
  const output = Buffer.allocUnsafe(RABBITMQ_STREAM_FRAME_PREFIX_BYTES + size);
  output.writeUInt32BE(size, 0);
  output.writeUInt16BE(frame.key, RABBITMQ_STREAM_FRAME_PREFIX_BYTES);
  output.writeUInt16BE(frame.version, RABBITMQ_STREAM_FRAME_PREFIX_BYTES + 2);
  payload.copy(output, RABBITMQ_STREAM_FRAME_PREFIX_BYTES + RABBITMQ_STREAM_FRAME_HEADER_BYTES);
  return output;
}

export function decodeRabbitMqStreamFrame(
  input: Uint8Array,
  options: RabbitMqStreamFrameCodecOptions = {},
): RabbitMqStreamFrame {
  const maxFrameSize = validateMaxFrameSize(options.maxFrameSize);
  const bytes = Buffer.from(input);
  const decoded = parseFrame(bytes, 0, maxFrameSize);
  if (decoded === undefined) {
    throw new RabbitMqStreamProtocolError("Incomplete RabbitMQ Stream frame");
  }
  if (decoded.bytesRead !== bytes.byteLength) {
    throw new RabbitMqStreamProtocolError("Trailing bytes after RabbitMQ Stream frame");
  }
  return decoded.frame;
}

export class RabbitMqStreamFrameDecoder {
  private pending = Buffer.alloc(0);
  private failed = false;
  private finished = false;
  private maxFrameSize: number;

  constructor(options: RabbitMqStreamFrameCodecOptions = {}) {
    this.maxFrameSize = validateMaxFrameSize(options.maxFrameSize);
  }

  setMaxFrameSize(maxFrameSize: number): void {
    this.maxFrameSize = validateMaxFrameSize(maxFrameSize);
  }

  push(chunk: Uint8Array): RabbitMqStreamFrame[] {
    if (this.failed) {
      throw new RabbitMqStreamProtocolError("RabbitMQ Stream frame decoder is in a failed state");
    }
    if (this.finished) {
      throw new RabbitMqStreamProtocolError("RabbitMQ Stream frame decoder has already finished");
    }
    if (chunk.byteLength === 0) return [];
    const bytes = this.pending.byteLength === 0
      ? Buffer.from(chunk)
      : Buffer.concat([this.pending, Buffer.from(chunk)]);
    const frames: RabbitMqStreamFrame[] = [];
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
    if (this.failed) {
      throw new RabbitMqStreamProtocolError("RabbitMQ Stream frame decoder is in a failed state");
    }
    if (this.pending.byteLength !== 0) {
      this.failed = true;
      this.pending = Buffer.alloc(0);
      throw new RabbitMqStreamProtocolError("Connection ended with an incomplete RabbitMQ Stream frame");
    }
    this.finished = true;
  }
}

interface ParsedFrame {
  readonly frame: RabbitMqStreamFrame;
  readonly bytesRead: number;
}

function parseFrame(bytes: Buffer, offset: number, maxFrameSize: number): ParsedFrame | undefined {
  const available = bytes.byteLength - offset;
  if (available < RABBITMQ_STREAM_FRAME_PREFIX_BYTES) return undefined;
  const size = bytes.readUInt32BE(offset);
  if (size < RABBITMQ_STREAM_MIN_FRAME_SIZE) {
    throw new RabbitMqStreamProtocolError(
      "RabbitMQ Stream frame size is smaller than the 4-byte key and version header",
    );
  }
  validateFrameSize(size, maxFrameSize);
  const frameSize = RABBITMQ_STREAM_FRAME_PREFIX_BYTES + size;
  if (available < frameSize) return undefined;
  const key = bytes.readUInt16BE(offset + RABBITMQ_STREAM_FRAME_PREFIX_BYTES);
  const version = bytes.readUInt16BE(offset + RABBITMQ_STREAM_FRAME_PREFIX_BYTES + 2);
  return {
    frame: {
      key,
      version,
      payload: Buffer.from(bytes.subarray(
        offset + RABBITMQ_STREAM_FRAME_PREFIX_BYTES + RABBITMQ_STREAM_FRAME_HEADER_BYTES,
        offset + frameSize,
      )),
    },
    bytesRead: frameSize,
  };
}

function validateFrameKey(key: number): void {
  if (!Number.isInteger(key) || key < 0 || key > 0xffff) {
    throw new RangeError("RabbitMQ Stream frame key must be an integer from 0 through 65535");
  }
}

function validateFrameVersion(version: number): void {
  if (!Number.isInteger(version) || version < 0 || version > 0xffff) {
    throw new RangeError("RabbitMQ Stream frame version must be an integer from 0 through 65535");
  }
}

function validateMaxFrameSize(maxFrameSize: number | undefined): number {
  if (maxFrameSize === undefined) return DEFAULT_RABBITMQ_STREAM_FRAME_MAX_BYTES;
  if (maxFrameSize === 0) return 0;
  if (!Number.isSafeInteger(maxFrameSize) || maxFrameSize < RABBITMQ_STREAM_MIN_FRAME_SIZE || maxFrameSize > 0xffff_ffff) {
    throw new RangeError("maxFrameSize must be 0 or an integer from 4 through 4294967295");
  }
  return maxFrameSize;
}

function validateFrameSize(size: number, maxFrameSize: number): void {
  if (maxFrameSize !== 0 && size > maxFrameSize) {
    throw new RabbitMqStreamProtocolError(
      "RabbitMQ Stream frame size " + String(size) + " exceeds configured maximum " + String(maxFrameSize),
    );
  }
}
