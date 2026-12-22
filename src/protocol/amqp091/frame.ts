import { AmqpProtocolError } from '../../error-definitions.js';
export enum FrameType {
  Method = 1,
  Header = 2,
  Body = 3,
  Heartbeat = 8,
}

export interface AmqpFrame {
  readonly type: FrameType;
  readonly channel: number;
  readonly payload: Buffer;
}

export interface FrameCodecOptions {
  readonly maxFrameSize?: number;
}

export const DEFAULT_MAX_FRAME_SIZE = 131_072;
export const AMQP_FRAME_END = 0xce;

const FRAME_HEADER_SIZE = 7;
const FRAME_TRAILER_SIZE = 1;
const MIN_FRAME_SIZE = FRAME_HEADER_SIZE + FRAME_TRAILER_SIZE;
const MAX_PAYLOAD_SIZE = 0xffff_ffff;
const KNOWN_FRAME_TYPES = new Set<number>([
  FrameType.Method,
  FrameType.Header,
  FrameType.Body,
  FrameType.Heartbeat,
]);

export { AmqpProtocolError } from '../../error-definitions.js';

export function encodeProtocolHeader(): Buffer {
  return Buffer.from([0x41, 0x4d, 0x51, 0x50, 0x00, 0x00, 0x09, 0x01]);
}

export function isAmqp091ProtocolHeader(input: Uint8Array): boolean {
  if (input.byteLength !== 8) {
    return false;
  }
  return input[0] === 0x41
    && input[1] === 0x4d
    && input[2] === 0x51
    && input[3] === 0x50
    && input[4] === 0x00
    && input[5] === 0x00
    && input[6] === 0x09
    && input[7] === 0x01;
}

export function encodeFrame(frame: AmqpFrame, options: FrameCodecOptions = {}): Buffer {
  validateFrameType(frame.type);
  validateChannel(frame.channel);
  const payload = Buffer.isBuffer(frame.payload) ? frame.payload : Buffer.from(frame.payload);
  const totalSize = payload.byteLength + MIN_FRAME_SIZE;
  validateMaximumFrameSize(options.maxFrameSize);
  validateFrameSize(totalSize, options.maxFrameSize ?? DEFAULT_MAX_FRAME_SIZE);
  validateHeartbeat(frame.type, frame.channel, payload.byteLength);

  const encoded = Buffer.allocUnsafe(totalSize);
  encoded.writeUInt8(frame.type, 0);
  encoded.writeUInt16BE(frame.channel, 1);
  encoded.writeUInt32BE(payload.byteLength, 3);
  payload.copy(encoded, FRAME_HEADER_SIZE);
  encoded.writeUInt8(AMQP_FRAME_END, totalSize - FRAME_TRAILER_SIZE);
  return encoded;
}

export function decodeFrame(input: Uint8Array, options: FrameCodecOptions = {}): AmqpFrame {
  validateMaximumFrameSize(options.maxFrameSize);
  const bytes = Buffer.isBuffer(input) ? input : Buffer.from(input);
  const decoded = parseFrame(bytes, 0, options.maxFrameSize ?? DEFAULT_MAX_FRAME_SIZE);
  if (decoded === undefined) {
    throw new AmqpProtocolError("Incomplete AMQP frame");
  }
  if (decoded.bytesRead !== bytes.byteLength) {
    throw new AmqpProtocolError("Trailing bytes after AMQP frame");
  }
  return decoded.frame;
}

export class FrameDecoder {
  private pending = Buffer.alloc(0);
  private failed = false;
  private finished = false;
  private maxFrameSize: number;

  constructor(options: FrameCodecOptions = {}) {
    validateMaximumFrameSize(options.maxFrameSize);
    this.maxFrameSize = options.maxFrameSize ?? DEFAULT_MAX_FRAME_SIZE;
  }

  setMaxFrameSize(maxFrameSize: number): void {
    validateMaximumFrameSize(maxFrameSize);
    this.maxFrameSize = maxFrameSize;
  }

  push(chunk: Uint8Array): AmqpFrame[] {
    if (this.failed) {
      throw new AmqpProtocolError("Frame decoder is in a failed state");
    }
    if (this.finished) {
      throw new AmqpProtocolError("Frame decoder has already finished");
    }
    if (chunk.byteLength === 0) {
      return [];
    }

    const bytes = this.pending.byteLength === 0
      ? Buffer.from(chunk)
      : Buffer.concat([this.pending, Buffer.from(chunk)]);
    const frames: AmqpFrame[] = [];
    let offset = 0;

    while (offset < bytes.byteLength) {
      let parsed: ParsedFrame | undefined;
      try {
        parsed = parseFrame(bytes, offset, this.maxFrameSize);
      } catch (error) {
        this.fail();
        throw error;
      }
      if (parsed === undefined) {
        break;
      }
      frames.push(parsed.frame);
      offset += parsed.bytesRead;
    }

    this.pending = Buffer.from(bytes.subarray(offset));
    return frames;
  }

  finish(): void {
    if (this.failed) {
      throw new AmqpProtocolError("Frame decoder is in a failed state");
    }
    if (this.pending.byteLength !== 0) {
      this.fail();
      throw new AmqpProtocolError("Connection ended with an incomplete AMQP frame");
    }
    this.finished = true;
  }

  private fail(): void {
    this.failed = true;
    this.pending = Buffer.alloc(0);
  }
}

interface ParsedFrame {
  readonly frame: AmqpFrame;
  readonly bytesRead: number;
}

function parseFrame(bytes: Buffer, offset: number, maxFrameSize: number): ParsedFrame | undefined {
  const available = bytes.byteLength - offset;
  if (available < FRAME_HEADER_SIZE) {
    return undefined;
  }

  const type = bytes.readUInt8(offset);
  validateFrameType(type);
  const channel = bytes.readUInt16BE(offset + 1);
  const payloadSize = bytes.readUInt32BE(offset + 3);
  const totalSize = payloadSize + MIN_FRAME_SIZE;
  validateFrameSize(totalSize, maxFrameSize);
  if (available < totalSize) {
    return undefined;
  }

  const trailerOffset = offset + FRAME_HEADER_SIZE + payloadSize;
  if (bytes.readUInt8(trailerOffset) !== AMQP_FRAME_END) {
    throw new AmqpProtocolError("Invalid AMQP frame end marker");
  }

  validateHeartbeat(type, channel, payloadSize);
  return {
    frame: {
      type,
      channel,
      payload: Buffer.from(bytes.subarray(offset + FRAME_HEADER_SIZE, trailerOffset)),
    },
    bytesRead: totalSize,
  };
}

function validateFrameType(type: number): asserts type is FrameType {
  if (!Number.isInteger(type) || !KNOWN_FRAME_TYPES.has(type)) {
    throw new AmqpProtocolError("Unknown AMQP frame type " + String(type));
  }
}

function validateChannel(channel: number): void {
  if (!Number.isInteger(channel) || channel < 0 || channel > 0xffff) {
    throw new AmqpProtocolError("AMQP channel must be an integer from 0 through 65535");
  }
}

function validateMaximumFrameSize(maxFrameSize: number | undefined): void {
  if (maxFrameSize === undefined || maxFrameSize === 0) {
    return;
  }
  if (!Number.isSafeInteger(maxFrameSize) || maxFrameSize < MIN_FRAME_SIZE || maxFrameSize > MAX_PAYLOAD_SIZE + MIN_FRAME_SIZE) {
    throw new RangeError(
      "maxFrameSize must be 0 or an integer from "
      + String(MIN_FRAME_SIZE)
      + " through "
      + String(MAX_PAYLOAD_SIZE + MIN_FRAME_SIZE),
    );
  }
}

function validateFrameSize(totalSize: number, maxFrameSize: number): void {
  if (maxFrameSize !== 0 && totalSize > maxFrameSize) {
    throw new AmqpProtocolError(
      "AMQP frame size "
      + String(totalSize)
      + " exceeds configured maximum "
      + String(maxFrameSize),
    );
  }
}

function validateHeartbeat(type: FrameType, channel: number, payloadSize: number): void {
  if (type === FrameType.Heartbeat && (channel !== 0 || payloadSize !== 0)) {
    throw new AmqpProtocolError("AMQP heartbeat frames require channel 0 and an empty payload");
  }
}
