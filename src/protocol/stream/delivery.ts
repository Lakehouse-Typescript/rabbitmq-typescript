import { RabbitMqStreamProtocolError } from "./frame.js";
import { encodeRabbitMqStreamFrame, type RabbitMqStreamFrame } from "./frame.js";
import { RabbitMqStreamWriter } from "./value.js";

export interface RabbitMqStreamDelivery {
  readonly subscriptionId: number;
  readonly offset: bigint;
  readonly timestampMs: bigint;
  readonly message: Uint8Array;
}

export function encodeRabbitMqStreamDeliveryFrame(delivery: RabbitMqStreamDelivery): RabbitMqStreamFrame {
  validateSubscriptionId(delivery.subscriptionId);
  validateUnsigned64(delivery.offset, "offset");
  validateSigned64(delivery.timestampMs, "timestamp");
  if (delivery.message.byteLength > 0x7fff_ffff) {
    throw new RangeError("RabbitMQ Stream delivery message exceeds the 31-bit entry length limit");
  }
  const message = Buffer.from(delivery.message);
  const entry = Buffer.allocUnsafe(5 + message.byteLength);
  entry.writeUInt8(0, 0);
  entry.writeUInt32BE(message.byteLength, 1);
  message.copy(entry, 5);
  const chunk = new RabbitMqStreamWriter()
    .writeInt8(0x51)
    .writeInt8(0)
    .writeUint16(1)
    .writeUint32(1)
    .writeInt64(delivery.timestampMs)
    .writeUint64(0n)
    .writeUint64(delivery.offset)
    .writeUint32(crc32(entry))
    .writeUint32(entry.byteLength)
    .writeUint32(0)
    .writeUint8(0)
    .writeUint8(0)
    .writeUint16(0)
    .toBuffer();
  return {
    key: 0x0008,
    version: 1,
    payload: Buffer.concat([Buffer.from([delivery.subscriptionId]), chunk, entry]),
  };
}

export function encodeRabbitMqStreamDelivery(
  delivery: RabbitMqStreamDelivery,
  maxFrameSize?: number,
): Buffer {
  return encodeRabbitMqStreamFrame(encodeRabbitMqStreamDeliveryFrame(delivery), {
    ...(maxFrameSize === undefined ? {} : { maxFrameSize }),
  });
}

function crc32(input: Uint8Array): number {
  let crc = 0xffff_ffff;
  for (const byte of input) {
    crc ^= byte;
    for (let bit = 0; bit < 8; bit += 1) {
      crc = (crc >>> 1) ^ ((crc & 1) === 0 ? 0 : 0xedb8_8320);
    }
  }
  return (crc ^ 0xffff_ffff) >>> 0;
}

function validateSubscriptionId(value: number): void {
  if (!Number.isInteger(value) || value < 0 || value > 0xff) {
    throw new RabbitMqStreamProtocolError("RabbitMQ Stream subscription ID must be an unsigned 8-bit integer");
  }
}

function validateUnsigned64(value: bigint, name: string): void {
  if (value < 0n || value > (1n << 64n) - 1n) {
    throw new RabbitMqStreamProtocolError("RabbitMQ Stream " + name + " is outside the uint64 range");
  }
}

function validateSigned64(value: bigint, name: string): void {
  if (value < -(1n << 63n) || value > (1n << 63n) - 1n) {
    throw new RabbitMqStreamProtocolError("RabbitMQ Stream " + name + " is outside the int64 range");
  }
}
