import { Amqp10ProtocolError, decodeAmqp10ValuePrefix, encodeAmqp10Value, type Amqp10Value } from "./value.js";

export const AMQP10_PERFORMATIVE_DESCRIPTORS = Object.freeze({
  open: 0x10,
  begin: 0x11,
  attach: 0x12,
  flow: 0x13,
  transfer: 0x14,
  disposition: 0x15,
  detach: 0x16,
  end: 0x17,
  close: 0x18,
  "sasl-mechanisms": 0x40,
  "sasl-init": 0x41,
  "sasl-challenge": 0x42,
  "sasl-response": 0x43,
  "sasl-outcome": 0x44,
} satisfies Readonly<Record<string, number>>);

export type Amqp10PerformativeName = keyof typeof AMQP10_PERFORMATIVE_DESCRIPTORS;

export interface Amqp10Performative {
  readonly name: Amqp10PerformativeName | null;
  readonly descriptor: Amqp10Value;
  readonly fields: readonly Amqp10Value[];
  readonly payload: Buffer;
}

export function encodeAmqp10Performative(
  name: Amqp10PerformativeName,
  fields: readonly Amqp10Value[],
  payload: Uint8Array = Buffer.alloc(0),
): Buffer {
  const descriptor = AMQP10_PERFORMATIVE_DESCRIPTORS[name];
  if (descriptor === undefined) throw new TypeError("Unknown AMQP 1.0 performative " + String(name));
  const value: Amqp10Value = {
    type: "described",
    descriptor: { type: "ulong", value: BigInt(descriptor) },
    value: { type: "list", value: fields },
  };
  return Buffer.concat([encodeAmqp10Value(value), Buffer.from(payload)]);
}

export function decodeAmqp10Performative(input: Uint8Array): Amqp10Performative {
  const bytes = Buffer.isBuffer(input) ? input : Buffer.from(input);
  const decoded = decodeAmqp10ValuePrefix(bytes);
  if (decoded.value.type !== "described") {
    throw new Amqp10ProtocolError("AMQP 1.0 frame payload must begin with a described performative");
  }
  if (decoded.value.value.type !== "list") {
    throw new Amqp10ProtocolError("AMQP 1.0 performative value must be a list");
  }
  const descriptorNumber = decoded.value.descriptor.type === "ulong"
    ? decoded.value.descriptor.value
    : undefined;
  const name = descriptorNumber === undefined
    ? null
    : (Object.keys(AMQP10_PERFORMATIVE_DESCRIPTORS) as Amqp10PerformativeName[])
      .find((candidate) => BigInt(AMQP10_PERFORMATIVE_DESCRIPTORS[candidate]) === descriptorNumber) ?? null;
  return {
    name,
    descriptor: decoded.value.descriptor,
    fields: decoded.value.value.value,
    payload: Buffer.from(bytes.subarray(decoded.bytesRead)),
  };
}
