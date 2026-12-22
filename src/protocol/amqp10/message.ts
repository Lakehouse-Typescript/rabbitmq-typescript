import { Amqp10ProtocolError, decodeAmqp10ValuePrefix, encodeAmqp10Value, type Amqp10Value } from "./value.js";

export const AMQP10_MESSAGE_SECTION_DESCRIPTORS = Object.freeze({
  header: 0x70,
  "delivery-annotations": 0x71,
  "message-annotations": 0x72,
  properties: 0x73,
  "application-properties": 0x74,
  data: 0x75,
  sequence: 0x76,
  value: 0x77,
  footer: 0x78,
} satisfies Readonly<Record<string, number>>);

export type Amqp10MessageSectionName = keyof typeof AMQP10_MESSAGE_SECTION_DESCRIPTORS;

export interface Amqp10Message {
  readonly raw: Buffer;
  readonly header?: readonly Amqp10Value[];
  readonly deliveryAnnotations?: readonly (readonly [Amqp10Value, Amqp10Value])[];
  readonly annotations?: readonly (readonly [Amqp10Value, Amqp10Value])[];
  readonly properties?: readonly Amqp10Value[];
  readonly applicationProperties?: readonly (readonly [Amqp10Value, Amqp10Value])[];
  readonly bodySections: readonly Amqp10Value[];
  readonly encodedBody: Buffer;
  readonly bodySectionType?: "data" | "sequence" | "value";
  readonly footer?: readonly (readonly [Amqp10Value, Amqp10Value])[];
}

export function encodeAmqp10MessageSection(name: Amqp10MessageSectionName, value: Amqp10Value): Buffer {
  const descriptor = AMQP10_MESSAGE_SECTION_DESCRIPTORS[name];
  return encodeAmqp10Value({
    type: "described",
    descriptor: { type: "ulong", value: BigInt(descriptor) },
    value,
  });
}

export function encodeAmqp10Message(sections: readonly (readonly [Amqp10MessageSectionName, Amqp10Value])[]): Buffer {
  return Buffer.concat(sections.map(([name, value]) => encodeAmqp10MessageSection(name, value)));
}

export function setAmqp10MessageAnnotations(
  input: Uint8Array,
  annotations: readonly (readonly [Amqp10Value, Amqp10Value])[],
): Buffer {
  const bytes = Buffer.isBuffer(input) ? input : Buffer.from(input);
  decodeAmqp10Message(bytes);
  const sections: Array<{ readonly name: Amqp10MessageSectionName | undefined; readonly bytes: Buffer; readonly value?: Amqp10Value }> = [];
  let offset = 0;
  while (offset < bytes.byteLength) {
    const decoded = decodeAmqp10ValuePrefix(bytes.subarray(offset));
    if (decoded.value.type !== "described") {
      throw new Amqp10ProtocolError("AMQP 1.0 message sections must be described values");
    }
    const descriptor = decoded.value.descriptor.type === "ulong"
      ? BigInt(decoded.value.descriptor.value)
      : undefined;
    const name = descriptor === undefined ? undefined : messageSectionName(descriptor);
    sections.push({
      name,
      bytes: Buffer.from(bytes.subarray(offset, offset + decoded.bytesRead)),
      value: decoded.value.value,
    });
    offset += decoded.bytesRead;
  }

  const existingIndex = sections.findIndex((section) => section.name === "message-annotations");
  const existingValue = existingIndex < 0 ? undefined : sections[existingIndex]?.value;
  const existingEntries = existingValue?.type === "map" ? existingValue.value : [];
  if (annotations.every(([key, value]) => existingEntries.some(([existingKey, existingValue]) => (
    sameAnnotationKey(existingKey, key) && encodeAmqp10Value(existingValue).equals(encodeAmqp10Value(value))
  )))) return Buffer.from(bytes);
  const mergedEntries = [
    ...existingEntries.filter(([key]) => !annotations.some(([replacementKey]) => sameAnnotationKey(key, replacementKey))),
    ...annotations,
  ];
  const encodedAnnotations = encodeAmqp10MessageSection("message-annotations", { type: "map", value: mergedEntries });
  if (existingIndex >= 0) {
    sections[existingIndex] = { name: "message-annotations", bytes: encodedAnnotations };
  } else {
    const insertIndex = sections.findIndex((section) => section.name !== undefined && sectionRank(section.name) >= 3);
    sections.splice(insertIndex < 0 ? sections.length : insertIndex, 0, {
      name: "message-annotations",
      bytes: encodedAnnotations,
    });
  }
  return Buffer.concat(sections.map((section) => section.bytes));
}

export function decodeAmqp10Message(input: Uint8Array): Amqp10Message {
  const bytes = Buffer.isBuffer(input) ? input : Buffer.from(input);
  const result: {
    raw: Buffer;
    header?: readonly Amqp10Value[];
    deliveryAnnotations?: readonly (readonly [Amqp10Value, Amqp10Value])[];
    annotations?: readonly (readonly [Amqp10Value, Amqp10Value])[];
    properties?: readonly Amqp10Value[];
    applicationProperties?: readonly (readonly [Amqp10Value, Amqp10Value])[];
    bodySections: Amqp10Value[];
    encodedBody: Buffer;
    bodySectionType?: "data" | "sequence" | "value";
    footer?: readonly (readonly [Amqp10Value, Amqp10Value])[];
  } = { raw: Buffer.from(bytes), bodySections: [], encodedBody: Buffer.alloc(0) };
  let offset = 0;
  let previousRank = -1;
  let bodyType: "data" | "sequence" | "value" | undefined;
  const seen = new Set<Amqp10MessageSectionName>();

  while (offset < bytes.byteLength) {
    const decoded = decodeAmqp10ValuePrefix(bytes.subarray(offset));
    const sectionStart = offset;
    if (decoded.value.type !== "described") {
      throw new Amqp10ProtocolError("AMQP 1.0 message sections must be described values");
    }
    const descriptor = decoded.value.descriptor.type === "ulong"
      ? decoded.value.descriptor.value
      : undefined;
    const name = descriptor === undefined
      ? undefined
      : (Object.keys(AMQP10_MESSAGE_SECTION_DESCRIPTORS) as Amqp10MessageSectionName[])
        .find((candidate) => BigInt(AMQP10_MESSAGE_SECTION_DESCRIPTORS[candidate]) === descriptor);
    if (name === undefined) {
      offset += decoded.bytesRead;
      continue;
    }

    const rank = sectionRank(name);
    if (rank < previousRank) {
      throw new Amqp10ProtocolError("AMQP 1.0 message sections are out of order");
    }
    previousRank = rank;
    const repeatsAllowed = name === "data" || name === "sequence";
    if (seen.has(name) && !repeatsAllowed) {
      throw new Amqp10ProtocolError("AMQP 1.0 message section is repeated");
    }
    seen.add(name);

    if (name === "data" || name === "sequence" || name === "value") {
      if (bodyType !== undefined && bodyType !== name) {
        throw new Amqp10ProtocolError("AMQP 1.0 message body section types cannot be mixed");
      }
      bodyType = name;
      result.bodySectionType = name;
      if (name === "data" && decoded.value.value.type !== "binary") {
        throw new Amqp10ProtocolError("AMQP 1.0 data section must contain a binary value");
      }
      if (name === "sequence" && decoded.value.value.type !== "list") {
        throw new Amqp10ProtocolError("AMQP 1.0 sequence section must contain a list value");
      }
      result.bodySections.push(decoded.value.value);
      result.encodedBody = Buffer.concat([
        result.encodedBody,
        bytes.subarray(sectionStart, sectionStart + decoded.bytesRead),
      ]);
    } else if (name === "header" || name === "properties") {
      if (decoded.value.value.type !== "list") {
        throw new Amqp10ProtocolError("AMQP 1.0 " + name + " section must contain a list");
      }
      if (name === "header") result.header = decoded.value.value.value;
      else result.properties = decoded.value.value.value;
    } else {
      if (decoded.value.value.type !== "map") {
        throw new Amqp10ProtocolError("AMQP 1.0 " + name + " section must contain a map");
      }
      const entries = decoded.value.value.value;
      if (name === "delivery-annotations") result.deliveryAnnotations = entries;
      else if (name === "message-annotations") result.annotations = entries;
      else if (name === "application-properties") result.applicationProperties = entries;
      else result.footer = entries;
    }
    offset += decoded.bytesRead;
  }
  return result;
}

function sectionRank(name: Amqp10MessageSectionName): number {
  switch (name) {
    case "header": return 0;
    case "delivery-annotations": return 1;
    case "message-annotations": return 2;
    case "properties": return 3;
    case "application-properties": return 4;
    case "data":
    case "sequence":
    case "value": return 5;
    case "footer": return 6;
  }
}


function messageSectionName(descriptor: bigint): Amqp10MessageSectionName | undefined {
  return (Object.keys(AMQP10_MESSAGE_SECTION_DESCRIPTORS) as Amqp10MessageSectionName[])
    .find((candidate) => BigInt(AMQP10_MESSAGE_SECTION_DESCRIPTORS[candidate]) === descriptor);
}

function sameAnnotationKey(left: Amqp10Value, right: Amqp10Value): boolean {
  return left.type === right.type
    && (left.type === "string" || left.type === "symbol")
    && (right.type === "string" || right.type === "symbol")
    && left.value === right.value;
}
