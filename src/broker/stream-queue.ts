import type { StoredMessage } from "./persistence.js";
import type { RabbitMqRaftAppliedValue } from "./raft-cluster.js";
import { RabbitMqStreamQueueStateMachineError } from '../error-definitions.js';


const COMMAND_VERSION = 1;

export interface RabbitMqStreamQueueOptions {
  readonly initialOffset: bigint;
  readonly maxLengthBytes: bigint | undefined;
  readonly maxAgeMs: bigint | undefined;
  readonly maxSegmentSizeBytes: bigint;
  readonly initialClusterSize?: bigint;
}

export interface RabbitMqStreamEntry {
  readonly offset: bigint;
  readonly timestampMs: bigint;
  readonly segmentStartOffset: bigint;
  readonly messageSizeBytes?: bigint;
  readonly message: StoredMessage;
}

export interface RabbitMqStreamQueueSnapshot {
  readonly firstOffset: string;
  readonly nextOffset: string;
  readonly publisherSequences?: readonly {
    readonly reference: string;
    readonly publishingId: string;
  }[];
  readonly entries: readonly {
    readonly offset: string;
    readonly timestampMs: string;
    readonly segmentStartOffset?: string;
    readonly messageSizeBytes?: string;
    readonly message: StoredMessage;
  }[];
}

export type RabbitMqStreamOffsetSpec =
  | { readonly type: "first" }
  | { readonly type: "last" }
  | { readonly type: "next" }
  | { readonly type: "offset"; readonly value: bigint }
  | { readonly type: "timestamp"; readonly value: bigint };

export type RabbitMqStreamQueueCommand =
  | {
    readonly version: 1;
    readonly type: "append";
    readonly offset?: string;
    readonly timestampMs: string;
    readonly segmentStartOffset?: string;
    readonly publisher?: {
      readonly reference: string;
      readonly publishingId: string;
    };
    readonly message: StoredMessage;
  }
  | { readonly version: 1; readonly type: "inspect" };

interface StreamSegment {
  readonly startOffset: bigint;
  readonly entries: RabbitMqStreamEntry[];
  bytes: bigint;
}

export class RabbitMqStreamQueueStateMachine {
  private readonly segments: StreamSegment[] = [];
  private readonly publisherSequences = new Map<string, bigint>();
  private firstOffsetValue: bigint;
  private nextOffsetValue: bigint;

  constructor(private options: RabbitMqStreamQueueOptions) {
    if (options.initialOffset < 0n) {
      throw new RangeError("RabbitMQ stream initial offset must be non-negative");
    }
    if (options.maxLengthBytes !== undefined && options.maxLengthBytes < 0n) {
      throw new RangeError("RabbitMQ stream maxLengthBytes must be non-negative");
    }
    if (options.maxAgeMs !== undefined && options.maxAgeMs < 0n) {
      throw new RangeError("RabbitMQ stream maxAgeMs must be non-negative");
    }
    if (options.maxSegmentSizeBytes < 1n) {
      throw new RangeError("RabbitMQ stream maxSegmentSizeBytes must be positive");
    }
    this.firstOffsetValue = options.initialOffset;
    this.nextOffsetValue = options.initialOffset;
  }

  updatePolicyOptions(options: Pick<
    RabbitMqStreamQueueOptions,
    "maxLengthBytes" | "maxAgeMs" | "maxSegmentSizeBytes"
  >): void {
    if (options.maxLengthBytes !== undefined && options.maxLengthBytes < 0n) {
      throw new RangeError("RabbitMQ stream maxLengthBytes must be non-negative");
    }
    if (options.maxAgeMs !== undefined && options.maxAgeMs < 0n) {
      throw new RangeError("RabbitMQ stream maxAgeMs must be non-negative");
    }
    if (options.maxSegmentSizeBytes < 1n) {
      throw new RangeError("RabbitMQ stream maxSegmentSizeBytes must be positive");
    }
    this.options = { ...this.options, ...options };
  }

  get firstOffset(): bigint {
    return this.firstOffsetValue;
  }

  get nextOffset(): bigint {
    return this.nextOffsetValue;
  }

  snapshot(): RabbitMqStreamQueueSnapshot {
    return {
      firstOffset: this.firstOffsetValue.toString(),
      nextOffset: this.nextOffsetValue.toString(),
      ...(this.publisherSequences.size === 0
        ? {}
        : {
          publisherSequences: [...this.publisherSequences]
            .map(([reference, publishingId]) => ({ reference, publishingId: publishingId.toString() })),
        }),
      entries: this.segments.flatMap((segment) => segment.entries.map((entry) => ({
        offset: entry.offset.toString(),
        timestampMs: entry.timestampMs.toString(),
        segmentStartOffset: entry.segmentStartOffset.toString(),
        ...(entry.messageSizeBytes === undefined ? {} : { messageSizeBytes: entry.messageSizeBytes.toString() }),
        message: { ...entry.message },
      }))),
    };
  }

  restore(snapshot: RabbitMqStreamQueueSnapshot): void {
    const firstOffset = parseNonNegativeInteger(snapshot.firstOffset, "stream first offset");
    const nextOffset = parseNonNegativeInteger(snapshot.nextOffset, "stream next offset");
    if (firstOffset > nextOffset) {
      throw new RabbitMqStreamQueueStateMachineError("RabbitMQ stream snapshot has reversed offsets");
    }
    const publisherSequences = new Map<string, bigint>();
    for (const stored of snapshot.publisherSequences ?? []) {
      if (
        typeof stored.reference !== "string"
        || Buffer.byteLength(stored.reference, "utf8") > 256
        || publisherSequences.has(stored.reference)
      ) {
        throw new RabbitMqStreamQueueStateMachineError("RabbitMQ stream snapshot has an invalid publisher reference");
      }
      const publishingId = parseUint64(stored.publishingId, "stream publisher publishing ID");
      publisherSequences.set(stored.reference, publishingId);
    }
    const entries: RabbitMqStreamEntry[] = snapshot.entries.map((entry) => {
      const offset = parseNonNegativeInteger(entry.offset, "stream entry offset");
      const timestampMs = parseNonNegativeInteger(entry.timestampMs, "stream entry timestamp");
      const segmentStartOffset = entry.segmentStartOffset === undefined
        ? offset
        : parseNonNegativeInteger(entry.segmentStartOffset, "stream segment start offset");
      const messageSizeBytes = entry.messageSizeBytes === undefined
        ? undefined
        : parseNonNegativeInteger(entry.messageSizeBytes, "stream entry size");
      if (entry.message.streamOffset !== offset.toString()
        || entry.message.streamTimestampMs !== timestampMs.toString()) {
        throw new RabbitMqStreamQueueStateMachineError("RabbitMQ stream entry metadata does not match its message");
      }
      if (segmentStartOffset > offset) {
        throw new RabbitMqStreamQueueStateMachineError("RabbitMQ stream segment start exceeds its entry offset");
      }
      return {
        offset,
        timestampMs,
        segmentStartOffset,
        ...(messageSizeBytes === undefined ? {} : { messageSizeBytes }),
        message: { ...entry.message },
      };
    });
    if (entries.length === 0) {
      if (firstOffset !== nextOffset) {
        throw new RabbitMqStreamQueueStateMachineError("Empty RabbitMQ stream snapshot must have equal offsets");
      }
    } else {
      if (entries[0]?.offset !== firstOffset || entries.at(-1)?.offset !== nextOffset - 1n) {
        throw new RabbitMqStreamQueueStateMachineError("RabbitMQ stream snapshot offsets do not match its entries");
      }
      for (let index = 1; index < entries.length; index += 1) {
        if (entries[index]?.offset !== entries[index - 1]!.offset + 1n) {
          throw new RabbitMqStreamQueueStateMachineError("RabbitMQ stream snapshot entries are not contiguous");
        }
      }
    }
    this.segments.length = 0;
    this.publisherSequences.clear();
    for (const [reference, publishingId] of publisherSequences) {
      this.publisherSequences.set(reference, publishingId);
    }
    this.firstOffsetValue = firstOffset;
    this.nextOffsetValue = nextOffset;
    for (const entry of entries) {
      this.addToSegment(entry);
    }
  }

  restoreOffsets(firstOffsetText: string, nextOffsetText: string): void {
    const firstOffset = parseNonNegativeInteger(firstOffsetText, "stream first offset");
    const nextOffset = parseNonNegativeInteger(nextOffsetText, "stream next offset");
    if (firstOffset > nextOffset) {
      throw new RabbitMqStreamQueueStateMachineError("RabbitMQ stream snapshot has reversed offsets");
    }
    this.segments.length = 0;
    this.publisherSequences.clear();
    this.firstOffsetValue = firstOffset;
    this.nextOffsetValue = nextOffset;
  }

  apply(commandBytes: Buffer): RabbitMqRaftAppliedValue {
    const command = decodeRabbitMqStreamQueueCommand(commandBytes);
    if (command.type === "inspect") {
      return { ok: true, snapshot: this.snapshot() as unknown as RabbitMqRaftAppliedValue };
    }
    const publishingId = command.publisher === undefined
      ? undefined
      : parseUint64(command.publisher.publishingId, "stream publisher publishing ID");
    if (command.publisher !== undefined) {
      const lastPublishingId = this.publisherSequences.get(command.publisher.reference);
      if (lastPublishingId !== undefined && publishingId! <= lastPublishingId) {
        return {
          ok: true,
          deduplicated: true,
          lastPublishingId: lastPublishingId.toString(),
        };
      }
    }
    const offset = command.offset === undefined
      ? this.nextOffsetValue
      : parseNonNegativeInteger(command.offset, "stream append offset");
    const timestampMs = parseNonNegativeInteger(command.timestampMs, "stream append timestamp");
    if (offset !== this.nextOffsetValue) {
      return {
        ok: false,
        message: "RabbitMQ stream append offset does not match the next stream offset",
      };
    }
    const retainedBefore = new Set(this.segments.flatMap((segment) => (
      segment.entries.map((entry) => entry.message.id)
    )));
    this.append({
      offset,
      timestampMs,
      segmentStartOffset: command.segmentStartOffset === undefined
        ? offset
        : parseNonNegativeInteger(command.segmentStartOffset, "stream segment start offset"),
      message: {
        ...command.message,
        streamOffset: offset.toString(),
        streamTimestampMs: timestampMs.toString(),
      },
    });
    if (command.publisher !== undefined && publishingId !== undefined) {
      this.publisherSequences.set(command.publisher.reference, publishingId);
    }
    const retainedAfter = new Set(this.segments.flatMap((segment) => (
      segment.entries.map((entry) => entry.message.id)
    )));
    return {
      ok: true,
      offset: offset.toString(),
      firstOffset: this.firstOffsetValue.toString(),
      nextOffset: this.nextOffsetValue.toString(),
      evictedMessageIds: [...retainedBefore].filter((messageId) => !retainedAfter.has(messageId)),
      ...(publishingId === undefined ? {} : { publishingId: publishingId.toString() }),
    };
  }

  queryPublisherSequence(reference: string): bigint | undefined {
    return this.publisherSequences.get(reference);
  }

  appendLocal(message: StoredMessage, timestampMs: bigint): RabbitMqStreamEntry {
    const entry = this.append({
      offset: this.nextOffsetValue,
      timestampMs,
      segmentStartOffset: this.nextOffsetValue,
      message: {
        ...message,
        streamOffset: this.nextOffsetValue.toString(),
        streamTimestampMs: timestampMs.toString(),
      },
    });
    return entry.entry;
  }

  resolveOffset(spec: RabbitMqStreamOffsetSpec): bigint {
    if (spec.type === "first") {
      return this.firstOffsetValue;
    }
    if (spec.type === "next") {
      return this.nextOffsetValue;
    }
    if (spec.type === "last") {
      return this.segments.at(-1)?.entries.at(-1)?.offset ?? this.nextOffsetValue;
    }
    if (spec.type === "offset") {
      return spec.value < this.firstOffsetValue
        ? this.firstOffsetValue
        : spec.value > this.nextOffsetValue
          ? this.nextOffsetValue
          : spec.value;
    }
    for (const segment of this.segments) {
      for (const entry of segment.entries) {
        if (entry.timestampMs >= spec.value) {
          return entry.offset;
        }
      }
    }
    return this.nextOffsetValue;
  }

  readAtOrAfter(offset: bigint): RabbitMqStreamEntry | undefined {
    const effectiveOffset = offset < this.firstOffsetValue ? this.firstOffsetValue : offset;
    for (const segment of this.segments) {
      for (const entry of segment.entries) {
        if (entry.offset >= effectiveOffset) {
          return {
            offset: entry.offset,
            timestampMs: entry.timestampMs,
            segmentStartOffset: entry.segmentStartOffset,
            ...(entry.messageSizeBytes === undefined ? {} : { messageSizeBytes: entry.messageSizeBytes }),
            message: { ...entry.message },
          };
        }
      }
    }
    return undefined;
  }

  discardMessageBodies(): void {
    for (const segment of this.segments) {
      for (let index = 0; index < segment.entries.length; index += 1) {
        const entry = segment.entries[index];
        if (entry !== undefined && entry.message.body.length > 0) {
          segment.entries[index] = {
            ...entry,
            message: { ...entry.message, body: "" },
          };
        }
      }
    }
  }

  previewAppend(
    messages: readonly { readonly message: StoredMessage; readonly timestampMs: bigint }[],
  ): {
    readonly entries: readonly RabbitMqStreamEntry[];
    readonly steps: readonly {
      readonly entry: RabbitMqStreamEntry;
      readonly snapshot: RabbitMqStreamQueueSnapshot;
      readonly evictedSegmentStartOffsets: readonly bigint[];
      readonly evictedMessageIds: readonly string[];
    }[];
    readonly snapshot: RabbitMqStreamQueueSnapshot;
  } {
    const copy = new RabbitMqStreamQueueStateMachine(this.options);
    copy.restore(this.snapshot());
    const entries: RabbitMqStreamEntry[] = [];
    const steps: Array<{
      readonly entry: RabbitMqStreamEntry;
      readonly snapshot: RabbitMqStreamQueueSnapshot;
      readonly evictedSegmentStartOffsets: readonly bigint[];
      readonly evictedMessageIds: readonly string[];
    }> = [];
    for (const { message, timestampMs } of messages) {
      const retainedBefore = new Set(copy.snapshot().entries.map((entry) => entry.message.id));
      const segmentsBefore = new Set(copy.segments.map((segment) => segment.startOffset));
      const entry = copy.appendLocal(message, timestampMs);
      const snapshot = copy.snapshot();
      const retainedAfter = new Set(snapshot.entries.map((item) => item.message.id));
      entries.push(entry);
      steps.push({
        entry,
        snapshot,
        evictedSegmentStartOffsets: [...segmentsBefore].filter((startOffset) => (
          !copy.segments.some((segment) => segment.startOffset === startOffset)
        )),
        evictedMessageIds: [...retainedBefore].filter((messageId) => !retainedAfter.has(messageId)),
      });
    }
    return { entries, steps, snapshot: copy.snapshot() };
  }

  private append(entry: RabbitMqStreamEntry): {
    readonly entry: RabbitMqStreamEntry;
    readonly evictedSegmentStartOffsets: readonly bigint[];
  } {
    const { entry: storedEntry, segmentRolledOver } = this.addToSegment(entry);
    this.nextOffsetValue += 1n;
    const evictedSegmentStartOffsets = segmentRolledOver ? this.retain(entry.timestampMs) : [];
    return { entry: storedEntry, evictedSegmentStartOffsets };
  }

  private addToSegment(entry: RabbitMqStreamEntry): {
    readonly entry: RabbitMqStreamEntry;
    readonly segmentRolledOver: boolean;
  } {
    const messageBytes = entry.messageSizeBytes ?? storedMessageByteLength(entry.message);
    let segment = this.segments.at(-1);
    const segmentRolledOver = segment === undefined || (
      segment.entries.length > 0
      && segment.bytes + messageBytes > this.options.maxSegmentSizeBytes
    );
    if (segmentRolledOver) {
      segment = { startOffset: entry.offset, entries: [], bytes: 0n };
      this.segments.push(segment);
    }
    if (segment === undefined) {
      throw new RabbitMqStreamQueueStateMachineError("RabbitMQ stream segment was not created");
    }
    const storedEntry = {
      ...entry,
      segmentStartOffset: segment.startOffset,
      messageSizeBytes: messageBytes,
    };
    segment.entries.push(storedEntry);
    segment.bytes += messageBytes;
    return { entry: storedEntry, segmentRolledOver };
  }

  private retain(nowMs: bigint): bigint[] {
    let retainedBytes = this.segments.reduce((sum, segment) => sum + segment.bytes, 0n);
    const evictedSegmentStartOffsets: bigint[] = [];
    while (this.segments.length > 1) {
      const oldest = this.segments[0];
      if (oldest === undefined) {
        break;
      }
      const agedOut = this.options.maxAgeMs !== undefined
        && oldest.entries[0]!.timestampMs + this.options.maxAgeMs <= nowMs;
      const tooLarge = this.options.maxLengthBytes !== undefined
        && retainedBytes > this.options.maxLengthBytes;
      if (!agedOut && !tooLarge) {
        break;
      }
      this.segments.shift();
      retainedBytes -= oldest.bytes;
      evictedSegmentStartOffsets.push(oldest.startOffset);
    }
    this.firstOffsetValue = this.segments[0]?.entries[0]?.offset ?? this.nextOffsetValue;
    return evictedSegmentStartOffsets;
  }

}

export { RabbitMqStreamQueueStateMachineError } from '../error-definitions.js';

export function encodeRabbitMqStreamQueueCommand(command: RabbitMqStreamQueueCommand): Buffer {
  return Buffer.from(JSON.stringify(command), "utf8");
}

function decodeRabbitMqStreamQueueCommand(bytes: Buffer): RabbitMqStreamQueueCommand {
  let value: unknown;
  try {
    value = JSON.parse(bytes.toString("utf8")) as unknown;
  } catch {
    throw new RabbitMqStreamQueueStateMachineError("RabbitMQ stream command is not valid JSON");
  }
  if (!isRecord(value) || value.version !== COMMAND_VERSION || typeof value.type !== "string") {
    throw new RabbitMqStreamQueueStateMachineError("RabbitMQ stream command has an unsupported version or shape");
  }
  if (value.type === "inspect") {
    return { version: 1, type: "inspect" };
  }
  if (
    value.type !== "append"
    || (value.offset !== undefined && typeof value.offset !== "string")
    || (value.segmentStartOffset !== undefined && typeof value.segmentStartOffset !== "string")
    || (value.publisher !== undefined && !isPublisher(value.publisher))
    || typeof value.timestampMs !== "string"
    || !isStoredMessage(value.message)
  ) {
    throw new RabbitMqStreamQueueStateMachineError("RabbitMQ stream command has an unsupported type or shape");
  }
  return {
    version: 1,
    type: "append",
    ...(value.offset === undefined ? {} : { offset: value.offset }),
    timestampMs: value.timestampMs,
    ...(value.segmentStartOffset === undefined ? {} : { segmentStartOffset: value.segmentStartOffset }),
    ...(value.publisher === undefined ? {} : { publisher: value.publisher }),
    message: value.message,
  };
}

function storedMessageByteLength(message: StoredMessage): bigint {
  return BigInt(
    Buffer.byteLength(message.body, "base64")
      + Buffer.byteLength(message.contentHeader, "base64")
      + Buffer.byteLength(message.amqp10Message ?? "", "base64")
      + 24,
  );
}

function parseNonNegativeInteger(value: string, name: string): bigint {
  if (!/^\d+$/.test(value)) {
    throw new RabbitMqStreamQueueStateMachineError("RabbitMQ " + name + " is invalid");
  }
  return BigInt(value);
}

function parseUint64(value: string, name: string): bigint {
  if (!/^\d+$/.test(value)) {
    throw new RabbitMqStreamQueueStateMachineError("RabbitMQ " + name + " is invalid");
  }
  const parsed = BigInt(value);
  if (parsed > 0xffff_ffff_ffff_ffffn) {
    throw new RabbitMqStreamQueueStateMachineError("RabbitMQ " + name + " exceeds the uint64 range");
  }
  return parsed;
}

function isPublisher(value: unknown): value is { readonly reference: string; readonly publishingId: string } {
  return isRecord(value)
    && typeof value.reference === "string"
    && Buffer.byteLength(value.reference, "utf8") <= 256
    && typeof value.publishingId === "string"
    && /^\d+$/.test(value.publishingId)
    && BigInt(value.publishingId) <= 0xffff_ffff_ffff_ffffn;
}

function isStoredMessage(value: unknown): value is StoredMessage {
  if (!isRecord(value)) {
    return false;
  }
  return typeof value.id === "string"
    && typeof value.exchange === "string"
    && typeof value.routingKey === "string"
    && typeof value.body === "string"
    && typeof value.contentHeader === "string"
    && (value.amqp10Message === undefined || typeof value.amqp10Message === "string")
    && typeof value.redelivered === "boolean"
    && typeof value.deliveryAttempted === "boolean";
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}
