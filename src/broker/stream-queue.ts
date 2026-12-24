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
  /** Changes nothing and returns the position. Once it is applied, so is everything accepted before it. */
  | { readonly version: 1; readonly type: "barrier" }
  | { readonly version: 1; readonly type: "inspect" };

interface StreamSegment {
  readonly startOffset: bigint;
  readonly entries: RabbitMqStreamEntry[];
  bytes: bigint;
}

/** What rollover and retention need to know about a segment. */
interface StreamSegmentSummary {
  readonly startOffset: bigint;
  readonly firstTimestampMs: bigint;
  readonly messageIds: () => string[];
  bytes: bigint;
}

export interface RabbitMqStreamAppendStep {
  readonly entry: RabbitMqStreamEntry;
  readonly firstOffset: bigint;
  readonly nextOffset: bigint;
  readonly evictedSegmentStartOffsets: readonly bigint[];
  readonly evictedMessageIds: readonly string[];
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

  /** Takes over the position of a stream whose entries are kept by other nodes. */
  followPosition(position: Pick<RabbitMqStreamQueueSnapshot, "firstOffset" | "nextOffset" | "publisherSequences">): void {
    const sequences = position.publisherSequences?.map(({ reference, publishingId }) => (
      [reference, parseUint64(publishingId, "stream publisher publishing ID")] as const
    ));
    const known = sequences ?? [...this.publisherSequences];
    this.restoreOffsets(position.firstOffset, position.nextOffset);
    for (const [reference, publishingId] of known) this.publisherSequences.set(reference, publishingId);
  }

  apply(encodedCommand: Buffer | RabbitMqStreamQueueCommand): RabbitMqRaftAppliedValue {
    const command = Buffer.isBuffer(encodedCommand)
      ? decodeRabbitMqStreamQueueCommand(encodedCommand)
      : encodedCommand;
    if (command.type === "barrier") {
      return {
        ok: true,
        firstOffset: this.firstOffsetValue.toString(),
        nextOffset: this.nextOffsetValue.toString(),
        publisherSequences: [...this.publisherSequences]
          .map(([reference, publishingId]) => ({ reference, publishingId: publishingId.toString() })),
      };
    }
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
    const { evictedMessageIds } = this.append({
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
    return {
      ok: true,
      offset: offset.toString(),
      firstOffset: this.firstOffsetValue.toString(),
      nextOffset: this.nextOffsetValue.toString(),
      evictedMessageIds,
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
      return this.lastEntry()?.offset ?? this.nextOffsetValue;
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
    let lower = 0;
    let upper = this.segments.length;
    while (lower < upper) {
      const index = Math.floor((lower + upper) / 2);
      if (this.segments[index]!.startOffset <= effectiveOffset) lower = index + 1;
      else upper = index;
    }
    // Offsets are contiguous, so the position inside a segment follows from the offset.
    const segment = this.segments[lower - 1];
    const entry = segment?.entries[Number(effectiveOffset - segment.startOffset)]
      ?? this.segments[lower]?.entries[0];
    return entry === undefined ? undefined : { ...entry, message: { ...entry.message } };
  }

  lastEntry(): RabbitMqStreamEntry | undefined {
    return this.segments.at(-1)?.entries.at(-1);
  }

  /** Forgets the body of the newest entry, for streams that keep bodies in segment files. */
  discardLastMessageBody(): void {
    const entries = this.segments.at(-1)?.entries;
    const entry = entries?.at(-1);
    if (entries !== undefined && entry !== undefined) {
      entries[entries.length - 1] = { ...entry, message: { ...entry.message, body: "" } };
    }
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

  /** Works out what appending these messages would do, without changing the stream. */
  previewAppend(
    messages: readonly { readonly message: StoredMessage; readonly timestampMs: bigint }[],
  ): readonly RabbitMqStreamAppendStep[] {
    const segments = this.segments.map((segment) => summarizeSegment(segment));
    const steps: RabbitMqStreamAppendStep[] = [];
    let firstOffset = this.firstOffsetValue;
    let offset = this.nextOffsetValue;
    for (const { message, timestampMs } of messages) {
      const storedMessage = {
        ...message,
        streamOffset: offset.toString(),
        streamTimestampMs: timestampMs.toString(),
      };
      const messageSizeBytes = storedMessageByteLength(storedMessage);
      let segment = segments.at(-1);
      let evicted: StreamSegmentSummary[] = [];
      if (segment === undefined || this.exceedsSegment(segment, messageSizeBytes)) {
        const messageIds: string[] = [];
        segment = { startOffset: offset, firstTimestampMs: timestampMs, messageIds: () => messageIds, bytes: 0n };
        segments.push(segment);
        segment.bytes += messageSizeBytes;
        messageIds.push(storedMessage.id);
        evicted = segments.splice(0, this.evictedSegmentCount(segments, timestampMs));
        firstOffset = segments[0]!.startOffset;
      } else {
        const { messageIds } = segment;
        segments[segments.length - 1] = {
          ...segment,
          bytes: segment.bytes + messageSizeBytes,
          messageIds: () => [...messageIds(), storedMessage.id],
        };
      }
      steps.push({
        entry: {
          offset,
          timestampMs,
          segmentStartOffset: segment.startOffset,
          messageSizeBytes,
          message: storedMessage,
        },
        firstOffset,
        nextOffset: offset + 1n,
        evictedSegmentStartOffsets: evicted.map((item) => item.startOffset),
        evictedMessageIds: evicted.flatMap((item) => item.messageIds()),
      });
      offset += 1n;
    }
    return steps;
  }

  private append(entry: RabbitMqStreamEntry): {
    readonly entry: RabbitMqStreamEntry;
    readonly evictedMessageIds: string[];
  } {
    const { entry: storedEntry, segmentRolledOver } = this.addToSegment(entry);
    this.nextOffsetValue += 1n;
    const evicted = segmentRolledOver
      ? this.segments.splice(0, this.evictedSegmentCount(
        this.segments.map((segment) => summarizeSegment(segment)),
        entry.timestampMs,
      ))
      : [];
    this.firstOffsetValue = this.segments[0]?.startOffset ?? this.nextOffsetValue;
    return {
      entry: storedEntry,
      evictedMessageIds: evicted.flatMap((segment) => segment.entries.map((item) => item.message.id)),
    };
  }

  private exceedsSegment(segment: Pick<StreamSegmentSummary, "bytes">, messageBytes: bigint): boolean {
    return segment.bytes + messageBytes > this.options.maxSegmentSizeBytes;
  }

  private addToSegment(entry: RabbitMqStreamEntry): {
    readonly entry: RabbitMqStreamEntry;
    readonly segmentRolledOver: boolean;
  } {
    const messageBytes = entry.messageSizeBytes ?? storedMessageByteLength(entry.message);
    let segment = this.segments.at(-1);
    const segmentRolledOver = segment === undefined || this.exceedsSegment(segment, messageBytes);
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

  /** How many of the oldest segments the retention limits remove. The newest one always stays. */
  private evictedSegmentCount(segments: readonly StreamSegmentSummary[], nowMs: bigint): number {
    let retainedBytes = segments.reduce((sum, segment) => sum + segment.bytes, 0n);
    let evicted = 0;
    while (segments.length - evicted > 1) {
      const oldest = segments[evicted]!;
      const agedOut = this.options.maxAgeMs !== undefined
        && oldest.firstTimestampMs + this.options.maxAgeMs <= nowMs;
      const tooLarge = this.options.maxLengthBytes !== undefined
        && retainedBytes > this.options.maxLengthBytes;
      if (!agedOut && !tooLarge) {
        break;
      }
      retainedBytes -= oldest.bytes;
      evicted += 1;
    }
    return evicted;
  }
}

function summarizeSegment(segment: StreamSegment): StreamSegmentSummary {
  return {
    startOffset: segment.startOffset,
    firstTimestampMs: segment.entries[0]!.timestampMs,
    messageIds: () => segment.entries.map((entry) => entry.message.id),
    bytes: segment.bytes,
  };
}

export { RabbitMqStreamQueueStateMachineError } from '../error-definitions.js';

export function encodeRabbitMqStreamQueueCommand(command: RabbitMqStreamQueueCommand): Buffer {
  return Buffer.from(JSON.stringify(command), "utf8");
}

export function decodeRabbitMqStreamQueueCommand(bytes: Buffer): RabbitMqStreamQueueCommand {
  let value: unknown;
  try {
    value = JSON.parse(bytes.toString("utf8")) as unknown;
  } catch {
    throw new RabbitMqStreamQueueStateMachineError("RabbitMQ stream command is not valid JSON");
  }
  if (!isRecord(value) || value.version !== COMMAND_VERSION || typeof value.type !== "string") {
    throw new RabbitMqStreamQueueStateMachineError("RabbitMQ stream command has an unsupported version or shape");
  }
  if (value.type === "inspect" || value.type === "barrier") {
    return { version: 1, type: value.type };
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
