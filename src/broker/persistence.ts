import { createHash, randomUUID } from "node:crypto";
import { open, mkdir, readFile, readdir, rename, rm, unlink } from "node:fs/promises";
import path from "node:path";
import type { FileHandle } from "node:fs/promises";
import { decodeContentHeader, encodeContentHeader } from "../protocol/amqp091/content.js";
import {
  decodeFieldTable,
  encodeFieldTable,
  type AmqpFieldTable,
} from "../protocol/amqp091/field-table.js";
import type { BrokerMessage, ExchangeOptions, QueueOptions } from "./state.js";

export interface StoredExchange {
  name: string;
  type: string;
  durable: true;
  autoDelete: boolean;
  hasHadBinding?: boolean;
  internal: boolean;
  arguments: string;
  policyBaseArguments?: string;
}

export interface StoredQueue {
  name: string;
  durable: true;
  autoDelete: boolean;
  arguments: string;
  policyBaseArguments?: string;
  expiresAt?: string;
  streamMaxSegmentSizeBytes?: string;
  streamFirstOffset?: string;
  streamNextOffset?: string;
  messages: StoredMessage[];
  pendingDeadLetters?: StoredPendingDeadLetter[];
}

export interface StoredStreamOffset {
  username: string;
  reference: string;
  stream: string;
  offset: string;
}

export interface StoredStreamPublisherSequence {
  reference: string;
  stream: string;
  sequence: string;
}

export interface StoredPendingDeadLetter {
  sourceMessageId: string;
  message: StoredMessage;
}

export interface StoredQueueBinding {
  queueName: string;
  exchangeName: string;
  routingKey: string;
  arguments: string;
}

export interface StoredExchangeBinding {
  destination: string;
  source: string;
  routingKey: string;
  arguments: string;
}

export interface StoredMessage {
  id: string;
  exchange: string;
  routingKey: string;
  body: string;
  contentHeader: string;
  amqp10Message?: string;
  redelivered: boolean;
  deliveryAttempted: boolean;
  enqueuedAt?: string;
  messageExpiresAt?: string;
  queueTtlExpiresAt?: string;
  streamOffset?: string;
  streamTimestampMs?: string;
  quorumReturned?: boolean;
  expiresAt?: string;
  quorumReadyAt?: string;
  quorumDeferralToken?: string;
}

export interface StoredStreamEntry {
  offset: string;
  timestampMs: string;
  segmentStartOffset: string;
  messageSizeBytes?: string;
  message: StoredMessage;
}

export interface DurableBrokerSnapshot {
  version: 1;
  exchanges: StoredExchange[];
  queues: StoredQueue[];
  bindings: StoredQueueBinding[];
  exchangeBindings?: StoredExchangeBinding[];
  streamOffsets?: StoredStreamOffset[];
  streamPublisherSequences?: StoredStreamPublisherSequence[];
}

export type DurableJournalMutation =
  | { type: "exchange.declare"; exchange: StoredExchange }
  | { type: "exchange.policy"; exchange: StoredExchange }
  | { type: "exchange.delete"; name: string }
  | { type: "queue.declare"; queue: Omit<StoredQueue, "messages"> }
  | { type: "queue.delete"; name: string }
  | { type: "queue.expiration"; name: string; expiresAt: string | null }
  | {
    type: "queue.policy";
    queue: Omit<StoredQueue, "messages"> & { messageUpdates?: StoredMessage[] };
  }
  | { type: "queue.bind"; binding: StoredQueueBinding }
  | { type: "queue.unbind"; binding: StoredQueueBinding }
  | { type: "exchange.bind"; binding: StoredExchangeBinding }
  | { type: "exchange.unbind"; binding: StoredExchangeBinding }
  | { type: "queue.purge"; name: string; messageIds: string[] }
  | {
    type: "stream.append";
    queueName: string;
    message?: StoredMessage;
    segmentStartOffset?: string;
    firstOffset: string;
    nextOffset: string;
    evictedMessageIds: string[];
    evictedSegmentStartOffsets?: string[];
  }
  | {
    type: "messages.deliver";
    queues: Array<{ queueName: string; messageIds: string[]; messages?: StoredMessage[] }>;
  }
  | {
    type: "messages.update";
    queues: Array<{
      queueName: string;
      messages: StoredMessage[];
      pendingDeadLetters?: StoredPendingDeadLetter[];
    }>;
  }
  | { type: "messages.publish"; queues: Array<{ queueName: string; messages: StoredMessage[] }> }
  | { type: "messages.settle"; queues: Array<{ queueName: string; messageIds: string[] }> }
  | { type: "stream.offset.store"; username: string; reference: string; stream: string; offset: string }
  | { type: "stream.publisher.sequence.store"; reference: string; stream: string; sequence: string };

export type DurableJournalEvent = DurableJournalMutation
  | { type: "batch"; events: DurableJournalMutation[] }
  | { type: "checkpoint"; state: DurableBrokerSnapshot };

export interface DurableJournal {
  /**
   * Adds an event after every event appended before it. The event reaches the disk soon
   * after, and is only certain to survive a crash once a later `sync()` has resolved.
   */
  append(event: DurableJournalEvent): Promise<void>;
  /** Resolves when every event appended so far is on disk. Concurrent callers share one disk sync. */
  sync(): Promise<void>;
  /** Whether the journal has grown enough, or failed in a way, that calls for `checkpoint()`. */
  needsCheckpoint(): boolean;
  /** Replaces the journal with a snapshot that includes every event appended so far. */
  checkpoint(snapshot: DurableBrokerSnapshot): Promise<void>;
  readStreamEntries?(
    queueName: string,
    firstOffset: string,
    nextOffset: string,
  ): Promise<StoredStreamEntry[]>;
  readStreamEntryMetadata?(
    queueName: string,
    firstOffset: string,
    nextOffset: string,
  ): Promise<StoredStreamEntry[]>;
  readStreamEntry?(queueName: string, offset: string): Promise<StoredStreamEntry | undefined>;
  importStreamEntries?(queueName: string, entries: readonly StoredStreamEntry[]): Promise<void>;
  retainStreamSegments?(queueName: string, segmentStartOffsets: readonly string[]): Promise<void>;
}

const JOURNAL_FILE = "rabbitmq-typescript.journal";
const LOCK_FILE = "rabbitmq-typescript.lock";
const COMPACT_AT_BYTES = 16 * 1024 * 1024;
/** Unwritten events are held in memory up to this size, then appends wait for the disk. */
const MAX_PENDING_BYTES = 8 * 1024 * 1024;
/** Messages in a checkpoint are written in records of about this size. */
const CHECKPOINT_RECORD_BYTES = 1024 * 1024;
const JOURNAL_READ_BYTES = 1024 * 1024;
const CHECKPOINT_RETRY_DELAY_MS = 1_000;

export class RabbitMqStreamSegmentStore {
  private readonly handles = new Map<string, FileHandle>();
  private readonly indexedQueues = new Set<string>();
  private readonly entryIndexes = new Map<string, Map<string, IndexedStreamSegmentRecord>>();
  private readonly syncedQueueDirectories = new Set<string>();
  private readonly segmentSizes = new Map<string, number>();
  private readonly unsyncedHandles = new Set<FileHandle>();
  private readonly partialWrites = new Map<string, number>();
  private writeSequence = 0n;

  constructor(readonly rootDirectory: string) {}

  /** Writes an entry. It can be read back at once, and is on disk after the next `sync()`. */
  async append(
    queueName: string,
    segmentStartOffset: string,
    offset: string,
    timestampMs: string,
    message: StoredMessage,
  ): Promise<void> {
    assertStreamOffset(segmentStartOffset, "stream segment start offset");
    assertStreamOffset(offset, "stream entry offset");
    assertStreamOffset(timestampMs, "stream entry timestamp");
    const directory = this.queueDirectory(queueName);
    if (!this.syncedQueueDirectories.has(queueName)) {
      await mkdir(directory, { recursive: true, mode: 0o700 });
      await syncDirectory(path.dirname(this.rootDirectory));
      await syncDirectory(this.rootDirectory);
      this.syncedQueueDirectories.add(queueName);
    }
    const filePath = this.segmentPath(queueName, segmentStartOffset);
    await this.ensureQueueIndexed(queueName);
    let handle = this.handles.get(filePath);
    if (handle === undefined) {
      let createdFile = false;
      try {
        handle = await open(filePath, "ax", 0o600);
        createdFile = true;
      } catch (error) {
        if (!isErrorCode(error, "EEXIST")) {
          throw error;
        }
        handle = await open(filePath, "a", 0o600);
      }
      if (createdFile) {
        await syncDirectory(directory);
      }
      this.handles.set(filePath, handle);
    }
    this.writeSequence += 1n;
    const payload = Buffer.from(JSON.stringify({
      sequence: this.writeSequence.toString(),
      offset,
      timestampMs,
      message,
    }), "utf8");
    if (payload.byteLength > 0xffff_ffff) {
      throw new RangeError("RabbitMQ stream segment record exceeds the supported file record size");
    }
    const partialWrite = this.partialWrites.get(filePath);
    if (partialWrite !== undefined) {
      await handle.truncate(partialWrite);
      this.partialWrites.delete(filePath);
    }
    const position = this.segmentSizes.get(filePath) ?? (await handle.stat()).size;
    const frame = Buffer.allocUnsafe(4 + payload.byteLength);
    frame.writeUInt32BE(payload.byteLength, 0);
    payload.copy(frame, 4);
    this.unsyncedHandles.add(handle);
    try {
      await handle.appendFile(frame);
    } catch (error) {
      // Part of the entry may be in the file. Remove it before anything follows it.
      this.partialWrites.set(filePath, position);
      throw error;
    }
    this.segmentSizes.set(filePath, position + frame.byteLength);
    const queueIndex = this.entryIndexes.get(queueName);
    if (queueIndex === undefined) {
      throw new Error("RabbitMQ stream segment index was not initialized");
    }
    const previous = queueIndex.get(offset);
    if (previous === undefined || this.writeSequence >= previous.sequence) {
      queueIndex.set(offset, {
        sequence: this.writeSequence,
        segmentStartOffset,
        filePath,
        position,
        payloadLength: payload.byteLength,
        timestampMs,
        messageSizeBytes: storedStreamMessageByteLength(message).toString(),
        messageMetadata: { ...message, body: "" },
      });
    }
  }

  /** Resolves when every entry appended so far is on disk. */
  async sync(): Promise<void> {
    const handles = [...this.unsyncedHandles];
    this.unsyncedHandles.clear();
    try {
      await Promise.all(handles.map((handle) => handle.datasync()));
    } catch (error) {
      for (const handle of handles) this.unsyncedHandles.add(handle);
      throw error;
    }
  }

  async readEntries(
    queueName: string,
    firstOffset: string,
    nextOffset: string,
  ): Promise<StoredStreamEntry[]> {
    const metadata = await this.readEntryMetadata(queueName, firstOffset, nextOffset);
    const entries: StoredStreamEntry[] = [];
    for (const entry of metadata) {
      const stored = await this.readEntry(queueName, entry.offset);
      if (stored !== undefined) {
        entries.push(stored);
      }
    }
    return entries;
  }

  async readEntryMetadata(
    queueName: string,
    firstOffset: string,
    nextOffset: string,
  ): Promise<StoredStreamEntry[]> {
    assertStreamOffset(firstOffset, "stream first offset");
    assertStreamOffset(nextOffset, "stream next offset");
    await this.ensureQueueIndexed(queueName);
    const first = BigInt(firstOffset);
    const next = BigInt(nextOffset);
    const queueIndex = this.entryIndexes.get(queueName);
    if (queueIndex === undefined) {
      return [];
    }
    return [...queueIndex]
      .filter(([offset]) => BigInt(offset) >= first && BigInt(offset) < next)
      .sort(([left], [right]) => BigInt(left) < BigInt(right) ? -1 : BigInt(left) > BigInt(right) ? 1 : 0)
      .map(([offset, indexed]) => ({
        offset,
        timestampMs: indexed.timestampMs,
        segmentStartOffset: indexed.segmentStartOffset,
        messageSizeBytes: indexed.messageSizeBytes,
        message: { ...indexed.messageMetadata },
      }));
  }

  async readEntry(queueName: string, offset: string): Promise<StoredStreamEntry | undefined> {
    assertStreamOffset(offset, "stream entry offset");
    await this.ensureQueueIndexed(queueName);
    const indexed = this.entryIndexes.get(queueName)?.get(offset);
    if (indexed === undefined) {
      return undefined;
    }
    const handle = await open(indexed.filePath, "r");
    try {
      const payload = Buffer.allocUnsafe(indexed.payloadLength);
      const bytes = await readAtMost(handle, payload, 0, indexed.payloadLength, indexed.position + 4);
      if (bytes !== indexed.payloadLength) {
        throw new Error("RabbitMQ stream segment has a truncated record payload");
      }
      const record = decodeStoredStreamSegmentRecord(payload);
      if (record.offset !== offset) {
        throw new Error("RabbitMQ stream segment index points to a different offset");
      }
      return {
        offset: record.offset,
        timestampMs: record.timestampMs,
        segmentStartOffset: indexed.segmentStartOffset,
        messageSizeBytes: indexed.messageSizeBytes,
        message: record.message,
      };
    } finally {
      await handle.close();
    }
  }

  async deleteSegments(queueName: string, segmentStartOffsets: readonly string[]): Promise<void> {
    const removed = new Set(segmentStartOffsets);
    for (const segmentStartOffset of segmentStartOffsets) {
      const filePath = this.segmentPath(queueName, segmentStartOffset);
      await this.closeSegment(filePath);
      await unlink(filePath).catch((error: unknown) => {
        if (!isErrorCode(error, "ENOENT")) throw error;
      });
    }
    const queueIndex = this.entryIndexes.get(queueName);
    if (queueIndex !== undefined) {
      for (const [offset, indexed] of queueIndex) {
        if (removed.has(indexed.segmentStartOffset)) {
          queueIndex.delete(offset);
        }
      }
    }
  }

  async deleteQueue(queueName: string): Promise<void> {
    const directory = this.queueDirectory(queueName);
    for (const filePath of [...this.handles.keys()]) {
      if (path.dirname(filePath) === directory) {
        await this.closeSegment(filePath);
      }
    }
    this.syncedQueueDirectories.delete(queueName);
    await rm(directory, { recursive: true, force: true });
    this.entryIndexes.delete(queueName);
    this.indexedQueues.delete(queueName);
  }

  async retainSegments(queueName: string, retainedSegmentStartOffsets: readonly string[]): Promise<void> {
    const retained = new Set(retainedSegmentStartOffsets);
    const directory = this.queueDirectory(queueName);
    const fileNames = await readdir(directory).catch((error: unknown) => {
      if (isErrorCode(error, "ENOENT")) return [];
      throw error;
    });
    const obsolete = fileNames
      .map(parseSegmentFileName)
      .filter((offset): offset is string => offset !== undefined && !retained.has(offset));
    await this.deleteSegments(queueName, obsolete);
  }

  async cleanupOrphanQueues(queueNames: readonly string[]): Promise<void> {
    const active = new Set(queueNames.map((queueName) => this.queueId(queueName)));
    const directoryNames = await readdir(this.rootDirectory).catch((error: unknown) => {
      if (isErrorCode(error, "ENOENT")) return [];
      throw error;
    });
    for (const directoryName of directoryNames) {
      if (!active.has(directoryName)) {
        await rm(path.join(this.rootDirectory, directoryName), { recursive: true, force: true });
      }
    }
    for (const queueName of this.indexedQueues) {
      if (!active.has(this.queueId(queueName))) {
        this.indexedQueues.delete(queueName);
        this.entryIndexes.delete(queueName);
      }
    }
  }

  private async closeSegment(filePath: string): Promise<void> {
    const handle = this.handles.get(filePath);
    this.handles.delete(filePath);
    this.segmentSizes.delete(filePath);
    this.partialWrites.delete(filePath);
    if (handle !== undefined) {
      this.unsyncedHandles.delete(handle);
      await handle.close();
    }
  }

  async close(): Promise<void> {
    const handles = [...this.handles.values()];
    this.handles.clear();
    this.segmentSizes.clear();
    this.partialWrites.clear();
    this.unsyncedHandles.clear();
    await Promise.all(handles.map((handle) => handle.close()));
    this.entryIndexes.clear();
    this.indexedQueues.clear();
    this.syncedQueueDirectories.clear();
  }

  private queueDirectory(queueName: string): string {
    return path.join(this.rootDirectory, this.queueId(queueName));
  }

  private queueId(queueName: string): string {
    return createHash("sha256").update(queueName).digest("hex");
  }

  private segmentPath(queueName: string, segmentStartOffset: string): string {
    assertStreamOffset(segmentStartOffset, "stream segment start offset");
    return path.join(
      this.queueDirectory(queueName),
      "segment-" + segmentStartOffset.padStart(20, "0") + ".log",
    );
  }

  private async ensureQueueIndexed(queueName: string): Promise<void> {
    if (this.indexedQueues.has(queueName)) {
      return;
    }
    const directory = this.queueDirectory(queueName);
    const fileNames = await readdir(directory).catch((error: unknown) => {
      if (isErrorCode(error, "ENOENT")) return [];
      throw error;
    });
    const queueIndex = new Map<string, IndexedStreamSegmentRecord>();
    const segmentFiles = fileNames
      .map((fileName) => ({ fileName, segmentStartOffset: parseSegmentFileName(fileName) }))
      .filter((item): item is { fileName: string; segmentStartOffset: string } => (
        item.segmentStartOffset !== undefined
      ))
      .sort((left, right) => BigInt(left.segmentStartOffset) < BigInt(right.segmentStartOffset) ? -1 : 1);
    for (const { fileName, segmentStartOffset } of segmentFiles) {
      const filePath = path.join(directory, fileName);
      const handle = await open(filePath, "r+");
      try {
        const { size } = await handle.stat();
        let position = 0;
        while (position < size) {
          const frameStart = position;
          const header = Buffer.allocUnsafe(4);
          const headerBytes = await readAtMost(handle, header, 0, 4, position);
          if (headerBytes !== 4) {
            await handle.truncate(frameStart);
            await handle.sync();
            break;
          }
          const payloadLength = header.readUInt32BE(0);
          position += 4;
          if (position + payloadLength > size) {
            await handle.truncate(frameStart);
            await handle.sync();
            break;
          }
          const payload = Buffer.allocUnsafe(payloadLength);
          const payloadBytes = await readAtMost(handle, payload, 0, payloadLength, position);
          if (payloadBytes !== payloadLength) {
            throw new Error("RabbitMQ stream segment has a truncated record payload");
          }
          const record = decodeStoredStreamSegmentRecord(payload);
          const sequence = record.sequence === undefined ? 0n : BigInt(record.sequence);
          if (sequence > this.writeSequence) {
            this.writeSequence = sequence;
          }
          const offset = BigInt(record.offset);
          if (BigInt(segmentStartOffset) > offset) {
            throw new Error("RabbitMQ stream segment starts after one of its records");
          }
          const current = queueIndex.get(record.offset);
          if (current === undefined || sequence >= current.sequence) {
            queueIndex.set(record.offset, {
              sequence,
              segmentStartOffset,
              filePath,
              position: position - 4,
              payloadLength,
              timestampMs: record.timestampMs,
              messageSizeBytes: storedStreamMessageByteLength(record.message).toString(),
              messageMetadata: { ...record.message, body: "" },
            });
          }
          position += payloadLength;
        }
      } finally {
        await handle.close();
      }
    }
    this.entryIndexes.set(queueName, queueIndex);
    this.indexedQueues.add(queueName);
  }
}

interface IndexedStreamSegmentRecord {
  readonly sequence: bigint;
  readonly segmentStartOffset: string;
  readonly filePath: string;
  readonly position: number;
  readonly payloadLength: number;
  readonly timestampMs: string;
  readonly messageSizeBytes: string;
  readonly messageMetadata: StoredMessage;
}

function storedStreamMessageByteLength(message: StoredMessage): bigint {
  return BigInt(
    Buffer.byteLength(message.body, "base64")
      + Buffer.byteLength(message.contentHeader, "base64")
      + Buffer.byteLength(message.amqp10Message ?? "", "base64")
      + 24,
  );
}

async function syncDirectory(directoryPath: string): Promise<void> {
  const handle = await open(directoryPath, "r");
  try {
    await handle.sync();
  } finally {
    await handle.close();
  }
}

interface JournalProgress {
  length: number;
  digest: string;
}

function journalProgress(length: number, hash: ReturnType<typeof createHash>): JournalProgress {
  return { length, digest: hash.copy().digest("hex") };
}

async function readProgress(file: string): Promise<JournalProgress[] | undefined> {
  const data = await readFile(file, "utf8").catch((error: unknown) => {
    if (!isErrorCode(error, "ENOENT")) throw error;
    return undefined;
  });
  if (data === undefined) return undefined;
  const entries: unknown = JSON.parse(data);
  if (!Array.isArray(entries) || entries.length < 1 || entries.length > 2
    || !entries.every((entry) => isRecord(entry) && typeof entry.length === "number"
      && Number.isSafeInteger(entry.length) && entry.length >= 0
      && typeof entry.digest === "string" && /^[a-f0-9]{64}$/.test(entry.digest))) {
    throw new Error("Invalid RabbitMQ journal progress");
  }
  return entries;
}

export class RabbitMqJournal implements DurableJournal {
  private handle: FileHandle | undefined;
  private lockToken: string | undefined;
  private byteLength = 0;
  private checkpointByteLength = 0;
  private hash = createHash("sha256");
  private pendingRecords: string[] = [];
  private pendingBytes = 0;
  private appendedEvents = 0;
  private durableEvents = 0;
  private syncWaiters: JournalSyncWaiter[] = [];
  private flushOperation: Promise<void> | undefined;
  private failure: Error | undefined;
  private nextCheckpointAttemptAt = 0;
  private readonly journalPath: string;
  private readonly lockPath: string;
  private readonly streamSegments: RabbitMqStreamSegmentStore;

  constructor(readonly dataDirectory: string) {
    const resolvedDirectory = path.resolve(dataDirectory);
    this.dataDirectory = resolvedDirectory;
    this.journalPath = path.join(resolvedDirectory, JOURNAL_FILE);
    this.lockPath = path.join(resolvedDirectory, LOCK_FILE);
    this.streamSegments = new RabbitMqStreamSegmentStore(path.join(resolvedDirectory, "rabbitmq-typescript.streams"));
  }

  async open(): Promise<DurableBrokerSnapshot> {
    await mkdir(this.dataDirectory, { recursive: true });
    await this.acquireLock();
    try {
      const replay = new JournalReplay(createEmptySnapshot());
      const progress = await readProgress(this.journalPath + ".progress");
      const hash = createHash("sha256");
      let verified = progress?.some((p) => p.length === 0 && p.digest === journalProgress(0, hash).digest);
      const { completeLength, fileLength } = await readJournalLines(this.journalPath, (line, end) => {
        if (line.length) replay.apply(decodeJournalRecord(line.toString("utf8"), progress !== undefined));
        hash.update(line).update("\n");
        if (progress?.some((p) => p.length === end && p.digest === journalProgress(end, hash).digest)) {
          verified = true;
        }
      });
      // Do not truncate a line or clean up stream segments until we have
      // authenticated the entire prefix acknowledged by the previous writer.
      if (progress && !verified) throw new Error("RabbitMQ journal is behind or differs from durable progress");
      this.hash = hash;
      const snapshot = replay.snapshot();
      await this.streamSegments.cleanupOrphanQueues(snapshot.queues.map((queue) => queue.name));
      this.handle = await open(this.journalPath, "a+", 0o600);
      const directoryHandle = await open(this.dataDirectory, "r");
      try {
        await directoryHandle.sync();
      } finally {
        await directoryHandle.close();
      }
      this.byteLength = completeLength;
      if (fileLength !== completeLength) {
        await this.handle.truncate(completeLength);
      }
      await this.handle.sync();
      await this.saveProgress([journalProgress(completeLength, hash)]);
      return snapshot;
    } catch (error) {
      await this.abort();
      throw error;
    }
  }

  async append(event: DurableJournalEvent): Promise<void> {
    this.requireHandle();
    this.throwIfFailed();
    const record = encodeJournalRecord(await this.externalizeStreamEntries(event));
    this.throwIfFailed();
    this.pendingRecords.push(record);
    this.pendingBytes += record.length;
    this.appendedEvents += 1;
    this.startFlush();
    if (removesStreamData(event)) {
      // Files may only go once the event that makes them unnecessary is on disk.
      await this.sync();
      await this.applyStreamRetention(event);
    } else if (this.pendingBytes >= MAX_PENDING_BYTES) {
      await this.sync();
    }
  }

  async sync(): Promise<void> {
    this.throwIfFailed();
    if (this.durableEvents >= this.appendedEvents) return;
    await new Promise<void>((resolve, reject) => {
      this.syncWaiters.push({ events: this.appendedEvents, resolve, reject });
    });
  }

  private startFlush(): void {
    if (this.flushOperation !== undefined) return;
    this.flushOperation = this.flush().finally(() => {
      this.flushOperation = undefined;
      if (this.pendingRecords.length > 0 && this.failure === undefined) this.startFlush();
    });
  }

  /**
   * Writes pending events until none are left. Events that arrive during a disk sync are
   * written together in the next round, so one sync serves all of them. Stream entries are
   * synced first: the journal never describes an entry that a crash could still lose.
   */
  private async flush(): Promise<void> {
    while (this.pendingRecords.length > 0 && this.failure === undefined) {
      const bytes = Buffer.from(this.pendingRecords.join(""), "utf8");
      const events = this.appendedEvents;
      this.pendingRecords = [];
      this.pendingBytes = 0;
      try {
        const handle = this.requireHandle();
        await this.streamSegments.sync();
        await handle.appendFile(bytes);
        await handle.datasync();
        const next = this.hash.copy().update(bytes);
        await this.saveProgress([journalProgress(this.byteLength + bytes.byteLength, next)]);
        this.hash = next;
      } catch (error) {
        this.fail(error);
        return;
      }
      this.byteLength += bytes.byteLength;
      this.markDurable(events);
    }
  }

  private markDurable(events: number): void {
    this.durableEvents = events;
    let covered = 0;
    while (covered < this.syncWaiters.length && this.syncWaiters[covered]!.events <= events) covered += 1;
    for (const waiter of this.syncWaiters.splice(0, covered)) waiter.resolve();
  }

  /**
   * After a failed write the end of the file is unknown, so nothing more is added to it.
   * Appends are refused until `checkpoint()` has written the whole state to a new file.
   */
  private fail(error: unknown): void {
    this.failure = new Error(
      "RabbitMQ journal could not be written: " + (error instanceof Error ? error.message : String(error)),
      { cause: error },
    );
    this.pendingRecords = [];
    this.pendingBytes = 0;
    for (const waiter of this.syncWaiters.splice(0)) waiter.reject(this.failure);
  }

  private throwIfFailed(): void {
    if (this.failure !== undefined) throw this.failure;
  }

  async readStreamEntries(
    queueName: string,
    firstOffset: string,
    nextOffset: string,
  ): Promise<StoredStreamEntry[]> {
    return this.streamSegments.readEntries(queueName, firstOffset, nextOffset);
  }

  async readStreamEntryMetadata(
    queueName: string,
    firstOffset: string,
    nextOffset: string,
  ): Promise<StoredStreamEntry[]> {
    return this.streamSegments.readEntryMetadata(queueName, firstOffset, nextOffset);
  }

  async readStreamEntry(queueName: string, offset: string): Promise<StoredStreamEntry | undefined> {
    return this.streamSegments.readEntry(queueName, offset);
  }

  async retainStreamSegments(queueName: string, segmentStartOffsets: readonly string[]): Promise<void> {
    await this.streamSegments.retainSegments(queueName, segmentStartOffsets);
  }

  async importStreamEntries(queueName: string, entries: readonly StoredStreamEntry[]): Promise<void> {
    for (const entry of entries) {
      await this.streamSegments.append(
        queueName,
        entry.segmentStartOffset,
        entry.offset,
        entry.timestampMs,
        entry.message,
      );
    }
  }

  needsCheckpoint(): boolean {
    return (
      this.failure !== undefined
      || this.byteLength >= Math.max(COMPACT_AT_BYTES, this.checkpointByteLength * 2)
    ) && Date.now() >= this.nextCheckpointAttemptAt;
  }

  async checkpoint(snapshot: DurableBrokerSnapshot): Promise<void> {
    try {
      await this.replaceWithCheckpoint(snapshot);
      this.nextCheckpointAttemptAt = 0;
    } catch (error) {
      this.nextCheckpointAttemptAt = Date.now() + CHECKPOINT_RETRY_DELAY_MS;
      throw error;
    }
  }

  async close(snapshot: DurableBrokerSnapshot): Promise<void> {
    if (this.handle === undefined) {
      await this.streamSegments.close();
      await this.releaseLock();
      return;
    }
    try {
      await this.replaceWithCheckpoint(snapshot);
    } finally {
      const handle: FileHandle | undefined = this.handle;
      this.handle = undefined;
      await handle?.close();
      await this.streamSegments.close();
      await this.releaseLock();
    }
  }

  async abort(): Promise<void> {
    await this.flushOperation;
    const handle = this.handle;
    this.handle = undefined;
    if (handle !== undefined) {
      await handle.close();
    }
    await this.streamSegments.close();
    await this.releaseLock();
  }

  private async externalizeStreamEntries(event: DurableJournalEvent): Promise<DurableJournalEvent> {
    if (event.type === "batch") {
      const events = [];
      for (const item of event.events) {
        events.push(await this.externalizeStreamEntries(item) as DurableJournalMutation);
      }
      return { type: "batch", events };
    }
    if (event.type !== "stream.append" || event.message === undefined) {
      return event;
    }
    const message = event.message;
    const segmentStartOffset = event.segmentStartOffset ?? message.streamOffset;
    if (segmentStartOffset === undefined || message.streamOffset === undefined || message.streamTimestampMs === undefined) {
      throw new Error("RabbitMQ stream journal entry is missing its segment or offset metadata");
    }
    await this.streamSegments.append(
      event.queueName,
      segmentStartOffset,
      message.streamOffset,
      message.streamTimestampMs,
      message,
    );
    const { message: _message, ...metadata } = event;
    return { ...metadata, segmentStartOffset };
  }

  private async applyStreamRetention(event: DurableJournalEvent): Promise<void> {
    if (event.type === "batch") {
      for (const item of event.events) {
        await this.applyStreamRetention(item);
      }
      return;
    }
    if (event.type === "stream.append" && event.evictedSegmentStartOffsets !== undefined) {
      try {
        await this.streamSegments.deleteSegments(event.queueName, event.evictedSegmentStartOffsets);
      } catch {
        // Unreferenced segment files are safe to remove during a later recovery.
      }
      return;
    }
    if (event.type === "queue.delete") {
      try {
        await this.streamSegments.deleteQueue(event.name);
      } catch {
        // Queue data cleanup can be retried when the virtual host opens again.
      }
    }
  }

  private async acquireLock(): Promise<void> {
    const token = randomUUID();
    const contents = JSON.stringify({ pid: process.pid, token });
    for (let attempt = 0; attempt < 2; attempt += 1) {
      try {
        const handle = await open(this.lockPath, "wx", 0o600);
        await handle.writeFile(contents, "utf8");
        await handle.sync();
        await handle.close();
        this.lockToken = token;
        return;
      } catch (error) {
        if (!isErrorCode(error, "EEXIST")) {
          throw error;
        }
        const existing = await readFile(this.lockPath, "utf8").catch(() => "");
        let processId: number | undefined;
        try {
          const parsed: unknown = JSON.parse(existing);
          if (isRecord(parsed) && typeof parsed.pid === "number" && Number.isSafeInteger(parsed.pid)) {
            processId = parsed.pid;
          }
        } catch {
          throw new Error("RabbitMQ data directory has an unreadable lock file");
        }
        if (processId === undefined || isProcessRunning(processId)) {
          throw new Error("RabbitMQ data directory is already open by another process");
        }
        await unlink(this.lockPath);
      }
    }
    throw new Error("Could not acquire the RabbitMQ data directory lock");
  }

  private async releaseLock(): Promise<void> {
    const token = this.lockToken;
    this.lockToken = undefined;
    if (token === undefined) {
      return;
    }
    const contents = await readFile(this.lockPath, "utf8").catch(() => "");
    try {
      const parsed: unknown = JSON.parse(contents);
      if (isRecord(parsed) && parsed.token === token) {
        await unlink(this.lockPath);
      }
    } catch {
      return;
    }
  }

  private async saveProgress(entries: JournalProgress[]): Promise<void> {
    const file = this.journalPath + ".progress";
    const temporary = file + "." + randomUUID() + ".tmp";
    try {
      const handle = await open(temporary, "wx", 0o600);
      try {
        await handle.writeFile(JSON.stringify(entries));
        await handle.sync();
      } finally {
        await handle.close();
      }
      await rename(temporary, file);
      await syncDirectory(this.dataDirectory);
    } catch (error) {
      await unlink(temporary).catch(() => undefined);
      throw error;
    }
  }

  private async replaceWithCheckpoint(snapshot: DurableBrokerSnapshot): Promise<void> {
    this.requireHandle();
    await this.flushOperation;
    // Every event appended up to here is part of the snapshot.
    const events = this.appendedEvents;
    const temporaryPath = this.journalPath + "." + randomUUID() + ".tmp";
    let checkpointByteLength = 0;
    const next = createHash("sha256");
    try {
      await this.streamSegments.sync();
      const temporaryHandle = await open(temporaryPath, "wx", 0o600);
      try {
        for (const event of checkpointEvents(snapshot)) {
          const record = Buffer.from(encodeJournalRecord(event), "utf8");
          await temporaryHandle.appendFile(record);
          next.update(record);
          checkpointByteLength += record.byteLength;
        }
        await temporaryHandle.sync();
      } finally {
        await temporaryHandle.close();
      }
      // A crash at rename can leave either journal. Both must be independently
      // verifiable until the replacement directory entry is durable.
      await this.saveProgress([
        journalProgress(this.byteLength, this.hash),
        journalProgress(checkpointByteLength, next),
      ]);
      await rename(temporaryPath, this.journalPath);
    } catch (error) {
      await unlink(temporaryPath).catch(() => undefined);
      throw error;
    }
    const previousHandle = this.handle;
    this.handle = undefined;
    await previousHandle?.close().catch(() => undefined);
    await syncDirectory(this.dataDirectory);
    await this.saveProgress([journalProgress(checkpointByteLength, next)]);
    this.hash = next;
    this.handle = await open(this.journalPath, "a+", 0o600);
    this.byteLength = checkpointByteLength;
    this.checkpointByteLength = checkpointByteLength;
    this.failure = undefined;
    this.markDurable(events);
  }

  private requireHandle(): FileHandle {
    if (this.handle === undefined) {
      throw new Error("RabbitMQ journal is not open");
    }
    return this.handle;
  }
}

interface JournalSyncWaiter {
  readonly events: number;
  readonly resolve: () => void;
  readonly reject: (error: Error) => void;
}

function removesStreamData(event: DurableJournalEvent): boolean {
  if (event.type === "batch") return event.events.some(removesStreamData);
  return event.type === "queue.delete"
    || (event.type === "stream.append" && (event.evictedSegmentStartOffsets?.length ?? 0) > 0);
}

/** Splits a snapshot into records, so that its size is not limited by the longest possible string. */
function* checkpointEvents(snapshot: DurableBrokerSnapshot): Generator<DurableJournalEvent> {
  yield {
    type: "checkpoint",
    state: { ...snapshot, queues: snapshot.queues.map((queue) => ({ ...queue, messages: [] })) },
  };
  for (const queue of snapshot.queues) {
    let messages: StoredMessage[] = [];
    let size = 0;
    for (const message of queue.messages) {
      messages.push(message);
      size += message.body.length + message.contentHeader.length + (message.amqp10Message?.length ?? 0) + 256;
      if (size >= CHECKPOINT_RECORD_BYTES) {
        yield { type: "messages.publish", queues: [{ queueName: queue.name, messages }] };
        messages = [];
        size = 0;
      }
    }
    if (messages.length > 0) {
      yield { type: "messages.publish", queues: [{ queueName: queue.name, messages }] };
    }
  }
}

/** Reads the complete lines of a journal. Bytes after the last newline are an unfinished write. */
async function readJournalLines(
  filePath: string,
  onLine: (line: Buffer, end: number) => void,
): Promise<{ readonly completeLength: number; readonly fileLength: number }> {
  let handle: FileHandle;
  try {
    handle = await open(filePath, "r");
  } catch (error) {
    if (isErrorCode(error, "ENOENT")) return { completeLength: 0, fileLength: 0 };
    throw error;
  }
  try {
    let fileLength = 0;
    let completeLength = 0;
    let partialLine: Buffer[] = [];
    while (true) {
      const chunk = Buffer.allocUnsafe(JOURNAL_READ_BYTES);
      const { bytesRead } = await handle.read(chunk, 0, chunk.byteLength, fileLength);
      if (bytesRead === 0) return { completeLength, fileLength };
      const bytes = chunk.subarray(0, bytesRead);
      let start = 0;
      for (let end = bytes.indexOf(0x0a); end !== -1; end = bytes.indexOf(0x0a, start)) {
        const line = Buffer.concat([...partialLine, bytes.subarray(start, end)]);
        partialLine = [];
        onLine(line, fileLength + end + 1);
        start = end + 1;
        completeLength = fileLength + start;
      }
      if (start < bytesRead) partialLine.push(bytes.subarray(start));
      fileLength += bytesRead;
    }
  } finally {
    await handle.close();
  }
}

export function createEmptySnapshot(): DurableBrokerSnapshot {
  return { version: 1, exchanges: [], queues: [], bindings: [], exchangeBindings: [] };
}

export function encodeStoredFieldTable(table: AmqpFieldTable): string {
  return encodeFieldTable(table).toString("base64");
}

export function decodeStoredFieldTable(value: string): AmqpFieldTable {
  const bytes = Buffer.from(value, "base64");
  const decoded = decodeFieldTable(bytes);
  if (decoded.bytesRead !== bytes.byteLength) {
    throw new Error("Stored AMQP field table has trailing bytes");
  }
  return decoded.entries;
}

export function encodeStoredMessage(message: BrokerMessage): StoredMessage {
  const contentHeader = encodeContentHeader({
    classId: 60,
    weight: 0,
    bodySize: BigInt(message.body.byteLength),
    properties: message.properties,
  });
  return {
    id: message.id,
    exchange: message.exchange,
    routingKey: message.routingKey,
    body: message.body.toString("base64"),
    contentHeader: contentHeader.toString("base64"),
    ...(message.amqp10Message === undefined ? {} : { amqp10Message: message.amqp10Message.toString("base64") }),
    redelivered: message.redelivered,
    deliveryAttempted: message.deliveryAttempted,
    ...(message.enqueuedAt === undefined ? {} : { enqueuedAt: message.enqueuedAt.toString() }),
    ...(message.messageExpiresAt === undefined ? {} : { messageExpiresAt: message.messageExpiresAt.toString() }),
    ...(message.queueTtlExpiresAt === undefined ? {} : { queueTtlExpiresAt: message.queueTtlExpiresAt.toString() }),
    ...(message.streamOffset === undefined ? {} : { streamOffset: message.streamOffset.toString() }),
    ...(message.streamTimestampMs === undefined ? {} : { streamTimestampMs: message.streamTimestampMs.toString() }),
    ...(message.quorumReturned === true ? { quorumReturned: true } : {}),
    ...(message.expiresAt === undefined ? {} : { expiresAt: message.expiresAt.toString() }),
    ...(message.quorumReadyAt === undefined ? {} : { quorumReadyAt: message.quorumReadyAt.toString() }),
    ...(message.quorumDeferralToken === undefined ? {} : { quorumDeferralToken: message.quorumDeferralToken }),
  };
}

export function decodeStoredMessage(stored: StoredMessage): BrokerMessage {
  const body = Buffer.from(stored.body, "base64");
  const header = decodeContentHeader(Buffer.from(stored.contentHeader, "base64"));
  if (header.bodySize !== BigInt(body.byteLength)) {
    throw new Error("Stored AMQP message body length does not match its content header");
  }
  return {
    id: stored.id,
    body,
    properties: header.properties,
    ...(stored.amqp10Message === undefined
      ? {}
      : { amqp10Message: Buffer.from(stored.amqp10Message, "base64") }),
    exchange: stored.exchange,
    routingKey: stored.routingKey,
    redelivered: stored.redelivered || stored.deliveryAttempted,
    deliveryAttempted: stored.deliveryAttempted,
    ...(stored.enqueuedAt === undefined ? {} : { enqueuedAt: BigInt(stored.enqueuedAt) }),
    ...(stored.messageExpiresAt === undefined ? {} : { messageExpiresAt: BigInt(stored.messageExpiresAt) }),
    ...(stored.queueTtlExpiresAt === undefined ? {} : { queueTtlExpiresAt: BigInt(stored.queueTtlExpiresAt) }),
    ...(stored.streamOffset === undefined ? {} : { streamOffset: BigInt(stored.streamOffset) }),
    ...(stored.streamTimestampMs === undefined ? {} : { streamTimestampMs: BigInt(stored.streamTimestampMs) }),
    ...(stored.quorumReturned === true ? { quorumReturned: true } : {}),
    ...(stored.expiresAt === undefined ? {} : { expiresAt: BigInt(stored.expiresAt) }),
    ...(stored.quorumReadyAt === undefined ? {} : { quorumReadyAt: BigInt(stored.quorumReadyAt) }),
    ...(stored.quorumDeferralToken === undefined ? {} : { quorumDeferralToken: stored.quorumDeferralToken }),
  };
}

export function storeExchangeOptions(
  name: string,
  options: ExchangeOptions,
  hasHadBinding = false,
  policyBaseArguments: AmqpFieldTable = options.arguments,
): StoredExchange {
  return {
    name,
    type: options.type,
    durable: true,
    autoDelete: options.autoDelete,
    hasHadBinding,
    internal: options.internal,
    arguments: encodeStoredFieldTable(options.arguments),
    policyBaseArguments: encodeStoredFieldTable(policyBaseArguments),
  };
}

export function restoreExchangeOptions(stored: StoredExchange): ExchangeOptions {
  return {
    type: stored.type,
    durable: true,
    autoDelete: stored.autoDelete,
    internal: stored.internal,
    arguments: decodeStoredFieldTable(stored.arguments),
  };
}

export function restoreExchangePolicyBaseArguments(stored: StoredExchange): AmqpFieldTable {
  return decodeStoredFieldTable(stored.policyBaseArguments ?? stored.arguments);
}

export function storeQueueOptions(
  name: string,
  options: QueueOptions,
  expiresAt?: bigint,
  streamOffsets?: { readonly firstOffset: bigint; readonly nextOffset: bigint },
  policyBaseArguments: AmqpFieldTable = options.arguments,
  streamMaxSegmentSizeBytes?: bigint,
): Omit<StoredQueue, "messages"> {
  return {
    name,
    durable: true,
    autoDelete: options.autoDelete,
    arguments: encodeStoredFieldTable(options.arguments),
    policyBaseArguments: encodeStoredFieldTable(policyBaseArguments),
    ...(expiresAt === undefined ? {} : { expiresAt: expiresAt.toString() }),
    ...(streamMaxSegmentSizeBytes === undefined
      ? {}
      : { streamMaxSegmentSizeBytes: streamMaxSegmentSizeBytes.toString() }),
    ...(streamOffsets === undefined
      ? {}
      : {
        streamFirstOffset: streamOffsets.firstOffset.toString(),
        streamNextOffset: streamOffsets.nextOffset.toString(),
      }),
  };
}

export function restoreQueuePolicyBaseArguments(stored: StoredQueue): AmqpFieldTable {
  return decodeStoredFieldTable(stored.policyBaseArguments ?? stored.arguments);
}

export function restoreQueueOptions(stored: StoredQueue): QueueOptions {
  return {
    durable: true,
    exclusive: false,
    autoDelete: stored.autoDelete,
    arguments: decodeStoredFieldTable(stored.arguments),
  };
}

export function applyJournalEvent(
  current: DurableBrokerSnapshot,
  event: DurableJournalEvent,
): DurableBrokerSnapshot {
  const replay = new JournalReplay(cloneSnapshot(current));
  replay.apply(event);
  return replay.snapshot();
}

type JournalMessageMutation = Extract<DurableJournalMutation, {
  type: "queue.purge" | "stream.append" | `messages.${string}`;
}>;
type JournalTopologyMutation = Exclude<DurableJournalMutation, JournalMessageMutation>;

interface ReplayQueue {
  readonly queue: StoredQueue;
  readonly messages: Map<string, StoredMessage>;
}

/**
 * Applies journal events to a snapshot in place. Messages are indexed by ID while events
 * are applied, so the time to replay a journal does not grow with the size of the queues.
 */
class JournalReplay {
  private readonly queues = new Map<string, ReplayQueue>();

  constructor(private state: DurableBrokerSnapshot) {}

  apply(event: DurableJournalEvent): void {
    switch (event.type) {
      case "batch":
        for (const item of event.events) this.apply(item);
        return;
      case "checkpoint":
        validateSnapshot(event.state);
        this.queues.clear();
        this.state = cloneSnapshot(event.state);
        return;
      case "queue.purge":
      case "stream.append":
      case "messages.publish":
      case "messages.deliver":
      case "messages.update":
      case "messages.settle":
        this.applyMessages(event);
        return;
      case "queue.declare":
      case "queue.delete":
      case "queue.policy":
        this.storeMessages();
        applyTopologyEvent(this.state, event);
        return;
      default:
        applyTopologyEvent(this.state, event);
    }
  }

  snapshot(): DurableBrokerSnapshot {
    this.storeMessages();
    return this.state;
  }

  private storeMessages(): void {
    for (const { queue, messages } of this.queues.values()) queue.messages = [...messages.values()];
    this.queues.clear();
  }

  private queue(name: string): ReplayQueue | undefined {
    const indexed = this.queues.get(name);
    if (indexed !== undefined) return indexed;
    const queue = this.state.queues.find((candidate) => candidate.name === name);
    if (queue === undefined) return undefined;
    const replayQueue = {
      queue,
      messages: new Map(queue.messages.map((message) => [message.id, message])),
    };
    this.queues.set(name, replayQueue);
    return replayQueue;
  }

  private applyMessages(event: JournalMessageMutation): void {
    if (event.type === "queue.purge") {
      const target = this.queue(event.name);
      for (const id of event.messageIds) target?.messages.delete(id);
      return;
    }
    if (event.type === "stream.append") {
      const target = this.queue(event.queueName);
      if (target === undefined) return;
      if (event.message !== undefined) target.messages.set(event.message.id, { ...event.message });
      for (const id of event.evictedMessageIds) target.messages.delete(id);
      target.queue.streamFirstOffset = event.firstOffset;
      target.queue.streamNextOffset = event.nextOffset;
      return;
    }
    for (const item of event.queues) {
      const target = this.queue(item.queueName);
      if (target === undefined) continue;
      const { queue, messages } = target;
      if ("messageIds" in item) {
        if (event.type === "messages.settle") {
          for (const id of item.messageIds) messages.delete(id);
          if (queue.pendingDeadLetters !== undefined && queue.pendingDeadLetters.length > 0) {
            const settled = new Set(item.messageIds);
            queue.pendingDeadLetters = queue.pendingDeadLetters
              .filter((pending) => !settled.has(pending.sourceMessageId));
          }
          continue;
        }
        const updates = new Map(("messages" in item ? item.messages ?? [] : [])
          .map((message) => [message.id, message]));
        for (const id of item.messageIds) {
          const message = messages.get(id);
          if (message !== undefined) {
            messages.set(id, { ...(updates.get(id) ?? { ...message, deliveryAttempted: true }) });
          }
        }
        continue;
      }
      for (const message of item.messages) {
        if (event.type === "messages.publish" || messages.has(message.id)) {
          messages.set(message.id, { ...message });
        }
      }
      if ("pendingDeadLetters" in item && item.pendingDeadLetters !== undefined) {
        queue.pendingDeadLetters = item.pendingDeadLetters.map((pending) => ({
          sourceMessageId: pending.sourceMessageId,
          message: { ...pending.message },
        }));
      }
    }
  }
}

function applyTopologyEvent(state: DurableBrokerSnapshot, event: JournalTopologyMutation): void {
  switch (event.type) {
    case "exchange.declare":
      replaceByName(state.exchanges, event.exchange);
      break;
    case "exchange.policy":
      replaceByName(state.exchanges, event.exchange);
      break;
    case "exchange.delete":
      {
        const sources = new Set(
          (state.exchangeBindings ?? [])
            .filter((binding) => binding.destination === event.name)
            .map((binding) => binding.source),
        );
        for (const sourceName of sources) {
          const source = state.exchanges.find((exchange) => exchange.name === sourceName);
          if (source !== undefined) {
            source.hasHadBinding = true;
          }
        }
        state.exchanges = state.exchanges.filter((exchange) => exchange.name !== event.name);
        state.bindings = state.bindings.filter((binding) => binding.exchangeName !== event.name);
        state.exchangeBindings = (state.exchangeBindings ?? []).filter((binding) => (
          binding.source !== event.name && binding.destination !== event.name
        ));
        removeAutoDeleteExchanges(state, sources);
      }
      break;
    case "queue.declare":
      replaceByName(state.queues, { ...event.queue, messages: [] });
      break;
    case "queue.policy": {
      const index = state.queues.findIndex((queue) => queue.name === event.queue.name);
      const queue = state.queues[index];
      if (queue !== undefined) {
        const { messageUpdates, ...policyQueue } = event.queue;
        const updates = new Map((messageUpdates ?? []).map((message) => [message.id, message]));
        state.queues[index] = {
          ...queue,
          ...policyQueue,
          messages: queue.messages.map((message) => updates.get(message.id) ?? message),
        };
      }
      break;
    }
    case "queue.delete":
      {
        const sources = new Set(
          state.bindings
            .filter((binding) => binding.queueName === event.name)
            .map((binding) => binding.exchangeName),
        );
        for (const sourceName of sources) {
          const source = state.exchanges.find((exchange) => exchange.name === sourceName);
          if (source !== undefined) {
            source.hasHadBinding = true;
          }
        }
        state.queues = state.queues.filter((queue) => queue.name !== event.name);
        state.bindings = state.bindings.filter((binding) => binding.queueName !== event.name);
        state.streamOffsets = (state.streamOffsets ?? []).filter((stored) => stored.stream !== event.name);
        state.streamPublisherSequences = (state.streamPublisherSequences ?? [])
          .filter((stored) => stored.stream !== event.name);
        removeAutoDeleteExchanges(state, sources);
      }
      break;
    case "queue.expiration": {
      const queue = state.queues.find((candidate) => candidate.name === event.name);
      if (queue !== undefined) {
        if (event.expiresAt === null) {
          delete queue.expiresAt;
        } else {
          queue.expiresAt = event.expiresAt;
        }
      }
      break;
    }
    case "queue.bind":
      if (!state.bindings.some((binding) => sameBinding(binding, event.binding))) {
        state.bindings.push({ ...event.binding });
      }
      {
        const exchange = state.exchanges.find((candidate) => candidate.name === event.binding.exchangeName);
        if (exchange !== undefined) {
          exchange.hasHadBinding = true;
        }
      }
      break;
    case "queue.unbind": {
      const hadBinding = state.bindings.some((binding) => sameBinding(binding, event.binding));
      state.bindings = state.bindings.filter((binding) => !sameBinding(binding, event.binding));
      if (hadBinding) {
        const exchange = state.exchanges.find((candidate) => candidate.name === event.binding.exchangeName);
        if (exchange !== undefined) {
          exchange.hasHadBinding = true;
        }
        removeAutoDeleteExchanges(state, new Set([event.binding.exchangeName]));
      }
      break;
    }
    case "exchange.bind":
      if (!(state.exchangeBindings ?? []).some((binding) => sameExchangeBinding(binding, event.binding))) {
        state.exchangeBindings ??= [];
        state.exchangeBindings.push({ ...event.binding });
      }
      {
        const source = state.exchanges.find((candidate) => candidate.name === event.binding.source);
        if (source !== undefined) {
          source.hasHadBinding = true;
        }
      }
      break;
    case "exchange.unbind": {
      const hadBinding = (state.exchangeBindings ?? []).some((binding) => (
        sameExchangeBinding(binding, event.binding)
      ));
      state.exchangeBindings = (state.exchangeBindings ?? []).filter((binding) => (
        !sameExchangeBinding(binding, event.binding)
      ));
      if (hadBinding) {
        const source = state.exchanges.find((candidate) => candidate.name === event.binding.source);
        if (source !== undefined) {
          source.hasHadBinding = true;
        }
        removeAutoDeleteExchanges(state, new Set([event.binding.source]));
      }
      break;
    }
    case "stream.offset.store": {
      assertStoredStreamOffset(event);
      state.streamOffsets ??= [];
      const index = state.streamOffsets.findIndex((stored) => (
        stored.username === event.username
        && stored.reference === event.reference
        && stored.stream === event.stream
      ));
      const stored = {
        username: event.username,
        reference: event.reference,
        stream: event.stream,
        offset: event.offset,
      };
      if (index === -1) state.streamOffsets.push(stored);
      else state.streamOffsets[index] = stored;
      break;
    }
    case "stream.publisher.sequence.store": {
      assertStoredStreamPublisherSequence(event);
      state.streamPublisherSequences ??= [];
      const index = state.streamPublisherSequences.findIndex((stored) => (
        stored.reference === event.reference
        && stored.stream === event.stream
      ));
      const stored = {
        reference: event.reference,
        stream: event.stream,
        sequence: event.sequence,
      };
      if (index === -1) state.streamPublisherSequences.push(stored);
      else state.streamPublisherSequences[index] = stored;
      break;
    }
  }
}

function removeAutoDeleteExchanges(
  state: DurableBrokerSnapshot,
  initialCandidates: ReadonlySet<string>,
): void {
  const candidates = [...initialCandidates];
  const visited = new Set<string>();
  while (candidates.length > 0) {
    const name = candidates.shift()!;
    if (visited.has(name)) {
      continue;
    }
    visited.add(name);
    const exchange = state.exchanges.find((candidate) => candidate.name === name);
    if (
      exchange === undefined
      || !exchange.autoDelete
      || exchange.hasHadBinding !== true
      || state.bindings.some((binding) => binding.exchangeName === name)
      || (state.exchangeBindings ?? []).some((binding) => binding.source === name)
    ) {
      continue;
    }
    for (const binding of state.exchangeBindings ?? []) {
      if (binding.destination === name) {
        candidates.push(binding.source);
      }
    }
    state.exchanges = state.exchanges.filter((candidate) => candidate.name !== name);
    state.bindings = state.bindings.filter((binding) => binding.exchangeName !== name);
    state.exchangeBindings = (state.exchangeBindings ?? []).filter((binding) => (
      binding.source !== name && binding.destination !== name
    ));
  }
}

function encodeJournalRecord(event: DurableJournalEvent): string {
  const payload = JSON.stringify(event);
  const checksum = createHash("sha256").update(payload).digest("hex");
  return JSON.stringify({ version: 1, payload, checksum, tracked: true }) + "\n";
}

function decodeJournalRecord(line: string, hasProgress: boolean): DurableJournalEvent {
  const record: unknown = JSON.parse(line);
  if (!isRecord(record) || record.version !== 1 || typeof record.payload !== "string" || typeof record.checksum !== "string") {
    throw new Error("RabbitMQ journal record has an invalid envelope");
  }
  if (record.tracked === true && !hasProgress) throw new Error("Missing RabbitMQ journal progress");
  const checksum = createHash("sha256").update(record.payload).digest("hex");
  if (checksum !== record.checksum) {
    throw new Error("RabbitMQ journal record checksum does not match");
  }
  const event: unknown = JSON.parse(record.payload);
  if (!isRecord(event) || typeof event.type !== "string") {
    throw new Error("RabbitMQ journal record has no event type");
  }
  return event as DurableJournalEvent;
}

function validateSnapshot(snapshot: DurableBrokerSnapshot): void {
  if (
    !isRecord(snapshot)
    || snapshot.version !== 1
    || !Array.isArray(snapshot.exchanges)
    || !Array.isArray(snapshot.queues)
    || !Array.isArray(snapshot.bindings)
    || (snapshot.exchangeBindings !== undefined && !Array.isArray(snapshot.exchangeBindings))
    || (snapshot.streamOffsets !== undefined && !Array.isArray(snapshot.streamOffsets))
    || (snapshot.streamPublisherSequences !== undefined && !Array.isArray(snapshot.streamPublisherSequences))
  ) {
    throw new Error("RabbitMQ journal checkpoint has an unsupported format");
  }
  for (const stored of snapshot.streamOffsets ?? []) assertStoredStreamOffset(stored);
  for (const stored of snapshot.streamPublisherSequences ?? []) assertStoredStreamPublisherSequence(stored);
}

function cloneSnapshot(snapshot: DurableBrokerSnapshot): DurableBrokerSnapshot {
  return {
    version: 1,
    exchanges: snapshot.exchanges.map((exchange) => ({ ...exchange })),
    queues: snapshot.queues.map((queue) => ({
      ...queue,
      messages: queue.messages.map((message) => ({ ...message })),
      ...(queue.pendingDeadLetters === undefined
        ? {}
        : {
          pendingDeadLetters: queue.pendingDeadLetters.map((pending) => ({
            sourceMessageId: pending.sourceMessageId,
            message: { ...pending.message },
          })),
        }),
    })),
    bindings: snapshot.bindings.map((binding) => ({ ...binding })),
    exchangeBindings: (snapshot.exchangeBindings ?? []).map((binding) => ({ ...binding })),
    ...(snapshot.streamOffsets === undefined
      ? {}
      : { streamOffsets: snapshot.streamOffsets.map((offset) => ({ ...offset })) }),
    ...(snapshot.streamPublisherSequences === undefined
      ? {}
      : { streamPublisherSequences: snapshot.streamPublisherSequences.map((sequence) => ({ ...sequence })) }),
  };
}

function assertStoredStreamOffset(value: unknown): asserts value is StoredStreamOffset {
  if (
    !isRecord(value)
    || typeof value.username !== "string"
    || typeof value.reference !== "string"
    || typeof value.stream !== "string"
    || typeof value.offset !== "string"
    || !/^\d+$/.test(value.offset)
  ) {
    throw new Error("RabbitMQ journal contains an invalid stored stream offset");
  }
}

function assertStoredStreamPublisherSequence(value: unknown): asserts value is StoredStreamPublisherSequence {
  if (
    !isRecord(value)
    || typeof value.reference !== "string"
    || Buffer.byteLength(value.reference, "utf8") > 256
    || typeof value.stream !== "string"
    || typeof value.sequence !== "string"
    || !/^\d+$/.test(value.sequence)
    || BigInt(value.sequence) > 0xffff_ffff_ffff_ffffn
  ) {
    throw new Error("RabbitMQ journal contains an invalid stream publisher sequence");
  }
}

function replaceByName<T extends { name: string }>(records: T[], record: T): void {
  const index = records.findIndex((candidate) => candidate.name === record.name);
  if (index === -1) {
    records.push(record);
  } else {
    records[index] = record;
  }
}

function sameBinding(left: StoredQueueBinding, right: StoredQueueBinding): boolean {
  return left.queueName === right.queueName
    && left.exchangeName === right.exchangeName
    && left.routingKey === right.routingKey
    && left.arguments === right.arguments;
}

function sameExchangeBinding(left: StoredExchangeBinding, right: StoredExchangeBinding): boolean {
  return left.source === right.source
    && left.destination === right.destination
    && left.routingKey === right.routingKey
    && left.arguments === right.arguments;
}

function assertStreamOffset(value: string, name: string): void {
  if (!/^\d+$/.test(value)) {
    throw new Error("RabbitMQ " + name + " is invalid");
  }
}

function parseSegmentFileName(fileName: string): string | undefined {
  const match = /^segment-(\d{20})\.log$/.exec(fileName);
  return match?.[1];
}

function decodeStoredStreamSegmentRecord(bytes: Buffer): {
  readonly sequence?: string;
  readonly offset: string;
  readonly timestampMs: string;
  readonly message: StoredMessage;
} {
  let value: unknown;
  try {
    value = JSON.parse(bytes.toString("utf8")) as unknown;
  } catch {
    throw new Error("RabbitMQ stream segment record is not valid JSON");
  }
  if (
    !isRecord(value)
    || (value.sequence !== undefined && (typeof value.sequence !== "string" || !/^\d+$/.test(value.sequence)))
    || typeof value.offset !== "string"
    || !/^\d+$/.test(value.offset)
    || typeof value.timestampMs !== "string"
    || !/^\d+$/.test(value.timestampMs)
    || !isStoredMessage(value.message)
    || value.message.streamOffset !== value.offset
    || value.message.streamTimestampMs !== value.timestampMs
  ) {
    throw new Error("RabbitMQ stream segment record has an invalid shape");
  }
  return {
    ...(value.sequence === undefined ? {} : { sequence: value.sequence }),
    offset: value.offset,
    timestampMs: value.timestampMs,
    message: value.message,
  };
}

async function readAtMost(
  handle: FileHandle,
  buffer: Buffer,
  offset: number,
  length: number,
  position: number,
): Promise<number> {
  let bytesReadTotal = 0;
  while (bytesReadTotal < length) {
    const { bytesRead } = await handle.read(
      buffer,
      offset + bytesReadTotal,
      length - bytesReadTotal,
      position + bytesReadTotal,
    );
    if (bytesRead === 0) {
      break;
    }
    bytesReadTotal += bytesRead;
  }
  return bytesReadTotal;
}

function isStoredMessage(value: unknown): value is StoredMessage {
  return isRecord(value)
    && typeof value.id === "string"
    && typeof value.exchange === "string"
    && typeof value.routingKey === "string"
    && typeof value.body === "string"
    && typeof value.contentHeader === "string"
    && (value.amqp10Message === undefined || typeof value.amqp10Message === "string")
    && typeof value.redelivered === "boolean"
    && typeof value.deliveryAttempted === "boolean"
    && isOptionalNonNegativeIntegerString(value.enqueuedAt)
    && isOptionalNonNegativeIntegerString(value.messageExpiresAt)
    && isOptionalNonNegativeIntegerString(value.queueTtlExpiresAt);
}

function isOptionalNonNegativeIntegerString(value: unknown): boolean {
  return value === undefined || (typeof value === "string" && /^\d+$/.test(value));
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isErrorCode(error: unknown, code: string): boolean {
  return error !== null
    && typeof error === "object"
    && "code" in error
    && (error as NodeJS.ErrnoException).code === code;
}

function isProcessRunning(processId: number): boolean {
  try {
    process.kill(processId, 0);
    return true;
  } catch (error) {
    return !isErrorCode(error, "ESRCH");
  }
}
