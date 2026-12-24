import type { TLSSocket } from "node:tls";
import { RabbitMqRaftGroupError } from "../error-definitions.js";

const LENGTH_BYTES = 4;
const CONNECT_TIMEOUT_MS = 2_000;
/** How long messages are dropped after a failed connection attempt before the next attempt. */
const RECONNECT_DELAY_MS = 100;
/** A peer that receives frames answers with an empty one at least this often. */
const ACKNOWLEDGE_INTERVAL_MS = 1_000;
/** A peer that stays silent for this long while frames are sent to it is considered gone. */
const SILENT_PEER_TIMEOUT_MS = 5_000;
const IDLE_TIMEOUT_MS = 30_000;
const MIN_QUEUED_BYTES = 64 * 1024 * 1024;

export function encodeRaftFrame(parts: readonly Buffer[]): Buffer {
  const header = Buffer.allocUnsafe(LENGTH_BYTES);
  header.writeUInt32BE(parts.reduce((size, part) => size + part.byteLength, 0), 0);
  return Buffer.concat([header, ...parts]);
}

/** Splits the bytes of a connection into frames. */
export class RaftFrameReader {
  private chunks: Buffer[] = [];
  private bufferedBytes = 0;
  private frameBytes: number | undefined;

  constructor(private readonly maxFrameBytes: number) {}

  *read(chunk: Buffer): Generator<Buffer> {
    this.chunks.push(chunk);
    this.bufferedBytes += chunk.byteLength;
    while (this.bufferedBytes >= (this.frameBytes ?? LENGTH_BYTES)) {
      if (this.frameBytes === undefined) {
        this.frameBytes = this.take(LENGTH_BYTES).readUInt32BE(0);
        if (this.frameBytes > this.maxFrameBytes) {
          throw new RabbitMqRaftGroupError("Raft peer sent a frame that exceeds the configured frame limit");
        }
      } else {
        const frame = this.take(this.frameBytes);
        this.frameBytes = undefined;
        yield frame;
      }
    }
  }

  private take(size: number): Buffer {
    const bytes = this.chunks.length === 1 ? this.chunks[0]! : Buffer.concat(this.chunks, this.bufferedBytes);
    this.bufferedBytes -= size;
    this.chunks = this.bufferedBytes === 0 ? [] : [bytes.subarray(size)];
    return bytes.subarray(0, size);
  }
}

/** Returns a function that tells the peer, from time to time, that its frames arrive. */
export function acknowledgeRaftFrames(socket: TLSSocket): () => void {
  let acknowledgedAt = Number.NEGATIVE_INFINITY;
  return () => {
    const now = performance.now();
    if (now - acknowledgedAt < ACKNOWLEDGE_INTERVAL_MS || socket.destroyed) return;
    acknowledgedAt = now;
    socket.write(encodeRaftFrame([]));
  };
}

export interface RaftPeerConnectionOptions<Envelope> {
  readonly connect: () => TLSSocket;
  readonly decode: (frame: Buffer) => { readonly envelope: Envelope; readonly requestId: string | undefined };
  readonly maxFrameBytes: number;
  readonly onError: (error: Error) => void;
}

interface PendingRequest<Envelope> {
  readonly resolve: (envelope: Envelope) => void;
  readonly reject: (error: Error) => void;
}

/**
 * The connection over which this node sends frames to one other member. It is opened when there
 * is something to send, carries any number of frames, and is replaced when it fails.
 */
export class RaftPeerConnection<Envelope> {
  private socket: TLSSocket | undefined;
  private connected = false;
  private closed = false;
  private unsentFrames: Buffer[] = [];
  private unsentBytes = 0;
  private readonly requests = new Map<string, PendingRequest<Envelope>>();
  private reconnectAt = 0;
  private lastWriteAt = 0;
  private unansweredSince: number | undefined;

  constructor(private readonly options: RaftPeerConnectionOptions<Envelope>) {}

  /** Sends a frame that needs no answer. It is dropped while the peer cannot be reached. */
  send(frame: Buffer): void {
    const now = performance.now();
    if (this.closed || (this.socket === undefined && now < this.reconnectAt)) return;
    if (this.unansweredSince !== undefined
      && now - this.lastWriteAt < ACKNOWLEDGE_INTERVAL_MS
      && now - this.unansweredSince > SILENT_PEER_TIMEOUT_MS) {
      this.disconnect(new RabbitMqRaftGroupError("Raft peer closed the request: it stopped answering"));
    }
    const queuedBytes = this.unsentBytes + (this.socket?.writableLength ?? 0);
    if (queuedBytes > Math.max(MIN_QUEUED_BYTES, 2 * this.options.maxFrameBytes)) return;
    this.write(frame);
  }

  /** Sends a request and resolves with its response. */
  request(requestId: string, frame: Buffer, timeoutMs: number, abortSignal?: AbortSignal): Promise<Envelope> {
    if (this.closed) return Promise.reject(new RabbitMqRaftGroupError("Raft node is closing"));
    if (abortSignal?.aborted) return Promise.reject(abortError(abortSignal));
    return new Promise((resolve, reject) => {
      const finish = (): void => {
        clearTimeout(timer);
        abortSignal?.removeEventListener("abort", onAbort);
        this.requests.delete(requestId);
      };
      const fail = (error: Error): void => {
        finish();
        reject(error);
      };
      const onAbort = (): void => fail(abortError(abortSignal));
      const timer = setTimeout(() => fail(new Error("Raft leader request timed out")), timeoutMs);
      abortSignal?.addEventListener("abort", onAbort, { once: true });
      this.requests.set(requestId, {
        resolve: (envelope) => {
          finish();
          resolve(envelope);
        },
        reject: fail,
      });
      this.write(frame);
    });
  }

  close(): void {
    this.closed = true;
    this.disconnect(new RabbitMqRaftGroupError("Raft node is closing"));
  }

  private write(frame: Buffer): void {
    const now = performance.now();
    // After a pause the peer gets the full time again to show that it is there.
    if (this.unansweredSince === undefined || now - this.lastWriteAt >= ACKNOWLEDGE_INTERVAL_MS) {
      this.unansweredSince = now;
    }
    this.lastWriteAt = now;
    if (this.socket === undefined) this.connect();
    if (this.connected) {
      this.socket?.write(frame);
    } else if (this.socket !== undefined) {
      this.unsentFrames.push(frame);
      this.unsentBytes += frame.byteLength;
    }
  }

  private connect(): void {
    let socket: TLSSocket;
    try {
      socket = this.options.connect();
    } catch (error) {
      this.disconnect(error instanceof Error ? error : new Error(String(error)));
      return;
    }
    this.socket = socket;
    let failure: Error | undefined;
    const fail = (error: Error): void => {
      failure ??= error;
      socket.destroy();
    };
    const connectTimer = setTimeout(() => {
      fail(Object.assign(new Error("Raft peer connection timed out"), { code: "ETIMEDOUT" }));
    }, CONNECT_TIMEOUT_MS);
    const reader = new RaftFrameReader(this.options.maxFrameBytes);
    socket.setNoDelay(true);
    socket.setTimeout(IDLE_TIMEOUT_MS, () => {
      if (this.requests.size === 0) socket.destroy();
    });
    socket.on("error", fail);
    socket.once("close", () => {
      clearTimeout(connectTimer);
      if (this.socket === socket) {
        this.disconnect(failure ?? new RabbitMqRaftGroupError("Raft peer closed the request without a response"));
      }
      if (failure !== undefined && !this.closed) this.options.onError(failure);
    });
    // Nothing is written before the certificate of the peer has been checked.
    socket.once("secureConnect", () => {
      clearTimeout(connectTimer);
      if (this.socket !== socket) return;
      this.connected = true;
      const frames = this.unsentFrames;
      this.unsentFrames = [];
      this.unsentBytes = 0;
      socket.cork();
      for (const frame of frames) socket.write(frame);
      socket.uncork();
    });
    socket.on("data", (chunk: Buffer) => {
      if (this.socket !== socket) return;
      this.unansweredSince = undefined;
      try {
        for (const frame of reader.read(chunk)) {
          if (frame.byteLength === 0) continue;
          const { envelope, requestId } = this.options.decode(frame);
          // The request may have timed out in the meantime.
          if (requestId !== undefined) this.requests.get(requestId)?.resolve(envelope);
        }
      } catch (error) {
        fail(error instanceof Error ? error : new Error(String(error)));
      }
    });
  }

  private disconnect(error: Error): void {
    const socket = this.socket;
    this.socket = undefined;
    this.connected = false;
    this.unansweredSince = undefined;
    this.unsentFrames = [];
    this.unsentBytes = 0;
    this.reconnectAt = performance.now() + RECONNECT_DELAY_MS;
    socket?.destroy();
    for (const request of [...this.requests.values()]) request.reject(error);
  }
}

function abortError(signal: AbortSignal | undefined): Error {
  return signal?.reason instanceof Error ? signal.reason : new Error("Raft proposal was aborted");
}
