const empty = Buffer.alloc(0);

// Own incoming fragments so callers can reuse their socket buffers immediately.
export class PendingBytes {
  private storage = empty;
  private start = 0;
  private end = 0;

  get byteLength(): number {
    return this.end - this.start;
  }

  get bytes(): Buffer {
    return this.storage.subarray(this.start, this.end);
  }

  append(chunk: Uint8Array): Buffer {
    const length = this.byteLength;
    if (this.end + chunk.byteLength > this.storage.length) {
      // Compact only after draining half the buffer. Otherwise grow geometrically.
      const needed = length + chunk.byteLength;
      if (needed <= this.storage.length && this.start >= this.storage.length / 2) {
        this.storage.copyWithin(0, this.start, this.end);
      } else {
        const next = Buffer.allocUnsafe(Math.max(needed, this.storage.length * 2));
        this.storage.copy(next, 0, this.start, this.end);
        this.storage = next;
      }
      this.start = 0;
      this.end = length;
    }
    this.storage.set(chunk, this.end);
    this.end += chunk.byteLength;
    return this.bytes;
  }

  consume(count: number): void {
    this.start += count;
    if (this.start === this.end) {
      this.clear();
    } else if (this.storage.length > 65536 && this.byteLength <= this.storage.length / 4) {
      // Release a large batch even if the next packet is only partly present.
      this.storage = Buffer.from(this.bytes);
      this.start = 0;
      this.end = this.storage.length;
    }
  }

  clear(): void {
    this.storage = empty;
    this.start = this.end = 0;
  }
}
