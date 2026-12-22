import { Duplex } from "node:stream";
import WebSocket from "ws";

export class RabbitMqMqttWebSocketTransport extends Duplex {
  constructor(
    private readonly websocket: WebSocket,
    readonly remoteAddress: string | undefined,
  ) {
    super({ allowHalfOpen: false });
    websocket.binaryType = "nodebuffer";
    websocket.on("message", (data, isBinary) => {
      if (!isBinary) {
        websocket.close(1003, "MQTT requires binary WebSocket messages");
        this.push(null);
        return;
      }
      if (!this.push(rawDataToBuffer(data))) websocket.pause();
    });
    websocket.on("close", () => this.push(null));
    websocket.on("error", (error) => this.destroy(error));
  }

  override _read(): void {
    this.websocket.resume();
  }

  override _write(
    chunk: Buffer,
    _encoding: BufferEncoding,
    callback: (error?: Error | null) => void,
  ): void {
    if (this.websocket.readyState !== WebSocket.OPEN) {
      callback(new Error("MQTT WebSocket is closed"));
      return;
    }
    this.websocket.send(chunk, { binary: true, compress: false }, callback);
  }

  override _final(callback: (error?: Error | null) => void): void {
    if (this.websocket.readyState === WebSocket.OPEN) this.websocket.close(1000);
    callback();
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    if (this.websocket.readyState !== WebSocket.CLOSED) this.websocket.terminate();
    callback(error);
  }
}

function rawDataToBuffer(data: WebSocket.RawData): Buffer {
  if (Buffer.isBuffer(data)) return data;
  if (data instanceof ArrayBuffer) return Buffer.from(data);
  return Buffer.concat(data);
}
