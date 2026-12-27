import assert from "node:assert/strict";
import test from "node:test";
import {
  DEFAULT_RABBITMQ_STREAM_FRAME_MAX_BYTES,
  RabbitMqStreamFrameDecoder,
  RabbitMqStreamReader,
  RabbitMqStreamProtocolError,
  RabbitMqStreamWriter,
  decodeRabbitMqStreamFrame,
  encodeRabbitMqStreamFrame,
} from "../dist/index.js";

test("encodes and decodes RabbitMQ Stream frames in big-endian order", () => {
  const frame = {
    key: 0x000f,
    version: 1,
    payload: Buffer.from([0x11, 0x22, 0x33, 0x44]),
  };
  const encoded = encodeRabbitMqStreamFrame(frame);

  assert.equal(DEFAULT_RABBITMQ_STREAM_FRAME_MAX_BYTES, 1_048_576);
  assert.equal(encoded.toString("hex"), "00000008000f000111223344");
  assert.deepEqual(decodeRabbitMqStreamFrame(encoded), frame);
});

test("decodes RabbitMQ Stream frames across every byte boundary", () => {
  const encoded = encodeRabbitMqStreamFrame({
    key: 0x0015,
    version: 1,
    payload: Buffer.from([0, 1, 2, 3, 4]),
  });
  const decoder = new RabbitMqStreamFrameDecoder();
  const frames = [];

  for (const byte of encoded) frames.push(...decoder.push(Buffer.from([byte])));
  decoder.finish();
  assert.deepEqual(frames, [{
    key: 0x0015,
    version: 1,
    payload: Buffer.from([0, 1, 2, 3, 4]),
  }]);
});

test("decodes multiple RabbitMQ Stream frames from one chunk", () => {
  const first = encodeRabbitMqStreamFrame({ key: 1, version: 1, payload: Buffer.from([9]) });
  const second = encodeRabbitMqStreamFrame({ key: 2, version: 2, payload: Buffer.from([8, 7]) });
  const decoder = new RabbitMqStreamFrameDecoder();

  assert.deepEqual(decoder.push(Buffer.concat([first, second])), [
    { key: 1, version: 1, payload: Buffer.from([9]) },
    { key: 2, version: 2, payload: Buffer.from([8, 7]) },
  ]);
  decoder.finish();
});

test("validates RabbitMQ Stream frame sizes and configured limits", () => {
  const encoded = encodeRabbitMqStreamFrame({ key: 1, version: 1, payload: Buffer.from([1]) });
  const tooSmall = Buffer.from(encoded);
  tooSmall.writeUInt32BE(3, 0);

  assert.throws(() => decodeRabbitMqStreamFrame(tooSmall), RabbitMqStreamProtocolError);
  assert.throws(
    () => decodeRabbitMqStreamFrame(encoded, { maxFrameSize: 4 }),
    /exceeds configured maximum/,
  );
  assert.throws(
    () => decodeRabbitMqStreamFrame(Buffer.concat([encoded, encoded])),
    /Trailing bytes/,
  );
  assert.throws(() => encodeRabbitMqStreamFrame({ key: 0x1_0000, version: 1, payload: Buffer.alloc(0) }));
  assert.throws(() => encodeRabbitMqStreamFrame({ key: 1, version: -1, payload: Buffer.alloc(0) }));
});

test("reports incomplete RabbitMQ Stream frames and poisons malformed decoders", () => {
  const frame = encodeRabbitMqStreamFrame({ key: 1, version: 1, payload: Buffer.from([1, 2]) });
  const truncated = new RabbitMqStreamFrameDecoder();
  truncated.push(frame.subarray(0, 7));
  assert.throws(() => truncated.finish(), /incomplete RabbitMQ Stream frame/);
  assert.throws(() => truncated.push(frame), /failed state/);

  const malformed = new RabbitMqStreamFrameDecoder();
  assert.throws(() => malformed.push(Buffer.from("0000000300000000", "hex")), RabbitMqStreamProtocolError);
  assert.throws(() => malformed.push(Buffer.alloc(0)), /failed state/);
});

test("encodes and reads signed and unsigned RabbitMQ Stream integer values", () => {
  const writer = new RabbitMqStreamWriter()
    .writeInt8(-2)
    .writeUint8(0xfe)
    .writeInt16(-3)
    .writeUint16(0xfffe)
    .writeInt32(-4)
    .writeUint32(0xffff_fffe)
    .writeInt64(-(1n << 63n))
    .writeUint64((1n << 64n) - 1n);
  const reader = new RabbitMqStreamReader(writer.toBuffer());

  assert.equal(reader.readInt8(), -2);
  assert.equal(reader.readUint8(), 0xfe);
  assert.equal(reader.readInt16(), -3);
  assert.equal(reader.readUint16(), 0xfffe);
  assert.equal(reader.readInt32(), -4);
  assert.equal(reader.readUint32(), 0xffff_fffe);
  assert.equal(reader.readInt64(), -(1n << 63n));
  assert.equal(reader.readUint64(), (1n << 64n) - 1n);
  reader.expectEnd();
});

test("encodes nullable RabbitMQ Stream bytes and strings and counted arrays", () => {
  const writer = new RabbitMqStreamWriter()
    .writeBytes(Buffer.from([0, 0xff]))
    .writeBytes(null)
    .writeString("\uFEFFcafé")
    .writeString(null)
    .writeArray([4, 9, 16], (output, value) => output.writeUint16(value));
  const reader = new RabbitMqStreamReader(writer.toBuffer());

  assert.deepEqual(reader.readBytes(), Buffer.from([0, 0xff]));
  assert.equal(reader.readBytes(), null);
  assert.equal(reader.readString(), "\uFEFFcafé");
  assert.equal(reader.readString(), null);
  assert.deepEqual(reader.readArray((input) => input.readUint16()), [4, 9, 16]);
  reader.expectEnd();
});

test("rejects truncated, malformed, oversized, and trailing RabbitMQ Stream values", () => {
  assert.throws(() => new RabbitMqStreamReader(Buffer.from("00000002aa", "hex")).readBytes(), RabbitMqStreamProtocolError);
  assert.throws(() => new RabbitMqStreamReader(Buffer.from("0001ff", "hex")).readString(), /invalid UTF-8/);
  assert.throws(() => new RabbitMqStreamReader(Buffer.from("ffffffff", "hex")).readArray(() => 0), /non-negative/);
  assert.throws(
    () => new RabbitMqStreamReader(Buffer.from("00000002", "hex"), 1).readArray(() => 0),
    /exceeds configured maximum/,
  );
  assert.throws(() => new RabbitMqStreamReader(Buffer.from([1])).expectEnd(), /Trailing bytes/);
  assert.throws(() => new RabbitMqStreamWriter().writeUint8(0x100));
  assert.throws(() => new RabbitMqStreamWriter().writeUint64(-1n));
});
