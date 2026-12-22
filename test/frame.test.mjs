import assert from "node:assert/strict";
import test from "node:test";
import {
  AMQP_FRAME_END,
  AmqpProtocolError,
  DEFAULT_MAX_FRAME_SIZE,
  FrameDecoder,
  FrameType,
  decodeFrame,
  encodeFrame,
  encodeProtocolHeader,
  isAmqp091ProtocolHeader,
} from "../dist/index.js";

test("encodes the AMQP 0-9-1 protocol header", () => {
  const header = encodeProtocolHeader();

  assert.equal(header.toString("hex"), "414d515000000901");
  assert.equal(isAmqp091ProtocolHeader(header), true);
  assert.equal(isAmqp091ProtocolHeader(Buffer.from("AMQP")), false);
  assert.equal(isAmqp091ProtocolHeader(Buffer.from("414d515000000902", "hex")), false);
});

test("encodes and decodes method, header, body, and heartbeat frames", () => {
  const frames = [
    { type: FrameType.Method, channel: 1, payload: Buffer.from([0x00, 0x0a, 0x00, 0x0a]) },
    { type: FrameType.Header, channel: 1, payload: Buffer.from([0x00, 0x3c]) },
    { type: FrameType.Body, channel: 1, payload: Buffer.from("message body") },
    { type: FrameType.Heartbeat, channel: 0, payload: Buffer.alloc(0) },
  ];

  for (const frame of frames) {
    const encoded = encodeFrame(frame);
    assert.deepEqual(decodeFrame(encoded), frame);
    assert.equal(encoded.at(-1), AMQP_FRAME_END);
  }
});

test("encodes a heartbeat with the expected frame bytes", () => {
  assert.equal(
    encodeFrame({ type: FrameType.Heartbeat, channel: 0, payload: Buffer.alloc(0) }).toString("hex"),
    "08000000000000ce",
  );
});

test("decodes frames incrementally across every header and payload boundary", () => {
  const frame = encodeFrame({
    type: FrameType.Body,
    channel: 37,
    payload: Buffer.from([0, 1, 2, 3, 4, 5]),
  });
  const decoder = new FrameDecoder();
  const output = [];

  for (const byte of frame) {
    output.push(...decoder.push(Buffer.from([byte])));
  }
  decoder.finish();

  assert.deepEqual(output, [{
    type: FrameType.Body,
    channel: 37,
    payload: Buffer.from([0, 1, 2, 3, 4, 5]),
  }]);
});

test("decodes multiple frames from one input chunk", () => {
  const first = encodeFrame({ type: FrameType.Method, channel: 1, payload: Buffer.from([1]) });
  const second = encodeFrame({ type: FrameType.Body, channel: 2, payload: Buffer.from([2, 3]) });
  const decoder = new FrameDecoder();

  assert.deepEqual(decoder.push(Buffer.concat([first, second])), [
    { type: FrameType.Method, channel: 1, payload: Buffer.from([1]) },
    { type: FrameType.Body, channel: 2, payload: Buffer.from([2, 3]) },
  ]);
  decoder.finish();
});

test("keeps incomplete trailing bytes for the next input chunk", () => {
  const first = encodeFrame({ type: FrameType.Method, channel: 1, payload: Buffer.from([1]) });
  const second = encodeFrame({ type: FrameType.Body, channel: 2, payload: Buffer.from([2, 3]) });
  const decoder = new FrameDecoder();

  assert.deepEqual(decoder.push(Buffer.concat([first, second.subarray(0, 5)])), [
    { type: FrameType.Method, channel: 1, payload: Buffer.from([1]) },
  ]);
  assert.deepEqual(decoder.push(second.subarray(5)), [
    { type: FrameType.Body, channel: 2, payload: Buffer.from([2, 3]) },
  ]);
  decoder.finish();
});

test("copies payload bytes so later input mutations cannot change decoded frames", () => {
  const encoded = encodeFrame({ type: FrameType.Body, channel: 4, payload: Buffer.from([7, 8]) });
  const frame = decodeFrame(encoded);
  encoded[7] = 99;

  assert.deepEqual(frame.payload, Buffer.from([7, 8]));
});

test("enforces the configured frame size on encode and decode", () => {
  const frame = { type: FrameType.Body, channel: 1, payload: Buffer.alloc(8) };
  const encoded = encodeFrame(frame);

  assert.throws(() => encodeFrame(frame, { maxFrameSize: 15 }), AmqpProtocolError);
  assert.throws(() => decodeFrame(encoded, { maxFrameSize: 15 }), AmqpProtocolError);
  assert.equal(decodeFrame(encoded, { maxFrameSize: 0 }).payload.byteLength, 8);
  assert.equal(DEFAULT_MAX_FRAME_SIZE, 131_072);
});

test("updates the decoder frame size after connection tuning", () => {
  const frame = encodeFrame({
    type: FrameType.Method,
    channel: 0,
    payload: Buffer.from([1, 2]),
  });
  const decoder = new FrameDecoder({ maxFrameSize: 8 });

  assert.throws(() => decodeFrame(frame, { maxFrameSize: 8 }), AmqpProtocolError);
  decoder.setMaxFrameSize(10);
  assert.equal(decoder.push(frame)[0]?.type, FrameType.Method);
});

test("rejects unknown frame types, invalid trailers, and extra frame bytes", () => {
  const valid = encodeFrame({ type: FrameType.Method, channel: 1, payload: Buffer.alloc(0) });
  const unknownType = Buffer.from(valid);
  unknownType[0] = 4;
  const invalidTrailer = Buffer.from(valid);
  invalidTrailer[invalidTrailer.length - 1] = 0;

  assert.throws(() => decodeFrame(unknownType), AmqpProtocolError);
  assert.throws(() => decodeFrame(invalidTrailer), AmqpProtocolError);
  assert.throws(() => decodeFrame(Buffer.concat([valid, valid])), /Trailing bytes/);
});

test("validates heartbeat channel and payload constraints", () => {
  assert.throws(
    () => encodeFrame({ type: FrameType.Heartbeat, channel: 1, payload: Buffer.alloc(0) }),
    /heartbeat frames require channel 0/,
  );
  assert.throws(
    () => encodeFrame({ type: FrameType.Heartbeat, channel: 0, payload: Buffer.from([1]) }),
    /heartbeat frames require channel 0/,
  );
});

test("validates channel ranges and maximum frame size configuration", () => {
  assert.throws(
    () => encodeFrame({ type: FrameType.Method, channel: 65_536, payload: Buffer.alloc(0) }),
    /channel must be an integer/,
  );
  assert.throws(() => new FrameDecoder({ maxFrameSize: 7 }), RangeError);
  assert.throws(() => new FrameDecoder({ maxFrameSize: -1 }), RangeError);
});

test("reports incomplete frames when the input stream ends", () => {
  const decoder = new FrameDecoder();
  const valid = encodeFrame({ type: FrameType.Method, channel: 1, payload: Buffer.from([1]) });

  decoder.push(valid.subarray(0, 6));
  assert.throws(() => decoder.finish(), /incomplete AMQP frame/);
  assert.throws(() => decoder.push(valid), /failed state/);
});

test("marks the decoder failed after malformed input", () => {
  const decoder = new FrameDecoder();

  assert.throws(() => decoder.push(Buffer.from([4, 0, 0, 0, 0, 0, 0])), AmqpProtocolError);
  assert.throws(() => decoder.push(Buffer.alloc(0)), /failed state/);
});
