import assert from "node:assert/strict";
import test from "node:test";
import {
  encodeRabbitMqStreamQueueCommand,
  RabbitMqStreamQueueStateMachine,
} from "../dist/broker/stream-queue.js";
import { parseRabbitMqStreamOffsetSpec } from "../dist/broker/state.js";

function createMessage(id) {
  return {
    id,
    exchange: "",
    routingKey: "stream-test",
    body: Buffer.from(id).toString("base64"),
    contentHeader: Buffer.from("header").toString("base64"),
    redelivered: false,
    deliveryAttempted: false,
  };
}

function createStream(options = {}) {
  return new RabbitMqStreamQueueStateMachine({
    initialOffset: options.initialOffset ?? 0n,
    maxLengthBytes: options.maxLengthBytes,
    maxAgeMs: options.maxAgeMs,
    maxSegmentSizeBytes: options.maxSegmentSizeBytes ?? 1024n,
  });
}

test("assigns stable append offsets and supports independent replay positions", () => {
  const stream = createStream({ initialOffset: 8n });
  stream.appendLocal(createMessage("first"), 1_000n);
  stream.appendLocal(createMessage("second"), 2_000n);

  assert.equal(stream.firstOffset, 8n);
  assert.equal(stream.nextOffset, 10n);
  assert.equal(stream.resolveOffset({ type: "first" }), 8n);
  assert.equal(stream.resolveOffset({ type: "next" }), 10n);
  assert.equal(stream.resolveOffset({ type: "last" }), 9n);
  assert.equal(stream.resolveOffset({ type: "offset", value: 9n }), 9n);
  assert.equal(stream.resolveOffset({ type: "offset", value: 99n }), 10n);
  assert.equal(stream.resolveOffset({ type: "timestamp", value: 1_500n }), 9n);
  assert.equal(stream.readAtOrAfter(8n)?.message.id, "first");
  assert.equal(stream.readAtOrAfter(9n)?.message.id, "second");
  assert.equal(stream.readAtOrAfter(10n), undefined);

  const restored = createStream({ initialOffset: 8n });
  restored.restore(stream.snapshot());
  assert.equal(restored.readAtOrAfter(8n)?.message.id, "first");
  assert.equal(restored.readAtOrAfter(9n)?.message.streamOffset, "9");
  assert.equal(restored.nextOffset, 10n);
});

test("resolves timestamps to the earliest matching append within a segment", () => {
  const stream = createStream({ maxSegmentSizeBytes: 1_024n });
  stream.appendLocal(createMessage("first"), 1_000n);
  stream.appendLocal(createMessage("second"), 2_000n);
  stream.appendLocal(createMessage("third"), 3_000n);

  assert.equal(stream.resolveOffset({ type: "timestamp", value: 1_500n }), 1n);
  assert.equal(stream.resolveOffset({ type: "timestamp", value: 3_500n }), 3n);
});

test("retains at least one segment and advances the first available offset", () => {
  const stream = createStream({ maxLengthBytes: 80n, maxSegmentSizeBytes: 50n });
  const first = stream.appendLocal(createMessage("first"), 1_000n);
  const second = stream.appendLocal(createMessage("second"), 2_000n);
  const third = stream.appendLocal(createMessage("third"), 3_000n);

  assert.equal(first.offset, 0n);
  assert.equal(second.offset, 1n);
  assert.equal(third.offset, 2n);
  assert.equal(stream.firstOffset, 1n);
  assert.equal(stream.nextOffset, 3n);
  assert.equal(stream.readAtOrAfter(0n)?.message.id, "second");
  assert.deepEqual(stream.snapshot().entries.map((entry) => entry.offset), ["1", "2"]);
});

test("applies age retention at segment boundaries", () => {
  const stream = createStream({ maxAgeMs: 10n, maxSegmentSizeBytes: 50n });
  stream.appendLocal(createMessage("oldest"), 100n);
  stream.appendLocal(createMessage("old"), 105n);
  stream.appendLocal(createMessage("current"), 200n);

  assert.equal(stream.firstOffset, 2n);
  assert.equal(stream.readAtOrAfter(0n)?.message.id, "current");
});

test("defers age retention while the active segment stays open", () => {
  const stream = createStream({ maxAgeMs: 10n, maxSegmentSizeBytes: 1_000n });
  stream.appendLocal(createMessage("old"), 100n);
  stream.appendLocal(createMessage("rollover"), 200n);
  stream.appendLocal(createMessage("recent"), 205n);

  assert.equal(stream.firstOffset, 0n);
  assert.equal(stream.readAtOrAfter(0n)?.message.id, "old");
});

test("counts decoded message bytes for stream retention", () => {
  const stream = createStream({ maxLengthBytes: 62n, maxSegmentSizeBytes: 31n });
  stream.appendLocal(createMessage("a"), 100n);
  stream.appendLocal(createMessage("b"), 200n);

  assert.equal(stream.firstOffset, 0n);
  assert.deepEqual(stream.snapshot().entries.map((entry) => entry.message.id), ["a", "b"]);
});

test("replicated append commands enforce ordered offsets and report retention", () => {
  const stream = createStream({ maxLengthBytes: 80n, maxSegmentSizeBytes: 50n });
  const apply = (offset, id, timestampMs) => stream.apply(encodeRabbitMqStreamQueueCommand({
    version: 1,
    type: "append",
    offset: String(offset),
    timestampMs: String(timestampMs),
    message: createMessage(id),
  }));

  assert.deepEqual(apply(0, "first", 100), {
    ok: true,
    offset: "0",
    firstOffset: "0",
    nextOffset: "1",
    evictedMessageIds: [],
  });
  assert.equal(apply(3, "invalid", 200).ok, false);
  const result = apply(1, "second", 200);
  assert.equal(result.ok, true);
  assert.deepEqual(result.evictedMessageIds, []);
  const evicted = apply(2, "third", 300);
  assert.equal(evicted.firstOffset, "1");
  assert.deepEqual(evicted.evictedMessageIds, ["first"]);
});

test("replicates named publisher sequences with appends and filters duplicate IDs", () => {
  const stream = createStream({});
  const publish = (target, publishingId, messageId) => target.apply(encodeRabbitMqStreamQueueCommand({
    version: 1,
    type: "append",
    timestampMs: String(publishingId),
    publisher: { reference: "orders-writer", publishingId: String(publishingId) },
    message: createMessage(messageId),
  }));

  const first = publish(stream, 10n, "first");
  assert.equal(first.ok, true);
  assert.equal(first.offset, "0");
  assert.equal(stream.queryPublisherSequence("orders-writer"), 10n);

  const duplicate = publish(stream, 10n, "duplicate");
  assert.equal(duplicate.ok, true);
  assert.equal(duplicate.deduplicated, true);
  assert.equal(stream.nextOffset, 1n);

  const lower = publish(stream, 9n, "out-of-order");
  assert.equal(lower.deduplicated, true);
  assert.equal(stream.nextOffset, 1n);

  const second = publish(stream, 11n, "second");
  assert.equal(second.offset, "1");
  assert.equal(stream.nextOffset, 2n);

  const restored = createStream({});
  restored.restore(stream.snapshot());
  assert.equal(restored.queryPublisherSequence("orders-writer"), 11n);
  assert.equal(publish(restored, 11n, "duplicate-after-restore").deduplicated, true);
  assert.equal(restored.nextOffset, 2n);
});

test("parses AMQP stream offset values and age strings", () => {
  assert.deepEqual(parseRabbitMqStreamOffsetSpec(undefined), { type: "next" });
  assert.deepEqual(parseRabbitMqStreamOffsetSpec({ type: "longstr", value: "last" }), { type: "last" });
  assert.deepEqual(parseRabbitMqStreamOffsetSpec({ type: "long", value: 42n }), {
    type: "offset",
    value: 42n,
  });
  assert.deepEqual(parseRabbitMqStreamOffsetSpec({ type: "timestamp", value: 12n }), {
    type: "timestamp",
    value: 12_000n,
  });
  assert.deepEqual(parseRabbitMqStreamOffsetSpec({ type: "longstr", value: "1m" }, 100_000n), {
    type: "timestamp",
    value: 40_000n,
  });
  assert.throws(
    () => parseRabbitMqStreamOffsetSpec({ type: "longstr", value: "1m30s" }, 100_000n),
    (error) => error.replyCode === 406,
  );
  assert.throws(
    () => parseRabbitMqStreamOffsetSpec({ type: "longstr", value: "0s" }, 100_000n),
    (error) => error.replyCode === 406,
  );
  assert.throws(
    () => parseRabbitMqStreamOffsetSpec({ type: "long", value: -1n }),
    (error) => error.replyCode === 406,
  );
});
