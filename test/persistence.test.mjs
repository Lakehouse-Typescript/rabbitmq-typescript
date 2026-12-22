import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { appendFileSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { applyJournalEvent, createEmptySnapshot, RabbitMqJournal } from "../dist/broker/persistence.js";

function temporaryDirectory() {
  return mkdtempSync(join(tmpdir(), "rabbitmq-journal-"));
}

function exchangeEvent(name) {
  return {
    type: "exchange.declare",
    exchange: {
      name,
      type: "topic",
      durable: true,
      autoDelete: false,
      internal: false,
      arguments: "AAAAAA==",
    },
  };
}

function storedStreamMessage(id, offset, timestampMs, body) {
  return {
    id,
    exchange: "",
    routingKey: "stream-storage-test",
    body: Buffer.from(body).toString("base64"),
    contentHeader: "",
    redelivered: false,
    deliveryAttempted: false,
    streamOffset: String(offset),
    streamTimestampMs: String(timestampMs),
  };
}

test("replays complete journal events and discards an incomplete final write", async () => {
  const dataDirectory = temporaryDirectory();
  try {
    const journal = new RabbitMqJournal(dataDirectory);
    await journal.open();
    await journal.append(exchangeEvent("durable-events"));
    await journal.abort();
    appendFileSync(join(dataDirectory, "rabbitmq-typescript.journal"), "{\"version\":1");

    const reopened = new RabbitMqJournal(dataDirectory);
    const state = await reopened.open();
    assert.deepEqual(state.exchanges.map((exchange) => exchange.name), ["durable-events"]);
    await reopened.close(state);
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("replays exchange deletion cascades after a queue or downstream exchange disappears", () => {
  const queueBound = {
    version: 1,
    exchanges: [{
      name: "auto-delete-queue-source",
      type: "direct",
      durable: true,
      autoDelete: true,
      internal: false,
      arguments: "AAAAAA==",
    }],
    queues: [{
      name: "transient-target",
      durable: true,
      autoDelete: false,
      arguments: "AAAAAA==",
      messages: [],
    }],
    bindings: [{
      queueName: "transient-target",
      exchangeName: "auto-delete-queue-source",
      routingKey: "key",
      arguments: "AAAAAA==",
    }],
    exchangeBindings: [],
  };
  const afterQueueDelete = applyJournalEvent(queueBound, {
    type: "queue.delete",
    name: "transient-target",
  });
  assert.deepEqual(afterQueueDelete.exchanges, []);

  const exchangeBound = {
    version: 1,
    exchanges: [
      {
        name: "auto-delete-upstream",
        type: "direct",
        durable: true,
        autoDelete: true,
        internal: false,
        arguments: "AAAAAA==",
      },
      {
        name: "downstream",
        type: "direct",
        durable: true,
        autoDelete: false,
        internal: false,
        arguments: "AAAAAA==",
      },
    ],
    queues: [],
    bindings: [],
    exchangeBindings: [{
      source: "auto-delete-upstream",
      destination: "downstream",
      routingKey: "key",
      arguments: "AAAAAA==",
    }],
  };
  const afterExchangeDelete = applyJournalEvent(exchangeBound, {
    type: "exchange.delete",
    name: "downstream",
  });
  assert.deepEqual(afterExchangeDelete.exchanges, []);
});

test("checks journal integrity and releases the data directory lock after errors", async () => {
  const dataDirectory = temporaryDirectory();
  try {
    const journal = new RabbitMqJournal(dataDirectory);
    await journal.open();
    await journal.append(exchangeEvent("durable-events"));
    await journal.abort();

    const journalPath = join(dataDirectory, "rabbitmq-typescript.journal");
    const original = readFileSync(journalPath, "utf8");
    writeFileSync(journalPath, original.replace("durable-events", "altered-events"));
    await assert.rejects(new RabbitMqJournal(dataDirectory).open(), /checksum/);

    writeFileSync(journalPath, original);
    const recovered = new RabbitMqJournal(dataDirectory);
    const snapshot = await recovered.open();
    assert.equal(snapshot.exchanges[0]?.name, "durable-events");
    await recovered.close(snapshot);
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("prevents concurrent brokers from opening the same data directory", async () => {
  const dataDirectory = temporaryDirectory();
  try {
    const first = new RabbitMqJournal(dataDirectory);
    await first.open();
    const second = new RabbitMqJournal(dataDirectory);
    await assert.rejects(second.open(), /already open/);
    await first.abort();

    const recovered = new RabbitMqJournal(dataDirectory);
    const snapshot = await recovered.open();
    await recovered.close(snapshot);
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("stores retained stream entries in segment files across journal checkpoints", async () => {
  const dataDirectory = temporaryDirectory();
  const queueName = "stream-segment-storage";
  const queue = {
    name: queueName,
    durable: true,
    autoDelete: false,
    arguments: "AAAAAA==",
    messages: [],
  };
  const firstMessage = storedStreamMessage("stream-storage-first", 0, 1_000, "first");
  const retainedMessage = storedStreamMessage("stream-storage-retained", 1, 2_000, "retained");
  let snapshot = applyJournalEvent(createEmptySnapshot(), { type: "queue.declare", queue });
  try {
    const journal = new RabbitMqJournal(dataDirectory);
    await journal.open();
    await journal.append({ type: "queue.declare", queue });
    const firstAppend = {
      type: "stream.append",
      queueName,
      message: firstMessage,
      segmentStartOffset: "0",
      firstOffset: "0",
      nextOffset: "1",
      evictedMessageIds: [],
      evictedSegmentStartOffsets: [],
    };
    await journal.append(firstAppend);
    snapshot = applyJournalEvent(snapshot, { ...firstAppend, message: undefined });
    const retainedAppend = {
      type: "stream.append",
      queueName,
      message: retainedMessage,
      segmentStartOffset: "1",
      firstOffset: "1",
      nextOffset: "2",
      evictedMessageIds: [firstMessage.id],
      evictedSegmentStartOffsets: ["0"],
    };
    await journal.append(retainedAppend);
    snapshot = applyJournalEvent(snapshot, { ...retainedAppend, message: undefined });
    const queueSegmentDirectory = join(
      dataDirectory,
      "rabbitmq-typescript.streams",
      createHash("sha256").update(queueName).digest("hex"),
    );
    assert.deepEqual(readdirSync(queueSegmentDirectory), ["segment-00000000000000000001.log"]);
    await journal.close(snapshot);
    const segmentPath = join(queueSegmentDirectory, readdirSync(queueSegmentDirectory)[0]);
    const completeSegmentLength = statSync(segmentPath).size;
    const partialFrame = Buffer.alloc(7);
    partialFrame.writeUInt32BE(100, 0);
    partialFrame.write("partial", 4);
    appendFileSync(segmentPath, partialFrame);

    const journalText = readFileSync(join(dataDirectory, "rabbitmq-typescript.journal"), "utf8");
    assert.equal(journalText.includes(Buffer.from("retained").toString("base64")), false);

    const reopened = new RabbitMqJournal(dataDirectory);
    const restored = await reopened.open();
    assert.equal(restored.queues[0]?.streamFirstOffset, "1");
    assert.equal(restored.queues[0]?.streamNextOffset, "2");
    assert.deepEqual(restored.queues[0]?.messages, []);
    assert.deepEqual(
      (await reopened.readStreamEntries(queueName, "1", "2")).map((entry) => entry.message),
      [retainedMessage],
    );
    assert.equal(statSync(segmentPath).size, completeSegmentLength);
    const metadata = await reopened.readStreamEntryMetadata(queueName, "1", "2");
    assert.equal(metadata[0]?.message.body, "");
    assert.equal(metadata[0]?.message.id, retainedMessage.id);
    assert.equal(metadata[0]?.messageSizeBytes, String(Buffer.byteLength(retainedMessage.body, "base64") + 24));
    assert.deepEqual((await reopened.readStreamEntry(queueName, "1"))?.message, retainedMessage);
    await reopened.close(restored);
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("uses the newest recovered record when a stream offset is appended again", async () => {
  const dataDirectory = temporaryDirectory();
  const queueName = "stream-recovered-offset";
  const queue = {
    name: queueName,
    durable: true,
    autoDelete: false,
    arguments: "AAAAAA==",
    messages: [],
  };
  const original = storedStreamMessage("stream-offset-original", 0, 1_000, "original");
  const replacement = storedStreamMessage("stream-offset-replacement", 0, 2_000, "replacement");
  let snapshot = applyJournalEvent(createEmptySnapshot(), { type: "queue.declare", queue });
  try {
    const journal = new RabbitMqJournal(dataDirectory);
    await journal.open();
    await journal.append({ type: "queue.declare", queue });
    await journal.importStreamEntries(queueName, [{
      offset: "0",
      timestampMs: "1000",
      segmentStartOffset: "0",
      message: original,
    }]);
    await journal.close(snapshot);

    const reopened = new RabbitMqJournal(dataDirectory);
    snapshot = await reopened.open();
    await reopened.importStreamEntries(queueName, [{
      offset: "0",
      timestampMs: "2000",
      segmentStartOffset: "0",
      message: replacement,
    }]);
    assert.deepEqual((await reopened.readStreamEntry(queueName, "0"))?.message, replacement);
    await reopened.close(snapshot);
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});
