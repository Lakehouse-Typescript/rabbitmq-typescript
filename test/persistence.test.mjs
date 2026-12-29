import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { appendFileSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { OrderedReplies } from "../dist/broker/ordered-replies.js";
import { applyJournalEvent, createEmptySnapshot, RabbitMqJournal } from "../dist/broker/persistence.js";
import { BrokerState } from "../dist/broker/state.js";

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

test("recovers from a failed journal write with a checkpoint", async () => {
  const dataDirectory = temporaryDirectory();
  try {
    const journal = new RabbitMqJournal(dataDirectory);
    let state = await journal.open();
    await journal.append(exchangeEvent("before"));
    await journal.sync();
    state = applyJournalEvent(state, exchangeEvent("before"));

    // The disk refuses one write.
    const { handle } = journal;
    journal.handle = {
      appendFile: async () => { throw new Error("no space left on device"); },
      close: () => handle.close(),
    };
    await journal.append(exchangeEvent("refused"));
    await assert.rejects(journal.sync(), /no space left on device/);
    await assert.rejects(journal.append(exchangeEvent("refused-too")), /no space left on device/);
    assert.equal(journal.needsCheckpoint(), true);

    await journal.checkpoint(state);
    await journal.append(exchangeEvent("after"));
    await journal.sync();
    await journal.abort();

    const reopened = new RabbitMqJournal(dataDirectory);
    const recovered = await reopened.open();
    assert.deepEqual(recovered.exchanges.map(({ name }) => name).sort(), ["after", "before"]);
    await reopened.abort();
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("restores a checkpoint whose messages are spread over several records", async () => {
  const dataDirectory = temporaryDirectory();
  try {
    const journal = new RabbitMqJournal(dataDirectory);
    const messages = Array.from({ length: 40 }, (_, index) => ({
      id: "message-" + index,
      exchange: "",
      routingKey: "large",
      body: Buffer.alloc(100_000, index).toString("base64"),
      contentHeader: "",
      redelivered: false,
      deliveryAttempted: false,
    }));
    const empty = await journal.open();
    const state = applyJournalEvent(empty, {
      type: "queue.declare",
      queue: {
        name: "large",
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: "AAAAAA==",
        messages: [],
      },
    });
    await journal.close({ ...state, queues: state.queues.map((queue) => ({ ...queue, messages })) });
    const lines = readFileSync(join(dataDirectory, "rabbitmq-typescript.journal"), "utf8").trim().split("\n");
    assert.ok(lines.length > 3);

    const reopened = new RabbitMqJournal(dataDirectory);
    const recovered = await reopened.open();
    assert.deepEqual(recovered.queues[0].messages, messages);
    await reopened.abort();
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("journal replay removes bindings using the original field order", async () => {
  const broker = new BrokerState();
  let state = createEmptySnapshot();
  await broker.attachJournal({
    append: async (event) => { state = applyJournalEvent(state, event); },
    sync: async () => undefined,
    needsCheckpoint: () => false,
    checkpoint: async () => undefined,
  });
  const common = { durable: true, autoDelete: false, arguments: [] };
  await broker.declareQueue("q", { ...common, exclusive: false }, "owner", false);
  await broker.declareExchange("e", { ...common, type: "fanout", internal: false }, false);
  const args = [["site", { type: "longstr", value: "uk" }], ["event", { type: "void" }]];
  await broker.bindQueue("q", "amq.headers", "", args, "owner");
  await broker.bindExchange("e", "amq.headers", "", args);
  assert.equal(state.bindings.length, 1);
  assert.equal(state.exchangeBindings.length, 1);
  await broker.unbindQueue("q", "amq.headers", "", [...args].reverse(), "owner");
  await broker.unbindExchange("e", "amq.headers", "", [...args].reverse());
  assert.deepEqual(state.bindings, []);
  assert.deepEqual(state.exchangeBindings, []);
});

test("reports a message as stored only after the disk sync", async () => {
  const broker = new BrokerState();
  let finishSync;
  await broker.attachJournal({
    append: async () => undefined,
    sync: () => new Promise((resolve, reject) => { finishSync = { resolve, reject }; }),
    needsCheckpoint: () => false,
    checkpoint: async () => undefined,
  });
  const declared = broker.declareQueue(
    "synced",
    { durable: true, exclusive: false, autoDelete: false, arguments: [] },
    "owner",
    false,
  );
  while (finishSync === undefined) await new Promise((resolve) => setImmediate(resolve));
  finishSync.resolve();
  await declared;

  const publish = (id) => broker.publish("", "synced", {
    id,
    body: Buffer.from(id),
    properties: { deliveryMode: 2 },
    exchange: "",
    routingKey: "synced",
    redelivered: false,
    deliveryAttempted: false,
  }, undefined, undefined, { deferPersistence: true });
  const first = await publish("first");
  let stored = false;
  void first.persisted.then(() => { stored = true; });
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(stored, false);
  finishSync.resolve();
  assert.deepEqual(await first.persisted, { rejected: false });

  const second = await publish("second");
  finishSync.reject(new Error("disk failure"));
  await assert.rejects(second.persisted, /disk failure/);
});

test("sends publisher replies in order once each message is stored", async () => {
  const errors = [];
  const replies = new OrderedReplies((error) => errors.push(error.message));
  const sent = [];
  let storeFirst;
  const first = new Promise((resolve) => { storeFirst = resolve; });
  await replies.send(first, async (failure, result) => { sent.push(["first", failure, result]); });
  await replies.send(Promise.reject(new Error("lost")), async (failure) => { sent.push(["second", failure.message]); });
  await replies.send(undefined, async () => { sent.push(["third"]); });
  await replies.send(undefined, async () => { throw new Error("connection is gone"); });
  await new Promise((resolve) => setTimeout(resolve, 10));
  assert.deepEqual(sent, []);
  storeFirst({ rejected: true });
  await replies.drain();
  assert.deepEqual(sent, [["first", undefined, { rejected: true }], ["second", "lost"], ["third"]]);
  assert.deepEqual(errors, ["connection is gone"]);
  await replies.send(undefined, async () => { sent.push(["fourth"]); });
  assert.deepEqual(sent.at(-1), ["fourth"]);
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

test("journal refuses a lost durable prefix before repair or checkpoint cleanup", async () => {
  const dir = temporaryDirectory();
  const file = join(dir, "rabbitmq-typescript.journal");
  try {
    const journal = new RabbitMqJournal(dir);
    await journal.open();
    for (let i = 0; i < 20; i++) await journal.append(exchangeEvent("orders-" + i));
    await journal.sync();
    await journal.abort();
    const intact = readFileSync(file);
    const middle = Math.floor(intact.length / 2);
    for (const length of [0, middle, intact.indexOf(10, middle) + 1]) {
      const damaged = intact.subarray(0, length);
      writeFileSync(file, damaged);
      await assert.rejects(new RabbitMqJournal(dir).open(), /durable progress/);
      assert.deepEqual(readFileSync(file), damaged);
    }
    writeFileSync(file, intact);
    const before = readFileSync(file + ".progress");
    rmSync(file + ".progress");
    await assert.rejects(new RabbitMqJournal(dir).open(), /Missing RabbitMQ journal progress/);
    writeFileSync(file + ".progress", before);
    const recovered = new RabbitMqJournal(dir);
    const snapshot = await recovered.open();
    assert.equal(snapshot.exchanges.length, 20);
    await recovered.close(snapshot);
    const checkpoint = readFileSync(file);
    const after = readFileSync(file + ".progress");
    // Simulate either side of the checkpoint rename with a pending receipt.
    for (const bytes of [intact, checkpoint]) {
      writeFileSync(file, bytes);
      writeFileSync(file + ".progress", JSON.stringify([...JSON.parse(before), ...JSON.parse(after)]));
      const reopened = new RabbitMqJournal(dir);
      assert.equal((await reopened.open()).exchanges.length, 20);
      await reopened.abort();
      assert.equal(JSON.parse(readFileSync(file + ".progress")).length, 1);
    }
    writeFileSync(file, intact);
    await assert.rejects(new RabbitMqJournal(dir).open(), /durable progress/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
