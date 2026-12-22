import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import amqplib from "amqplib";
import { createRabbitMqServer } from "../dist/index.js";

async function startServer(dataDirectory, options = {}) {
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    dataDirectory,
    onError: (error) => console.error(error),
    ...options,
  });
  const address = await server.listen();
  return { server, port: address.port };
}

async function connect(port) {
  return amqplib.connect({
    protocol: "amqp",
    hostname: "127.0.0.1",
    port,
    username: "guest",
    password: "guest",
    heartbeat: 0,
    timeout: 2_000,
  });
}

async function waitForCondition(predicate, message, timeoutMs = 3_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  assert.fail(message);
}

function readOffsets(messages) {
  return messages.map((message) => String(message.properties.headers["x-stream-offset"]));
}

function readLabels(messages) {
  return messages.map((message) => message.content.toString().split("\0", 1)[0]);
}

test("AMQP stream consumers replay retained messages independently", { timeout: 15_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-stream-"));
  const { server, port } = await startServer(dataDirectory);
  let connection;
  try {
    connection = await connect(port);
    const channel = await connection.createChannel();
    const queue = "amqp-stream-replay";
    await channel.assertQueue(queue, {
      durable: true,
      arguments: {
        "x-queue-type": "stream",
        "x-stream-max-segment-size-bytes": 4_096,
      },
    });
    const bodies = ["one", "two", "three"].map((label) => Buffer.from(label));
    for (const body of bodies) {
      channel.sendToQueue(queue, body);
    }
    await channel.prefetch(1);

    const firstRead = [];
    const firstConsumer = await channel.consume(queue, (message) => {
      if (message !== null) {
        firstRead.push(message);
        channel.ack(message);
      }
    }, { arguments: { "x-stream-offset": "first" } });
    await waitForCondition(() => firstRead.length === 3, "first stream consumer did not read every message");
    await channel.cancel(firstConsumer.consumerTag);

    const replay = [];
    const replayConsumer = await channel.consume(queue, (message) => {
      if (message !== null) {
        replay.push(message);
        channel.ack(message);
      }
    }, { arguments: { "x-stream-offset": "first" } });
    await waitForCondition(() => replay.length === 3, "second stream consumer did not replay the stream");
    await channel.cancel(replayConsumer.consumerTag);

    const lastRead = [];
    const lastConsumer = await channel.consume(queue, (message) => {
      if (message !== null) {
        lastRead.push(message);
        channel.ack(message);
      }
    }, { arguments: { "x-stream-offset": "last" } });
    await waitForCondition(() => lastRead.length === 1, "last offset did not attach at the newest message");
    await channel.cancel(lastConsumer.consumerTag);

    assert.deepEqual(readLabels(firstRead), ["one", "two", "three"]);
    assert.deepEqual(readOffsets(firstRead), ["0", "1", "2"]);
    assert.deepEqual(readLabels(replay), ["one", "two", "three"]);
    assert.deepEqual(readOffsets(replay), ["0", "1", "2"]);
    assert.deepEqual(readLabels(lastRead), ["three"]);
    assert.deepEqual(readOffsets(lastRead), ["2"]);

    await channel.close();
  } finally {
    if (connection !== undefined) {
      await connection.close().catch(() => undefined);
    }
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("rejects single active consumer declarations on stream queues", { timeout: 10_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-stream-sac-"));
  const { server, port } = await startServer(dataDirectory);
  let connection;
  try {
    connection = await connect(port);
    const channel = await connection.createChannel();
    channel.on("error", () => undefined);

    await assert.rejects(
      channel.assertQueue("amqp-stream-single-active-consumer", {
        durable: true,
        arguments: {
          "x-queue-type": "stream",
          "x-single-active-consumer": true,
        },
      }),
      (error) => error.code === 406 && /x-single-active-consumer/.test(error.message),
    );
  } finally {
    if (connection !== undefined) {
      await connection.close().catch(() => undefined);
    }
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("stream consumers filter by one or several values and can include unfiltered entries", { timeout: 10_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-stream-filter-"));
  const { server, port } = await startServer(dataDirectory);
  let connection;
  try {
    connection = await connect(port);
    const channel = await connection.createChannel();
    const queue = "amqp-stream-filter";
    await channel.assertQueue(queue, {
      durable: true,
      arguments: {
        "x-queue-type": "stream",
        "x-stream-filter-size-bytes": 32,
      },
    });
    channel.sendToQueue(queue, Buffer.from("unfiltered"));
    channel.sendToQueue(queue, Buffer.from("emea-1"), {
      headers: { "x-stream-filter-value": "emea" },
    });
    channel.sendToQueue(queue, Buffer.from("apac"), {
      headers: { "x-stream-filter-value": "apac" },
    });
    channel.sendToQueue(queue, Buffer.from("emea-2"), {
      headers: { "x-stream-filter-value": "emea" },
    });
    await channel.prefetch(1);

    const emea = [];
    const emeaConsumer = await channel.consume(queue, (message) => {
      if (message !== null) {
        emea.push(message);
        channel.ack(message);
      }
    }, {
      arguments: {
        "x-stream-offset": "first",
        "x-stream-filter": "emea",
      },
    });
    await waitForCondition(() => emea.length === 2, "single stream filter did not receive both matching entries");
    await channel.cancel(emeaConsumer.consumerTag);

    const multiple = [];
    const multipleConsumer = await channel.consume(queue, (message) => {
      if (message !== null) {
        multiple.push(message);
        channel.ack(message);
      }
    }, {
      arguments: {
        "x-stream-offset": "first",
        "x-stream-filter": ["emea", "apac"],
        "x-stream-match-unfiltered": true,
      },
    });
    await waitForCondition(() => multiple.length === 4, "multiple stream filters did not include selected and unfiltered entries");
    await channel.cancel(multipleConsumer.consumerTag);

    assert.deepEqual(emea.map((message) => message.content.toString()), ["emea-1", "emea-2"]);
    assert.deepEqual(readOffsets(emea), ["1", "3"]);
    assert.deepEqual(multiple.map((message) => message.content.toString()), [
      "unfiltered", "emea-1", "apac", "emea-2",
    ]);
    assert.deepEqual(readOffsets(multiple), ["0", "1", "2", "3"]);
    await channel.close();
  } finally {
    if (connection !== undefined) {
      await connection.close().catch(() => undefined);
    }
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("stream consumption requires explicit acknowledgement and per-consumer QoS", { timeout: 10_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-stream-errors-"));
  const { server, port } = await startServer(dataDirectory, { allowGlobalQos: true });
  let connection;
  try {
    connection = await connect(port);
    const setup = await connection.createChannel();
    const queue = "amqp-stream-validation";
    await setup.assertQueue(queue, {
      durable: true,
      arguments: { "x-queue-type": "stream" },
    });
    await setup.close();

    const invalidSegmentSize = await connection.createChannel();
    invalidSegmentSize.on("error", () => undefined);
    await assert.rejects(invalidSegmentSize.assertQueue("amqp-stream-invalid-segment", {
      durable: true,
      arguments: {
        "x-queue-type": "stream",
        "x-stream-max-segment-size-bytes": 4_095,
      },
    }), (error) => error.code === 406);

    const invalidFilterSize = await connection.createChannel();
    invalidFilterSize.on("error", () => undefined);
    await assert.rejects(invalidFilterSize.assertQueue("amqp-stream-invalid-filter-size", {
      durable: true,
      arguments: {
        "x-queue-type": "stream",
        "x-stream-filter-size-bytes": 15,
      },
    }), (error) => error.code === 406);

    const noQos = await connection.createChannel();
    noQos.on("error", () => undefined);
    await assert.rejects(
      noQos.consume(queue, () => undefined),
      (error) => error.code === 406,
    );

    const automaticAck = await connection.createChannel();
    automaticAck.on("error", () => undefined);
    await automaticAck.prefetch(1);
    await assert.rejects(
      automaticAck.consume(queue, () => undefined, { noAck: true }),
      (error) => error.code === 540,
    );

    const globalQos = await connection.createChannel();
    globalQos.on("error", () => undefined);
    await globalQos.prefetch(1, true);
    await assert.rejects(
      globalQos.consume(queue, () => undefined),
      (error) => error.code === 540,
    );

    const basicGet = await connection.createChannel();
    basicGet.on("error", () => undefined);
    await assert.rejects(basicGet.get(queue), (error) => error.code === 540);

    const purge = await connection.createChannel();
    purge.on("error", () => undefined);
    await assert.rejects(purge.purgeQueue(queue), (error) => error.code === 540);
  } finally {
    if (connection !== undefined) {
      await connection.close().catch(() => undefined);
    }
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("validates the stream initial offset against RabbitMQ's maximum", { timeout: 10_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-stream-initial-offset-"));
  const { server, port } = await startServer(dataDirectory);
  let connection;
  try {
    connection = await connect(port);
    const maximumOffset = (1n << 62n) - 1n;
    const accepted = await connection.createChannel();
    await accepted.assertQueue("amqp-stream-maximum-initial-offset", {
      durable: true,
      arguments: {
        "x-queue-type": "stream",
        "x-stream-initial-offset": { "!": "long", value: maximumOffset },
      },
    });
    await accepted.close();

    const rejected = await connection.createChannel();
    rejected.on("error", () => undefined);
    await assert.rejects(rejected.assertQueue("amqp-stream-excessive-initial-offset", {
      durable: true,
      arguments: {
        "x-queue-type": "stream",
        "x-stream-initial-offset": { "!": "long", value: maximumOffset + 1n },
      },
    }), (error) => error.code === 406);
  } finally {
    if (connection !== undefined) {
      await connection.close().catch(() => undefined);
    }
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("basic.recover replays unacknowledged stream offsets without deleting entries", { timeout: 10_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-stream-recover-"));
  const { server, port } = await startServer(dataDirectory);
  let connection;
  try {
    connection = await connect(port);
    const channel = await connection.createChannel();
    const queue = "amqp-stream-basic-recover";
    await channel.assertQueue(queue, {
      durable: true,
      arguments: { "x-queue-type": "stream", "x-stream-max-segment-size-bytes": 4_096 },
    });
    channel.sendToQueue(queue, Buffer.alloc(4_100, 1));
    channel.sendToQueue(queue, Buffer.alloc(4_100, 2));
    await channel.prefetch(2);
    const delivered = [];
    const consumer = await channel.consume(queue, (message) => {
      if (message !== null) {
        delivered.push(message);
        if (delivered.length > 2) {
          channel.ack(message);
        }
      }
    }, { arguments: { "x-stream-offset": "first" } });
    await waitForCondition(() => delivered.length === 2, "stream consumer did not fill prefetch before recovery");
    await channel.recover();
    await waitForCondition(() => delivered.length === 4, "basic.recover did not replay unacknowledged stream messages");

    assert.deepEqual(readOffsets(delivered), ["0", "1", "0", "1"]);
    assert.deepEqual(delivered.map((message) => message.fields.redelivered), [false, false, true, true]);
    await channel.cancel(consumer.consumerTag);
    await channel.close();
  } finally {
    if (connection !== undefined) {
      await connection.close().catch(() => undefined);
    }
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("durable stream entries and offsets survive a broker restart", { timeout: 15_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-stream-recovery-"));
  let activeServer;
  let connection;
  try {
    const first = await startServer(dataDirectory);
    activeServer = first.server;
    connection = await connect(first.port);
    const channel = await connection.createChannel();
    const queue = "amqp-stream-recovery";
    await channel.assertQueue(queue, {
      durable: true,
      arguments: { "x-queue-type": "stream" },
    });
    channel.sendToQueue(queue, Buffer.from("persisted"));
    await waitForCondition(
      () => activeServer.broker.getQueue(queue, "stream-storage-inspector").streamStateMachine.nextOffset === 1n,
      "stream append was not committed",
    );
    const inMemoryQueue = activeServer.broker.getQueue(queue, "stream-storage-inspector");
    assert.equal(inMemoryQueue.messages.length, 0);
    assert.equal(inMemoryQueue.persistentMessages.length, 0);
    assert.equal(inMemoryQueue.streamStateMachine.readAtOrAfter(0n)?.message.body, "");
    await channel.close();
    await connection.close();
    connection = undefined;
    await activeServer.close();

    const recovered = await startServer(dataDirectory);
    activeServer = recovered.server;
    connection = await connect(recovered.port);
    const recoveredChannel = await connection.createChannel();
    assert.equal((await recoveredChannel.checkQueue(queue)).messageCount, 1);
    const recoveredQueue = activeServer.broker.getQueue(queue, "stream-storage-inspector");
    assert.equal(recoveredQueue.messages.length, 0);
    assert.equal(recoveredQueue.persistentMessages.length, 0);
    assert.equal(recoveredQueue.streamStateMachine.readAtOrAfter(0n)?.message.body, "");
    await recoveredChannel.prefetch(1);
    const delivered = [];
    const consumer = await recoveredChannel.consume(queue, (message) => {
      if (message !== null) {
        delivered.push(message);
        recoveredChannel.ack(message);
      }
    }, { arguments: { "x-stream-offset": "first" } });
    await waitForCondition(() => delivered.length === 1, "persisted stream message was not recovered");
    assert.equal(delivered[0].content.toString(), "persisted");
    assert.equal(String(delivered[0].properties.headers["x-stream-offset"]), "0");
    await recoveredChannel.cancel(consumer.consumerTag);
    await recoveredChannel.close();
  } finally {
    if (connection !== undefined) {
      await connection.close().catch(() => undefined);
    }
    await activeServer?.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("durable stream retention keeps segment metadata resident and delivers retained payloads from disk", {
  timeout: 10_000,
}, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-stream-retention-"));
  const { server, port } = await startServer(dataDirectory);
  let connection;
  try {
    connection = await connect(port);
    const channel = await connection.createChannel();
    const queue = "amqp-stream-disk-retention";
    await channel.assertQueue(queue, {
      durable: true,
      arguments: {
        "x-queue-type": "stream",
        "x-max-length-bytes": 4_096,
        "x-stream-max-segment-size-bytes": 4_096,
      },
    });
    channel.sendToQueue(queue, Buffer.alloc(3_000, 1));
    channel.sendToQueue(queue, Buffer.alloc(3_000, 2));
    await waitForCondition(
      () => server.broker.getQueue(queue, "stream-retention-inspector").streamStateMachine.nextOffset === 2n,
      "stream entries were not appended",
    );
    const inMemoryQueue = server.broker.getQueue(queue, "stream-retention-inspector");
    assert.equal(inMemoryQueue.streamStateMachine.firstOffset, 1n);
    assert.equal(inMemoryQueue.streamStateMachine.readAtOrAfter(1n)?.message.body, "");
    assert.equal(inMemoryQueue.messages.length, 0);
    assert.equal(inMemoryQueue.persistentMessages.length, 0);

    await channel.prefetch(1);
    const delivered = [];
    const consumer = await channel.consume(queue, (message) => {
      if (message !== null) {
        delivered.push(message);
        channel.ack(message);
      }
    }, { arguments: { "x-stream-offset": "first" } });
    await waitForCondition(() => delivered.length === 1, "retained stream payload was not read from disk");
    assert.deepEqual(readOffsets(delivered), ["1"]);
    assert.equal(delivered[0].content.byteLength, 3_000);
    assert.equal(delivered[0].content[0], 2);
    await channel.cancel(consumer.consumerTag);
    await channel.close();
  } finally {
    if (connection !== undefined) {
      await connection.close().catch(() => undefined);
    }
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});
