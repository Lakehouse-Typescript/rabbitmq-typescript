import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { existsSync, mkdtempSync, mkdirSync, readFileSync, rmSync, statfsSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { createConnection } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import test from "node:test";
import amqplib from "amqplib";
import {
  createRabbitMqServer,
  decodeMethod,
  encodeContentHeader,
  encodeFrame,
  encodeMethod,
  encodeProtocolHeader,
  FrameDecoder,
  FrameType,
} from "../dist/index.js";
import { erlangPhash2, jumpConsistentHash } from "../dist/broker/consistent-hash.js";

const require = createRequire(import.meta.url);
const amqplibDefinitions = require(join(dirname(require.resolve("amqplib")), "lib/defs.js"));

async function withServer(run, serverOptions = {}) {
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    onError: (error) => console.error(error),
    allowTransientNonExclusiveQueues: true,
    ...serverOptions,
  });
  const address = await server.listen();
  try {
    await run({ server, host: "127.0.0.1", port: address.port });
  } finally {
    await server.close();
  }
}

async function connect(host, port, password = "guest", username = "guest", vhost = "/") {
  return amqplib.connect({
    protocol: "amqp",
    hostname: host,
    port,
    username,
    password,
    vhost,
    heartbeat: 0,
    timeout: 2000,
  });
}

async function pause(milliseconds) {
  await new Promise((resolve) => setTimeout(resolve, milliseconds));
}

async function waitForCondition(predicate, message, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate() && Date.now() < deadline) {
    await pause(1);
  }
  assert.ok(predicate(), message);
}

async function waitForAsyncCondition(predicate, message, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) {
      return;
    }
    await pause(20);
  }
  assert.fail(message);
}

function waitForConnectionClose(connection) {
  return new Promise((resolve) => {
    let error;
    connection.once("error", (received) => {
      error = received;
    });
    connection.once("close", (closeError) => resolve(closeError ?? error));
  });
}

async function waitForServerConnectionsToClose(server) {
  const deadline = Date.now() + 1000;
  while (server.activeConnections.size > 0 && Date.now() < deadline) {
    await pause(1);
  }
  assert.equal(server.activeConnections.size, 0, "server connection did not finish closing");
}

function waitForSocketClose(socket, timeoutMs = 1000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      socket.destroy();
      reject(new Error("socket did not close in time"));
    }, timeoutMs);
    socket.once("close", () => {
      clearTimeout(timer);
      resolve();
    });
  });
}

function methodNumber(classId, methodId) {
  return classId * 0x10000 + methodId;
}

const txSelectMethod = methodNumber(90, 10);
const txSelectOkMethod = methodNumber(90, 11);
const txCommitMethod = methodNumber(90, 20);
const txCommitOkMethod = methodNumber(90, 21);
const txRollbackMethod = methodNumber(90, 30);
const txRollbackOkMethod = methodNumber(90, 31);
const channelFlowMethod = methodNumber(20, 20);
const channelFlowOkMethod = methodNumber(20, 21);
const basicRecoverMethod = methodNumber(60, 110);
const basicRecoverOkMethod = methodNumber(60, 111);

function selectTransactions(channel) {
  return channel.rpc(txSelectMethod, {}, txSelectOkMethod);
}

function commitTransaction(channel) {
  return channel.rpc(txCommitMethod, {}, txCommitOkMethod);
}

function rollbackTransaction(channel) {
  return channel.rpc(txRollbackMethod, {}, txRollbackOkMethod);
}

function recoverWithoutRequeue(channel) {
  return channel.rpc(basicRecoverMethod, { requeue: false }, basicRecoverOkMethod);
}

function requestChannelFlow(channel, active) {
  return channel.rpc(channelFlowMethod, { active }, channelFlowOkMethod);
}

function createFrameReader(socket) {
  const decoder = new FrameDecoder();
  const frames = [];
  const waiters = [];
  let closeError;
  socket.on("data", (chunk) => {
    try {
      frames.push(...decoder.push(chunk));
      while (frames.length > 0 && waiters.length > 0) {
        waiters.shift().resolve(frames.shift());
      }
    } catch (error) {
      closeError = error;
      for (const waiter of waiters.splice(0)) {
        waiter.reject(error);
      }
    }
  });
  socket.on("error", (error) => {
    closeError = error;
    for (const waiter of waiters.splice(0)) {
      waiter.reject(error);
    }
  });
  socket.on("close", () => {
    closeError ??= new Error("AMQP peer closed the socket");
    for (const waiter of waiters.splice(0)) {
      waiter.reject(closeError);
    }
  });
  return () => {
    const frame = frames.shift();
    if (frame !== undefined) {
      return Promise.resolve(frame);
    }
    if (closeError !== undefined) {
      return Promise.reject(closeError);
    }
    return new Promise((resolve, reject) => waiters.push({ resolve, reject }));
  };
}

function sendRawMethod(socket, name, args, channel = 0) {
  socket.write(encodeFrame({
    type: FrameType.Method,
    channel,
    payload: encodeMethod(name, args),
  }));
}

async function readRawMethod(readFrame) {
  const frame = await readFrame();
  assert.equal(frame.type, FrameType.Method);
  assert.equal(frame.channel, 0);
  return decodeMethod(frame.payload);
}

async function startRawConnection(socket, channelMax, frameMax) {
  const readFrame = createFrameReader(socket);
  const connected = once(socket, "connect");
  await connected;
  socket.write(encodeProtocolHeader());
  assert.equal((await readRawMethod(readFrame)).name, "connection.start");
  sendRawMethod(socket, "connection.start-ok", {
    "client-properties": [],
    mechanism: "PLAIN",
    response: Buffer.from("\0guest\0guest"),
    locale: "en_US",
  });
  const tune = await readRawMethod(readFrame);
  assert.equal(tune.name, "connection.tune");
  sendRawMethod(socket, "connection.tune-ok", {
    "channel-max": channelMax,
    "frame-max": frameMax ?? tune.args["frame-max"],
    heartbeat: tune.args.heartbeat,
  });
  return readRawMethod(readFrame);
}

async function startRawConnectionAndOpenChannel(socket, frameMax) {
  const readFrame = createFrameReader(socket);
  const connected = once(socket, "connect");
  await connected;
  socket.write(encodeProtocolHeader());
  assert.equal((await readRawMethod(readFrame)).name, "connection.start");
  sendRawMethod(socket, "connection.start-ok", {
    "client-properties": [],
    mechanism: "PLAIN",
    response: Buffer.from("\0guest\0guest"),
    locale: "en_US",
  });
  const tune = await readRawMethod(readFrame);
  assert.equal(tune.name, "connection.tune");
  sendRawMethod(socket, "connection.tune-ok", {
    "channel-max": tune.args["channel-max"],
    "frame-max": frameMax ?? tune.args["frame-max"],
    heartbeat: 0,
  });
  sendRawMethod(socket, "connection.open", { "virtual-host": "/" });
  assert.equal((await readRawMethod(readFrame)).name, "connection.open-ok");
  sendRawMethod(socket, "channel.open", {}, 1);
  const channelOpen = await readFrame();
  assert.equal(channelOpen.channel, 1);
  assert.equal(decodeMethod(channelOpen.payload).name, "channel.open-ok");
  return readFrame;
}

test("accepts active channel flow and rejects pause requests", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const activeChannel = await connection.createChannel();
      const flowResult = await requestChannelFlow(activeChannel, true);
      assert.equal(flowResult.active, true);
      await activeChannel.close();

      const pausedChannel = await connection.createChannel();
      pausedChannel.on("error", () => undefined);
      await assert.rejects(
        requestChannelFlow(pausedChannel, false),
        (error) => error.code === 540,
      );
    } finally {
      await connection.close();
    }
  });
});

test("returns the RabbitMQ access ticket for legacy access requests", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const response = await channel.rpc(
        methodNumber(30, 10),
        {
          realm: "/data",
          exclusive: false,
          passive: true,
          active: true,
          write: true,
          read: true,
        },
        methodNumber(30, 11),
      );
      assert.equal(response.ticket, 1);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("rejects RabbitMQ-framed basic credit methods at channel scope", async () => {
  await withServer(async ({ port }) => {
    const socket = createConnection({ host: "127.0.0.1", port });
    try {
      const readFrame = await startRawConnectionAndOpenChannel(socket);
      sendRawMethod(socket, "basic.credit", {
        "consumer-tag": "legacy-consumer",
        credit: 1,
        drain: false,
      }, 1);
      const closeFrame = await readFrame();
      assert.equal(closeFrame.channel, 1);
      const close = decodeMethod(closeFrame.payload);
      assert.equal(close.name, "channel.close");
      assert.equal(close.args["reply-code"], 503);
      assert.equal(close.args["class-id"], 60);
      assert.equal(close.args["method-id"], 200);

      sendRawMethod(socket, "channel.close-ok", {}, 1);
      sendRawMethod(socket, "channel.open", {}, 2);
      const secondChannelOpen = await readFrame();
      assert.equal(secondChannelOpen.channel, 2);
      assert.equal(decodeMethod(secondChannelOpen.payload).name, "channel.open-ok");
      sendRawMethod(socket, "connection.close", {
        "reply-code": 200,
        "reply-text": "done",
        "class-id": 0,
        "method-id": 0,
      });
      const connectionCloseOk = await readFrame();
      assert.equal(connectionCloseOk.channel, 0);
      assert.equal(decodeMethod(connectionCloseOk.payload).name, "connection.close-ok");
    } finally {
      socket.destroy();
    }
  });
});

test("rejects client-sent connection blocked notifications with a channel error", async () => {
  await withServer(async ({ port }) => {
    for (const [method, args] of [
      ["connection.blocked", { reason: "client notification" }],
      ["connection.unblocked", {}],
    ]) {
      const socket = createConnection({ host: "127.0.0.1", port });
      try {
        const readFrame = await startRawConnectionAndOpenChannel(socket);
        sendRawMethod(socket, method, args);
        const closeFrame = await readFrame();
        assert.equal(closeFrame.channel, 0);
        const close = decodeMethod(closeFrame.payload);
        assert.equal(close.name, "connection.close");
        assert.equal(close.args["reply-code"], 504);
        assert.equal(close.args["class-id"], 10);
        assert.equal(close.args["method-id"], method === "connection.blocked" ? 60 : 61);
        const socketClosed = waitForSocketClose(socket);
        sendRawMethod(socket, "connection.close-ok", {});
        await socketClosed;
      } finally {
        socket.destroy();
      }
    }
  });
});

test("closes connections when tune-ok channel-max exceeds the server maximum", async () => {
  await withServer(async ({ port }) => {
    for (const channelMax of [2, 0]) {
      const socket = createConnection({ host: "127.0.0.1", port });
      try {
        const close = await startRawConnection(socket, channelMax);
        assert.equal(close.name, "connection.close");
        assert.equal(close.args["reply-code"], 530);
        assert.equal(close.args["class-id"], 10);
        assert.equal(close.args["method-id"], 31);
      } finally {
        socket.destroy();
      }
    }
  }, { channelMax: 1 });
});

test("closes connections when tune-ok frame-max violates protocol limits", async () => {
  await withServer(async ({ port }) => {
    for (const frameMax of [8193, 0, 4095, 4096, 8191]) {
      const socket = createConnection({ host: "127.0.0.1", port });
      try {
        const close = await startRawConnection(socket, 256, frameMax);
        assert.equal(close.name, "connection.close");
        assert.equal(close.args["reply-code"], 530);
        assert.equal(close.args["class-id"], 10);
        assert.equal(close.args["method-id"], 31);
      } finally {
        socket.destroy();
      }
    }
  }, { frameMax: 8192 });
});

test("accepts the RabbitMQ frame-max minimum and unlimited frame negotiation", async () => {
  for (const [serverFrameMax, clientFrameMax] of [[131_072, 8192], [0, 0]]) {
    await withServer(async ({ port }) => {
      const socket = createConnection({ host: "127.0.0.1", port });
      try {
        const readFrame = await startRawConnectionAndOpenChannel(socket, clientFrameMax);
        sendRawMethod(socket, "connection.close", {
          "reply-code": 200,
          "reply-text": "",
          "class-id": 0,
          "method-id": 0,
        });
        const closeOkFrame = await readFrame();
        assert.equal(decodeMethod(closeOkFrame.payload).name, "connection.close-ok");
        await waitForSocketClose(socket);
      } finally {
        socket.destroy();
      }
    }, { frameMax: serverFrameMax });
  }
});

test("limits pre-tune frames to the initial frame maximum", async () => {
  await withServer(async ({ port }) => {
    const socket = createConnection({ host: "127.0.0.1", port });
    try {
      const readFrame = createFrameReader(socket);
      const connected = once(socket, "connect");
      await connected;
      socket.write(encodeProtocolHeader());
      assert.equal((await readRawMethod(readFrame)).name, "connection.start");
      const closed = waitForSocketClose(socket);
      sendRawMethod(socket, "connection.start-ok", {
        "client-properties": [["large", { type: "longstr", value: "x".repeat(9000) }]],
        mechanism: "PLAIN",
        response: Buffer.from("\0guest\0guest"),
        locale: "en_US",
      });
      await closed;
    } finally {
      socket.destroy();
    }
  }, { onError: () => undefined });
});

test("allows a larger pre-tune frame maximum when explicitly configured", async () => {
  await withServer(async ({ port }) => {
    const socket = createConnection({ host: "127.0.0.1", port });
    try {
      const readFrame = createFrameReader(socket);
      const connected = once(socket, "connect");
      await connected;
      socket.write(encodeProtocolHeader());
      assert.equal((await readRawMethod(readFrame)).name, "connection.start");
      sendRawMethod(socket, "connection.start-ok", {
        "client-properties": [["large", { type: "longstr", value: "x".repeat(9000) }]],
        mechanism: "PLAIN",
        response: Buffer.from("\0guest\0guest"),
        locale: "en_US",
      });
      assert.equal((await readRawMethod(readFrame)).name, "connection.tune");
    } finally {
      socket.destroy();
    }
  }, { initialFrameMax: 16_384, onError: () => undefined });
});

test("applies the handshake timeout to the complete AMQP handshake", async () => {
  await withServer(async ({ port }) => {
    const socket = createConnection({ host: "127.0.0.1", port });
    const closed = new Promise((resolve) => socket.once("close", resolve));
    try {
      const readFrame = createFrameReader(socket);
      const connected = once(socket, "connect");
      await connected;
      socket.write(encodeProtocolHeader());
      assert.equal((await readRawMethod(readFrame)).name, "connection.start");
      await pause(1500);
      sendRawMethod(socket, "connection.start-ok", {
        "client-properties": [],
        mechanism: "PLAIN",
        response: Buffer.from("\0guest\0guest"),
        locale: "en_US",
      });
      assert.equal((await readRawMethod(readFrame)).name, "connection.tune");
      const closedWithinWindow = await Promise.race([
        closed.then(() => true),
        pause(1800).then(() => false),
      ]);
      assert.equal(closedWithinWindow, true);
    } finally {
      socket.destroy();
    }
  }, { handshakeTimeoutMs: 3000, onError: () => undefined });
});

test("sends RabbitMQ FRAME_ERROR before closing for malformed frames", async () => {
  await withServer(async ({ port }) => {
    const socket = createConnection({ host: "127.0.0.1", port });
    try {
      const readFrame = await startRawConnectionAndOpenChannel(socket);
      socket.write(Buffer.from([9, 0, 0, 0, 0, 0, 0, 0xce]));
      const closeFrame = await readFrame();
      assert.equal(closeFrame.channel, 0);
      const close = decodeMethod(closeFrame.payload);
      assert.equal(close.name, "connection.close");
      assert.equal(close.args["reply-code"], 501);
      assert.match(close.args["reply-text"], /^FRAME_ERROR - /);
      assert.equal(close.args["class-id"], 0);
      assert.equal(close.args["method-id"], 0);
      await waitForSocketClose(socket, 4000);
    } finally {
      socket.destroy();
    }
  }, { onError: () => undefined });
});

test("rejects message-size limits above RabbitMQ's 512 MiB maximum", () => {
  assert.throws(
    () => createRabbitMqServer({ maxMessageSize: 512 * 1024 * 1024 + 1 }),
    RangeError,
  );
});

test("rejects publishes above the default 16 MiB message-size limit", async () => {
  await withServer(async ({ port }) => {
    const socket = createConnection({ host: "127.0.0.1", port });
    try {
      const readFrame = await startRawConnectionAndOpenChannel(socket);
      sendRawMethod(socket, "basic.publish", {
        exchange: "",
        "routing-key": "oversized-default-message",
        mandatory: false,
        immediate: false,
      }, 1);
      socket.write(encodeFrame({
        type: FrameType.Header,
        channel: 1,
        payload: encodeContentHeader({
          classId: 60,
          weight: 0,
          bodySize: 16n * 1024n * 1024n + 1n,
          properties: {},
        }),
      }));

      const closeFrame = await readFrame();
      assert.equal(closeFrame.type, FrameType.Method);
      assert.equal(closeFrame.channel, 1);
      const close = decodeMethod(closeFrame.payload);
      assert.equal(close.name, "channel.close");
      assert.equal(close.args["reply-code"], 406);
      assert.match(close.args["reply-text"], /message size 16777217 is larger than configured max size 16777216/);
      assert.equal(close.args["class-id"], 60);
      assert.equal(close.args["method-id"], 40);
      sendRawMethod(socket, "channel.close-ok", {}, 1);
      sendRawMethod(socket, "connection.close", {
        "reply-code": 200,
        "reply-text": "",
        "class-id": 0,
        "method-id": 0,
      });
      const closeOkFrame = await readFrame();
      assert.equal(decodeMethod(closeOkFrame.payload).name, "connection.close-ok");
      await waitForSocketClose(socket);
    } finally {
      socket.destroy();
    }
  });
});

test("accepts a RabbitMQ-compatible connection and opens channels", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const result = await channel.assertQueue("handshake-check", { durable: false });
      assert.equal(result.queue, "handshake-check");
      assert.equal(result.messageCount, 0);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("rejects transient non-exclusive classic queues by default", async () => {
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    onError: (error) => console.error(error),
  });
  const address = await server.listen();
  const connection = await connect("127.0.0.1", address.port);
  try {
    const channel = await connection.createChannel();
    channel.on("error", () => undefined);
    await assert.rejects(
      channel.assertQueue("transient-shared-default", { durable: false, exclusive: false }),
      (error) => error.code === 406,
    );
  } finally {
    await connection.close();
    await server.close();
  }
});

test("allows transient non-exclusive classic queues with the explicit option", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("transient-shared-opt-in", {
        durable: false,
        exclusive: false,
      });
      assert.equal(queue.queue, "transient-shared-opt-in");
      await channel.close();
    } finally {
      await connection.close();
    }
  }, { allowTransientNonExclusiveQueues: true });
});

test("blocks and unblocks publishing connections with disk resource alarms", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-resource-alarm-"));
  const pressureFile = join(dataDirectory, "disk-pressure");
  const pressureBytes = 16 * 1024 * 1024;
  writeFileSync(pressureFile, Buffer.alloc(pressureBytes, 0xa5));
  const disk = statfsSync(dataDirectory);
  const diskFreeBytes = disk.bavail * disk.bsize;
  const diskFreeLimitBytes = diskFreeBytes + pressureBytes / 2;
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    connection.on("error", () => undefined);
    try {
      const blocked = once(connection, "blocked");
      const unblocked = once(connection, "unblocked");
      const channel = await connection.createConfirmChannel();
      await channel.assertQueue("resource-alarm-publishing", { durable: true });
      channel.sendToQueue("resource-alarm-publishing", Buffer.from("delayed-until-unblocked"));

      const [reason] = await blocked;
      assert.match(reason, /disk/);
      rmSync(pressureFile);
      await unblocked;
      await channel.waitForConfirms();
      await channel.close();
    } finally {
      await connection.close().catch(() => undefined);
    }
  }, {
    dataDirectory,
    diskFreeLimitBytes,
    resourceAlarmCheckIntervalMs: 25,
  });
  rmSync(dataDirectory, { recursive: true, force: true });
});

test("deletes missing queues and exchanges idempotently", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const missingQueue = await channel.deleteQueue("missing-delete-queue", {
        ifUnused: true,
        ifEmpty: true,
      });
      assert.equal(missingQueue.messageCount, 0);
      await channel.assertQueue("idempotent-delete-queue");
      assert.equal((await channel.deleteQueue("idempotent-delete-queue")).messageCount, 0);
      assert.equal((await channel.deleteQueue("idempotent-delete-queue")).messageCount, 0);

      await channel.deleteExchange("missing-delete-exchange");
      await channel.assertExchange("idempotent-delete-exchange", "direct");
      await channel.deleteExchange("idempotent-delete-exchange");
      await channel.deleteExchange("idempotent-delete-exchange");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("unbinds missing queue bindings idempotently while protecting the default exchange", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.unbindQueue("missing-unbind-queue", "missing-unbind-exchange", "key");
      await channel.assertExchange("idempotent-unbind-exchange", "direct");
      const queue = await channel.assertQueue("idempotent-unbind-queue");
      await channel.unbindQueue(queue.queue, "missing-unbind-exchange", "key");
      await channel.unbindQueue(queue.queue, "idempotent-unbind-exchange", "not-bound");
      await channel.bindQueue(queue.queue, "idempotent-unbind-exchange", "bound");
      await channel.unbindQueue(queue.queue, "idempotent-unbind-exchange", "bound");
      await channel.unbindQueue(queue.queue, "idempotent-unbind-exchange", "bound");
      await channel.assertQueue("channel-remains-open-after-unbind");

      const defaultExchangeChannel = await connection.createChannel();
      defaultExchangeChannel.on("error", () => undefined);
      await assert.rejects(
        defaultExchangeChannel.unbindQueue(queue.queue, "", ""),
        (error) => error.code === 403,
      );
      await defaultExchangeChannel.close().catch(() => undefined);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("advertises implemented RabbitMQ client capabilities", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const capabilities = connection.connection.serverProperties.capabilities;
      for (const capability of [
        "publisher_confirms",
        "basic.nack",
        "consumer_cancel_notify",
        "connection.blocked",
        "exchange_exchange_bindings",
        "consumer_priorities",
        "authentication_failure_close",
        "per_consumer_qos",
        "direct_reply_to",
        "accept_consumer_cancel_ok",
      ]) {
        assert.equal(capabilities[capability], true, capability + " capability was not advertised");
      }
    } finally {
      await connection.close();
    }
  });
});

test("serves AMQP over TCP and a parallel TLS listener", async () => {
  const tlsOptions = {
    key: readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url)),
    cert: readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url)),
  };
  await withServer(async ({ host, port, server }) => {
    const tlsAddress = server.tlsAddress();
    assert.ok(tlsAddress && typeof tlsAddress !== "string");
    assert.notEqual(tlsAddress.port, port);

    const plainConnection = await connect(host, port);
    let tlsConnection;
    try {
      tlsConnection = await amqplib.connect({
        protocol: "amqps",
        hostname: host,
        port: tlsAddress.port,
        username: "guest",
        password: "guest",
        vhost: "/",
        heartbeat: 0,
      }, {
        timeout: 2000,
        ca: tlsOptions.cert,
        servername: "localhost",
      });
      const plainChannel = await plainConnection.createChannel();
      const tlsChannel = await tlsConnection.createChannel();
      assert.equal((await plainChannel.assertQueue("parallel-listener-plain")).queue, "parallel-listener-plain");
      assert.equal((await tlsChannel.assertQueue("parallel-listener-tls")).queue, "parallel-listener-tls");
    } finally {
      await Promise.all([
        plainConnection.close().catch(() => undefined),
        tlsConnection?.close().catch(() => undefined),
      ]);
    }
  }, {
    port: 0,
    heartbeat: 0,
    tls: { options: tlsOptions },
  });
});

test("serves AMQP over a Unix-domain socket and removes its socket file on close", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-unix-listener-"));
  const socketPath = join(dataDirectory, "amqp.sock");
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    unixSocketPath: socketPath,
  });
  let connection;
  try {
    const tcpAddress = await server.listen();
    assert.ok(tcpAddress.port > 0);
    assert.equal(server.unixSocketAddress(), socketPath);
    assert.equal(existsSync(socketPath), true);

    connection = await amqplib.connect({
      protocol: "amqp",
      hostname: "127.0.0.1",
      port: 0,
      username: "guest",
      password: "guest",
      vhost: "/",
      heartbeat: 0,
    }, { path: socketPath, timeout: 2000 });
    const channel = await connection.createChannel();
    assert.equal((await channel.assertQueue("unix-domain-listener")).queue, "unix-domain-listener");
    await channel.close();
    await connection.close();
    connection = undefined;

    await server.close();
    assert.equal(server.unixSocketAddress(), null);
    assert.equal(existsSync(socketPath), false);
  } finally {
    await connection?.close().catch(() => undefined);
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("binds a Unix-domain socket whose path is close to the system limit", async () => {
  const directory = mkdtempSync("/tmp/rmq-");
  const nested = join(directory, "d".repeat(95 - directory.length));
  mkdirSync(nested);
  const unixSocketPath = join(nested, "s.sock");
  assert.ok(unixSocketPath.length > 100 && unixSocketPath.length <= 103);
  const server = createRabbitMqServer({ port: 0, unixSocketPath });
  try {
    await server.listen();
    assert.equal(server.unixSocketAddress(), unixSocketPath);
  } finally {
    await server.close();
    rmSync(directory, { recursive: true, force: true });
  }
});

test("keeps an existing Unix-domain socket when a listener bind fails", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-unix-listener-collision-"));
  const socketPath = join(dataDirectory, "amqp.sock");
  const owner = createRabbitMqServer({ port: 0, heartbeat: 0, unixSocketPath: socketPath });
  const contender = createRabbitMqServer({ port: 0, heartbeat: 0, unixSocketPath: socketPath });
  let connection;
  try {
    await owner.listen();
    await assert.rejects(contender.listen(), (error) => error.code === "EADDRINUSE");
    assert.equal(contender.unixSocketAddress(), null);
    assert.equal(existsSync(socketPath), true);

    connection = await amqplib.connect({
      protocol: "amqp",
      hostname: "127.0.0.1",
      port: 0,
      username: "guest",
      password: "guest",
      vhost: "/",
      heartbeat: 0,
    }, { path: socketPath, timeout: 2000 });
    const channel = await connection.createChannel();
    assert.equal((await channel.assertQueue("unix-domain-listener-owner")).queue, "unix-domain-listener-owner");
    await channel.close();
    await connection.close();
    connection = undefined;
  } finally {
    await connection?.close().catch(() => undefined);
    await Promise.all([owner.close(), contender.close()]);
    assert.equal(existsSync(socketPath), false);
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("preserves a replacement file at the Unix socket path on close", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-unix-listener-replacement-"));
  const socketPath = join(dataDirectory, "amqp.sock");
  const server = createRabbitMqServer({ port: 0, heartbeat: 0, unixSocketPath: socketPath });
  try {
    await server.listen();
    rmSync(socketPath);
    writeFileSync(socketPath, "replacement");
    await server.close();
    assert.equal(readFileSync(socketPath, "utf8"), "replacement");
  } finally {
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("validates Unix-domain socket listener paths", () => {
  assert.throws(
    () => createRabbitMqServer({ unixSocketPath: "  " }),
    /unixSocketPath must be a non-empty path/,
  );
});

test("authenticates TLS clients with RabbitMQ-compatible EXTERNAL certificate identities", async () => {
  const tlsCertificate = readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url));
  const tlsKey = readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url));
  const cases = [
    { usernameFrom: "distinguishedName", expectedUsername: "CN=localhost" },
    { usernameFrom: "commonName", expectedUsername: "localhost" },
    { usernameFrom: "subjectAltName", expectedUsername: "localhost" },
    { usernameFrom: "subjectAltName", subjectAltNameType: "ip", expectedUsername: "127.0.0.1" },
  ];

  for (const { usernameFrom, subjectAltNameType, expectedUsername } of cases) {
    let authenticationRequest;
    await withServer(async ({ host, port, server }) => {
      const tlsAddress = server.tlsAddress();
      assert.ok(tlsAddress && typeof tlsAddress !== "string");
      await assert.rejects(amqplib.connect({
        protocol: "amqp",
        hostname: host,
        port,
        vhost: "/",
        heartbeat: 0,
      }, {
        credentials: amqplib.credentials.external(),
        timeout: 2000,
      }));
      const connection = await amqplib.connect({
        protocol: "amqps",
        hostname: "127.0.0.1",
        port: tlsAddress.port,
        vhost: "/",
        heartbeat: 0,
      }, {
        ca: tlsCertificate,
        cert: tlsCertificate,
        key: tlsKey,
        servername: "localhost",
        credentials: amqplib.credentials.external(),
        timeout: 2000,
      });
      try {
        const channel = await connection.createChannel();
        await channel.assertQueue("external-certificate-auth");
        assert.equal(authenticationRequest.username, expectedUsername);
        assert.equal(authenticationRequest.secret, "");
        assert.equal(authenticationRequest.mechanism, "EXTERNAL");
        await channel.close();
      } finally {
        await connection.close();
      }
      await assert.rejects(amqplib.connect({
        protocol: "amqps",
        hostname: "127.0.0.1",
        port: tlsAddress.port,
        vhost: "/",
        heartbeat: 0,
      }, {
        ca: tlsCertificate,
        credentials: amqplib.credentials.external(),
        servername: "localhost",
        timeout: 2000,
      }));
    }, {
      tls: {
        options: {
          key: tlsKey,
          cert: tlsCertificate,
          ca: tlsCertificate,
          requestCert: true,
        },
      },
      externalAuthentication: {
        usernameFrom,
        ...(subjectAltNameType === undefined ? {} : { subjectAltNameType }),
      },
      authenticationProvider: {
        authenticate: async (request) => {
          authenticationRequest = request;
          return { username: request.username };
        },
      },
      onError: () => undefined,
    });
  }
});

test("validates EXTERNAL certificate authentication configuration", () => {
  const tlsCertificate = readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url));
  const tlsKey = readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url));
  const externalAuthentication = { usernameFrom: "commonName" };
  assert.throws(
    () => createRabbitMqServer({ externalAuthentication }),
    /externalAuthentication requires a TLS listener/,
  );
  assert.throws(
    () => createRabbitMqServer({
      tls: { options: { key: tlsKey, cert: tlsCertificate } },
      externalAuthentication,
    }),
    /requires verified TLS client certificates/,
  );
  assert.throws(
    () => createRabbitMqServer({
      tls: {
        options: {
          key: tlsKey,
          cert: tlsCertificate,
          requestCert: true,
          rejectUnauthorized: false,
        },
      },
      externalAuthentication,
    }),
    /requires verified TLS client certificates/,
  );
});

test("authenticates EXTERNAL certificate users through the configured user map", async () => {
  const tlsCertificate = readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url));
  const tlsKey = readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url));
  await withServer(async ({ server }) => {
    const tlsAddress = server.tlsAddress();
    assert.ok(tlsAddress && typeof tlsAddress !== "string");
    const connection = await amqplib.connect({
      protocol: "amqps",
      hostname: "127.0.0.1",
      port: tlsAddress.port,
      vhost: "/",
      heartbeat: 0,
    }, {
      ca: tlsCertificate,
      cert: tlsCertificate,
      key: tlsKey,
      servername: "localhost",
      credentials: amqplib.credentials.external(),
      timeout: 2000,
    });
    try {
      const channel = await connection.createChannel();
      assert.equal((await channel.assertQueue("external-static-user")).queue, "external-static-user");
      await channel.close();
    } finally {
      await connection.close();
    }
  }, {
    tls: {
      options: {
        key: tlsKey,
        cert: tlsCertificate,
        ca: tlsCertificate,
        requestCert: true,
      },
    },
    externalAuthentication: { usernameFrom: "commonName" },
    users: { localhost: "password-is-not-used" },
  });
});

test("releases a TCP listener when its TLS listener cannot start", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-listener-rollback-"));
  const unixSocketPath = join(dataDirectory, "amqp.sock");
  const tlsOptions = {
    key: readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url)),
    cert: readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url)),
  };
  const owner = createRabbitMqServer({ port: 0, heartbeat: 0 });
  const ownerAddress = await owner.listen();
  const contender = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    unixSocketPath,
    tls: { port: ownerAddress.port, options: tlsOptions },
  });
  try {
    await assert.rejects(contender.listen(), (error) => error.code === "EADDRINUSE");
    assert.equal(contender.address(), null);
    assert.equal(contender.tlsAddress(), null);
    assert.equal(contender.unixSocketAddress(), null);
    assert.equal(existsSync(unixSocketPath), false);
  } finally {
    await Promise.all([owner.close(), contender.close()]);
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("closes TCP sockets that have not completed a TLS handshake", async () => {
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    tls: {
      options: {
        key: readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url)),
        cert: readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url)),
      },
    },
  });
  const address = await server.listen();
  const tlsAddress = server.tlsAddress();
  assert.ok(tlsAddress && typeof tlsAddress !== "string");
  const socket = createConnection(tlsAddress.port, "127.0.0.1");
  try {
    await once(socket, "connect");
    const socketClosed = waitForSocketClose(socket);
    const serverClosed = server.close();
    await socketClosed;
    await serverClosed;
    assert.ok(address.port > 0);
  } finally {
    socket.destroy();
    await server.close();
  }
});

test("close cancels pending startup and releases virtual-host journal locks", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-close-during-startup-"));
  const secondaryDataDirectory = join(
    dataDirectory,
    "vhosts",
    createHash("sha256").update("/secondary", "utf8").digest("hex"),
  );
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    dataDirectory,
    virtualHosts: ["/", "/secondary"],
  });

  try {
    const pendingListen = server.listen();
    await server.close();

    await assert.rejects(pendingListen, /closed before it started listening/);
    assert.equal(server.address(), null);
    assert.equal(existsSync(join(dataDirectory, "rabbitmq-typescript.lock")), false);
    assert.equal(existsSync(join(secondaryDataDirectory, "rabbitmq-typescript.lock")), false);
    await assert.rejects(server.listen(), /server is closed/);
    await server.close();
  } finally {
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("isolates queues and exchanges by virtual host", async () => {
  await withServer(async ({ server, host, port }) => {
    assert.equal(server.getBroker("/"), server.broker);
    assert.notEqual(server.getBroker("/"), server.getBroker("/secondary"));
    assert.throws(() => server.getBroker("/missing"), RangeError);

    const primary = await connect(host, port);
    const secondary = await connect(host, port, "guest", "guest", "/secondary");
    try {
      const primaryChannel = await primary.createChannel();
      const secondaryChannel = await secondary.createChannel();
      await primaryChannel.assertExchange("vhost-isolation", "direct");
      const primaryQueue = await primaryChannel.assertQueue("vhost-isolation");
      await primaryChannel.bindQueue(primaryQueue.queue, "vhost-isolation", "route");

      await secondaryChannel.assertExchange("vhost-isolation", "topic");
      const secondaryQueue = await secondaryChannel.assertQueue("vhost-isolation");
      await secondaryChannel.bindQueue(secondaryQueue.queue, "vhost-isolation", "route");

      primaryChannel.publish("vhost-isolation", "route", Buffer.from("primary"));
      secondaryChannel.publish("vhost-isolation", "route", Buffer.from("secondary"));
      const primaryMessage = await primaryChannel.get(primaryQueue.queue, { noAck: true });
      const secondaryMessage = await secondaryChannel.get(secondaryQueue.queue, { noAck: true });
      assert.ok(primaryMessage);
      assert.ok(secondaryMessage);
      assert.equal(primaryMessage.content.toString(), "primary");
      assert.equal(secondaryMessage.content.toString(), "secondary");
      await Promise.all([primaryChannel.close(), secondaryChannel.close()]);
    } finally {
      await Promise.all([primary.close(), secondary.close()]);
    }
  }, { virtualHosts: ["/", "/secondary"] });
});

test("generates queues and resolves empty-name queue shortcuts on the channel", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("", {
        durable: false,
        exclusive: true,
        autoDelete: true,
      });
      assert.match(queue.queue, /^amq\.gen-/);
      assert.equal(queue.messageCount, 0);
      const redeclared = await channel.assertQueue(queue.queue, {
        durable: false,
        exclusive: true,
        autoDelete: true,
      });
      assert.equal(redeclared.queue, queue.queue);

      const exchange = await channel.assertExchange("generated-queue-shortcuts", "direct", {
        durable: false,
      });
      await channel.bindQueue("", exchange.exchange, "");
      channel.publish(exchange.exchange, queue.queue, Buffer.from("generated"));
      await channel.unbindQueue("", exchange.exchange, "");
      channel.publish(exchange.exchange, queue.queue, Buffer.from("after-unbind"));
      assert.equal((await channel.checkQueue(queue.queue)).messageCount, 1);

      let resolveGeneratedDelivery;
      let deliveryTimer;
      const received = new Promise((resolve, reject) => {
        deliveryTimer = setTimeout(() => reject(new Error("Timed out waiting for a generated queue delivery")), 2000);
        resolveGeneratedDelivery = resolve;
      });
      const consumer = await channel.consume("", (message) => {
        if (message !== null) {
          clearTimeout(deliveryTimer);
          resolveGeneratedDelivery(message);
        }
      }, { noAck: true });
      const message = await received;
      assert.equal(message.content.toString(), "generated");
      await channel.cancel(consumer.consumerTag);

      const getQueue = await channel.assertQueue("", { durable: false });
      channel.sendToQueue(getQueue.queue, Buffer.from("get-shortcut"));
      const fetched = await channel.get("", { noAck: true });
      assert.ok(fetched);
      assert.equal(fetched.content.toString(), "get-shortcut");
      channel.sendToQueue(getQueue.queue, Buffer.from("purge-shortcut"));
      assert.equal((await channel.purgeQueue("")).messageCount, 1);
      assert.equal((await channel.deleteQueue("")).messageCount, 0);

      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("supports RabbitMQ server-named queue prefixes", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const prefixed = await channel.assertQueue("", {
        durable: false,
        exclusive: true,
        autoDelete: true,
        arguments: { "x-name-prefix": "worker" },
      });
      assert.match(prefixed.queue, /^worker-[A-Za-z0-9_-]{22}$/);

      const emptyPrefix = await channel.assertQueue("", {
        durable: false,
        arguments: { "x-name-prefix": "" },
      });
      assert.match(emptyPrefix.queue, /^amq\.gen-[A-Za-z0-9_-]{22}$/);

      const wrongTypePrefix = await channel.assertQueue("", {
        durable: false,
        arguments: { "x-name-prefix": 12 },
      });
      assert.match(wrongTypePrefix.queue, /^amq\.gen-[A-Za-z0-9_-]{22}$/);

      const cleanedPrefix = await channel.assertQueue("", {
        durable: false,
        arguments: { "x-name-prefix": "worker\r\n" },
      });
      assert.match(cleanedPrefix.queue, /^worker-[A-Za-z0-9_-]{22}$/);

      const multibytePrefix = "é".repeat(32);
      const boundaryPrefix = await channel.assertQueue("", {
        durable: false,
        arguments: { "x-name-prefix": multibytePrefix },
      });
      assert.ok(boundaryPrefix.queue.startsWith(multibytePrefix + "-"));

      const namedQueue = await channel.assertQueue("named-queue-prefix-argument", {
        durable: false,
        arguments: { "x-name-prefix": "ignored".repeat(10) },
      });
      const namedQueueAgain = await channel.assertQueue(namedQueue.queue, { durable: false });
      assert.equal(namedQueueAgain.queue, namedQueue.queue);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("validates default queue type configuration", () => {
  assert.throws(
    () => createRabbitMqServer({ defaultQueueType: "custom" }),
    /defaultQueueType must be classic, quorum, or stream/,
  );
  assert.throws(
    () => createRabbitMqServer({ queueLeaderLocator: "local" }),
    /queueLeaderLocator must be client-local or balanced/,
  );
  assert.throws(
    () => createRabbitMqServer({ quorumMemberPlacementTag: "" }),
    /quorumMemberPlacementTag must be a non-empty string/,
  );
  assert.throws(
    () => createRabbitMqServer({ virtualHostDefaultQueueTypes: { "/missing": "quorum" } }),
    /configured virtual host/,
  );
});

test("uses the configured default queue type and per-vhost overrides", async () => {
  await withServer(async ({ server, host, port }) => {
    const primary = await connect(host, port);
    const secondary = await connect(host, port, "guest", "guest", "/secondary");
    try {
      const primaryChannel = await primary.createChannel();
      const defaultQuorum = await primaryChannel.assertQueue("default-quorum-queue", { durable: true });
      assert.equal(server.broker.getQueue(defaultQuorum.queue, "inspector").queueType, "quorum");

      const explicitClassic = await primaryChannel.assertQueue("explicit-classic-queue", {
        durable: true,
        arguments: { "x-queue-type": "classic" },
      });
      assert.equal(server.broker.getQueue(explicitClassic.queue, "inspector").queueType, "classic");

      const emptyType = await primaryChannel.assertQueue("empty-type-default-queue", {
        durable: true,
        arguments: { "x-queue-type": "" },
      });
      assert.equal(server.broker.getQueue(emptyType.queue, "inspector").queueType, "quorum");

      const undefinedType = await primaryChannel.assertQueue("undefined-type-default-queue", {
        durable: true,
        arguments: { "x-queue-type": "undefined" },
      });
      assert.equal(server.broker.getQueue(undefinedType.queue, "inspector").queueType, "quorum");

      const fallbackClassic = await primaryChannel.assertQueue("", { durable: false });
      assert.equal(server.broker.getQueue(fallbackClassic.queue, "inspector").queueType, "classic");

      const namedQuorumChannel = await primary.createChannel();
      namedQuorumChannel.on("error", () => undefined);
      await assert.rejects(
        namedQuorumChannel.assertQueue("", { durable: true }),
        (error) => error.code === 406 && /server-named queue/.test(error.message),
      );

      const secondaryChannel = await secondary.createChannel();
      const overriddenClassic = await secondaryChannel.assertQueue("override-classic-queue", { durable: true });
      assert.equal(
        server.getBroker("/secondary").getQueue(overriddenClassic.queue, "inspector").queueType,
        "classic",
      );

      await Promise.all([primaryChannel.close(), secondaryChannel.close()]);
    } finally {
      await Promise.all([primary.close(), secondary.close()]);
    }
  }, {
    virtualHosts: ["/", "/secondary"],
    defaultQueueType: "quorum",
    virtualHostDefaultQueueTypes: { "/secondary": "classic" },
    allowTransientNonExclusiveQueues: true,
  });
});

test("persists the effective default queue type across restarts", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-default-queue-type-"));
  let server;
  let connection;
  try {
    server = createRabbitMqServer({ port: 0, heartbeat: 0, dataDirectory, defaultQueueType: "classic" });
    let address = await server.listen();
    connection = await connect("127.0.0.1", address.port);
    let channel = await connection.createChannel();
    const existing = await channel.assertQueue("persisted-default-queue-type", { durable: true });
    assert.equal(server.broker.getQueue(existing.queue, "inspector").queueType, "classic");
    await connection.close();
    connection = undefined;
    await server.close();

    server = createRabbitMqServer({ port: 0, heartbeat: 0, dataDirectory, defaultQueueType: "quorum" });
    address = await server.listen();
    connection = await connect("127.0.0.1", address.port);
    channel = await connection.createChannel();
    await channel.checkQueue(existing.queue);
    assert.equal(server.broker.getQueue(existing.queue, "inspector").queueType, "classic");

    const createdUnderNewDefault = await channel.assertQueue("new-default-quorum-queue", { durable: true });
    assert.equal(server.broker.getQueue(createdUnderNewDefault.queue, "inspector").queueType, "quorum");
  } finally {
    await connection?.close();
    await server?.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("validates server-named queue prefix limits and queue types", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const oversizedChannel = await connection.createChannel();
      oversizedChannel.on("error", () => undefined);
      await assert.rejects(
        oversizedChannel.assertQueue("", {
          durable: false,
          arguments: { "x-name-prefix": "x".repeat(65) },
        }),
        (error) => error.code === 406 && /64-byte limit/.test(error.message),
      );

      for (const queueType of ["quorum", "stream"]) {
        const channel = await connection.createChannel();
        channel.on("error", () => undefined);
        await assert.rejects(
          channel.assertQueue("", {
            durable: true,
            arguments: { "x-queue-type": queueType },
          }),
          (error) => error.code === 406 && /server-named queue/.test(error.message),
        );
      }
    } finally {
      await connection.close();
    }
  });
});

test("routes messages and preserves basic properties through a manual acknowledgement", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const consumerChannel = await connection.createChannel();
      const publisherChannel = await connection.createChannel();
      const queue = await consumerChannel.assertQueue("work-items", { durable: false });
      const received = new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("Timed out waiting for a delivery")), 2000);
        consumerChannel.consume(queue.queue, (message) => {
          if (message === null) {
            return;
          }
          clearTimeout(timer);
          consumerChannel.ack(message);
          resolve(message);
        });
      });

      publisherChannel.sendToQueue(queue.queue, Buffer.from("payload"), {
        contentType: "application/json",
        deliveryMode: 2,
        headers: { attempt: 3 },
      });
      const message = await received;

      assert.equal(message.content.toString(), "payload");
      assert.equal(message.properties.contentType, "application/json");
      assert.equal(message.properties.deliveryMode, 2);
      assert.equal(message.properties.headers.attempt, 3);
      await consumerChannel.close();
      await publisherChannel.close();
    } finally {
      await connection.close();
    }
  });
});

test("routes Direct Reply-To requests to a volatile same-channel reply consumer", async () => {
  await withServer(async ({ host, port }) => {
    const requester = await connect(host, port);
    const responder = await connect(host, port);
    try {
      const requesterChannel = await requester.createChannel();
      const responderChannel = await responder.createChannel();
      const requestQueue = await responderChannel.assertQueue("direct-reply-to-requests");
      const pseudoQueue = await requesterChannel.assertQueue("amq.rabbitmq.reply-to");
      assert.equal(pseudoQueue.messageCount, 0);
      assert.equal(pseudoQueue.consumerCount, 0);

      let reply;
      const directConsumer = await requesterChannel.consume("amq.rabbitmq.reply-to", (message) => {
        if (message !== null) {
          reply = message;
        }
      }, { noAck: true });
      const activePseudoQueue = await requesterChannel.assertQueue("amq.rabbitmq.reply-to");
      assert.equal(activePseudoQueue.messageCount, 0);
      assert.equal(activePseudoQueue.consumerCount, 1);

      let request;
      await responderChannel.consume(requestQueue.queue, (message) => {
        if (message === null) return;
        request = message;
        responderChannel.sendToQueue(message.properties.replyTo, Buffer.from("response"), {
          correlationId: message.properties.correlationId,
        });
      }, { noAck: true });

      requesterChannel.sendToQueue(requestQueue.queue, Buffer.from("question"), {
        replyTo: "amq.rabbitmq.reply-to",
        correlationId: "direct-request-1",
      });
      await waitForCondition(() => request !== undefined, "the responder did not receive the request");
      const directRoute = request.properties.replyTo;
      assert.match(directRoute, /^amq\.rabbitmq\.reply-to\.[0-9a-f-]{36}$/);
      const generatedQueue = await responderChannel.checkQueue(directRoute);
      assert.equal(generatedQueue.messageCount, 0);
      assert.equal(generatedQueue.consumerCount, 1);

      await waitForCondition(() => reply !== undefined, "the requester did not receive the direct reply");
      assert.equal(reply.content.toString(), "response");
      assert.equal(reply.properties.correlationId, "direct-request-1");

      await requesterChannel.cancel(directConsumer.consumerTag);
      const disconnectedRouteChannel = await responder.createChannel();
      disconnectedRouteChannel.on("error", () => undefined);
      await assert.rejects(
        disconnectedRouteChannel.checkQueue(directRoute),
        (error) => error.code === 404,
      );

      let returned = false;
      responderChannel.on("return", () => { returned = true; });
      responderChannel.publish("", directRoute, Buffer.from("late reply"), { mandatory: true });
      await pause(25);
      assert.equal(returned, false);
    } finally {
      await Promise.all([requester.close(), responder.close()]);
    }
  });
});

test("requires automatic acknowledgement and one Direct Reply-To consumer per channel", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const manualAckChannel = await connection.createChannel();
      manualAckChannel.on("error", () => undefined);
      await assert.rejects(
        manualAckChannel.consume("amq.rabbitmq.reply-to", () => undefined, { noAck: false }),
        (error) => error.code === 406,
      );

      const directChannel = await connection.createChannel();
      directChannel.on("error", () => undefined);
      await directChannel.consume("amq.rabbitmq.reply-to", () => undefined, { noAck: true });
      await assert.rejects(
        directChannel.consume("amq.rabbitmq.reply-to", () => undefined, { noAck: true }),
        (error) => error.code === 406,
      );
    } finally {
      await connection.close();
    }
  });
});

test("orders queued messages by configured priority while preserving FIFO within a priority", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("priority-order", {
        arguments: { "x-max-priority": 4 },
      });
      channel.sendToQueue(queue.queue, Buffer.from("default-priority"));
      channel.sendToQueue(queue.queue, Buffer.from("low-priority"), { priority: 1 });
      channel.sendToQueue(queue.queue, Buffer.from("first-clamped-priority"), { priority: 8 });
      channel.sendToQueue(queue.queue, Buffer.from("second-maximum-priority"), { priority: 4 });
      channel.sendToQueue(queue.queue, Buffer.from("middle-priority"), { priority: 3 });

      const delivered = [];
      for (let index = 0; index < 5; index += 1) {
        const message = await channel.get(queue.queue, { noAck: true });
        assert.ok(message);
        delivered.push(message.content.toString());
      }
      assert.deepEqual(delivered, [
        "first-clamped-priority",
        "second-maximum-priority",
        "middle-priority",
        "low-priority",
        "default-priority",
      ]);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("keeps FIFO delivery when priority is not enabled", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("priority-disabled");
      channel.sendToQueue(queue.queue, Buffer.from("first"), { priority: 1 });
      channel.sendToQueue(queue.queue, Buffer.from("second"), { priority: 9 });
      channel.sendToQueue(queue.queue, Buffer.from("third"));

      const delivered = [];
      for (let index = 0; index < 3; index += 1) {
        const message = await channel.get(queue.queue, { noAck: true });
        assert.ok(message);
        delivered.push(message.content.toString());
      }
      assert.deepEqual(delivered, ["first", "second", "third"]);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("serves single-node quorum queues with default priority, acknowledgements, and requeue", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    const channel = await connection.createChannel();
    try {
      await channel.assertQueue("quorum-priority", {
        durable: true,
        arguments: {
          "x-queue-type": "quorum",
          "x-quorum-initial-group-size": 1,
        },
      });
      channel.sendToQueue("quorum-priority", Buffer.from("low-first"), { priority: 1 });
      channel.sendToQueue("quorum-priority", Buffer.from("default-priority"));
      channel.sendToQueue("quorum-priority", Buffer.from("high"), { priority: 5 });
      channel.sendToQueue("quorum-priority", Buffer.from("low-second"), { priority: 1 });

      const first = await channel.get("quorum-priority");
      assert.equal(first.content.toString(), "high");
      assert.equal(first.fields.redelivered, false);
      channel.nack(first, false, true);
      channel.sendToQueue("quorum-priority", Buffer.from("new-highest"), { priority: 31 });

      const redelivery = await channel.get("quorum-priority");
      assert.equal(redelivery.content.toString(), "high");
      assert.equal(redelivery.fields.redelivered, true);
      channel.ack(redelivery);
      assert.equal((await channel.get("quorum-priority")).content.toString(), "new-highest");
      assert.equal((await channel.get("quorum-priority")).content.toString(), "default-priority");
      assert.equal((await channel.get("quorum-priority")).content.toString(), "low-first");
      assert.equal((await channel.get("quorum-priority")).content.toString(), "low-second");
      assert.equal(await channel.get("quorum-priority"), false);
    } finally {
      await connection.close();
    }
  });
});

test("recovers quorum queue messages with transient delivery mode after restart", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-quorum-persistence-"));
  let server;
  let connection;
  try {
    server = createRabbitMqServer({ port: 0, heartbeat: 0, dataDirectory });
    const firstAddress = await server.listen();
    connection = await connect("127.0.0.1", firstAddress.port);
    const confirmChannel = await connection.createConfirmChannel();
    await confirmChannel.assertQueue("quorum-persistent", {
      durable: true,
      arguments: { "x-queue-type": "quorum" },
    });
    await new Promise((resolve, reject) => {
      confirmChannel.sendToQueue(
        "quorum-persistent",
        Buffer.from("transient quorum message"),
        { deliveryMode: 1 },
        (error) => error === null ? resolve() : reject(error),
      );
    });
    await confirmChannel.waitForConfirms();
    const firstDelivery = await confirmChannel.get("quorum-persistent");
    assert.notEqual(firstDelivery, false);
    assert.equal(firstDelivery.fields.redelivered, false);
    confirmChannel.reject(firstDelivery, true);
    await connection.close();
    connection = undefined;
    await server.close();
    server = undefined;

    server = createRabbitMqServer({ port: 0, heartbeat: 0, dataDirectory });
    const secondAddress = await server.listen();
    connection = await connect("127.0.0.1", secondAddress.port);
    const channel = await connection.createChannel();
    const recovered = await channel.get("quorum-persistent");
    assert.notEqual(recovered, false);
    assert.equal(recovered.content.toString(), "transient quorum message");
    assert.equal(recovered.fields.redelivered, true);
    assert.equal(recovered.properties.headers["x-acquired-count"], 2);
    assert.equal(recovered.properties.headers["x-delivery-count"], 1);
    await connection.close();
    connection = undefined;
  } finally {
    await connection?.close().catch(() => undefined);
    await server?.close().catch(() => undefined);
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("preserves quorum delayed retry deadlines across restart", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-quorum-delayed-retry-restart-"));
  let server;
  let connection;
  try {
    server = createRabbitMqServer({ port: 0, heartbeat: 0, dataDirectory });
    let address = await server.listen();
    connection = await connect("127.0.0.1", address.port);
    let channel = await connection.createChannel();
    const queue = await channel.assertQueue("quorum-delayed-retry-restart", {
      durable: true,
      arguments: {
        "x-queue-type": "quorum",
        "x-delivery-limit": -1,
        "x-delayed-retry-type": "failed",
        "x-delayed-retry-min": 700,
        "x-delayed-retry-max": 700,
      },
    });
    channel.sendToQueue(queue.queue, Buffer.from("survive restart"));
    const first = await channel.get(queue.queue);
    assert.ok(first);
    channel.reject(first, true);
    await channel.checkQueue(queue.queue);
    const firstSnapshot = await server.broker.persistentSnapshot();
    const firstStoredMessage = firstSnapshot.queues.find((item) => item.name === queue.queue).messages[0];
    assert.ok(firstStoredMessage.quorumReadyAt);
    const retryAt = BigInt(firstStoredMessage.quorumReadyAt);
    await connection.close();
    connection = undefined;
    await server.close();

    await pause(100);
    server = createRabbitMqServer({ port: 0, heartbeat: 0, dataDirectory });
    address = await server.listen();
    connection = await connect("127.0.0.1", address.port);
    channel = await connection.createChannel();
    const restoredSnapshot = await server.broker.persistentSnapshot();
    const restoredMessage = restoredSnapshot.queues.find((item) => item.name === queue.queue).messages[0];
    if (restoredMessage.quorumReadyAt !== undefined) {
      assert.equal(BigInt(restoredMessage.quorumReadyAt), retryAt);
    }
    if (Date.now() < Number(retryAt)) {
      assert.equal(await channel.get(queue.queue), false);
    }

    let redelivered = false;
    await waitForAsyncCondition(async () => {
      redelivered = await channel.get(queue.queue);
      return redelivered !== false;
    }, "the persisted delayed retry did not become available");
    assert.equal(redelivered.content.toString(), "survive restart");
    assert.equal(redelivered.fields.redelivered, true);
    assert.equal(redelivered.properties.headers["x-delivery-count"], 1);
    channel.ack(redelivered);
    await connection.close();
    connection = undefined;
  } finally {
    await connection?.close().catch(() => undefined);
    await server?.close().catch(() => undefined);
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("delays quorum deliveries until x-opt-delivery-time while other queues deliver immediately", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const quorum = await channel.assertQueue("quorum-requested-delivery-time", {
        durable: true,
        arguments: { "x-queue-type": "quorum" },
      });
      const classic = await channel.assertQueue("classic-requested-delivery-time", { durable: true });
      const deliveryTime = BigInt(Date.now() + 700);
      const futureHeader = { "x-opt-delivery-time": { "!": "long", value: deliveryTime } };

      channel.sendToQueue(quorum.queue, Buffer.from("scheduled"), { headers: futureHeader });
      assert.equal((await channel.checkQueue(quorum.queue)).messageCount, 1);
      assert.equal(await channel.get(quorum.queue), false);

      channel.sendToQueue(quorum.queue, Buffer.from("past"), {
        headers: { "x-opt-delivery-time": { "!": "long", value: BigInt(Date.now() - 1) } },
      });
      const past = await channel.get(quorum.queue);
      assert.ok(past);
      assert.equal(past.content.toString(), "past");
      channel.ack(past);

      channel.sendToQueue(quorum.queue, Buffer.from("string header"), {
        headers: { "x-opt-delivery-time": deliveryTime.toString() },
      });
      const stringHeader = await channel.get(quorum.queue);
      assert.ok(stringHeader);
      assert.equal(stringHeader.content.toString(), "string header");
      channel.ack(stringHeader);

      channel.sendToQueue(classic.queue, Buffer.from("classic"), { headers: futureHeader });
      const classicDelivery = await channel.get(classic.queue);
      assert.ok(classicDelivery);
      assert.equal(classicDelivery.content.toString(), "classic");
      channel.ack(classicDelivery);

      let delayed = false;
      await waitForAsyncCondition(async () => {
        delayed = await channel.get(quorum.queue);
        return delayed !== false;
      }, "the quorum message did not become available at its requested delivery time");
      assert.equal(delayed.content.toString(), "scheduled");
      assert.equal(BigInt(delayed.properties.headers["x-opt-delivery-time"]), deliveryTime);
      channel.ack(delayed);
      assert.equal((await channel.checkQueue(quorum.queue)).messageCount, 0);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("preserves x-opt-delivery-time across a quorum queue restart", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-quorum-delivery-time-restart-"));
  let server;
  let connection;
  try {
    server = createRabbitMqServer({ port: 0, heartbeat: 0, dataDirectory });
    let address = await server.listen();
    connection = await connect("127.0.0.1", address.port);
    let channel = await connection.createChannel();
    const queueName = "quorum-delivery-time-restart";
    await channel.assertQueue(queueName, {
      durable: true,
      arguments: { "x-queue-type": "quorum" },
    });
    const deliveryTime = BigInt(Date.now() + 3_000);
    channel.sendToQueue(queueName, Buffer.from("survive restart"), {
      headers: { "x-opt-delivery-time": { "!": "long", value: deliveryTime } },
    });
    assert.equal(await channel.get(queueName), false);
    const firstSnapshot = await server.broker.persistentSnapshot();
    const firstMessage = firstSnapshot.queues.find((item) => item.name === queueName).messages[0];
    assert.equal(firstMessage.quorumReadyAt, deliveryTime.toString());

    await connection.close();
    connection = undefined;
    await server.close();

    await pause(100);
    server = createRabbitMqServer({ port: 0, heartbeat: 0, dataDirectory });
    address = await server.listen();
    connection = await connect("127.0.0.1", address.port);
    channel = await connection.createChannel();
    const restoredSnapshot = await server.broker.persistentSnapshot();
    const restoredMessage = restoredSnapshot.queues.find((item) => item.name === queueName).messages[0];
    assert.equal(restoredMessage.quorumReadyAt, deliveryTime.toString());
    assert.equal(await channel.get(queueName), false);

    let delayed = false;
    await waitForAsyncCondition(async () => {
      delayed = await channel.get(queueName);
      return delayed !== false;
    }, "the persisted quorum message did not become available at its requested time");
    assert.equal(delayed.content.toString(), "survive restart");
    assert.equal(BigInt(delayed.properties.headers["x-opt-delivery-time"]), deliveryTime);
    channel.ack(delayed);
    await channel.close();
    await connection.close();
    connection = undefined;
  } finally {
    await connection?.close().catch(() => undefined);
    await server?.close().catch(() => undefined);
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("expires quorum messages before their requested delivery time", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.assertExchange("quorum-delivery-time-expiry-dlx", "direct", { durable: true });
      await channel.assertQueue("quorum-delivery-time-expiry-target", { durable: true });
      await channel.bindQueue(
        "quorum-delivery-time-expiry-target",
        "quorum-delivery-time-expiry-dlx",
        "expired",
      );
      const source = await channel.assertQueue("quorum-delivery-time-expiry-source", {
        durable: true,
        arguments: {
          "x-queue-type": "quorum",
          "x-message-ttl": 250,
          "x-dead-letter-exchange": "quorum-delivery-time-expiry-dlx",
          "x-dead-letter-routing-key": "expired",
        },
      });
      const deliveryTime = BigInt(Date.now() + 1_000);
      channel.sendToQueue(source.queue, Buffer.from("expire before delivery"), {
        headers: { "x-opt-delivery-time": { "!": "long", value: deliveryTime } },
      });
      assert.equal((await channel.checkQueue(source.queue)).messageCount, 1);

      let deadLettered = false;
      await waitForAsyncCondition(async () => {
        deadLettered = await channel.get("quorum-delivery-time-expiry-target", { noAck: true });
        return deadLettered !== false;
      }, "the expired delayed quorum message did not reach its dead-letter queue");
      assert.equal(deadLettered.content.toString(), "expire before delivery");
      assert.equal(deadLettered.properties.headers["x-death"][0].reason, "expired");
      assert.equal((await channel.checkQueue(source.queue)).messageCount, 0);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("requeues a quorum delivery when its channel closes", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const firstChannel = await connection.createChannel();
      await firstChannel.assertQueue("quorum-consumer-recovery", {
        durable: true,
        arguments: { "x-queue-type": "quorum" },
      });
      firstChannel.sendToQueue("quorum-consumer-recovery", Buffer.from("recover me"));
      let resolveDelivery;
      const delivered = new Promise((resolve) => {
        resolveDelivery = resolve;
      });
      await firstChannel.consume("quorum-consumer-recovery", (message) => {
        if (message !== null) {
          resolveDelivery(message);
        }
      });
      const firstDelivery = await delivered;
      assert.equal(firstDelivery.content.toString(), "recover me");
      assert.equal(firstDelivery.fields.redelivered, false);
      await firstChannel.close();

      const recoveryChannel = await connection.createChannel();
      const redelivery = await recoveryChannel.get("quorum-consumer-recovery");
      assert.notEqual(redelivery, false);
      assert.equal(redelivery.content.toString(), "recover me");
      assert.equal(redelivery.fields.redelivered, true);
      assert.equal(redelivery.properties.headers["x-acquired-count"], 2);
      assert.equal(redelivery.properties.headers["x-delivery-count"], 1);
      recoveryChannel.ack(redelivery);
      await recoveryChannel.close();
    } finally {
      await connection.close();
    }
  });
});

test("counts quorum rejects but not nacks toward the delivery limit", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.assertExchange("quorum-delivery-limit-dlx", "direct", { durable: true });
      await channel.assertQueue("quorum-delivery-limit-dead-letter", { durable: true });
      await channel.bindQueue(
        "quorum-delivery-limit-dead-letter",
        "quorum-delivery-limit-dlx",
        "quorum-delivery-limit",
      );
      await channel.assertQueue("quorum-delivery-limit", {
        durable: true,
        arguments: {
          "x-queue-type": "quorum",
          "x-delivery-limit": 1,
          "x-dead-letter-exchange": "quorum-delivery-limit-dlx",
        },
      });
      channel.sendToQueue("quorum-delivery-limit", Buffer.from("retry me"));

      const first = await channel.get("quorum-delivery-limit");
      assert.ok(first);
      assert.equal(first.properties.headers["x-acquired-count"], 1);
      assert.equal(first.properties.headers["x-delivery-count"], undefined);
      channel.nack(first, false, true);

      const second = await channel.get("quorum-delivery-limit");
      assert.ok(second);
      assert.equal(second.properties.headers["x-acquired-count"], 2);
      assert.equal(second.properties.headers["x-delivery-count"], undefined);
      channel.reject(second, true);

      const third = await channel.get("quorum-delivery-limit");
      assert.ok(third);
      assert.equal(third.properties.headers["x-acquired-count"], 3);
      assert.equal(third.properties.headers["x-delivery-count"], 1);
      channel.reject(third, true);

      assert.equal((await channel.checkQueue("quorum-delivery-limit")).messageCount, 0);
      const deadLettered = await channel.get("quorum-delivery-limit-dead-letter", { noAck: true });
      assert.ok(deadLettered);
      assert.equal(deadLettered.properties.headers["x-delivery-count"], 2);
      assert.equal(deadLettered.properties.headers["x-acquired-count"], 3);
      assert.equal(deadLettered.properties.headers["x-death"][0].reason, "delivery_limit");
      assert.equal(deadLettered.properties.headers["x-death"][0].count, 1);

      channel.sendToQueue("quorum-delivery-limit", Buffer.from("reject without requeue"));
      const rejected = await channel.get("quorum-delivery-limit");
      assert.ok(rejected);
      channel.reject(rejected, false);
      const rejectedDeadLetter = await channel.get("quorum-delivery-limit-dead-letter", { noAck: true });
      assert.ok(rejectedDeadLetter);
      assert.equal(rejectedDeadLetter.properties.headers["x-delivery-count"], 1);
      assert.equal(rejectedDeadLetter.properties.headers["x-death"][0].reason, "rejected");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("delays quorum retries with linear backoff while keeping delayed messages in queue counts", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("quorum-delayed-retry", {
        durable: true,
        arguments: {
          "x-queue-type": "quorum",
          "x-delivery-limit": -1,
          "x-delayed-retry-type": "failed",
          "x-delayed-retry-min": 100,
          "x-delayed-retry-max": 150,
        },
      });
      channel.sendToQueue(queue.queue, Buffer.from("delayed retry"));

      const first = await channel.get(queue.queue);
      assert.ok(first);
      assert.equal(first.properties.headers["x-delivery-count"], undefined);
      channel.reject(first, true);
      assert.equal((await channel.checkQueue(queue.queue)).messageCount, 1);
      await pause(40);
      assert.equal(await channel.get(queue.queue), false);

      let second = false;
      await waitForAsyncCondition(async () => {
        second = await channel.get(queue.queue);
        return second !== false;
      }, "the first delayed quorum retry did not become available");
      assert.equal(second.content.toString(), "delayed retry");
      assert.equal(second.properties.headers["x-delivery-count"], 1);
      channel.reject(second, true);
      assert.equal((await channel.checkQueue(queue.queue)).messageCount, 1);
      await pause(60);
      assert.equal(await channel.get(queue.queue), false);

      let third = false;
      await waitForAsyncCondition(async () => {
        third = await channel.get(queue.queue);
        return third !== false;
      }, "the capped delayed quorum retry did not become available");
      assert.equal(third.content.toString(), "delayed retry");
      assert.equal(third.properties.headers["x-delivery-count"], 2);
      channel.ack(third);
      assert.equal((await channel.checkQueue(queue.queue)).messageCount, 0);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("expires quorum messages while they are parked for delayed retry", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.assertExchange("quorum-delayed-expiry-dlx", "direct", { durable: true });
      await channel.assertQueue("quorum-delayed-expiry-target", { durable: true });
      await channel.bindQueue("quorum-delayed-expiry-target", "quorum-delayed-expiry-dlx", "expired");
      const source = await channel.assertQueue("quorum-delayed-expiry-source", {
        durable: true,
        arguments: {
          "x-queue-type": "quorum",
          "x-delivery-limit": -1,
          "x-delayed-retry-type": "failed",
          "x-delayed-retry-min": 1000,
          "x-dead-letter-exchange": "quorum-delayed-expiry-dlx",
          "x-dead-letter-routing-key": "expired",
          "x-message-ttl": 350,
        },
      });
      channel.sendToQueue(source.queue, Buffer.from("expires during retry"));
      const first = await channel.get(source.queue);
      assert.ok(first);
      channel.reject(first, true);
      assert.equal((await channel.checkQueue(source.queue)).messageCount, 1);

      let deadLettered = false;
      await waitForAsyncCondition(async () => {
        deadLettered = await channel.get("quorum-delayed-expiry-target", { noAck: true });
        return deadLettered !== false;
      }, "an expired delayed retry did not reach its dead-letter queue");
      assert.equal(deadLettered.content.toString(), "expires during retry");
      assert.equal(deadLettered.properties.headers["x-death"][0].reason, "expired");
      assert.equal((await channel.checkQueue(source.queue)).messageCount, 0);
      assert.equal(await channel.get(source.queue), false);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("counts delayed quorum retries in queue length limits", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("quorum-delayed-retry-max-length", {
        durable: true,
        arguments: {
          "x-queue-type": "quorum",
          "x-delivery-limit": -1,
          "x-delayed-retry-type": "failed",
          "x-delayed-retry-min": 400,
          "x-max-length": 1,
        },
      });
      channel.sendToQueue(queue.queue, Buffer.from("older delayed message"));
      const delayed = await channel.get(queue.queue);
      assert.ok(delayed);
      channel.reject(delayed, true);
      assert.equal((await channel.checkQueue(queue.queue)).messageCount, 1);

      channel.sendToQueue(queue.queue, Buffer.from("new message"));
      assert.equal((await channel.checkQueue(queue.queue)).messageCount, 1);
      const remaining = await channel.get(queue.queue);
      assert.ok(remaining);
      assert.equal(remaining.content.toString(), "new message");
      channel.ack(remaining);
      await pause(450);
      assert.equal(await channel.get(queue.queue), false);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("expires quorum messages across priority levels", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.assertQueue("quorum-priority-expiration", {
        durable: true,
        arguments: { "x-queue-type": "quorum" },
      });
      channel.sendToQueue("quorum-priority-expiration", Buffer.from("high"), { priority: 31 });
      channel.sendToQueue("quorum-priority-expiration", Buffer.from("expired-low"), {
        priority: 1,
        expiration: "30",
      });

      await waitForAsyncCondition(
        async () => (await channel.checkQueue("quorum-priority-expiration")).messageCount === 1,
        "the low-priority message did not expire behind the high-priority message",
      );
      const highPriority = await channel.get("quorum-priority-expiration");
      assert.equal(highPriority.content.toString(), "high");
      assert.equal(await channel.get("quorum-priority-expiration"), false);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("requeues messages into their priority order and expires only at the queue head", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("priority-requeue-expiration", {
        arguments: { "x-max-priority": 3 },
      });
      channel.sendToQueue(queue.queue, Buffer.from("low"), { priority: 1 });
      channel.sendToQueue(queue.queue, Buffer.from("middle"), { priority: 2 });
      channel.sendToQueue(queue.queue, Buffer.from("high"), { priority: 3 });

      const high = await channel.get(queue.queue, { noAck: false });
      const middle = await channel.get(queue.queue, { noAck: false });
      assert.ok(high);
      assert.ok(middle);
      channel.nack(high, false, true);
      channel.nack(middle, false, true);

      const requeuedHigh = await channel.get(queue.queue, { noAck: false });
      const requeuedMiddle = await channel.get(queue.queue, { noAck: false });
      assert.ok(requeuedHigh);
      assert.ok(requeuedMiddle);
      assert.equal(requeuedHigh.content.toString(), "high");
      assert.equal(requeuedHigh.fields.redelivered, true);
      assert.equal(requeuedMiddle.content.toString(), "middle");
      assert.equal(requeuedMiddle.fields.redelivered, true);
      channel.ack(requeuedHigh);
      channel.ack(requeuedMiddle);
      const remainingLow = await channel.get(queue.queue, { noAck: true });
      assert.ok(remainingLow);
      assert.equal(remainingLow.content.toString(), "low");

      channel.sendToQueue(queue.queue, Buffer.from("expired-low"), {
        priority: 1,
        expiration: "200",
      });
      channel.sendToQueue(queue.queue, Buffer.from("live-high"), {
        priority: 3,
        expiration: "5000",
      });
      await pause(300);
      assert.equal((await channel.checkQueue(queue.queue)).messageCount, 2);
      const liveHigh = await channel.get(queue.queue, { noAck: true });
      assert.ok(liveHigh);
      assert.equal(liveHigh.content.toString(), "live-high");
      assert.equal(await channel.get(queue.queue, { noAck: true }), false);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("validates the priority queue configuration range and field type", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const valid = await connection.createChannel();
      const queue = await valid.assertQueue("priority-maximum-range", {
        arguments: { "x-max-priority": 255 },
      });
      assert.equal(queue.messageCount, 0);
      const zeroPriority = await valid.assertQueue("priority-zero-range", {
        arguments: { "x-max-priority": 0 },
      });
      assert.equal(zeroPriority.messageCount, 0);
      await valid.close();

      const invalidArguments = [
        { "x-max-priority": -1 },
        { "x-max-priority": 256 },
        { "x-max-priority": "4" },
      ];
      for (let index = 0; index < invalidArguments.length; index += 1) {
        const channel = await connection.createChannel();
        channel.on("error", () => undefined);
        await assert.rejects(
          channel.assertQueue("priority-invalid-" + index, { arguments: invalidArguments[index] }),
          (error) => error.code === 406,
        );
      }
    } finally {
      await connection.close();
    }
  });
});

test("orders transactional publishes by priority when the transaction commits", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("priority-transaction", {
        arguments: { "x-max-priority": 4 },
      });
      await selectTransactions(channel);
      channel.sendToQueue(queue.queue, Buffer.from("transaction-low"), { priority: 1 });
      channel.sendToQueue(queue.queue, Buffer.from("transaction-high"), { priority: 4 });
      await commitTransaction(channel);

      const first = await channel.get(queue.queue, { noAck: true });
      const second = await channel.get(queue.queue, { noAck: true });
      assert.ok(first);
      assert.ok(second);
      assert.equal(first.content.toString(), "transaction-high");
      assert.equal(second.content.toString(), "transaction-low");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("orders dead-lettered messages by priority in the destination queue", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.assertExchange("priority-dead-letter-exchange", "direct");
      const deadLetters = await channel.assertQueue("priority-dead-letters", {
        arguments: { "x-max-priority": 4 },
      });
      await channel.bindQueue(deadLetters.queue, "priority-dead-letter-exchange", "failed");
      const source = await channel.assertQueue("priority-dead-letter-source", {
        arguments: {
          "x-dead-letter-exchange": "priority-dead-letter-exchange",
          "x-dead-letter-routing-key": "failed",
        },
      });
      channel.sendToQueue(source.queue, Buffer.from("dead-letter-low"), { priority: 1 });
      channel.sendToQueue(source.queue, Buffer.from("dead-letter-high"), { priority: 4 });
      const low = await channel.get(source.queue, { noAck: false });
      const high = await channel.get(source.queue, { noAck: false });
      assert.ok(low);
      assert.ok(high);
      channel.reject(low, false);
      channel.reject(high, false);

      const first = await channel.get(deadLetters.queue, { noAck: true });
      const second = await channel.get(deadLetters.queue, { noAck: true });
      assert.ok(first);
      assert.ok(second);
      assert.equal(first.content.toString(), "dead-letter-high");
      assert.equal(second.content.toString(), "dead-letter-low");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("prefers ready high-priority consumers and falls back when they reach prefetch", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createChannel();
      const highChannel = await connection.createChannel();
      const lowChannel = await connection.createChannel();
      const queue = await publisher.assertQueue("consumer-priority-prefetch");
      await highChannel.prefetch(1);

      const highMessages = [];
      const lowMessages = [];
      let resolveHighFirst;
      let resolveHighSecond;
      let resolveLowTwo;
      const highFirst = new Promise((resolve) => { resolveHighFirst = resolve; });
      const highSecond = new Promise((resolve) => { resolveHighSecond = resolve; });
      const lowTwo = new Promise((resolve) => { resolveLowTwo = resolve; });
      const highConsumer = await highChannel.consume(queue.queue, (message) => {
        if (message === null) return;
        highMessages.push(message);
        if (highMessages.length === 1) resolveHighFirst();
        if (highMessages.length === 2) resolveHighSecond();
      }, { arguments: { "x-priority": 10 } });
      await lowChannel.consume(queue.queue, (message) => {
        if (message === null) return;
        lowMessages.push(message);
        if (lowMessages.length === 2) resolveLowTwo();
      }, { noAck: true, arguments: { "x-priority": -10 } });

      publisher.sendToQueue(queue.queue, Buffer.from("first"));
      publisher.sendToQueue(queue.queue, Buffer.from("second"));
      publisher.sendToQueue(queue.queue, Buffer.from("third"));
      await Promise.all([highFirst, lowTwo]);
      assert.equal(highMessages[0].content.toString(), "first");
      assert.deepEqual(lowMessages.map((message) => message.content.toString()), ["second", "third"]);

      highChannel.ack(highMessages[0]);
      await highChannel.checkQueue(queue.queue);
      publisher.sendToQueue(queue.queue, Buffer.from("fourth"));
      await highSecond;
      assert.equal(highMessages[1].content.toString(), "fourth");
      await highChannel.cancel(highConsumer.consumerTag);
      await highChannel.close();
      await lowChannel.close();
      await publisher.close();
    } finally {
      await connection.close();
    }
  });
});

test("enforces the requested prefetch-count when prefetch-size is zero", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createConfirmChannel();
      const consumer = await connection.createChannel();
      const queue = await publisher.assertQueue("prefetch-size-zero");
      publisher.sendToQueue(queue.queue, Buffer.from("first"));
      publisher.sendToQueue(queue.queue, Buffer.from("second"));
      await publisher.waitForConfirms();

      await consumer.rpc(
        amqplibDefinitions.BasicQos,
        { prefetchSize: 0, prefetchCount: 1, global: false },
        amqplibDefinitions.BasicQosOk,
      );

      const messages = [];
      const { consumerTag } = await consumer.consume(queue.queue, (message) => {
        if (message !== null) {
          messages.push(message);
        }
      });
      await waitForCondition(() => messages.length === 1, "the first prefetched message was not delivered");
      await pause(20);
      assert.equal(messages.length, 1);

      consumer.ack(messages[0]);
      await waitForCondition(() => messages.length === 2, "the next message was not delivered after acknowledgement");
      consumer.ack(messages[1]);
      await consumer.cancel(consumerTag);
      await consumer.close();
      await publisher.close();
    } finally {
      await connection.close();
    }
  });
});

test("ignores nonzero prefetch-size while enforcing prefetch-count", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createConfirmChannel();
      const consumer = await connection.createChannel();
      const queue = await publisher.assertQueue("prefetch-size-ignored");
      publisher.sendToQueue(queue.queue, Buffer.from("first"));
      publisher.sendToQueue(queue.queue, Buffer.from("second"));
      await publisher.waitForConfirms();

      await consumer.rpc(
        amqplibDefinitions.BasicQos,
        { prefetchSize: 8192, prefetchCount: 1, global: false },
        amqplibDefinitions.BasicQosOk,
      );

      const messages = [];
      const { consumerTag } = await consumer.consume(queue.queue, (message) => {
        if (message !== null) {
          messages.push(message);
        }
      });
      await waitForCondition(() => messages.length === 1, "the first prefetched message was not delivered");
      await pause(20);
      assert.equal(messages.length, 1);
      consumer.ack(messages[0]);
      await waitForCondition(() => messages.length === 2, "prefetch-count stopped the next delivery after acknowledgement");
      consumer.ack(messages[1]);
      await consumer.cancel(consumerTag);
      await consumer.close();
      await publisher.close();
    } finally {
      await connection.close();
    }
  });
});

test("applies per-consumer QoS by default", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createConfirmChannel();
      const consumer = await connection.createChannel();
      const queue = await publisher.assertQueue("global-qos-default-per-consumer");
      const messages = [];

      await consumer.prefetch(1);
      await publisher.sendToQueue(queue.queue, Buffer.from("first"));
      await publisher.sendToQueue(queue.queue, Buffer.from("second"));
      await publisher.waitForConfirms();
      await consumer.consume(queue.queue, (message) => {
        if (message !== null) messages.push(message);
      });
      await consumer.consume(queue.queue, (message) => {
        if (message !== null) messages.push(message);
      });

      await waitForCondition(() => messages.length === 2, "both per-consumer QoS deliveries were not received");
      assert.deepEqual(messages.map((message) => message.content.toString()).sort(), ["first", "second"]);
      for (const message of messages) consumer.ack(message);
      await consumer.close();
      await publisher.close();
    } finally {
      await connection.close();
    }
  });
});

test("rejects global QoS by default", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      channel.on("error", () => undefined);
      await assert.rejects(channel.prefetch(1, true), (error) => error.code === 406);
    } finally {
      await connection.close();
    }
  });
});

test("rejects global QoS when a channel consumes from a quorum queue", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createChannel();
      const queue = await publisher.assertQueue("global-qos-quorum", {
        durable: true,
        arguments: { "x-queue-type": "quorum" },
      });

      const qosFirst = await connection.createChannel();
      qosFirst.on("error", () => undefined);
      await qosFirst.prefetch(1, true);
      await assert.rejects(qosFirst.consume(queue.queue, () => undefined), (error) => error.code === 406);

      const consumeFirst = await connection.createChannel();
      consumeFirst.on("error", () => undefined);
      await consumeFirst.consume(queue.queue, () => undefined);
      await assert.rejects(consumeFirst.prefetch(1, true), (error) => error.code === 406);
      await publisher.close();
    } finally {
      await connection.close();
    }
  }, { allowGlobalQos: true });
});

test("caps quorum consumer prefetch at 2,000 for unlimited and oversized requests", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createConfirmChannel();
      const unlimitedChannel = await connection.createChannel();
      const oversizedChannel = await connection.createChannel();
      const queue = await publisher.assertQueue("quorum-prefetch-cap", {
        durable: true,
        arguments: { "x-queue-type": "quorum" },
      });
      const messages = [];

      await unlimitedChannel.prefetch(0);
      await oversizedChannel.prefetch(2_001);
      const unlimitedConsumer = await unlimitedChannel.consume(queue.queue, (message) => {
        if (message !== null) messages.push(message);
      });
      const oversizedConsumer = await oversizedChannel.consume(queue.queue, (message) => {
        if (message !== null) messages.push(message);
      });

      for (let index = 0; index < 4_002; index += 1) {
        publisher.sendToQueue(queue.queue, Buffer.from("message"));
      }
      await publisher.waitForConfirms();
      await waitForCondition(() => messages.length >= 4_000, "quorum consumers did not reach their prefetch caps", 15_000);
      await pause(25);
      assert.equal(messages.length, 4_000);
      assert.equal(messages.filter((message) => message.fields.consumerTag === unlimitedConsumer.consumerTag).length, 2_000);
      assert.equal(messages.filter((message) => message.fields.consumerTag === oversizedConsumer.consumerTag).length, 2_000);

      const unlimitedDelivery = messages.find((message) => message.fields.consumerTag === unlimitedConsumer.consumerTag);
      const oversizedDelivery = messages.find((message) => message.fields.consumerTag === oversizedConsumer.consumerTag);
      unlimitedChannel.ack(unlimitedDelivery);
      await waitForCondition(() => messages.length >= 4_001, "unlimited quorum prefetch did not release one slot", 15_000);
      oversizedChannel.ack(oversizedDelivery);
      await waitForCondition(() => messages.length === 4_002, "oversized quorum prefetch did not release one slot", 15_000);

      const unlimitedMessages = messages.filter((message) => message.fields.consumerTag === unlimitedConsumer.consumerTag);
      const oversizedMessages = messages.filter((message) => message.fields.consumerTag === oversizedConsumer.consumerTag);
      unlimitedChannel.ack(unlimitedMessages.at(-1), true);
      oversizedChannel.ack(oversizedMessages.at(-1), true);
      await unlimitedChannel.close();
      await oversizedChannel.close();
      await publisher.deleteQueue(queue.queue);
      await publisher.close();
    } finally {
      await connection.close();
    }
  });
});

test("enforces opted-in global QoS across queues and wakes blocked consumers after acknowledgement", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createConfirmChannel();
      const consumer = await connection.createChannel();
      const firstQueue = await publisher.assertQueue("global-qos-opt-in-first");
      const secondQueue = await publisher.assertQueue("global-qos-opt-in-second");
      const messages = [];
      const onMessage = (message) => {
        if (message !== null) messages.push(message);
      };

      await consumer.consume(firstQueue.queue, onMessage);
      await consumer.consume(secondQueue.queue, onMessage);
      await consumer.prefetch(1, true);
      await publisher.sendToQueue(firstQueue.queue, Buffer.from("first"));
      await publisher.sendToQueue(secondQueue.queue, Buffer.from("second"));
      await publisher.waitForConfirms();
      await waitForCondition(() => messages.length === 1, "the first globally-prefetched message was not received");
      await pause(25);
      assert.equal(messages.length, 1);

      consumer.ack(messages[0]);
      await waitForCondition(() => messages.length === 2, "acknowledgement did not release global QoS credit on another queue");
      assert.deepEqual(messages.map((message) => message.content.toString()).sort(), ["first", "second"]);
      consumer.ack(messages[1]);
      await consumer.close();
      await publisher.close();
    } finally {
      await connection.close();
    }
  }, { allowGlobalQos: true });
});

test("keeps basic.get deliveries outside opted-in global QoS accounting", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createConfirmChannel();
      const consumer = await connection.createChannel();
      const queue = await publisher.assertQueue("global-qos-basic-get");
      const messages = [];

      await consumer.prefetch(1, true);
      await publisher.sendToQueue(queue.queue, Buffer.from("get-result"));
      await publisher.sendToQueue(queue.queue, Buffer.from("consumer-delivery"));
      await publisher.sendToQueue(queue.queue, Buffer.from("consumer-delivery-after-ack"));
      await publisher.waitForConfirms();
      const fetched = await consumer.get(queue.queue);
      assert.equal(fetched.content.toString(), "get-result");
      await consumer.consume(queue.queue, (message) => {
        if (message !== null) messages.push(message);
      });
      await waitForCondition(() => messages.length === 1, "basic.get delivery consumed the global QoS credit");
      assert.equal(messages[0].content.toString(), "consumer-delivery");

      consumer.ack(fetched);
      await pause(25);
      assert.equal(messages.length, 1);
      consumer.ack(messages[0]);
      await waitForCondition(() => messages.length === 2, "acknowledging a consumer delivery did not release global QoS credit");
      assert.equal(messages[1].content.toString(), "consumer-delivery-after-ack");
      consumer.ack(messages[1]);
      await consumer.close();
      await publisher.close();
    } finally {
      await connection.close();
    }
  }, { allowGlobalQos: true });
});

test("enforces per-consumer and channel-wide QoS limits independently", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createConfirmChannel();
      const consumer = await connection.createChannel();
      const queue = await publisher.assertQueue("global-qos-independent-limits");
      const messages = [];
      const onMessage = (message) => {
        if (message !== null) messages.push(message);
      };

      await consumer.prefetch(3, true);
      await consumer.prefetch(2, false);
      const first = await consumer.consume(queue.queue, onMessage);
      for (let index = 0; index < 6; index += 1) {
        await publisher.sendToQueue(queue.queue, Buffer.from("message-" + String(index)));
      }
      await publisher.waitForConfirms();
      await waitForCondition(() => messages.length === 2, "the per-consumer QoS limit was not applied");
      assert.ok(messages.every((message) => message.fields.consumerTag === first.consumerTag));

      const second = await consumer.consume(queue.queue, onMessage);
      await waitForCondition(() => messages.length >= 3, "the second consumer did not receive available global QoS credit");
      await pause(25);
      assert.equal(messages.length, 3);
      assert.equal(messages.filter((message) => message.fields.consumerTag === second.consumerTag).length, 1);

      consumer.ack(messages[0]);
      await waitForCondition(() => messages.length === 4, "acknowledgement did not release one unit of global QoS credit");
      await pause(25);
      assert.equal(messages.length, 4);
      for (const message of messages.slice(1)) consumer.ack(message);
      await consumer.close();
      await publisher.close();
    } finally {
      await connection.close();
    }
  }, { allowGlobalQos: true });
});

test("round-robins consumers with equal priority and validates consumer priority types", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createChannel();
      const firstConsumer = await connection.createChannel();
      const secondConsumer = await connection.createChannel();
      const queue = await publisher.assertQueue("consumer-priority-round-robin");
      const recipients = [];
      let resolveAll;
      let rejectTimeout;
      const allMessages = new Promise((resolve, reject) => {
        resolveAll = resolve;
        rejectTimeout = reject;
      });
      const timer = setTimeout(() => rejectTimeout(new Error("Timed out waiting for prioritized consumers")), 2000);
      const record = (recipient) => (message) => {
        if (message === null) return;
        recipients.push([recipient, message.content.toString()]);
        if (recipients.length === 6) {
          clearTimeout(timer);
          resolveAll();
        }
      };
      await firstConsumer.consume(queue.queue, record("first"), {
        noAck: true,
        arguments: { "x-priority": 5 },
      });
      await secondConsumer.consume(queue.queue, record("second"), {
        noAck: true,
        arguments: { "x-priority": 5 },
      });
      for (let index = 0; index < 6; index += 1) {
        publisher.sendToQueue(queue.queue, Buffer.from("message-" + index));
      }
      await allMessages;
      assert.deepEqual(recipients, [
        ["first", "message-0"],
        ["second", "message-1"],
        ["first", "message-2"],
        ["second", "message-3"],
        ["first", "message-4"],
        ["second", "message-5"],
      ]);

      const invalidConsumer = await connection.createChannel();
      invalidConsumer.on("error", () => undefined);
      await assert.rejects(
        invalidConsumer.consume(queue.queue, () => undefined, {
          arguments: { "x-priority": "high" },
        }),
        (error) => error.code === 406,
      );
    } finally {
      await connection.close();
    }
  });
});

test("deletes exclusive queues with their bindings and messages when the owner connection closes", async () => {
  await withServer(async ({ host, port }) => {
    const owner = await connect(host, port);
    const otherConnection = await connect(host, port);
    try {
      const ownerChannel = await owner.createChannel();
      const queueName = "exclusive-queue-owner-lifecycle";
      await ownerChannel.assertQueue(queueName, { exclusive: true });
      ownerChannel.sendToQueue(queueName, Buffer.from("discard-on-owner-close"));

      const otherChannel = await otherConnection.createChannel();
      otherChannel.on("error", () => undefined);
      await assert.rejects(
        otherChannel.checkQueue(queueName),
        (error) => error.code === 405,
      );

      await ownerChannel.close();
      const sameOwnerConnectionChannel = await owner.createChannel();
      assert.equal((await sameOwnerConnectionChannel.checkQueue(queueName)).messageCount, 1);
      await sameOwnerConnectionChannel.close();
      await owner.close();

      const recreatedChannel = await otherConnection.createChannel();
      const recreated = await recreatedChannel.assertQueue(queueName);
      assert.equal(recreated.messageCount, 0);
      await recreatedChannel.close();
    } finally {
      await owner.close().catch(() => undefined);
      await otherConnection.close();
    }
  });
});

test("ignores durability changes when an exclusive queue is redeclared", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const queueName = "exclusive-queue-durable-flag";
      await channel.assertQueue(queueName, { durable: true, exclusive: true });
      const redeclared = await channel.assertQueue(queueName, { durable: false, exclusive: true });
      assert.equal(redeclared.queue, queueName);
      await channel.assertQueue(queueName, { durable: true, exclusive: true });
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("keeps one active consumer until cancellation and promotes a waiting consumer", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createChannel();
      const activeChannel = await connection.createChannel();
      const waitingChannel = await connection.createChannel();
      const highPriorityWaitingChannel = await connection.createChannel();
      const queue = await publisher.assertQueue("single-active-consumer", {
        arguments: { "x-single-active-consumer": true },
      });
      await activeChannel.prefetch(1);

      const activeMessages = [];
      const waitingMessages = [];
      const highPriorityWaitingMessages = [];
      const active = await activeChannel.consume(queue.queue, (message) => {
        if (message !== null) activeMessages.push(message);
      }, {
        arguments: { "x-priority": -10 },
      });
      await waitingChannel.consume(queue.queue, (message) => {
        if (message !== null) waitingMessages.push(message);
      }, {
        noAck: true,
        arguments: { "x-priority": 0 },
      });
      await highPriorityWaitingChannel.consume(queue.queue, (message) => {
        if (message !== null) highPriorityWaitingMessages.push(message);
      }, {
        noAck: true,
        arguments: { "x-priority": 10 },
      });

      publisher.sendToQueue(queue.queue, Buffer.from("first"));
      await waitForCondition(
        () => activeMessages.length + waitingMessages.length === 1,
        "Timed out waiting for the active consumer",
      );
      assert.deepEqual(activeMessages.map((message) => message.content.toString()), ["first"]);
      assert.deepEqual(waitingMessages, []);
      assert.deepEqual(highPriorityWaitingMessages, []);

      publisher.sendToQueue(queue.queue, Buffer.from("second"));
      publisher.sendToQueue(queue.queue, Buffer.from("third"));
      await pause(50);
      assert.equal(activeMessages.length, 1);
      assert.equal(waitingMessages.length, 0);
      assert.equal(highPriorityWaitingMessages.length, 0);
      assert.equal((await publisher.checkQueue(queue.queue)).messageCount, 2);

      await activeChannel.cancel(active.consumerTag);
      await waitForCondition(
        () => highPriorityWaitingMessages.length === 2,
        "Timed out waiting for the promoted consumer",
      );
      assert.deepEqual(waitingMessages, []);
      assert.deepEqual(highPriorityWaitingMessages.map((message) => message.content.toString()), ["second", "third"]);

      await highPriorityWaitingChannel.close();
      await waitingChannel.close();
      await activeChannel.close();
      await publisher.close();
    } finally {
      await connection.close();
    }
  });
});

test("hands quorum single-active delivery to a higher-priority consumer after acknowledgement", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createChannel();
      const activeChannel = await connection.createChannel();
      const waitingChannel = await connection.createChannel();
      const queue = await publisher.assertQueue("quorum-single-active-priority-handoff", {
        durable: true,
        arguments: {
          "x-queue-type": "quorum",
          "x-single-active-consumer": true,
        },
      });
      const activeMessages = [];
      const waitingMessages = [];
      await activeChannel.consume(queue.queue, (message) => {
        if (message !== null) activeMessages.push(message);
      }, {
        arguments: { "x-priority": 0 },
      });
      publisher.sendToQueue(queue.queue, Buffer.from("first"));
      await waitForCondition(
        () => activeMessages.length === 1,
        "Timed out waiting for the active quorum consumer",
      );

      await waitingChannel.consume(queue.queue, (message) => {
        if (message !== null) waitingMessages.push(message);
      }, {
        arguments: { "x-priority": 10 },
      });
      publisher.sendToQueue(queue.queue, Buffer.from("second"));
      await pause(50);
      assert.deepEqual(activeMessages.map((message) => message.content.toString()), ["first"]);
      assert.deepEqual(waitingMessages, []);

      activeChannel.ack(activeMessages[0]);
      await waitForCondition(
        () => waitingMessages.length === 1,
        "Timed out waiting for the higher-priority quorum consumer",
      );
      assert.deepEqual(waitingMessages.map((message) => message.content.toString()), ["second"]);

      await waitingChannel.close();
      await activeChannel.close();
      await publisher.close();
    } finally {
      await connection.close();
    }
  });
});

test("validates the single active consumer queue argument as an AMQP boolean", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const validChannel = await connection.createChannel();
      const queue = await validChannel.assertQueue("single-active-consumer-valid", {
        arguments: { "x-single-active-consumer": true },
      });
      assert.equal(queue.messageCount, 0);
      await validChannel.close();

      const invalidChannel = await connection.createChannel();
      invalidChannel.on("error", () => undefined);
      await assert.rejects(
        invalidChannel.assertQueue("single-active-consumer-invalid", {
          arguments: { "x-single-active-consumer": "true" },
        }),
        (error) => error.code === 406,
      );
    } finally {
      await connection.close();
    }
  });
});

test("rejects exclusive consumers and basic.get on single active consumer queues", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const queueChannel = await connection.createChannel();
      const queue = await queueChannel.assertQueue("single-active-consumer-restrictions", {
        arguments: { "x-single-active-consumer": true },
      });

      const exclusiveChannel = await connection.createChannel();
      exclusiveChannel.on("error", () => undefined);
      await assert.rejects(
        exclusiveChannel.consume(queue.queue, () => undefined, { exclusive: true }),
        (error) => error.code === 403,
      );

      const getChannel = await connection.createChannel();
      getChannel.on("error", () => undefined);
      await assert.rejects(
        getChannel.get(queue.queue, { noAck: true }),
        (error) => error.code === 405,
      );
      await queueChannel.close();
    } finally {
      await connection.close();
    }
  });
});

test("exclusive consumers block every other consumer until they are cancelled", async () => {
  await withServer(async ({ host, port }) => {
    const queueOwner = await connect(host, port);
    const firstConnection = await connect(host, port);
    const secondConnection = await connect(host, port);
    try {
      const queueChannel = await queueOwner.createChannel();
      const queue = await queueChannel.assertQueue("exclusive-consumer-access");
      const exclusiveChannel = await firstConnection.createChannel();
      const exclusive = await exclusiveChannel.consume(queue.queue, () => undefined, {
        exclusive: true,
      });

      const blockedOrdinaryChannel = await secondConnection.createChannel();
      blockedOrdinaryChannel.on("error", () => undefined);
      await assert.rejects(
        blockedOrdinaryChannel.consume(queue.queue, () => undefined),
        (error) => error.code === 403,
      );

      await exclusiveChannel.cancel(exclusive.consumerTag);
      const ordinaryChannel = await secondConnection.createChannel();
      const ordinary = await ordinaryChannel.consume(queue.queue, () => undefined);

      const blockedExclusiveChannel = await firstConnection.createChannel();
      blockedExclusiveChannel.on("error", () => undefined);
      await assert.rejects(
        blockedExclusiveChannel.consume(queue.queue, () => undefined, { exclusive: true }),
        (error) => error.code === 403,
      );

      await ordinaryChannel.cancel(ordinary.consumerTag);
      const availableExclusiveChannel = await firstConnection.createChannel();
      const availableExclusive = await availableExclusiveChannel.consume(
        queue.queue,
        () => undefined,
        { exclusive: true },
      );
      await availableExclusiveChannel.cancel(availableExclusive.consumerTag);
      await availableExclusiveChannel.close();
      await ordinaryChannel.close();
      await exclusiveChannel.close();
      await queueChannel.close();
    } finally {
      await firstConnection.close();
      await secondConnection.close();
      await queueOwner.close();
    }
  });
});

async function withDeliveryChannels(run, serverOptions) {
  await withServer(async ({ host, port, server }) => {
    const connection = await connect(host, port);
    try {
      const admin = await connection.createChannel();
      const channel = await connection.createChannel();
      await run({ admin, channel, broker: server.broker });
    } finally {
      await connection.close();
    }
  }, serverOptions);
}

for (const action of ["nackAll", "recover", "close"]) {
  test(`isolates mixed deliveries across queue recreation on ${action}`, async () => {
    await withDeliveryChannels(async ({ admin, channel }) => {
      const { queue } = await admin.assertQueue("recreated");
      channel.sendToQueue(queue, Buffer.from("old"));
      assert.ok(await channel.get(queue));

      await admin.deleteQueue(queue);
      await admin.assertQueue(queue);
      for (const body of ["first", "second"]) {
        channel.sendToQueue(queue, Buffer.from(body));
        assert.ok(await channel.get(queue));
      }
      if (action === "nackAll") channel.nackAll(true);
      if (action === "recover") await channel.recover();
      await channel.close();

      for (const body of ["first", "second"]) {
        const message = await admin.get(queue, { noAck: true });
        assert.equal(message.content.toString(), body);
        assert.equal(message.fields.redelivered, true);
      }
      assert.equal(await admin.get(queue), false);
    });
  });
}

test("does not dead-letter a cancelled consumer's delivery through a replacement queue", { timeout: 5000 }, async () => {
  await withDeliveryChannels(async ({ admin, channel }) => {
    const { queue } = await admin.assertQueue("old-source");
    const dead = await admin.assertQueue("replacement-dead");
    const delivered = Promise.withResolvers();
    await channel.consume(queue, (message) => {
      if (message !== null) delivered.resolve(message);
    });
    admin.sendToQueue(queue, Buffer.from("old"));
    const old = await delivered.promise;
    await selectTransactions(channel);
    channel.reject(old, false);
    await admin.deleteQueue(queue);
    await admin.assertQueue(queue, {
      arguments: { "x-dead-letter-exchange": "", "x-dead-letter-routing-key": dead.queue },
    });
    await commitTransaction(channel);

    admin.sendToQueue(queue, Buffer.from("new"));
    admin.reject(await admin.get(queue), false);
    const rejected = await admin.get(dead.queue, { noAck: true });
    assert.equal(rejected.content.toString(), "new");
    assert.equal(await admin.get(dead.queue), false);
  });
});

test("recovers live deliveries when a different queue was deleted", async () => {
  await withDeliveryChannels(async ({ channel }) => {
    for (const name of ["gone", "live"]) {
      await channel.assertQueue(name);
      channel.sendToQueue(name, Buffer.from(name));
      assert.ok(await channel.get(name));
    }
    await channel.deleteQueue("gone");
    await channel.recover();
    const message = await channel.get("live", { noAck: true });
    assert.equal(message.content.toString(), "live");
    assert.equal(message.fields.redelivered, true);
  });
});

test("ignores a late classic acknowledgement after replacement by a quorum queue", async () => {
  await withDeliveryChannels(async ({ channel, broker }) => {
    const { queue } = await channel.assertQueue("change-type");
    channel.sendToQueue(queue, Buffer.from("classic"));
    await channel.checkQueue(queue);
    const old = await broker.takeMessage(queue, "reader");
    assert.ok(old.message);
    await channel.deleteQueue(queue);
    await channel.assertQueue(queue, { arguments: { "x-queue-type": "quorum" } });
    channel.sendToQueue(queue, Buffer.from("quorum"));
    const current = await channel.get(queue);
    await broker.acknowledge([{ queueName: queue, message: old.message }]);
    channel.nack(current);
    const redelivery = await channel.get(queue, { noAck: true });
    assert.equal(redelivery.content.toString(), "quorum");
    assert.equal(redelivery.fields.redelivered, true);
  });
});

for (const type of ["classic", "quorum"]) {
  test(`returns a claimed ${type} message if the channel closes before delivery`, { timeout: 5000 }, async (t) => {
    await withServer(async ({ server, host, port }) => {
      const publisher = await connect(host, port);
      const consumer = await connect(host, port);
      const claimed = Promise.withResolvers();
      const resume = Promise.withResolvers();
      const markDelivered = server.broker.markDelivered.bind(server.broker);
      t.mock.method(server.broker, "markDelivered", async (...args) => {
        await markDelivered(...args);
        claimed.resolve();
        await resume.promise;
      });
      try {
        const admin = await publisher.createChannel();
        const channel = await consumer.createChannel();
        const { queue } = await admin.assertQueue("close-before-delivery", {
          arguments: { "x-queue-type": type },
        });
        await channel.consume(queue, (message) => assert.equal(message, null));
        admin.sendToQueue(queue, Buffer.from("pending"));
        await claimed.promise;
        await channel.close();
        resume.resolve();

        const returned = await admin.get(queue, { noAck: true });
        assert.ok(returned);
        assert.equal(returned.content.toString(), "pending");
        assert.equal(await admin.get(queue), false);
      } finally {
        resume.resolve();
        await Promise.all([publisher.close(), consumer.close()]);
      }
    });
  });
}

test("fails a transaction before publishing if a staged acknowledgement timed out", { timeout: 5000 }, async (t) => {
  await withDeliveryChannels(async ({ admin, channel }) => {
    channel.on("error", () => undefined);
    const input = await admin.assertQueue("tx-input", { arguments: { "x-queue-type": "quorum" } });
    const output = await admin.assertQueue("tx-output");
    const delivered = Promise.withResolvers();
    const cancelled = once(channel, "cancel");
    await selectTransactions(channel);
    await channel.consume(input.queue, (message) => {
      if (message !== null) delivered.resolve(message);
    });
    let now = Date.now();
    t.mock.method(Date, "now", () => now);
    admin.sendToQueue(input.queue, Buffer.from("work"));
    channel.ack(await delivered.promise);
    channel.sendToQueue(output.queue, Buffer.from("result"));
    await channel.checkQueue(output.queue);
    now += 100;
    await cancelled;

    await assert.rejects(commitTransaction(channel), (error) => (
      error.code === 406 && error.message.includes("timed out")
    ));
    assert.equal(await admin.get(output.queue), false);
    const retry = await admin.get(input.queue, { noAck: true });
    assert.equal(retry.content.toString(), "work");
    assert.equal(retry.fields.redelivered, true);
    assert.equal(await admin.get(input.queue), false);
  }, { consumerTimeoutMs: 100 });
});

test("protects staged deliveries from timeout during a slow commit", { timeout: 5000 }, async (t) => {
  await withDeliveryChannels(async ({ admin, channel, broker }) => {
    const input = await admin.assertQueue("slow-input", { arguments: { "x-queue-type": "quorum" } });
    const output = await admin.assertQueue("slow-output");
    await selectTransactions(channel);
    let now = Date.now();
    t.mock.method(Date, "now", () => now);
    admin.sendToQueue(input.queue, Buffer.from("work"));
    channel.ack(await channel.get(input.queue));
    channel.sendToQueue(output.queue, Buffer.from("result"));

    const publish = broker.publish.bind(broker);
    t.mock.method(broker, "publish", async (...args) => {
      now += 100;
      await pause(150);
      return publish(...args);
    });
    await commitTransaction(channel);
    assert.equal(await admin.get(input.queue), false);
    const result = await admin.get(output.queue, { noAck: true });
    assert.equal(result.content.toString(), "result");
  }, { consumerTimeoutMs: 100 });
});

test("notifies capable consumers when a queue is deleted and accepts a later cancel", async () => {
  await withServer(async ({ host, port }) => {
    const owner = await connect(host, port);
    const capableConnection = await connect(host, port);
    const legacyConnection = await amqplib.connect({
      protocol: "amqp",
      hostname: host,
      port,
      username: "guest",
      password: "guest",
      vhost: "/",
      heartbeat: 0,
    }, {
      clientProperties: {
        product: "compatibility-probe",
        capabilities: { consumer_cancel_notify: false },
      },
    });
    try {
      const ownerChannel = await owner.createChannel();
      const capableChannel = await capableConnection.createChannel();
      capableChannel.on("error", () => undefined);
      const capableQueue = await ownerChannel.assertQueue("delete-notify-capable", {
        durable: false,
      });
      const capableConsumer = await capableChannel.consume(capableQueue.queue, () => undefined);
      const cancellation = new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("Timed out waiting for consumer cancellation")), 2000);
        capableChannel.once("cancel", (fields) => {
          clearTimeout(timer);
          resolve(fields);
        });
      });
      await ownerChannel.deleteQueue(capableQueue.queue);
      const notification = await cancellation;
      assert.equal(notification.consumerTag, capableConsumer.consumerTag);
      capableChannel.sendImmediately(amqplibDefinitions.BasicCancelOk, {
        consumerTag: capableConsumer.consumerTag,
      });
      const afterCancelOk = await capableChannel.assertQueue("delete-notify-cancel-ok-check", {
        durable: false,
      });
      assert.equal(afterCancelOk.queue, "delete-notify-cancel-ok-check");
      const lateCancel = await capableChannel.cancel(capableConsumer.consumerTag);
      assert.equal(lateCancel.consumerTag, capableConsumer.consumerTag);

      const legacyChannel = await legacyConnection.createChannel();
      const legacyQueue = await ownerChannel.assertQueue("delete-notify-legacy", {
        durable: false,
      });
      let legacyWasNotified = false;
      legacyChannel.on("cancel", () => {
        legacyWasNotified = true;
      });
      const legacyConsumer = await legacyChannel.consume(legacyQueue.queue, () => undefined);
      await ownerChannel.deleteQueue(legacyQueue.queue);
      await pause(50);
      assert.equal(legacyWasNotified, false);
      const legacyLateCancel = await legacyChannel.cancel(legacyConsumer.consumerTag);
      assert.equal(legacyLateCancel.consumerTag, legacyConsumer.consumerTag);

      await capableChannel.close();
      await legacyChannel.close();
      await ownerChannel.close();
    } finally {
      await owner.close();
      await capableConnection.close();
      await legacyConnection.close();
    }
  });
});

test("times out quorum consumers and redelivers their deliveries with cancel notification", async () => {
  await withServer(async ({ host, port }) => {
    const consumerConnection = await connect(host, port);
    const backupConnection = await connect(host, port);
    try {
      const consumerChannel = await consumerConnection.createChannel();
      const publisherChannel = await backupConnection.createChannel();
      const backupChannel = await backupConnection.createChannel();
      consumerChannel.on("error", () => undefined);
      backupChannel.on("error", () => undefined);
      const queue = await consumerChannel.assertQueue("quorum-consumer-timeout", {
        durable: true,
        arguments: { "x-queue-type": "quorum" },
      });
      const firstDelivery = new Promise((resolve) => {
        consumerChannel.consume(queue.queue, (message) => resolve(message));
      });
      const cancellation = new Promise((resolve) => {
        consumerChannel.once("cancel", resolve);
      });
      publisherChannel.sendToQueue(queue.queue, Buffer.from("timeout delivery"));
      const timedOutMessage = await firstDelivery;
      assert.equal(timedOutMessage.content.toString(), "timeout delivery");

      const redelivery = new Promise((resolve) => {
        backupChannel.consume(queue.queue, (message) => resolve(message));
      });
      const cancelled = await cancellation;
      const redeliveredMessage = await redelivery;
      assert.equal(cancelled.consumerTag, timedOutMessage.fields.consumerTag);
      assert.equal(redeliveredMessage.content.toString(), "timeout delivery");
      assert.equal(redeliveredMessage.fields.redelivered, true);
      backupChannel.ack(redeliveredMessage);
      await consumerChannel.close().catch(() => undefined);
      await backupChannel.close();
      await publisherChannel.close();
    } finally {
      await consumerConnection.close();
      await backupConnection.close();
    }
  }, { consumerTimeoutMs: 120 });
});

test("validates the consumer acknowledgement timeout setting", async () => {
  assert.throws(() => createRabbitMqServer({ consumerTimeoutMs: -1 }), RangeError);
  const server = createRabbitMqServer({ consumerTimeoutMs: 0 });
  await server.close();
});

test("validates consumer arguments before registering consumers", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-consumer-arguments-"));
  try {
    await withServer(async ({ server, host, port }) => {
      const connection = await connect(host, port);
      try {
        const setup = await connection.createChannel();
        const classic = await setup.assertQueue("consumer-argument-classic");
        const quorum = await setup.assertQueue("consumer-argument-quorum", {
          durable: true,
          arguments: { "x-queue-type": "quorum" },
        });
        const stream = await setup.assertQueue("consumer-argument-stream", {
          durable: true,
          arguments: { "x-queue-type": "stream" },
        });
        await setup.close();

        const invalidConsumers = [
          { queue: classic.queue, arguments: { "x-consumer-timeout": 20 } },
          { queue: classic.queue, arguments: { "x-stream-offset": "first" } },
          { queue: quorum.queue, arguments: { "x-stream-offset": "first" } },
          { queue: stream.queue, arguments: { "x-priority": 1 } },
          { queue: stream.queue, arguments: { "x-consumer-timeout": 20 } },
          { queue: quorum.queue, arguments: { "x-consumer-timeout": -1 } },
        ];
        for (const item of invalidConsumers) {
          const channel = await connection.createChannel();
          channel.on("error", () => undefined);
          if (item.queue === stream.queue) {
            await channel.prefetch(1);
          }
          await assert.rejects(
            channel.consume(item.queue, () => undefined, { arguments: item.arguments }),
            (error) => error.code === 406,
          );
          assert.equal(server.broker.getQueue(item.queue, "observer").consumers.length, 0);
        }

        const extensionChannel = await connection.createChannel();
        const extensionConsumer = await extensionChannel.consume(classic.queue, () => undefined, {
          arguments: { "x-acme-consumer-hint": "keep" },
        });
        await extensionChannel.cancel(extensionConsumer.consumerTag);
        await extensionChannel.close();
      } finally {
        await connection.close();
      }
    }, { dataDirectory });
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("returns quorum deliveries as their individual acknowledgement deadlines expire", async () => {
  await withServer(async ({ host, port }) => {
    const consumerConnection = await connect(host, port);
    const backupConnection = await connect(host, port);
    try {
      const consumerChannel = await consumerConnection.createChannel();
      const publisherChannel = await backupConnection.createChannel();
      const backupChannel = await backupConnection.createChannel();
      consumerChannel.on("error", () => undefined);
      backupChannel.on("error", () => undefined);
      await consumerChannel.prefetch(2);
      const queue = await consumerChannel.assertQueue("quorum-consumer-timeout-staggered", {
        durable: true,
        arguments: { "x-queue-type": "quorum" },
      });
      let resolveFirstDelivery;
      let resolveSecondDelivery;
      const firstDelivery = new Promise((resolve) => {
        resolveFirstDelivery = resolve;
      });
      const secondDelivery = new Promise((resolve) => {
        resolveSecondDelivery = resolve;
      });
      const cancellation = new Promise((resolve) => {
        consumerChannel.once("cancel", resolve);
      });
      await consumerChannel.consume(queue.queue, (message) => {
        if (message?.content.toString() === "first timeout") {
          resolveFirstDelivery(message);
        } else if (message?.content.toString() === "second timeout") {
          resolveSecondDelivery(message);
        }
      });
      publisherChannel.sendToQueue(queue.queue, Buffer.from("first timeout"));
      const first = await firstDelivery;
      await pause(80);
      publisherChannel.sendToQueue(queue.queue, Buffer.from("second timeout"));
      const second = await secondDelivery;
      assert.equal(first.fields.redelivered, false);
      assert.equal(second.fields.redelivered, false);

      let resolveFirstRedelivery;
      let resolveSecondRedelivery;
      const firstRedelivery = new Promise((resolve) => {
        resolveFirstRedelivery = resolve;
      });
      const secondRedelivery = new Promise((resolve) => {
        resolveSecondRedelivery = resolve;
      });
      await backupChannel.consume(queue.queue, (message) => {
        if (message?.content.toString() === "first timeout") {
          resolveFirstRedelivery(message);
        } else if (message?.content.toString() === "second timeout") {
          resolveSecondRedelivery(message);
        }
      });
      const cancellationFields = await cancellation;
      assert.equal(cancellationFields.consumerTag.length > 0, true);
      const firstAgain = await firstRedelivery;
      assert.equal(firstAgain.fields.redelivered, true);
      backupChannel.ack(firstAgain);
      const secondAgain = await secondRedelivery;
      assert.equal(secondAgain.fields.redelivered, true);
      backupChannel.ack(secondAgain);
      await consumerChannel.close().catch(() => undefined);
      await backupChannel.close();
      await publisherChannel.close();
    } finally {
      await consumerConnection.close();
      await backupConnection.close();
    }
  }, { consumerTimeoutMs: 180 });
});

test("applies quorum queue and consumer acknowledgement timeout overrides", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      channel.on("error", () => undefined);
      const queue = await channel.assertQueue("quorum-consumer-timeout-override", {
        durable: true,
        arguments: {
          "x-queue-type": "quorum",
          "x-consumer-timeout": 350,
        },
      });
      let cancelled = false;
      channel.on("cancel", () => {
        cancelled = true;
      });
      const firstDelivery = new Promise((resolve) => {
        channel.consume(queue.queue, (message) => resolve(message));
      });
      channel.sendToQueue(queue.queue, Buffer.from("queue override"));
      const queueOverrideMessage = await firstDelivery;
      await pause(80);
      assert.equal(cancelled, false, "queue timeout should override the shorter server default");
      channel.ack(queueOverrideMessage);
      await pause(400);
      assert.equal(cancelled, false, "acknowledged deliveries should clear their timeout");

      const consumerOverrideQueue = await channel.assertQueue("quorum-consumer-timeout-consumer-override", {
        durable: true,
        arguments: {
          "x-queue-type": "quorum",
          "x-consumer-timeout": 350,
        },
      });
      const consumerOverrideChannel = await connection.createChannel();
      consumerOverrideChannel.on("error", () => undefined);
      const consumerCancellation = new Promise((resolve) => {
        consumerOverrideChannel.once("cancel", resolve);
      });
      const consumerDelivery = new Promise((resolve) => {
        consumerOverrideChannel.consume(consumerOverrideQueue.queue, (message) => resolve(message), {
          arguments: { "x-consumer-timeout": 160 },
        });
      });
      channel.sendToQueue(consumerOverrideQueue.queue, Buffer.from("consumer override"));
      const timedOutMessage = await consumerDelivery;
      await pause(70);
      assert.equal(timedOutMessage.content.toString(), "consumer override");
      const consumerCancelled = await consumerCancellation;
      assert.equal(consumerCancelled.consumerTag.length > 0, true);
      await consumerOverrideChannel.close().catch(() => undefined);
      await channel.close();
    } finally {
      await connection.close();
    }
  }, { consumerTimeoutMs: 30 });
});

test("closes legacy channels and basic.get channels after quorum acknowledgement timeout", async () => {
  await withServer(async ({ host, port }) => {
    const legacyConnection = await amqplib.connect({
      protocol: "amqp",
      hostname: host,
      port,
      username: "guest",
      password: "guest",
      vhost: "/",
      heartbeat: 0,
    }, {
      clientProperties: {
        product: "compatibility-probe",
        capabilities: { consumer_cancel_notify: false },
      },
    });
    const getConnection = await connect(host, port);
    try {
      const legacyChannel = await legacyConnection.createChannel();
      legacyChannel.on("error", () => undefined);
      let legacyError;
      const legacyClosed = new Promise((resolve) => {
        legacyChannel.on("error", (error) => {
          legacyError = error;
        });
        legacyChannel.once("close", resolve);
      });
      const legacyQueue = await legacyChannel.assertQueue("quorum-consumer-timeout-legacy", {
        durable: true,
        arguments: { "x-queue-type": "quorum" },
      });
      const legacyDelivery = new Promise((resolve) => {
        legacyChannel.consume(legacyQueue.queue, (message) => resolve(message));
      });
      legacyChannel.sendToQueue(legacyQueue.queue, Buffer.from("legacy timeout"));
      await legacyDelivery;
      await legacyClosed;
      assert.equal(legacyError?.code, 406);

      const getChannel = await getConnection.createChannel();
      getChannel.on("error", () => undefined);
      let getError;
      const getClosed = new Promise((resolve) => {
        getChannel.on("error", (error) => {
          getError = error;
        });
        getChannel.once("close", resolve);
      });
      const getQueue = await getChannel.assertQueue("quorum-consumer-timeout-get", {
        durable: true,
        arguments: { "x-queue-type": "quorum" },
      });
      getChannel.sendToQueue(getQueue.queue, Buffer.from("basic get timeout"));
      const fetched = await getChannel.get(getQueue.queue, { noAck: false });
      assert.equal(fetched.content.toString(), "basic get timeout");
      await getClosed;
      assert.equal(getError?.code, 406);
    } finally {
      await legacyConnection.close().catch(() => undefined);
      await getConnection.close().catch(() => undefined);
    }
  }, { consumerTimeoutMs: 80 });
});

test("keeps classic queue acknowledgement timeouts inactive", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      channel.on("error", () => undefined);
      const queue = await channel.assertQueue("classic-consumer-timeout", {
        durable: false,
      });
      let cancelled = false;
      channel.on("cancel", () => {
        cancelled = true;
      });
      const delivery = new Promise((resolve) => {
        channel.consume(queue.queue, (message) => resolve(message));
      });
      channel.sendToQueue(queue.queue, Buffer.from("classic delivery"));
      const message = await delivery;
      await pause(60);
      channel.ack(message);
      assert.equal(cancelled, false);
      await channel.close();
    } finally {
      await connection.close();
    }
  }, { consumerTimeoutMs: 20 });
});

test("waits for consume-ok before dispatching to a new consumer", async () => {
  await withServer(async ({ host, port, server }) => {
    const owner = await connect(host, port);
    const consumerConnection = await connect(host, port);
    const originalAddConsumer = server.broker.addConsumer.bind(server.broker);
    let consumerAdded;
    let releaseConsumerRegistration;
    const consumerAddedPromise = new Promise((resolve) => {
      consumerAdded = resolve;
    });
    const blockedConsumerRegistration = new Promise((resolve) => {
      releaseConsumerRegistration = resolve;
    });
    server.broker.addConsumer = async (...args) => {
      const queue = await originalAddConsumer(...args);
      consumerAdded();
      await blockedConsumerRegistration;
      return queue;
    };

    try {
      const ownerChannel = await owner.createChannel();
      const consumerChannel = await consumerConnection.createChannel();
      const queue = await ownerChannel.assertQueue("consume-ok-order", { durable: false });
      const deliveries = [];
      let resolveDelivery;
      const delivery = new Promise((resolve) => {
        resolveDelivery = resolve;
      });
      const consuming = consumerChannel.consume(queue.queue, (message) => {
        if (message !== null) {
          deliveries.push(message.content.toString());
          resolveDelivery();
        }
      }, { noAck: true });

      await consumerAddedPromise;
      ownerChannel.sendToQueue(queue.queue, Buffer.from("registered"));
      assert.equal((await ownerChannel.checkQueue(queue.queue)).messageCount, 1);
      assert.deepEqual(deliveries, []);

      releaseConsumerRegistration();
      await consuming;
      await delivery;
      assert.deepEqual(deliveries, ["registered"]);

      await ownerChannel.close();
      await consumerChannel.close();
    } finally {
      releaseConsumerRegistration();
      server.broker.addConsumer = originalAddConsumer;
      await owner.close();
      await consumerConnection.close();
    }
  });
});

test("finishes an in-flight delivery before notifying a cancelled consumer", async () => {
  await withServer(async ({ host, port, server }) => {
    const owner = await connect(host, port);
    const consumerConnection = await connect(host, port);
    const originalAcknowledge = server.broker.acknowledge.bind(server.broker);
    let acknowledgementStarted;
    let releaseAcknowledgement;
    const acknowledgementStartedPromise = new Promise((resolve) => {
      acknowledgementStarted = resolve;
    });
    const blockedAcknowledgement = new Promise((resolve) => {
      releaseAcknowledgement = resolve;
    });
    server.broker.acknowledge = async (deliveries) => {
      acknowledgementStarted();
      await blockedAcknowledgement;
      await originalAcknowledge(deliveries);
    };

    try {
      const ownerChannel = await owner.createChannel();
      const consumerChannel = await consumerConnection.createChannel();
      const queue = await ownerChannel.assertQueue("delete-notify-in-flight", { durable: false });
      ownerChannel.sendToQueue(queue.queue, Buffer.from("in-flight"));

      const events = [];
      const cancellation = new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("Timed out waiting for cancellation")), 2000);
        consumerChannel.once("cancel", (fields) => {
          clearTimeout(timer);
          events.push("cancel");
          resolve(fields);
        });
      });
      const consuming = consumerChannel.consume(queue.queue, (message) => {
        if (message !== null) {
          events.push("delivery:" + message.content.toString());
        }
      }, { noAck: true });

      await acknowledgementStartedPromise;
      await ownerChannel.deleteQueue(queue.queue);
      assert.deepEqual(events, []);
      releaseAcknowledgement();

      const consumer = await consuming;
      const notification = await cancellation;
      assert.equal(notification.consumerTag, consumer.consumerTag);
      assert.deepEqual(events, ["delivery:in-flight", "cancel"]);

      await ownerChannel.close();
      await consumerChannel.close();
    } finally {
      releaseAcknowledgement();
      server.broker.acknowledge = originalAcknowledge;
      await owner.close();
      await consumerConnection.close();
    }
  });
});

test("enforces queue message and body-byte limits by dropping from the head", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const countLimited = await channel.assertQueue("queue-count-limit", {
        arguments: { "x-max-length": 2 },
      });
      channel.sendToQueue(countLimited.queue, Buffer.from("first"));
      channel.sendToQueue(countLimited.queue, Buffer.from("second"));
      channel.sendToQueue(countLimited.queue, Buffer.from("third"));
      assert.equal((await channel.checkQueue(countLimited.queue)).messageCount, 2);
      assert.equal((await channel.get(countLimited.queue, { noAck: true })).content.toString(), "second");
      assert.equal((await channel.get(countLimited.queue, { noAck: true })).content.toString(), "third");

      const byteLimited = await channel.assertQueue("queue-byte-limit", {
        arguments: { "x-max-length-bytes": 4 },
      });
      channel.sendToQueue(byteLimited.queue, Buffer.from("four"));
      channel.sendToQueue(byteLimited.queue, Buffer.from("x"));
      assert.equal((await channel.checkQueue(byteLimited.queue)).messageCount, 1);
      assert.equal((await channel.get(byteLimited.queue, { noAck: true })).content.toString(), "x");

      const priorityLimited = await channel.assertQueue("queue-priority-limit", {
        arguments: { "x-max-length": 1, "x-max-priority": 4 },
      });
      channel.sendToQueue(priorityLimited.queue, Buffer.from("high"), { priority: 4 });
      channel.sendToQueue(priorityLimited.queue, Buffer.from("low"), { priority: 1 });
      const retained = await channel.get(priorityLimited.queue, { noAck: true });
      assert.ok(retained);
      assert.equal(retained.content.toString(), "low");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("dead-letters messages dropped by queue length limits with maxlen metadata", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.assertExchange("queue-limit-dead-letter-exchange", "direct");
      const deadLetters = await channel.assertQueue("queue-limit-dead-letters");
      await channel.bindQueue(deadLetters.queue, "queue-limit-dead-letter-exchange", "overflow");
      const source = await channel.assertQueue("queue-limit-dead-letter-source", {
        arguments: {
          "x-max-length": 1,
          "x-dead-letter-exchange": "queue-limit-dead-letter-exchange",
          "x-dead-letter-routing-key": "overflow",
        },
      });
      channel.sendToQueue(source.queue, Buffer.from("old"));
      channel.sendToQueue(source.queue, Buffer.from("new"));

      const retained = await channel.get(source.queue, { noAck: true });
      const deadLettered = await channel.get(deadLetters.queue, { noAck: true });
      assert.ok(retained);
      assert.ok(deadLettered);
      assert.equal(retained.content.toString(), "new");
      assert.equal(deadLettered.content.toString(), "old");
      assert.equal(deadLettered.properties.headers["x-death"][0].reason, "maxlen");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("applies destination queue limits to expired dead-letter publications", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.assertExchange("expired-limit-exchange", "direct");
      const destination = await channel.assertQueue("expired-limit-destination", {
        arguments: { "x-max-length": 1 },
      });
      await channel.bindQueue(destination.queue, "expired-limit-exchange", "expired");
      const source = await channel.assertQueue("expired-limit-source", {
        arguments: {
          "x-message-ttl": 20,
          "x-dead-letter-exchange": "expired-limit-exchange",
          "x-dead-letter-routing-key": "expired",
        },
      });
      channel.sendToQueue(source.queue, Buffer.from("expired-first"));
      channel.sendToQueue(source.queue, Buffer.from("expired-second"));
      await pause(120);
      assert.equal((await channel.checkQueue(source.queue)).messageCount, 0);
      assert.equal((await channel.checkQueue(destination.queue)).messageCount, 1);
      const retained = await channel.get(destination.queue, { noAck: true });
      assert.ok(retained);
      assert.equal(retained.content.toString(), "expired-second");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("validates queue length and overflow arguments", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const invalidArguments = [
        { "x-max-length": -1 },
        { "x-max-length-bytes": "four" },
        { "x-overflow": "replace" },
        { "x-overflow": 1 },
        { "x-dead-letter-strategy": "retry" },
        { "x-dead-letter-strategy": 1 },
      ];
      for (let index = 0; index < invalidArguments.length; index += 1) {
        const channel = await connection.createChannel();
        channel.on("error", () => undefined);
        await assert.rejects(
          channel.assertQueue("queue-limit-invalid-" + index, { arguments: invalidArguments[index] }),
          (error) => error.code === 406,
        );
      }
    } finally {
      await connection.close();
    }
  });
});

test("rejects queue arguments that are unsupported by their queue type", async () => {
  await withServer(async ({ server, host, port }) => {
    const connection = await connect(host, port);
    try {
      const invalidDeclarations = [
        { "x-dead-letter-strategy": "at-most-once" },
        { "x-dead-letter-routing-key": "dead" },
        { "x-consumer-timeout": 100, "x-queue-type": "classic" },
        { "x-delivery-limit": 3 },
        { "x-stream-max-segment-size-bytes": 4_096 },
        { "x-queue-version": 1 },
        { "x-queue-leader-locator": "local" },
        { "x-queue-leader-locator": 1 },
        { "x-max-priority": 4, "x-queue-type": "quorum" },
        { "x-initial-cluster-size": 1, "x-queue-type": "quorum" },
        { "x-member-placement-tag": "", "x-queue-type": "quorum" },
        { "x-member-placement-tag": 1, "x-queue-type": "quorum" },
        { "x-consumer-disconnected-timeout": -1, "x-queue-type": "quorum" },
        { "x-expires": 100, "x-queue-type": "stream" },
        { "x-message-ttl": 100, "x-queue-type": "stream" },
        { "x-max-length": 1, "x-queue-type": "stream" },
        { "x-max-age": "0s", "x-queue-type": "stream" },
        { "x-max-age": "1D2h", "x-queue-type": "stream" },
        { "x-overflow": "drop-head", "x-queue-type": "stream" },
      ];
      for (let index = 0; index < invalidDeclarations.length; index += 1) {
        const channel = await connection.createChannel();
        channel.on("error", () => undefined);
        await assert.rejects(
          channel.assertQueue("queue-type-argument-invalid-" + index, {
            arguments: invalidDeclarations[index],
          }),
          (error) => error.code === 406,
        );
      }

      const compatibleArguments = await connection.createChannel();
      await compatibleArguments.assertQueue("queue-type-supported-argument-values", {
        arguments: {
          "x-queue-version": 2,
          "x-queue-leader-locator": "balanced",
        },
      });
      for (const [index, locator] of ["random", "least-leaders", "min-masters"].entries()) {
        await compatibleArguments.assertQueue("queue-type-supported-locator-alias-" + index, {
          arguments: { "x-queue-leader-locator": locator },
        });
      }
      await compatibleArguments.assertQueue("queue-type-supported-placement-tag", {
        durable: true,
        arguments: {
          "x-queue-type": "quorum",
          "x-quorum-initial-group-size": 1,
          "x-member-placement-tag": "zone-a",
        },
      });
      await compatibleArguments.close();

      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("queue-type-custom-argument", {
        arguments: { "x-acme-retention-hint": "keep" },
      });
      const customArgument = server.broker.getQueue(queue.queue, "observer").options.arguments.find(
        ([name]) => name === "x-acme-retention-hint",
      )?.[1].value;
      assert.equal(
        typeof customArgument === "string" ? customArgument : customArgument?.toString("utf8"),
        "keep",
      );
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("requires an explicit opt-in for the deprecated classic queue master locator", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    const channel = await connection.createChannel();
    channel.on("error", () => undefined);
    try {
      await assert.rejects(
        channel.assertQueue("legacy-queue-master-locator-default", {
          arguments: { "x-queue-master-locator": "random" },
        }),
        (error) => error.code === 406,
      );
    } finally {
      await connection.close();
    }
  });

  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    const channel = await connection.createChannel();
    try {
      const queue = await channel.assertQueue("legacy-queue-master-locator-opt-in", {
        arguments: { "x-queue-master-locator": "random" },
      });
      assert.equal(queue.queue, "legacy-queue-master-locator-opt-in");
    } finally {
      await connection.close();
    }
  }, { allowDeprecatedQueueMasterLocator: true });
});

test("enables quorum at-least-once dead-lettering only with its required settings", async () => {
  await withServer(async ({ server, host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const cases = [
        {
          name: "enabled",
          arguments: {
            "x-queue-type": "quorum",
            "x-dead-letter-exchange": "strategy-dlx",
            "x-dead-letter-strategy": "at-least-once",
            "x-overflow": "reject-publish",
          },
          expected: "at-least-once",
        },
        {
          name: "default-strategy",
          arguments: {
            "x-queue-type": "quorum",
            "x-dead-letter-exchange": "strategy-dlx",
            "x-overflow": "reject-publish",
          },
          expected: "at-most-once",
        },
        {
          name: "drop-head",
          arguments: {
            "x-queue-type": "quorum",
            "x-dead-letter-exchange": "strategy-dlx",
            "x-dead-letter-strategy": "at-least-once",
          },
          expected: "at-most-once",
        },
        {
          name: "missing-exchange",
          arguments: {
            "x-queue-type": "quorum",
            "x-dead-letter-strategy": "at-least-once",
            "x-overflow": "reject-publish",
          },
          expected: "at-most-once",
        },
      ];
      for (const item of cases) {
        const declared = await channel.assertQueue("dead-letter-strategy-" + item.name, {
          arguments: item.arguments,
        });
        assert.equal(
          server.broker.getQueue(declared.queue, "observer").deadLetterStrategy,
          item.expected,
        );
      }
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("rejects overflow publishes with confirms while routing to other queues", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createConfirmChannel();
      await channel.assertExchange("queue-reject-publish-exchange", "direct");
      const limited = await channel.assertQueue("queue-reject-publish-limited", {
        arguments: { "x-max-length": 1, "x-overflow": "reject-publish" },
      });
      const open = await channel.assertQueue("queue-reject-publish-open");
      await channel.bindQueue(limited.queue, "queue-reject-publish-exchange", "route");
      await channel.bindQueue(open.queue, "queue-reject-publish-exchange", "route");
      const confirmSend = (queue, body) => new Promise((resolve, reject) => {
        channel.sendToQueue(queue, Buffer.from(body), {}, (error) => error ? reject(error) : resolve());
      });
      const confirmPublish = (exchange, routingKey, body) => new Promise((resolve, reject) => {
        channel.publish(exchange, routingKey, Buffer.from(body), {}, (error) => error ? reject(error) : resolve());
      });
      await confirmSend(limited.queue, "preserved");
      await assert.rejects(confirmPublish("queue-reject-publish-exchange", "route", "overflow"), /nack/i);

      const preserved = await channel.get(limited.queue, { noAck: true });
      const routed = await channel.get(open.queue, { noAck: true });
      assert.ok(preserved);
      assert.ok(routed);
      assert.equal(preserved.content.toString(), "preserved");
      assert.equal(routed.content.toString(), "overflow");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("reject-publish-dlx rejects confirms and routes overflow messages to the DLX", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createConfirmChannel();
      await channel.assertExchange("queue-reject-dlx-exchange", "direct");
      const deadLetters = await channel.assertQueue("queue-reject-dlx-target");
      await channel.bindQueue(deadLetters.queue, "queue-reject-dlx-exchange", "overflow");
      const source = await channel.assertQueue("queue-reject-dlx-source", {
        arguments: {
          "x-max-length": 1,
          "x-overflow": "reject-publish-dlx",
          "x-dead-letter-exchange": "queue-reject-dlx-exchange",
          "x-dead-letter-routing-key": "overflow",
        },
      });
      const confirmSend = (body) => new Promise((resolve, reject) => {
        channel.sendToQueue(source.queue, Buffer.from(body), {}, (error) => error ? reject(error) : resolve());
      });
      await confirmSend("kept");
      await assert.rejects(confirmSend("dead-lettered"), /nack/i);

      const retained = await channel.get(source.queue, { noAck: true });
      const deadLettered = await channel.get(deadLetters.queue, { noAck: true });
      assert.ok(retained);
      assert.ok(deadLettered);
      assert.equal(retained.content.toString(), "kept");
      assert.equal(deadLettered.content.toString(), "dead-lettered");
      assert.equal(deadLettered.properties.headers["x-death"][0].reason, "maxlen");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("routes topic bindings and acknowledges publisher confirms", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const consumerChannel = await connection.createChannel();
      const publisherChannel = await connection.createConfirmChannel();
      await consumerChannel.assertExchange("events", "topic", { durable: true });
      const queue = await consumerChannel.assertQueue("order-events", { durable: false });
      await consumerChannel.bindQueue(queue.queue, "events", "order.*");

      const received = new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("Timed out waiting for a topic delivery")), 2000);
        consumerChannel.consume(queue.queue, (message) => {
          if (message === null) return;
          clearTimeout(timer);
          resolve(message);
        }, { noAck: true });
      });

      const confirmed = new Promise((resolve, reject) => {
        publisherChannel.publish("events", "order.created", Buffer.from("created"), {}, (error) => {
          if (error) reject(error);
          else resolve();
        });
      });
      const message = await received;
      await confirmed;

      assert.equal(message.content.toString(), "created");
      assert.equal(message.fields.routingKey, "order.created");
      await consumerChannel.close();
      await publisherChannel.close();
    } finally {
      await connection.close();
    }
  });
});

test("routes x-modulus-hash bindings by stable destination order and binding weight", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.assertExchange("modulus-weighting", "x-modulus-hash");
      const weighted = await channel.assertQueue("modulus-weighted-a");
      const other = await channel.assertQueue("modulus-weighted-z");
      await channel.bindQueue(weighted.queue, "modulus-weighting", "ignored-first");
      await channel.bindQueue(weighted.queue, "modulus-weighting", "ignored-second");
      await channel.bindQueue(other.queue, "modulus-weighting", "ignored-third");

      channel.publish("modulus-weighting", "abc", Buffer.from("weighted"));

      const weightedMessage = await channel.get(weighted.queue, { noAck: true });
      assert.ok(weightedMessage);
      assert.equal(weightedMessage.content.toString(), "weighted");
      assert.equal(await channel.get(other.queue, { noAck: true }), false);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("routes x-modulus-hash exchange destinations using all message routing keys", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.assertExchange("modulus-destination", "direct");
      await channel.assertExchange("modulus-alternate", "fanout");
      await channel.assertExchange("modulus-selection", "x-modulus-hash", {
        arguments: { "alternate-exchange": "modulus-alternate" },
      });
      await channel.assertExchange("modulus-empty", "x-modulus-hash", {
        arguments: { "alternate-exchange": "modulus-alternate" },
      });
      const directTarget = await channel.assertQueue("modulus-direct-target");
      const exchangeTarget = await channel.assertQueue("modulus-exchange-target");
      const alternateTarget = await channel.assertQueue("modulus-alternate-target");
      await channel.bindQueue(directTarget.queue, "modulus-selection", "ignored-queue-key");
      await channel.bindQueue(exchangeTarget.queue, "modulus-destination", "def");
      await channel.bindExchange("modulus-destination", "modulus-selection", "ignored-exchange-key");
      await channel.bindQueue(alternateTarget.queue, "modulus-alternate", "");

      channel.publish("modulus-selection", "abc", Buffer.from("queue-destination"));
      channel.publish("modulus-selection", "abc", Buffer.from("exchange-destination"), {
        headers: { CC: ["def"] },
      });
      channel.publish("modulus-empty", "unbound", Buffer.from("alternate-destination"));

      const queueMessage = await channel.get(directTarget.queue, { noAck: true });
      const exchangeMessage = await channel.get(exchangeTarget.queue, { noAck: true });
      const alternateMessage = await channel.get(alternateTarget.queue, { noAck: true });
      assert.ok(queueMessage);
      assert.equal(queueMessage.content.toString(), "queue-destination");
      assert.ok(exchangeMessage);
      assert.equal(exchangeMessage.content.toString(), "exchange-destination");
      assert.ok(alternateMessage);
      assert.equal(alternateMessage.content.toString(), "alternate-destination");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("routes x-consistent-hash queues by Erlang jump hash and binding weight", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const exchange = "consistent-weighting";
      await channel.assertExchange(exchange, "x-consistent-hash");
      const first = await channel.assertQueue("consistent-weighted-a");
      const second = await channel.assertQueue("consistent-weighted-b");
      await channel.bindQueue(first.queue, exchange, "2");
      await channel.bindQueue(first.queue, exchange, "10");
      await channel.bindQueue(first.queue, exchange, "+1");
      await channel.bindQueue(second.queue, exchange, "1");

      const routingKeys = Array.from({ length: 24 }, (_, index) => "shard-" + String(index));
      for (const routingKey of routingKeys) {
        channel.publish(exchange, routingKey, Buffer.from(routingKey));
      }

      const actual = new Map();
      for (const [queueName, destination] of [[first.queue, first.queue], [second.queue, second.queue]]) {
        for (;;) {
          const message = await channel.get(queueName, { noAck: true });
          if (message === false) break;
          actual.set(message.content.toString(), destination);
        }
      }
      const ring = [first.queue, first.queue, second.queue];
      for (const routingKey of routingKeys) {
        const hash = erlangPhash2({ kind: "binary", value: Buffer.from(routingKey) });
        const expected = ring[jumpConsistentHash(hash, ring.length)];
        assert.equal(actual.get(routingKey), expected, routingKey);
      }
      channel.publish(exchange, "shared-key", Buffer.from("shared-a"), { CC: ["other-a"] });
      channel.publish(exchange, "shared-key", Buffer.from("shared-b"), { CC: ["other-b"] });
      const sharedHash = erlangPhash2({ kind: "binary", value: Buffer.from("shared-key") });
      const sharedDestination = ring[jumpConsistentHash(sharedHash, ring.length)];
      const sharedMessages = new Map();
      for (const queueName of [first.queue, second.queue]) {
        const bodies = [];
        for (;;) {
          const message = await channel.get(queueName, { noAck: true });
          if (message === false) break;
          bodies.push(message.content.toString());
        }
        sharedMessages.set(queueName, bodies.sort());
      }
      assert.deepEqual(sharedMessages.get(sharedDestination), ["shared-a", "shared-b"]);
      assert.deepEqual(sharedMessages.get(sharedDestination === first.queue ? second.queue : first.queue), []);

      await channel.unbindQueue(first.queue, exchange, "2");
      for (const routingKey of routingKeys) {
        channel.publish(exchange, routingKey, Buffer.from("after-unbind:" + routingKey));
      }
      for (const routingKey of routingKeys) {
        const message = await channel.get(second.queue, { noAck: true });
        assert.ok(message);
        assert.equal(message.content.toString(), "after-unbind:" + routingKey);
      }

      await channel.bindQueue(first.queue, exchange, "3");
      const restoredRing = [second.queue, first.queue, first.queue, first.queue];
      for (const routingKey of routingKeys) {
        channel.publish(exchange, routingKey, Buffer.from("after-rebind:" + routingKey));
      }
      const actualAfterRebind = new Map();
      for (const [queueName, destination] of [[first.queue, first.queue], [second.queue, second.queue]]) {
        for (;;) {
          const message = await channel.get(queueName, { noAck: true });
          if (message === false) break;
          actualAfterRebind.set(message.content.toString().slice("after-rebind:".length), destination);
        }
      }
      for (const routingKey of routingKeys) {
        const hash = erlangPhash2({ kind: "binary", value: Buffer.from(routingKey) });
        const expected = restoredRing[jumpConsistentHash(hash, restoredRing.length)];
        assert.equal(actualAfterRebind.get(routingKey), expected, routingKey);
      }
      await channel.deleteQueue(first.queue);
      for (const routingKey of routingKeys) {
        channel.publish(exchange, routingKey, Buffer.from("after-delete:" + routingKey));
      }
      for (const routingKey of routingKeys) {
        const message = await channel.get(second.queue, { noAck: true });
        assert.ok(message);
        assert.equal(message.content.toString(), "after-delete:" + routingKey);
      }
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("routes x-consistent-hash by headers and message properties", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const headerExchange = "consistent-header";
      await channel.assertExchange(headerExchange, "x-consistent-hash", {
        arguments: { "hash-header": "shard" },
      });
      const headerQueues = [
        (await channel.assertQueue("consistent-header-a")).queue,
        (await channel.assertQueue("consistent-header-b")).queue,
      ];
      await channel.bindQueue(headerQueues[0], headerExchange, "1");
      await channel.bindQueue(headerQueues[1], headerExchange, "1");
      const headerCases = [
        ["alpha", { shard: "alpha" }, { kind: "binary", value: Buffer.from("alpha") }],
        ["bravo", { shard: "bravo" }, { kind: "binary", value: Buffer.from("bravo") }],
        ["integer", { shard: 7 }, 7],
        ["boolean", { shard: true }, true],
        ["float", { shard: { "!": "float", value: 3.25 } }, { kind: "float", value: 3.25 }],
        ["decimal", { shard: { "!": "decimal", value: { places: 2, digits: 12345 } } }, {
          kind: "tuple",
          value: [2, 12345],
        }],
        ["array", { shard: ["alpha", 2] }, {
          kind: "list",
          value: [
            { kind: "tuple", value: [{ kind: "atom", name: "longstr" }, { kind: "binary", value: Buffer.from("alpha") }] },
            { kind: "tuple", value: [{ kind: "atom", name: "byte" }, 2] },
          ],
        }],
        ["table", { shard: { child: "value" } }, {
          kind: "list",
          value: [{
            kind: "tuple",
            value: [
              { kind: "binary", value: Buffer.from("child") },
              { kind: "atom", name: "longstr" },
              { kind: "binary", value: Buffer.from("value") },
            ],
          }],
        }],
        ["timestamp", { shard: { "!": "timestamp", value: 12 } }, 12_000n],
        ["void", { shard: null }, { kind: "atom", name: "undefined" }],
        ["missing-header", {}, { kind: "atom", name: "undefined" }],
      ];
      for (const [body, headers] of headerCases) {
        channel.publish(headerExchange, "ignored-routing-key", Buffer.from(body), { headers });
      }
      const headerActual = new Map();
      for (const queueName of headerQueues) {
        for (;;) {
          const message = await channel.get(queueName, { noAck: true });
          if (message === false) break;
          headerActual.set(message.content.toString(), queueName);
        }
      }
      const expectedHeaderRoute = (value) => headerQueues[jumpConsistentHash(erlangPhash2(value), 2)];
      for (const [body, _headers, value] of headerCases) {
        assert.equal(headerActual.get(body), expectedHeaderRoute(value), body);
      }

      const propertyCases = [
        ["correlation_id", { correlationId: "correlation-1" }, "correlation-1"],
        ["message_id", { messageId: "message-1" }, "message-1"],
        ["timestamp", { timestamp: 1_700_000_000 }, "1700000000"],
      ];
      for (const [property, messageProperties, value] of propertyCases) {
        const exchange = "consistent-property-" + property;
        await channel.assertExchange(exchange, "x-consistent-hash", {
          arguments: { "hash-property": property },
        });
        const queues = [
          (await channel.assertQueue(exchange + "-a")).queue,
          (await channel.assertQueue(exchange + "-b")).queue,
        ];
        await channel.bindQueue(queues[0], exchange, "1");
        await channel.bindQueue(queues[1], exchange, "1");
        channel.publish(exchange, "ignored-routing-key", Buffer.from(value), messageProperties);
        const expected = queues[jumpConsistentHash(
          erlangPhash2({ kind: "binary", value: Buffer.from(value) }),
          2,
        )];
        const selected = await channel.get(queues[0], { noAck: true });
        const other = await channel.get(queues[1], { noAck: true });
        assert.ok(expected !== undefined);
        assert.ok((selected === false) !== (other === false));
        assert.equal(selected !== false ? queues[0] : queues[1], expected);
      }
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("routes x-consistent-hash exchange destinations and alternate exchanges", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.assertExchange("consistent-destination-direct", "fanout");
      await channel.assertExchange("consistent-destination", "x-consistent-hash");
      await channel.assertExchange("consistent-alternate", "fanout");
      await channel.assertExchange("consistent-empty", "x-consistent-hash", {
        arguments: { "alternate-exchange": "consistent-alternate" },
      });
      const viaExchange = await channel.assertQueue("consistent-via-exchange");
      const direct = await channel.assertQueue("consistent-direct");
      const alternate = await channel.assertQueue("consistent-alternate-queue");
      await channel.bindQueue(viaExchange.queue, "consistent-destination-direct", "");
      await channel.bindExchange("consistent-destination-direct", "consistent-destination", "1");
      await channel.bindQueue(direct.queue, "consistent-destination", "1");
      await channel.bindQueue(alternate.queue, "consistent-alternate", "");

      const routingKeys = ["exchange-0", "exchange-1", "exchange-2", "exchange-3"];
      for (const routingKey of routingKeys) {
        channel.publish("consistent-destination", routingKey, Buffer.from(routingKey));
      }
      const actual = new Map();
      for (const queueName of [viaExchange.queue, direct.queue]) {
        for (;;) {
          const message = await channel.get(queueName, { noAck: true });
          if (message === false) break;
          actual.set(message.content.toString(), queueName);
        }
      }
      for (const routingKey of routingKeys) {
        const destinations = [viaExchange.queue, direct.queue];
        const expected = destinations[jumpConsistentHash(
          erlangPhash2({ kind: "binary", value: Buffer.from(routingKey) }),
          destinations.length,
        )];
        assert.equal(actual.get(routingKey), expected);
      }

      channel.publish("consistent-empty", "unrouted", Buffer.from("alternate"));
      const alternateMessage = await channel.get(alternate.queue, { noAck: true });
      assert.ok(alternateMessage);
      assert.equal(alternateMessage.content.toString(), "alternate");

      await channel.deleteExchange("consistent-destination-direct");
      channel.publish("consistent-destination", "after-exchange-delete", Buffer.from("remaining-destination"));
      const remainingDestination = await channel.get(direct.queue, { noAck: true });
      assert.ok(remainingDestination);
      assert.equal(remainingDestination.content.toString(), "remaining-destination");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("validates x-consistent-hash declaration arguments and binding weights", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const invalidDeclarationChannel = await connection.createChannel();
      invalidDeclarationChannel.on("error", () => {});
      await assert.rejects(
        invalidDeclarationChannel.assertExchange("consistent-invalid-arguments", "x-consistent-hash", {
          arguments: { "hash-header": "shard", "hash-property": "message_id" },
        }),
        /hash-header and hash-property are mutually exclusive/i,
      );
      for (const [name, argumentsTable, expectedError] of [
        ["consistent-invalid-property", { "hash-property": "timestamp_in_ms" }, /unsupported hash-property/i],
        ["consistent-invalid-header", { "hash-header": 7 }, /hash-header must be a string/i],
      ]) {
        const channel = await connection.createChannel();
        channel.on("error", () => {});
        await assert.rejects(
          channel.assertExchange(name, "x-consistent-hash", { arguments: argumentsTable }),
          expectedError,
        );
      }

      const queueChannel = await connection.createChannel();
      const queue = await queueChannel.assertQueue("consistent-invalid-weight");
      await queueChannel.assertExchange("consistent-invalid-weight", "x-consistent-hash");
      for (const routingKey of ["", "0", "-1", "1.5", "10001"]) {
        const channel = await connection.createChannel();
        channel.on("error", () => {});
        await assert.rejects(
          channel.bindQueue(queue.queue, "consistent-invalid-weight", routingKey),
          /binding key/i,
        );
      }
      await queueChannel.close();
    } finally {
      await connection.close();
    }
  });
});

test("rebuilds x-consistent-hash weights from durable bindings after restart", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-consistent-hash-recovery-"));
  try {
    await withServer(async ({ host, port }) => {
      const connection = await connect(host, port);
      try {
        const channel = await connection.createChannel();
        await channel.assertExchange("consistent-recovery", "x-consistent-hash", { durable: true });
        await channel.assertQueue("consistent-recovery-a", { durable: true });
        await channel.assertQueue("consistent-recovery-b", { durable: true });
        await channel.bindQueue("consistent-recovery-a", "consistent-recovery", "2");
        await channel.bindQueue("consistent-recovery-b", "consistent-recovery", "1");
        await channel.close();
      } finally {
        await connection.close();
      }
    }, { dataDirectory });

    await withServer(async ({ host, port }) => {
      const connection = await connect(host, port);
      try {
        const channel = await connection.createChannel();
        const routingKeys = Array.from({ length: 12 }, (_, index) => "recovered-" + String(index));
        for (const routingKey of routingKeys) {
          channel.publish("consistent-recovery", routingKey, Buffer.from(routingKey));
        }
        const actual = new Map();
        for (const queueName of ["consistent-recovery-a", "consistent-recovery-b"]) {
          for (;;) {
            const message = await channel.get(queueName, { noAck: true });
            if (message === false) break;
            actual.set(message.content.toString(), queueName);
          }
        }
        const ring = ["consistent-recovery-a", "consistent-recovery-a", "consistent-recovery-b"];
        for (const routingKey of routingKeys) {
          const hash = erlangPhash2({ kind: "binary", value: Buffer.from(routingKey) });
          const expected = ring[jumpConsistentHash(hash, ring.length)];
          assert.equal(actual.get(routingKey), expected, routingKey);
        }
        await channel.close();
      } finally {
        await connection.close();
      }
    }, { dataDirectory });
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

for (const operation of ["ack", "nack"]) {
  test("rejects an unknown bulk " + operation + " without settling earlier deliveries", async () => {
    await withServer(async ({ host, port }) => {
      const connection = await connect(host, port);
      try {
        const observer = await connection.createChannel();
        for (const target of ["future", "already acknowledged", "staged"]) {
          const channel = await connection.createChannel();
          channel.on("error", () => undefined);
          const { queue } = await channel.assertQueue("");
          for (const body of ["first", "second"]) {
            channel.sendToQueue(queue, Buffer.from(body));
          }
          const first = await channel.get(queue);
          const second = await channel.get(queue);
          assert.ok(first && second);
          if (target === "staged") await selectTransactions(channel);
          if (target !== "future") channel.ack(second);
          const deliveryTag = second.fields.deliveryTag + (target === "future" ? 1 : 0);
          const message = { fields: { deliveryTag } };
          if (operation === "ack") channel.ack(message, true);
          else channel.nack(message, true, false);
          await assert.rejects(channel.checkQueue(queue), (error) => (
            error.code === 406 && error.message.includes("unknown delivery tag " + deliveryTag)
          ));

          const expected = target === "already acknowledged" ? ["first"] : ["first", "second"];
          for (const body of expected) {
            const delivery = await observer.get(queue, { noAck: true });
            assert.ok(delivery);
            assert.equal(delivery.content.toString(), body);
            assert.equal(delivery.fields.redelivered, true);
          }
          assert.equal(await observer.get(queue, { noAck: true }), false);
        }
      } finally {
        await connection.close();
      }
    });
  });
}

test("transactional bulk acknowledgements skip staged deliveries and respect the upper tag", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      channel.on("error", () => undefined);
      const { queue } = await channel.assertQueue("");
      for (const body of ["first", "second", "third"]) {
        channel.sendToQueue(queue, Buffer.from(body));
      }
      await selectTransactions(channel);
      const first = await channel.get(queue);
      const second = await channel.get(queue);
      const third = await channel.get(queue);
      assert.ok(first && second && third);
      channel.ackAll();
      await rollbackTransaction(channel);

      channel.reject(first, true);
      channel.ack(second, true);
      channel.nackAll(true);
      channel.ackAll();
      await commitTransaction(channel);
      await channel.close();

      const observer = await connection.createChannel();
      const returned = [];
      for (let i = 0; i < 2; i++) {
        const delivery = await observer.get(queue, { noAck: true });
        assert.ok(delivery);
        assert.equal(delivery.fields.redelivered, true);
        returned.push(delivery.content.toString());
      }
      assert.deepEqual(returned.sort(), ["first", "third"]);
      assert.equal(await observer.get(queue, { noAck: true }), false);
    } finally {
      await connection.close();
    }
  });
});

test("commits transactional publishes and rolls back uncommitted publishes", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createChannel();
      const receiver = await connection.createChannel();
      const queue = await receiver.assertQueue("transaction-publishes");
      await selectTransactions(publisher);

      publisher.sendToQueue(queue.queue, Buffer.from("rolled back"));
      await rollbackTransaction(publisher);
      assert.equal(await receiver.get(queue.queue, { noAck: true }), false);

      publisher.sendToQueue(queue.queue, Buffer.from("committed"));
      await commitTransaction(publisher);
      const committed = await receiver.get(queue.queue, { noAck: true });
      assert.ok(committed);
      assert.equal(committed.content.toString(), "committed");
      await publisher.close();
      await receiver.close();
    } finally {
      await connection.close();
    }
  });
});

test("refuses to commit a transaction when a full queue rejects one of its messages", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const failure = new Promise((resolve) => channel.on("error", resolve));
      const { queue } = await channel.assertQueue("transaction-full", {
        arguments: { "x-max-length": 1, "x-overflow": "reject-publish" },
      });
      await selectTransactions(channel);
      channel.sendToQueue(queue, Buffer.from("fits"));
      channel.sendToQueue(queue, Buffer.from("does not fit"));
      await assert.rejects(commitTransaction(channel));
      assert.match((await failure).message, /PRECONDITION_FAILED - partial tx completion/);
    } finally {
      await connection.close();
    }
  });
});

test("commits transactional acknowledgements and rejections while rollback preserves deliveries", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createChannel();
      const consumer = await connection.createChannel();
      await consumer.assertExchange("transaction-dead-letters", "direct");
      const source = await consumer.assertQueue("transaction-rejections", {
        arguments: { "x-dead-letter-exchange": "transaction-dead-letters" },
      });
      const deadLetter = await consumer.assertQueue("transaction-rejection-results");
      await consumer.bindQueue(deadLetter.queue, "transaction-dead-letters", source.queue);
      publisher.sendToQueue(source.queue, Buffer.from("acknowledged"));
      publisher.sendToQueue(source.queue, Buffer.from("rejection rolled back"));
      publisher.sendToQueue(source.queue, Buffer.from("rejected"));
      await selectTransactions(consumer);

      const acknowledged = await consumer.get(source.queue, { noAck: false });
      assert.ok(acknowledged);
      consumer.ack(acknowledged);
      await rollbackTransaction(consumer);
      consumer.ack(acknowledged);
      await commitTransaction(consumer);

      const rolledBackRejection = await consumer.get(source.queue, { noAck: false });
      assert.ok(rolledBackRejection);
      consumer.reject(rolledBackRejection, false);
      await rollbackTransaction(consumer);
      consumer.ack(rolledBackRejection);
      await commitTransaction(consumer);

      const rejected = await consumer.get(source.queue, { noAck: false });
      assert.ok(rejected);
      consumer.reject(rejected, false);
      assert.equal(await publisher.get(deadLetter.queue, { noAck: true }), false);
      await commitTransaction(consumer);
      const deadLettered = await publisher.get(deadLetter.queue, { noAck: true });
      assert.ok(deadLettered);
      assert.equal(deadLettered.content.toString(), "rejected");
      await publisher.close();
      await consumer.close();
    } finally {
      await connection.close();
    }
  });
});

test("returns unroutable transactional publishes before confirming commit", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      channel.on("error", () => undefined);
      const events = [];
      channel.on("return", () => events.push("return"));
      await selectTransactions(channel);
      channel.publish("", "transaction-missing-queue", Buffer.from("unroutable"), { mandatory: true });
      await commitTransaction(channel).then(() => events.push("commit"));
      assert.deepEqual(events, ["return", "commit"]);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("recovers deliveries after transaction rollback and validates transaction methods", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const publisher = await connection.createChannel();
      const transactional = await connection.createChannel();
      const queue = await transactional.assertQueue("transaction-recovery");
      publisher.sendToQueue(queue.queue, Buffer.from("recoverable"));
      await selectTransactions(transactional);
      const delivery = await transactional.get(queue.queue, { noAck: false });
      assert.ok(delivery);
      transactional.ack(delivery);
      await rollbackTransaction(transactional);
      await transactional.recover();
      const redelivered = await transactional.get(queue.queue, { noAck: false });
      assert.ok(redelivered);
      assert.equal(redelivered.fields.redelivered, true);
      transactional.ack(redelivered);
      await commitTransaction(transactional);
      assert.equal(await publisher.get(queue.queue, { noAck: true }), false);

      const nonTransactionalCommit = await connection.createChannel();
      nonTransactionalCommit.on("error", () => undefined);
      await assert.rejects(
        commitTransaction(nonTransactionalCommit),
        (error) => error.code === 406,
      );

      const nonTransactionalRollback = await connection.createChannel();
      nonTransactionalRollback.on("error", () => undefined);
      await assert.rejects(
        rollbackTransaction(nonTransactionalRollback),
        (error) => error.code === 406,
      );

      const confirmChannel = await connection.createConfirmChannel();
      confirmChannel.on("error", () => undefined);
      await assert.rejects(selectTransactions(confirmChannel), (error) => error.code === 406);
      await publisher.close();
    } finally {
      await connection.close();
    }
  });
});

test("rejects basic.recover when requeue is false", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      channel.on("error", () => undefined);
      await assert.rejects(recoverWithoutRequeue(channel), (error) => error.code === 540);
    } finally {
      await connection.close();
    }
  });
});

test("rejects transactional publishes to missing exchanges before commit", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      channel.on("error", () => undefined);
      await selectTransactions(channel);
      channel.publish("transaction-missing-exchange", "key", Buffer.from("invalid"));
      await assert.rejects(
        channel.checkQueue("transaction-validation-probe"),
        (error) => error.code === 404,
      );
    } finally {
      await connection.close();
    }
  });
});

test("bounds the number of uncommitted transactional publishes", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      channel.on("error", () => undefined);
      const queue = await channel.assertQueue("transaction-publish-limit");
      await selectTransactions(channel);
      for (let index = 0; index < 10_001; index += 1) {
        channel.sendToQueue(queue.queue, Buffer.alloc(0));
      }
      await assert.rejects(channel.checkQueue(queue.queue), (error) => error.code === 406);
    } finally {
      await connection.close();
    }
  });
});

test("rejects publishes to internal exchanges", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      channel.on("error", () => undefined);
      await channel.assertExchange("internal-router", "direct", { internal: true });
      channel.publish("internal-router", "key", Buffer.from("private"));
      await assert.rejects(channel.checkExchange("internal-router"), (error) => error.code === 403);
    } finally {
      await connection.close();
    }
  });
});

test("routes through exchange bindings, deduplicates queues, and supports unbinding", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createConfirmChannel();
      await channel.assertExchange("source-events", "topic");
      await channel.assertExchange("delivery-events", "direct");
      await channel.assertExchange("side-events", "fanout");
      const queue = await channel.assertQueue("exchange-routed-events");
      await channel.bindQueue(queue.queue, "delivery-events", "order.created");
      await channel.bindExchange("delivery-events", "source-events", "order.*");
      await channel.bindExchange("side-events", "source-events", "order.*");
      await channel.bindExchange("delivery-events", "side-events", "order.created");

      const publish = (body) => new Promise((resolve, reject) => {
        channel.publish("source-events", "order.created", Buffer.from(body), {}, (error) => {
          if (error) reject(error);
          else resolve();
        });
      });
      await publish("routed-once");
      const first = await channel.get(queue.queue, { noAck: true });
      assert.ok(first);
      assert.equal(first.content.toString(), "routed-once");
      assert.equal(await channel.get(queue.queue, { noAck: true }), false);

      await channel.unbindExchange("delivery-events", "source-events", "order.*");
      await publish("routed-through-side");
      const second = await channel.get(queue.queue, { noAck: true });
      assert.ok(second);
      assert.equal(second.content.toString(), "routed-through-side");
      assert.equal(await channel.get(queue.queue, { noAck: true }), false);

      await channel.unbindExchange("delivery-events", "side-events", "order.created");
      await publish("unrouted");
      assert.equal(await channel.get(queue.queue, { noAck: true }), false);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("auto-deletes exchanges after their outgoing bindings are removed", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.assertExchange("auto-delete-never-bound", "direct", { autoDelete: true });
      await channel.checkExchange("auto-delete-never-bound");

      const queue = await channel.assertQueue("auto-delete-bound-queue");
      await channel.assertExchange("auto-delete-bound-exchange", "direct", { autoDelete: true });
      await channel.bindQueue(queue.queue, "auto-delete-bound-exchange", "key");
      await channel.unbindQueue(queue.queue, "auto-delete-bound-exchange", "key");

      const missingExchangeCheck = await connection.createChannel();
      missingExchangeCheck.on("error", () => undefined);
      await assert.rejects(
        missingExchangeCheck.checkExchange("auto-delete-bound-exchange"),
        (error) => error.code === 404,
      );
      await channel.checkExchange("auto-delete-never-bound");

      await channel.assertExchange("auto-delete-incoming-only", "direct", { autoDelete: true });
      await channel.assertExchange("auto-delete-incoming-source", "direct");
      await channel.bindExchange("auto-delete-incoming-only", "auto-delete-incoming-source", "key");
      await channel.unbindExchange("auto-delete-incoming-only", "auto-delete-incoming-source", "key");
      await channel.checkExchange("auto-delete-incoming-only");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("cascades auto-delete exchanges when a queue removes the last outgoing binding", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("auto-delete-cascade-queue");
      await channel.assertExchange("auto-delete-cascade-source", "direct", { autoDelete: true });
      await channel.assertExchange("auto-delete-cascade-destination", "direct", { autoDelete: true });
      await channel.bindQueue(queue.queue, "auto-delete-cascade-destination", "key");
      await channel.bindExchange(
        "auto-delete-cascade-destination",
        "auto-delete-cascade-source",
        "key",
      );
      await channel.deleteQueue(queue.queue);

      for (const name of ["auto-delete-cascade-source", "auto-delete-cascade-destination"]) {
        const check = await connection.createChannel();
        check.on("error", () => undefined);
        await assert.rejects(check.checkExchange(name), (error) => error.code === 404);
      }
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("removes auto-delete exchanges when their bound queues expire or close with an owner", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    const owner = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const expiringQueue = await channel.assertQueue("auto-delete-expiring-queue", {
        arguments: { "x-expires": 90 },
      });
      await channel.assertExchange("auto-delete-expiring-source", "direct", { autoDelete: true });
      await channel.bindQueue(expiringQueue.queue, "auto-delete-expiring-source", "key");
      await pause(140);

      const expiredExchangeCheck = await connection.createChannel();
      expiredExchangeCheck.on("error", () => undefined);
      await assert.rejects(
        expiredExchangeCheck.checkExchange("auto-delete-expiring-source"),
        (error) => error.code === 404,
      );

      const ownerChannel = await owner.createChannel();
      const exclusiveQueue = await ownerChannel.assertQueue("auto-delete-exclusive-queue", {
        exclusive: true,
      });
      await ownerChannel.assertExchange("auto-delete-exclusive-source", "direct", { autoDelete: true });
      await ownerChannel.bindQueue(exclusiveQueue.queue, "auto-delete-exclusive-source", "key");
      await owner.close();

      const ownerExchangeCheck = await connection.createChannel();
      ownerExchangeCheck.on("error", () => undefined);
      await assert.rejects(
        ownerExchangeCheck.checkExchange("auto-delete-exclusive-source"),
        (error) => error.code === 404,
      );
      await channel.close();
    } finally {
      await connection.close();
      await owner.close().catch(() => undefined);
    }
  });
});

test("registers RabbitMQ built-in exchanges and permits a custom exchange named direct", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createConfirmChannel();
      await channel.checkExchange("amq.direct");
      await channel.checkExchange("amq.fanout");
      await channel.checkExchange("amq.topic");
      await channel.checkExchange("amq.headers");
      await channel.checkExchange("amq.match");
      await channel.assertExchange("direct", "fanout");
      const queue = await channel.assertQueue("builtin-exchange-route");
      await channel.bindQueue(queue.queue, "amq.direct", "route");
      channel.publish("amq.direct", "route", Buffer.from("default-exchange"));
      const delivered = await channel.get(queue.queue, { noAck: true });
      assert.ok(delivered);
      assert.equal(delivered.content.toString(), "default-exchange");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("routes unroutable messages through alternate exchange chains", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const returns = [];
      channel.on("return", (message) => returns.push(message));
      await channel.assertExchange("alternate-final", "fanout");
      await channel.assertExchange("alternate-middle", "direct", {
        arguments: { "alternate-exchange": "alternate-final" },
      });
      await channel.assertExchange("alternate-source", "direct", {
        arguments: { "alternate-exchange": "alternate-middle" },
      });
      const primaryQueue = await channel.assertQueue("alternate-primary-route");
      const fallbackQueue = await channel.assertQueue("alternate-fallback-route");
      await channel.bindQueue(primaryQueue.queue, "alternate-source", "known");
      await channel.bindQueue(fallbackQueue.queue, "alternate-final", "");

      channel.publish("alternate-source", "known", Buffer.from("primary"), { mandatory: true });
      const primary = await channel.get(primaryQueue.queue, { noAck: true });
      assert.ok(primary);
      assert.equal(primary.content.toString(), "primary");

      channel.publish("alternate-source", "unknown", Buffer.from("fallback"), { mandatory: true });
      const fallback = await channel.get(fallbackQueue.queue, { noAck: true });
      assert.ok(fallback);
      assert.equal(fallback.content.toString(), "fallback");
      assert.equal(fallback.fields.exchange, "alternate-source");
      assert.equal(fallback.fields.routingKey, "unknown");
      assert.deepEqual(returns, []);

      await channel.assertExchange("alternate-missing-target", "direct", {
        arguments: { "alternate-exchange": "alternate-does-not-exist" },
      });
      channel.publish("alternate-missing-target", "unknown", Buffer.from("unrouted"), { mandatory: true });
      const noFallback = await channel.get(primaryQueue.queue, { noAck: true });
      assert.equal(noFallback, false);
      assert.equal(returns.length, 1);
      assert.equal(returns[0].content.toString(), "unrouted");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("stops alternate exchange cycles and validates alternate exchange argument types", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      channel.on("error", () => undefined);
      const returns = [];
      channel.on("return", (message) => returns.push(message));
      await channel.assertExchange("alternate-cycle-a", "direct", {
        arguments: { "alternate-exchange": "alternate-cycle-b" },
      });
      await channel.assertExchange("alternate-cycle-b", "direct", {
        arguments: { "alternate-exchange": "alternate-cycle-a" },
      });
      await channel.assertQueue("alternate-cycle-probe");
      channel.publish("alternate-cycle-a", "unknown", Buffer.from("cycle"), { mandatory: true });
      assert.equal(await channel.get("alternate-cycle-probe", { noAck: true }), false);
      assert.equal(returns.length, 1);
      assert.equal(returns[0].content.toString(), "cycle");

      const invalidChannel = await connection.createChannel();
      invalidChannel.on("error", () => undefined);
      await assert.rejects(
        invalidChannel.assertExchange("alternate-invalid-type", "direct", {
          arguments: { "alternate-exchange": 7 },
        }),
        (error) => error.code === 406,
      );
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("routes all keys at each exchange and uses the alternate only for an unmatched message", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.assertExchange("fallback", "fanout");
      await channel.assertExchange("entry", "direct", { alternateExchange: "fallback" });
      await channel.assertExchange("copies", "topic", { alternateExchange: "fallback" });
      await channel.bindExchange("copies", "entry", "work");
      await channel.bindExchange("entry", "copies", "copy.#");
      await channel.assertQueue("delivered");
      await channel.assertQueue("unmatched");
      await channel.bindQueue("delivered", "copies", "copy.*");
      await channel.bindQueue("unmatched", "fallback", "");

      for (const [routingKey, headers] of [
        ["work", { CC: ["copy.one", "copy.two", "unused"] }],
        ["copy.three", { BCC: ["work"] }],
      ]) {
        channel.publish("entry", routingKey, Buffer.from(routingKey), { headers });
        const message = await channel.get("delivered", { noAck: true });
        assert.ok(message);
        assert.equal(message.fields.routingKey, routingKey);
        assert.deepEqual(message.properties.headers?.CC, headers.CC);
        assert.equal(message.properties.headers?.BCC, undefined);
        assert.equal(await channel.get("delivered", { noAck: true }), false);
        assert.equal(await channel.get("unmatched", { noAck: true }), false);
      }

      for (const key of ["unknown", "work"]) {
        channel.publish("entry", key, Buffer.from(key), { headers: { CC: ["unused"] } });
        const message = await channel.get("unmatched", { noAck: true });
        assert.equal(message.content.toString(), key);
        assert.equal(await channel.get("unmatched", { noAck: true }), false);
      }
    } finally {
      await connection.close();
    }
  });
});

test("treats an empty topic as zero words and preserves empty segments inside a key", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const bindings = [["", [""]], ["*", ["a"]], ["#", ["", "a", "a..b"]], ["a.*.b", ["a..b"]]];
      for (const [pattern] of bindings) {
        await channel.assertQueue("words-" + pattern);
        await channel.bindQueue("words-" + pattern, "amq.topic", pattern);
      }
      for (const key of ["", "a", "a..b"]) channel.publish("amq.topic", key, Buffer.from(key));
      for (const [pattern, expected] of bindings) {
        const queue = "words-" + pattern;
        for (const key of expected) {
          const message = await channel.get(queue, { noAck: true });
          assert.equal(message.fields.routingKey, key, pattern);
        }
        assert.equal(await channel.get(queue, { noAck: true }), false);
      }
    } finally {
      await connection.close();
    }
  });
});

test("headers exchanges distinguish presence, any, all and extension header matches", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const cases = [
        [{ event: null }, [1, 2]],
        [{ "x-match": "any" }, []],
        [{ "x-match": "all" }, [0, 1, 2]],
        [{ "x-match": "any", "x-location": "east" }, []],
        [{ "x-location": "west", event: "sale" }, [1]],
        [{ "x-match": "all-with-x", event: "sale", "x-location": "east" }, [1]],
        [{ "x-match": "all-with-x", event: "sale", "x-location": "west" }, []],
        [{ "x-match": "any-with-x", event: "other", "x-location": "east" }, [1]],
        [{ count: { "!": "int32", value: 4 } }, [1]],
        [{ count: { "!": "double", value: 4 } }, [2]],
      ];
      for (const [index, [args]] of cases.entries()) {
        const queue = "headers-" + index;
        await channel.assertQueue(queue);
        await channel.bindQueue(queue, "amq.headers", "", args);
      }
      const inputs = [
        {},
        { event: "sale", "x-location": "east", count: 4 },
        { event: { id: 123 }, count: { "!": "double", value: 4 } },
      ];
      for (const [i, headers] of inputs.entries()) {
        channel.publish("amq.headers", "", Buffer.from([i]), { headers });
      }
      for (const [index, [args, expected]] of cases.entries()) {
        const actual = [];
        for (;;) {
          const message = await channel.get("headers-" + index, { noAck: true });
          if (!message) break;
          actual.push(message.content[0]);
        }
        assert.deepEqual(actual, expected, JSON.stringify(args));
      }
    } finally {
      await connection.close();
    }
  });
});

test("binding identity survives reordered arguments, unbind and restart", async (t) => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-binding-order-"));
  t.after(() => rmSync(dataDirectory, { recursive: true, force: true }));
  const original = { site: "uk", event: "sale" };
  const reordered = { event: "sale", site: "uk" };
  const run = (fn) => withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      await fn(await connection.createChannel());
    } finally {
      await connection.close();
    }
  }, { dataDirectory });

  await run(async (channel) => {
    await channel.assertExchange("sales", "headers");
    await channel.assertExchange("regional", "fanout");
    await channel.assertQueue("direct-sale");
    await channel.assertQueue("routed-sale");
    await channel.bindQueue("routed-sale", "regional", "");
    for (const args of [original, reordered]) {
      await channel.bindQueue("direct-sale", "sales", "", args);
      await channel.bindExchange("regional", "sales", "", args);
    }
  });

  const checkRemoved = async (channel) => {
    channel.publish("sales", "", Buffer.from("unbound"), { headers: original });
    for (const queue of ["direct-sale", "routed-sale"]) {
      assert.equal(await channel.get(queue, { noAck: true }), false);
    }
  };
  await run(async (channel) => {
    channel.publish("sales", "", Buffer.from("bound"), { headers: reordered });
    for (const queue of ["direct-sale", "routed-sale"]) {
      assert.equal((await channel.get(queue, { noAck: true })).content.toString(), "bound");
    }
    await channel.unbindQueue("direct-sale", "sales", "", reordered);
    await channel.unbindExchange("regional", "sales", "", reordered);
    await checkRemoved(channel);
  });
  await run(checkRemoved);
});

test("invalid x-match fails before a queue or exchange binding becomes active", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const admin = await connection.createChannel();
      await admin.assertQueue("invalid-headers");
      await admin.assertExchange("via-fanout", "fanout");
      await admin.bindQueue("invalid-headers", "via-fanout", "");
      for (const [kind, mode] of [["queue", "either"], ["exchange", 1]]) {
        const channel = await connection.createChannel();
        channel.on("error", () => undefined);
        const args = { "x-match": mode };
        await assert.rejects(
          kind === "queue"
            ? channel.bindQueue("invalid-headers", "amq.headers", "", args)
            : channel.bindExchange("via-fanout", "amq.headers", "", args),
          (error) => error.code === 406 && /x-match/.test(error.message),
        );
      }
      admin.publish("amq.headers", "", Buffer.from("probe"));
      assert.equal(await admin.get("invalid-headers", { noAck: true }), false);
    } finally {
      await connection.close();
    }
  });
});

test("routes CC and BCC keys while hiding BCC from delivered messages", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createConfirmChannel();
      await channel.assertExchange("sender-selected", "direct");
      await channel.assertExchange("sender-selected-dlx", "direct");
      const sourceQueue = await channel.assertQueue("sender-selected-source", {
        arguments: { "x-dead-letter-exchange": "sender-selected-dlx" },
      });
      const ccQueue = await channel.assertQueue("sender-selected-cc");
      const bccQueue = await channel.assertQueue("sender-selected-bcc");
      const deadLetterQueues = await Promise.all([
        channel.assertQueue("sender-selected-dead-main"),
        channel.assertQueue("sender-selected-dead-cc"),
        channel.assertQueue("sender-selected-dead-bcc"),
      ]);
      await channel.bindQueue(sourceQueue.queue, "sender-selected", "main-route");
      await channel.bindQueue(ccQueue.queue, "sender-selected", "cc-route");
      await channel.bindQueue(bccQueue.queue, "sender-selected", "bcc-route");
      await channel.bindQueue(deadLetterQueues[0].queue, "sender-selected-dlx", "main-route");
      await channel.bindQueue(deadLetterQueues[1].queue, "sender-selected-dlx", "cc-route");
      await channel.bindQueue(deadLetterQueues[2].queue, "sender-selected-dlx", "bcc-route");

      await new Promise((resolve, reject) => {
        channel.publish("sender-selected", "main-route", Buffer.from("private-copy"), {
          headers: { CC: ["cc-route"], BCC: ["bcc-route"] },
        }, (error) => error ? reject(error) : resolve());
      });

      const ccMessage = await channel.get(ccQueue.queue, { noAck: true });
      const bccMessage = await channel.get(bccQueue.queue, { noAck: true });
      assert.ok(ccMessage);
      assert.ok(bccMessage);
      for (const message of [ccMessage, bccMessage]) {
        assert.deepEqual(message.properties.headers.CC, ["cc-route"]);
        assert.equal(message.properties.headers.BCC, undefined);
      }

      const sourceMessage = await channel.get(sourceQueue.queue, { noAck: false });
      assert.ok(sourceMessage);
      assert.deepEqual(sourceMessage.properties.headers.CC, ["cc-route"]);
      assert.equal(sourceMessage.properties.headers.BCC, undefined);
      channel.reject(sourceMessage, false);

      for (const queue of deadLetterQueues) {
        const message = await channel.get(queue.queue, { noAck: true });
        assert.ok(message);
        assert.equal(message.content.toString(), "private-copy");
        assert.deepEqual(message.properties.headers.CC, ["cc-route"]);
        assert.equal(message.properties.headers.BCC, undefined);
        assert.deepEqual(message.properties.headers["x-death"][0]["routing-keys"], [
          "main-route",
          "cc-route",
        ]);
      }
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("returns an unroutable mandatory message", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const returned = new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("Timed out waiting for basic.return")), 2000);
        channel.once("return", (message) => {
          clearTimeout(timer);
          resolve(message);
        });
      });

      channel.publish("", "missing-queue", Buffer.from("return-me"), { mandatory: true });
      const message = await returned;
      assert.equal(message.content.toString(), "return-me");
      assert.equal(message.fields.replyCode, 312);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("refuses invalid credentials", async () => {
  await withServer(async ({ host, port }) => {
    await assert.rejects(connect(host, port, "incorrect"));
  });
});

test("accepts AMQPLAIN credentials encoded as an AMQP field table", async () => {
  await withServer(async ({ host, port }) => {
    const options = {
      protocol: "amqp",
      hostname: host,
      port,
      username: "legacy",
      password: "legacy-secret",
      heartbeat: 0,
      timeout: 2000,
    };
    const connection = await amqplib.connect(options, {
      credentials: amqplib.credentials.amqplain("legacy", "legacy-secret"),
    });
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("amqplain-authentication");
      assert.equal(queue.messageCount, 0);
      await channel.close();
    } finally {
      await connection.close();
    }

    await assert.rejects(amqplib.connect(options, {
      credentials: amqplib.credentials.amqplain("legacy", "wrong-secret"),
    }));
  }, { users: { legacy: "legacy-secret" } });
});

test("allows guest connections from the full IPv4 loopback range", async () => {
  await withServer(async ({ port }) => {
    const connection = await amqplib.connect({
      protocol: "amqp",
      hostname: "127.0.0.1",
      port,
      username: "guest",
      password: "guest",
      heartbeat: 0,
      timeout: 2000,
    }, { localAddress: "127.0.0.2" });
    try {
      const channel = await connection.createChannel();
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("allows IPv4-mapped loopback connections through an IPv6 listener", async () => {
  await withServer(async ({ port }) => {
    const connection = await amqplib.connect({
      protocol: "amqp",
      hostname: "127.0.0.1",
      port,
      username: "guest",
      password: "guest",
      heartbeat: 0,
      timeout: 2000,
    }, { localAddress: "127.0.0.2" });
    try {
      const channel = await connection.createChannel();
      await channel.close();
    } finally {
      await connection.close();
    }
  }, { host: "::" });
});

test("accepts ANONYMOUS login using the default loopback identity", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await amqplib.connect({
      protocol: "amqp",
      hostname: host,
      port,
      heartbeat: 0,
      timeout: 2000,
    }, {
      credentials: {
        mechanism: "ANONYMOUS",
        response: () => Buffer.from("anonymous client trace"),
      },
    });
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("anonymous-default-login");
      assert.equal(queue.messageCount, 0);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("authenticates ANONYMOUS login with configured credentials and can omit the mechanism", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await amqplib.connect({
      protocol: "amqp",
      hostname: host,
      port,
      heartbeat: 0,
      timeout: 2000,
    }, {
      credentials: {
        mechanism: "ANONYMOUS",
        response: () => Buffer.alloc(0),
      },
    });
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("anonymous-configured-login");
      assert.equal(queue.messageCount, 0);
      await channel.close();
    } finally {
      await connection.close();
    }
  }, {
    users: { app: "app-secret" },
    anonymousLogin: { username: "app", secret: "app-secret" },
  });

  await withServer(async ({ host, port }) => {
    await assert.rejects(amqplib.connect({
      protocol: "amqp",
      hostname: host,
      port,
      heartbeat: 0,
      timeout: 2000,
    }, {
      credentials: {
        mechanism: "ANONYMOUS",
        response: () => Buffer.alloc(0),
      },
    }));
  }, { anonymousLogin: false, onError: () => undefined });
});

test("accepts connection secret updates for non-expiring static users", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("static-secret-update");
      await connection.updateSecret(Buffer.from("renewed-secret"), "static credentials do not expire");

      channel.sendToQueue(queue.queue, Buffer.from("connection remains authorized"));
      const message = await channel.get(queue.queue, { noAck: true });
      assert.ok(message);
      assert.equal(message.content.toString(), "connection remains authorized");
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("refreshes user permissions and cancels consumers that lose read access", async () => {
  const fullAccess = {
    configure: "^.*$",
    write: "^.*$",
    read: "^.*$",
  };
  await withServer(async ({ host, port, server }) => {
    const connection = await connect(host, port, "initial-token", "app");
    try {
      const channel = await connection.createChannel();
      channel.on("error", () => undefined);
      await channel.assertQueue("allowed-queue");
      await channel.assertQueue("revoked-queue");

      const allowedReceived = new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("Timed out waiting for an allowed delivery")), 2000);
        channel.consume("allowed-queue", (message) => {
          if (message !== null) {
            clearTimeout(timer);
            resolve(message);
          }
        }, { noAck: true });
      });
      const revokedTag = (await channel.consume("revoked-queue", () => undefined, { noAck: true })).consumerTag;
      const revoked = new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("Timed out waiting for the revoked consumer")), 2000);
        channel.once("cancel", (fields) => {
          clearTimeout(timer);
          resolve(fields.consumerTag);
        });
      });

      await connection.updateSecret(Buffer.from("reduced-token"), "permissions changed");
      assert.equal(await revoked, revokedTag);

      const deniedChannel = await connection.createChannel();
      deniedChannel.on("error", () => undefined);
      await assert.rejects(
        deniedChannel.consume("revoked-queue", () => undefined, { noAck: true }),
        (error) => error.code === 403,
      );
      await deniedChannel.close().catch(() => undefined);

      channel.sendToQueue("allowed-queue", Buffer.from("still allowed"));
      const message = await allowedReceived;
      assert.equal(message.content.toString(), "still allowed");
      await channel.close();
    } finally {
      await connection.close();
    }
  }, {
    authenticationProvider: {
      authenticate: async ({ username, secret }) => secret === "initial-token"
        ? { username, permissions: { "/": fullAccess } }
        : undefined,
      updateSecret: async (user, secret, reason) => {
        assert.equal(reason, "permissions changed");
        return Buffer.from(secret).toString("utf8") === "reduced-token"
          ? {
            ...user,
            permissions: {
              "/": { ...fullAccess, read: "^allowed-queue$" },
            },
          }
          : undefined;
      },
    },
  });
});

test("closes a connection when a credential expires after a successful refresh", async () => {
  const authenticationProvider = {
    authenticate: async ({ username, secret }) => secret === "initial-token"
      ? { username, expiresAt: Date.now() + 700 }
      : undefined,
    updateSecret: async (user, secret) => Buffer.from(secret).toString("utf8") === "refreshed-token"
      ? { ...user, expiresAt: Date.now() + 250 }
      : undefined,
  };
  const serverErrors = [];
  await withServer(async ({ host, port, server }) => {
    const connection = await connect(host, port, "initial-token", "app");
    const closed = waitForConnectionClose(connection);
    try {
      await connection.createChannel();
      await connection.updateSecret(Buffer.from("refreshed-token"), "extend token lifetime");
      const error = await closed;
      assert.equal(error.code, 320);
      await waitForServerConnectionsToClose(server);
      assert.deepEqual(serverErrors, []);
    } finally {
      await connection.close().catch(() => undefined);
    }
  }, { authenticationProvider, onError: (error) => serverErrors.push(error) });
});

test("closes a connection when the authentication provider refuses a secret update", async () => {
  const serverErrors = [];
  await withServer(async ({ host, port, server }) => {
    const connection = await connect(host, port, "initial-token", "app");
    const closed = waitForConnectionClose(connection);
    try {
      void connection.updateSecret(Buffer.from("rejected-token"), "credential revoked");
      const error = await closed;
      assert.equal(error.code, 530);
      await waitForServerConnectionsToClose(server);
      assert.deepEqual(serverErrors, []);
    } finally {
      await connection.close().catch(() => undefined);
    }
  }, {
    authenticationProvider: {
      authenticate: async ({ username, secret }) => secret === "initial-token" ? { username } : undefined,
      updateSecret: async () => undefined,
    },
    onError: (error) => serverErrors.push(error),
  });
});

test("closes a connection when a refreshed identity loses virtual-host access", async () => {
  const serverErrors = [];
  await withServer(async ({ host, port, server }) => {
    const connection = await connect(host, port, "initial-token", "app");
    const closed = waitForConnectionClose(connection);
    try {
      await connection.createChannel();
      void connection.updateSecret(Buffer.from("refreshed-token"), "virtual-host access changed");
      const error = await closed;
      assert.equal(error.code, 530);
      await waitForServerConnectionsToClose(server);
      assert.deepEqual(serverErrors, []);
    } finally {
      await connection.close().catch(() => undefined);
    }
  }, {
    authenticationProvider: {
      authenticate: async ({ username, secret }) => secret === "initial-token"
        ? { username, permissions: { "/": { configure: "^.*$", write: "^.*$", read: "^.*$" } } }
        : undefined,
      updateSecret: async (user) => ({ ...user, permissions: {} }),
    },
    onError: (error) => serverErrors.push(error),
  });
});

test("validates published user-id against the authenticated username", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port, "publisher-secret", "publisher");
    try {
      const channel = await connection.createChannel();
      channel.on("error", () => undefined);
      const queue = await channel.assertQueue("validated-user-id");
      channel.sendToQueue(queue.queue, Buffer.from("valid"), { userId: "publisher" });
      const valid = await channel.get(queue.queue, { noAck: true });
      assert.ok(valid);
      assert.equal(valid.properties.userId, "publisher");

      channel.sendToQueue(queue.queue, Buffer.from("spoofed"), { userId: "guest" });
      await assert.rejects(channel.checkQueue(queue.queue), (error) => error.code === 406);
    } finally {
      await connection.close();
    }
  }, { users: { guest: "guest", publisher: "publisher-secret" } });
});

test("enforces per-user virtual-host and resource permissions", async () => {
  await withServer(async ({ host, port }) => {
    const admin = await connect(host, port, "admin-secret", "admin");
    const adminChannel = await admin.createChannel();
    await adminChannel.assertQueue("app-readable");
    await adminChannel.assertQueue("secret-readable");
    await admin.close();

    const app = await connect(host, port, "app-secret", "app");
    try {
      const channel = await app.createChannel();
      const queue = await channel.assertQueue("app-allowed");
      channel.sendToQueue(queue.queue, Buffer.from("permitted"));
      const message = await channel.get(queue.queue, { noAck: true });
      assert.ok(message);
      assert.equal(message.content.toString(), "permitted");
      assert.equal((await channel.checkQueue("app-readable")).queue, "app-readable");

      const deniedConfigure = await app.createChannel();
      deniedConfigure.on("error", () => undefined);
      await assert.rejects(
        deniedConfigure.assertQueue("blocked-queue"),
        (error) => error.code === 403,
      );

      const deniedRead = await app.createChannel();
      deniedRead.on("error", () => undefined);
      await assert.rejects(
        deniedRead.get("secret-readable", { noAck: true }),
        (error) => error.code === 403,
      );

      const deniedPublish = await app.createChannel();
      deniedPublish.on("error", () => undefined);
      const publishError = new Promise((resolve) => deniedPublish.once("error", resolve));
      deniedPublish.publish("amq.direct", "route", Buffer.from("denied"));
      const error = await publishError;
      assert.equal(error.code, 403);
    } finally {
      await app.close();
    }

    const deniedVhost = amqplib.connect({
      protocol: "amqp",
      hostname: host,
      port,
      username: "app",
      password: "app-secret",
      vhost: "/restricted",
      heartbeat: 0,
      timeout: 2000,
    });
    await assert.rejects(deniedVhost);
  }, {
    users: { admin: "admin-secret", app: "app-secret" },
    virtualHosts: ["/", "/restricted"],
    permissions: {
      admin: {
        "/": { configure: ".*", write: ".*", read: ".*" },
      },
      app: {
        "/": {
          configure: "^app-allowed$",
          write: "^amq\\.default$",
          read: "^(app-allowed|app-readable)$",
        },
      },
    },
  });
});

test("treats empty permission patterns as matching no resources", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port, "app-secret", "app");
    try {
      const channel = await connection.createChannel();
      channel.on("error", () => undefined);
      await assert.rejects(
        channel.assertQueue("restricted-resource"),
        (error) => error.code === 403,
      );
    } finally {
      await connection.close();
    }
  }, {
    users: { app: "app-secret" },
    permissions: {
      app: {
        "/": { configure: "", write: "", read: "" },
      },
    },
  });
});

test("validates permission patterns when the server is created", () => {
  assert.throws(() => createRabbitMqServer({
    permissions: {
      app: {
        "/": { configure: "[", write: ".*", read: ".*" },
      },
    },
  }), /invalid configure pattern/);
});

test("enforces optional topic permissions on publish and binding routing keys", async () => {
  await withServer(async ({ host, port }) => {
    const admin = await connect(host, port, "admin-secret", "admin");
    try {
      const channel = await admin.createChannel();
      await channel.assertExchange("topic-events", "topic");
      await channel.assertExchange("topic-destination", "direct");
      await channel.assertExchange("topic-open", "topic");
      const queue = await channel.assertQueue("topic-queue");
      await channel.bindQueue(queue.queue, "topic-events", "private.events.*");
      await channel.bindExchange("topic-destination", "topic-events", "private.events.*");
    } finally {
      await admin.close();
    }

    const connection = await connect(host, port, "app-secret", "app");
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("topic-queue");
      await channel.bindQueue(queue.queue, "topic-events", "app.events.created");
      await channel.bindQueue(queue.queue, "topic-events", "app.events./");
      await channel.bindExchange("topic-destination", "topic-events", "app.events.forward");

      channel.publish("topic-events", "app.events.created", Buffer.from("allowed"));
      const message = await channel.get(queue.queue, { noAck: true });
      assert.ok(message);
      assert.equal(message.content.toString(), "allowed");
      channel.publish("topic-events", "app.events./", Buffer.from("expanded vhost"));
      const vhostExpandedMessage = await channel.get(queue.queue, { noAck: true });
      assert.ok(vhostExpandedMessage);
      assert.equal(vhostExpandedMessage.content.toString(), "expanded vhost");

      await channel.unbindQueue(queue.queue, "topic-events", "app.events.created");
      await channel.unbindExchange("topic-destination", "topic-events", "app.events.forward");

      channel.publish("topic-open", "any.routing.key", Buffer.from("topic ACL is optional"));

      const deniedPublish = await connection.createChannel();
      deniedPublish.on("error", () => undefined);
      const deniedPublishError = new Promise((resolve) => deniedPublish.once("error", resolve));
      deniedPublish.publish("topic-events", "private.events.created", Buffer.from("denied"));
      assert.equal((await deniedPublishError).code, 403);

      const deniedSenderSelectedRoute = await connection.createChannel();
      deniedSenderSelectedRoute.on("error", () => undefined);
      const deniedSenderSelectedError = new Promise((resolve) => (
        deniedSenderSelectedRoute.once("error", resolve)
      ));
      deniedSenderSelectedRoute.publish(
        "topic-events",
        "app.events.created",
        Buffer.from("denied sender-selected route"),
        { headers: { BCC: ["private.events.created"] } },
      );
      assert.equal((await deniedSenderSelectedError).code, 403);

      const deniedQueueBinding = await connection.createChannel();
      deniedQueueBinding.on("error", () => undefined);
      await assert.rejects(
        deniedQueueBinding.bindQueue(queue.queue, "topic-events", "private.events.*"),
        (error) => error.code === 403,
      );

      const deniedQueueUnbinding = await connection.createChannel();
      deniedQueueUnbinding.on("error", () => undefined);
      await assert.rejects(
        deniedQueueUnbinding.unbindQueue(queue.queue, "topic-events", "private.events.*"),
        (error) => error.code === 403,
      );

      const deniedExchangeBinding = await connection.createChannel();
      deniedExchangeBinding.on("error", () => undefined);
      await assert.rejects(
        deniedExchangeBinding.bindExchange("topic-destination", "topic-events", "private.events.*"),
        (error) => error.code === 403,
      );

      const deniedExchangeUnbinding = await connection.createChannel();
      deniedExchangeUnbinding.on("error", () => undefined);
      await assert.rejects(
        deniedExchangeUnbinding.unbindExchange("topic-destination", "topic-events", "private.events.*"),
        (error) => error.code === 403,
      );
    } finally {
      await connection.close();
    }
  }, {
    users: { admin: "admin-secret", app: "app-secret" },
    permissions: {
      admin: {
        "/": { configure: ".*", write: ".*", read: ".*" },
      },
      app: {
        "/": {
          configure: "^topic-queue$",
          write: "^(topic-queue|topic-events|topic-destination|topic-open)$",
          read: "^(topic-queue|topic-events|topic-destination)$",
        },
      },
    },
    topicPermissions: {
      app: {
        "/": {
          "topic-events": {
            write: "^{username}\\.events\\.(?:created|{vhost})$",
            read: "^{username}\\.events\\.(?:created|forward|{vhost})$",
          },
        },
      },
    },
  });
});

test("validates topic permission patterns when the server is created", () => {
  assert.throws(() => createRabbitMqServer({
    topicPermissions: {
      app: {
        "/": {
          "topic-events": { write: "[", read: ".*" },
        },
      },
    },
  }), /invalid write pattern/);
});

test("authorizes explicit dead-letter routes for queues with topic ACLs", async () => {
  await withServer(async ({ host, port }) => {
    const admin = await connect(host, port, "admin-secret", "admin");
    try {
      const channel = await admin.createChannel();
      await channel.assertExchange("topic-dlx-exchange", "topic");
      await channel.assertQueue("topic-dlx-existing", {
        arguments: {
          "x-dead-letter-exchange": "topic-dlx-exchange",
          "x-dead-letter-routing-key": "private.events.created",
        },
      });
    } finally {
      await admin.close();
    }

    const connection = await connect(host, port, "app-secret", "app");
    try {
      const allowed = await connection.createChannel();
      await allowed.assertQueue("topic-dlx-allowed", {
        arguments: {
          "x-dead-letter-exchange": "topic-dlx-exchange",
          "x-dead-letter-routing-key": "app.events.created",
        },
      });
      await allowed.assertQueue("topic-dlx-future-allowed", {
        arguments: {
          "x-dead-letter-exchange": "topic-dlx-future",
          "x-dead-letter-routing-key": "app.events.created",
        },
      });
      await allowed.assertQueue("topic-dlx-unrestricted", {
        arguments: { "x-dead-letter-exchange": "topic-dlx-unrestricted" },
      });
      await allowed.assertQueue("topic-dlx-existing", {
        arguments: {
          "x-dead-letter-exchange": "topic-dlx-exchange",
          "x-dead-letter-routing-key": "private.events.created",
        },
      });

      const deniedRoute = await connection.createChannel();
      deniedRoute.on("error", () => undefined);
      await assert.rejects(
        deniedRoute.assertQueue("topic-dlx-denied", {
          arguments: {
            "x-dead-letter-exchange": "topic-dlx-exchange",
            "x-dead-letter-routing-key": "private.events.created",
          },
        }),
        (error) => error.code === 403,
      );

      const missingRoute = await connection.createChannel();
      missingRoute.on("error", () => undefined);
      await assert.rejects(
        missingRoute.assertQueue("topic-dlx-implicit", {
          arguments: { "x-dead-letter-exchange": "topic-dlx-exchange" },
        }),
        (error) => error.code === 403,
      );
    } finally {
      await connection.close();
    }
  }, {
    users: { admin: "admin-secret", app: "app-secret" },
    permissions: {
      admin: {
        "/": { configure: ".*", write: ".*", read: ".*" },
      },
      app: {
        "/": {
          configure: "^topic-dlx-(allowed|future-allowed|unrestricted|existing|denied|implicit)$",
          write: "^(topic-dlx-exchange|topic-dlx-future|topic-dlx-unrestricted)$",
          read: "^topic-dlx-(allowed|future-allowed|unrestricted|existing|denied|implicit)$",
        },
      },
    },
    topicPermissions: {
      app: {
        "/": {
          "topic-dlx-exchange": { write: "^app\\.events\\..+$", read: ".*" },
          "topic-dlx-future": { write: "^app\\.events\\..+$", read: ".*" },
        },
      },
    },
  });
});

test("retains quorum dead letters across a restart until every routed target accepts them", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-quorum-dead-letter-retry-"));
  let server;
  let connection;
  try {
    server = createRabbitMqServer({ port: 0, heartbeat: 0, dataDirectory });
    let address = await server.listen();
    connection = await connect("127.0.0.1", address.port);
    let channel = await connection.createConfirmChannel();
    await channel.assertQueue("at-least-source", {
      durable: true,
      arguments: {
        "x-queue-type": "quorum",
        "x-max-length": 1,
        "x-dead-letter-exchange": "at-least-dlx",
        "x-dead-letter-routing-key": "dead",
        "x-dead-letter-strategy": "at-least-once",
        "x-overflow": "reject-publish",
      },
    });
    const sendWithConfirm = (queue, body) => new Promise((resolve, reject) => {
      channel.sendToQueue(queue, Buffer.from(body), { deliveryMode: 2 }, (error) => (
        error ? reject(error) : resolve()
      ));
    });
    await sendWithConfirm("at-least-source", "keep-until-confirmed");
    const sourceMessage = await channel.get("at-least-source");
    assert.ok(sourceMessage);
    channel.reject(sourceMessage, false);
    await waitForAsyncCondition(async () => {
      const snapshot = await server.broker.persistentSnapshot();
      return snapshot.queues.find((queue) => queue.name === "at-least-source")?.pendingDeadLetters?.length === 1;
    }, "the dead letter was not retained while its exchange was unavailable");

    const retainedSnapshot = await server.broker.persistentSnapshot();
    assert.equal(retainedSnapshot.queues.find((queue) => queue.name === "at-least-source").messages.length, 1);
    await assert.rejects(sendWithConfirm("at-least-source", "wait-for-dead-letter-confirm"), /nack/i);
    await connection.close();
    connection = undefined;
    await server.close();

    server = createRabbitMqServer({ port: 0, heartbeat: 0, dataDirectory });
    address = await server.listen();
    connection = await connect("127.0.0.1", address.port);
    channel = await connection.createConfirmChannel();
    await channel.assertExchange("at-least-dlx", "direct", { durable: true });
    await channel.assertQueue("at-least-target", { durable: true });
    await channel.assertQueue("at-least-blocked", {
      durable: true,
      arguments: { "x-max-length": 0, "x-overflow": "reject-publish" },
    });
    // The broker retries every second. The blocked queue goes first, so that no retry can succeed.
    await channel.bindQueue("at-least-blocked", "at-least-dlx", "dead");
    await channel.bindQueue("at-least-target", "at-least-dlx", "dead");

    await waitForAsyncCondition(async () => {
      const snapshot = await server.broker.persistentSnapshot();
      const source = snapshot.queues.find((queue) => queue.name === "at-least-source");
      const target = snapshot.queues.find((queue) => queue.name === "at-least-target");
      return source?.pendingDeadLetters?.length === 1 && (target?.messages.length ?? 0) >= 2;
    }, "the accepted target did not receive retry attempts while another target rejected them");
    await channel.deleteQueue("at-least-blocked");
    await waitForAsyncCondition(async () => {
      const snapshot = await server.broker.persistentSnapshot();
      return (snapshot.queues.find((queue) => queue.name === "at-least-source")?.pendingDeadLetters?.length ?? 0) === 0;
    }, "the source message was not settled after the remaining target accepted it");

    const accepted = await channel.checkQueue("at-least-target");
    assert.ok(accepted.messageCount >= 2);
    const delivered = await channel.get("at-least-target", { noAck: true });
    assert.ok(delivered);
    assert.equal(delivered.content.toString(), "keep-until-confirmed");
    assert.equal(delivered.properties.headers["x-death"][0].reason, "rejected");
    await connection.close();
    connection = undefined;
  } finally {
    if (connection !== undefined) {
      await connection.close();
    }
    await server?.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("dead-letters rejected messages with rewritten routing and RabbitMQ death headers", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      await channel.assertExchange("failed-messages", "direct");
      const deadQueue = await channel.assertQueue("failed-items");
      await channel.bindQueue(deadQueue.queue, "failed-messages", "rejected-route");
      const sourceQueue = await channel.assertQueue("incoming-items", {
        arguments: {
          "x-dead-letter-exchange": "failed-messages",
          "x-dead-letter-routing-key": "rejected-route",
        },
      });
      channel.sendToQueue(sourceQueue.queue, Buffer.from("reject-me"), {
        deliveryMode: 2,
        expiration: "60000",
      });
      channel.sendToQueue(sourceQueue.queue, Buffer.from("nack-me"), {
        deliveryMode: 2,
      });

      const rejected = await channel.get(sourceQueue.queue, { noAck: false });
      assert.ok(rejected);
      channel.reject(rejected, false);
      const nacked = await channel.get(sourceQueue.queue, { noAck: false });
      assert.ok(nacked);
      channel.nack(nacked, false, false);

      const first = await channel.get(deadQueue.queue, { noAck: true });
      const second = await channel.get(deadQueue.queue, { noAck: true });
      assert.ok(first);
      assert.ok(second);
      assert.deepEqual([first.content.toString(), second.content.toString()].sort(), ["nack-me", "reject-me"]);
      for (const message of [first, second]) {
        assert.equal(message.fields.exchange, "failed-messages");
        assert.equal(message.fields.routingKey, "rejected-route");
        assert.equal(message.properties.expiration, undefined);
        assert.equal(message.properties.headers["x-first-death-queue"], "incoming-items");
        const death = message.properties.headers["x-death"][0];
        assert.equal(death.queue, "incoming-items");
        assert.equal(death.reason, "rejected");
        assert.equal(death.exchange, "");
        assert.deepEqual(death["routing-keys"], ["incoming-items"]);
      }
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("applies target queue TTL and drops dead-letter cycles without rejection", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createConfirmChannel();
      await channel.assertExchange("cycle-to-b", "direct");
      await channel.assertExchange("cycle-to-a", "direct");
      const queueA = await channel.assertQueue("cycle-queue-a", {
        arguments: {
          "x-message-ttl": 40,
          "x-dead-letter-exchange": "cycle-to-b",
          "x-dead-letter-routing-key": "cycle-to-b",
        },
      });
      const queueB = await channel.assertQueue("cycle-queue-b", {
        arguments: {
          "x-message-ttl": 40,
          "x-dead-letter-exchange": "cycle-to-a",
          "x-dead-letter-routing-key": "cycle-to-a",
        },
      });
      await channel.bindQueue(queueB.queue, "cycle-to-b", "cycle-to-b");
      await channel.bindQueue(queueA.queue, "cycle-to-a", "cycle-to-a");
      await new Promise((resolve, reject) => {
        channel.sendToQueue(queueA.queue, Buffer.from("cycle"), { deliveryMode: 2 }, (error) => {
          if (error) reject(error);
          else resolve();
        });
      });

      await pause(240);
      assert.equal((await channel.checkQueue(queueA.queue)).messageCount, 0);
      assert.equal((await channel.checkQueue(queueB.queue)).messageCount, 0);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("continues a dead-letter cycle when a consumer rejects a message", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createConfirmChannel();
      await channel.assertExchange("retry-to-b", "direct");
      await channel.assertExchange("retry-to-a", "direct");
      const queueA = await channel.assertQueue("retry-queue-a", {
        arguments: {
          "x-message-ttl": 100,
          "x-dead-letter-exchange": "retry-to-b",
          "x-dead-letter-routing-key": "retry",
        },
      });
      const queueB = await channel.assertQueue("retry-queue-b", {
        arguments: {
          "x-dead-letter-exchange": "retry-to-a",
          "x-dead-letter-routing-key": "return",
        },
      });
      await channel.bindQueue(queueB.queue, "retry-to-b", "retry");
      await channel.bindQueue(queueA.queue, "retry-to-a", "return");
      await new Promise((resolve, reject) => {
        channel.sendToQueue(queueA.queue, Buffer.from("retry"), { deliveryMode: 2 }, (error) => {
          if (error) reject(error);
          else resolve();
        });
      });

      await pause(160);
      const arrived = await channel.get(queueB.queue, { noAck: false });
      assert.ok(arrived);
      assert.equal(arrived.content.toString(), "retry");
      channel.reject(arrived, false);
      const returned = await channel.get(queueA.queue, { noAck: false });
      assert.ok(returned);
      assert.equal(returned.content.toString(), "retry");
      assert.equal(returned.properties.headers["x-death"][0].queue, "retry-queue-b");
      assert.equal(returned.properties.headers["x-death"][0].reason, "rejected");
      channel.ack(returned);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("expires messages using the shortest queue or per-message TTL per destination", async (t) => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createConfirmChannel();
      await channel.assertExchange("ttl-routing", "direct");
      await channel.assertExchange("ttl-expired", "direct");
      const expiredQueue = await channel.assertQueue("ttl-expired-messages");
      await channel.bindQueue(expiredQueue.queue, "ttl-expired", "expired");
      const fastQueue = await channel.assertQueue("fast-expiry", {
        arguments: {
          "x-message-ttl": 100,
          "x-dead-letter-exchange": "ttl-expired",
          "x-dead-letter-routing-key": "expired",
        },
      });
      const slowQueue = await channel.assertQueue("slow-expiry", {
        arguments: {
          "x-message-ttl": 500,
          "x-dead-letter-exchange": "ttl-expired",
          "x-dead-letter-routing-key": "expired",
        },
      });
      await channel.bindQueue(fastQueue.queue, "ttl-routing", "work");
      await channel.bindQueue(slowQueue.queue, "ttl-routing", "work");
      let now = Date.now();
      t.mock.method(Date, "now", () => now);
      await new Promise((resolve, reject) => {
        channel.publish("ttl-routing", "work", Buffer.from("expires-per-queue"), {
          deliveryMode: 2,
          expiration: "250",
        }, (error) => error ? reject(error) : resolve());
      });

      now += 100;
      assert.equal(await channel.get(fastQueue.queue), false);
      assert.equal((await channel.checkQueue(slowQueue.queue)).messageCount, 1);
      assert.equal((await channel.checkQueue(expiredQueue.queue)).messageCount, 1);
      const firstDeath = await channel.get(expiredQueue.queue, { noAck: true });
      assert.ok(firstDeath);
      assert.equal(firstDeath.properties.headers["x-death"][0].queue, "fast-expiry");
      assert.equal(firstDeath.properties.headers["x-death"][0].reason, "expired");
      assert.equal(firstDeath.properties.headers["x-death"][0]["original-expiration"], "250");

      now += 150;
      assert.equal(await channel.get(slowQueue.queue), false);
      assert.equal((await channel.checkQueue(expiredQueue.queue)).messageCount, 1);
      const secondDeath = await channel.get(expiredQueue.queue, { noAck: true });
      assert.ok(secondDeath);
      assert.equal(secondDeath.properties.headers["x-death"][0].queue, "slow-expiry");
      assert.equal(secondDeath.properties.headers["x-death"][0].reason, "expired");
      assert.equal(secondDeath.properties.expiration, undefined);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("delivers zero-TTL messages immediately to ready consumers", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const readyQueue = await channel.assertQueue("zero-ttl-ready", {
        arguments: { "x-message-ttl": 0 },
      });
      const received = new Promise((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error("Timed out waiting for an immediate zero-TTL delivery")), 2000);
        channel.consume(readyQueue.queue, (message) => {
          if (message !== null) {
            clearTimeout(timer);
            resolve(message);
          }
        }, { noAck: true });
      });
      channel.sendToQueue(readyQueue.queue, Buffer.from("immediate"));
      const delivered = await received;
      assert.equal(delivered.content.toString(), "immediate");

      const idleQueue = await channel.assertQueue("zero-ttl-idle", {
        arguments: { "x-message-ttl": 0 },
      });
      channel.sendToQueue(idleQueue.queue, Buffer.from("expired"));
      assert.equal(await channel.get(idleQueue.queue, { noAck: true }), false);
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("expires unused queues and refreshes leases on redeclare, basic.get, and consumer use", async () => {
  await withServer(async ({ host, port }) => {
    const connection = await connect(host, port);
    try {
      const channel = await connection.createChannel();
      const queue = await channel.assertQueue("queue-lease", {
        arguments: { "x-expires": 120 },
      });
      await pause(75);
      await channel.assertQueue(queue.queue, { arguments: { "x-expires": 120 } });
      await pause(75);
      assert.equal(await channel.get(queue.queue, { noAck: true }), false);
      await pause(75);
      assert.equal((await channel.checkQueue(queue.queue)).consumerCount, 0);
      await pause(150);
      const expiredQueueCheck = await connection.createChannel();
      expiredQueueCheck.on("error", () => undefined);
      await assert.rejects(expiredQueueCheck.checkQueue(queue.queue));
      const activeQueue = await channel.assertQueue("active-queue-lease", {
        arguments: { "x-expires": 100 },
      });
      const consumed = await channel.consume(activeQueue.queue, () => undefined, { noAck: true });
      await pause(150);
      await channel.cancel(consumed.consumerTag);
      await pause(70);
      await channel.checkQueue(activeQueue.queue);
      await pause(150);
      const expiredActiveQueueCheck = await connection.createChannel();
      expiredActiveQueueCheck.on("error", () => undefined);
      await assert.rejects(expiredActiveQueueCheck.checkQueue(activeQueue.queue));
      await channel.close();
    } finally {
      await connection.close();
    }
  });
});

test("recovers durable topology and persistent deliveries across restarts", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-"));
  let server;
  try {
    const startServer = async () => {
      server = createRabbitMqServer({
        port: 0,
        heartbeat: 0,
        dataDirectory,
        onError: (error) => console.error(error),
      });
      const address = await server.listen();
      return { host: "127.0.0.1", port: address.port };
    };

    let address = await startServer();
    let connection = await connect(address.host, address.port);
    let channel = await connection.createConfirmChannel();
    await channel.assertExchange("durable-events", "topic", { durable: true });
    await channel.assertExchange("durable-forwarder", "direct", { durable: true });
    const queue = await channel.assertQueue("durable-jobs", { durable: true });
    await channel.assertQueue("durable-single-active-consumer", {
      durable: true,
      arguments: { "x-single-active-consumer": true },
    });
    await channel.bindExchange("durable-forwarder", "durable-events", "job.*");
    await channel.bindQueue(queue.queue, "durable-forwarder", "job.created");
    const confirm = (routingKey, body, deliveryMode) => new Promise((resolve, reject) => {
      channel.publish("durable-events", routingKey, Buffer.from(body), { deliveryMode }, (error) => {
        if (error) reject(error);
        else resolve();
      });
    });
    await confirm("job.created", "keep", 2);
    await confirm("job.created", "discard", 1);
    await channel.close();
    await connection.close();
    await server.close();

    address = await startServer();
    connection = await connect(address.host, address.port);
    channel = await connection.createConfirmChannel();
    await channel.checkExchange("durable-events");
    const recoveredQueue = await channel.checkQueue("durable-jobs");
    assert.equal(recoveredQueue.messageCount, 1);
    const recoveredSingleActiveQueue = await channel.assertQueue("durable-single-active-consumer", {
      durable: true,
      arguments: { "x-single-active-consumer": true },
    });
    const publisher = await connection.createChannel();
    const firstConsumer = await connection.createChannel();
    const secondConsumer = await connection.createChannel();
    const firstConsumerMessages = [];
    const secondConsumerMessages = [];
    await firstConsumer.consume(recoveredSingleActiveQueue.queue, (message) => {
      if (message !== null) firstConsumerMessages.push(message);
    }, { noAck: true });
    await secondConsumer.consume(recoveredSingleActiveQueue.queue, (message) => {
      if (message !== null) secondConsumerMessages.push(message);
    }, { noAck: true });
    for (let index = 0; index < 4; index += 1) {
      publisher.sendToQueue(recoveredSingleActiveQueue.queue, Buffer.from("recovered-sac-" + index));
    }
    await waitForCondition(
      () => firstConsumerMessages.length + secondConsumerMessages.length === 4,
      "Timed out waiting for recovered single active consumer deliveries",
    );
    assert.ok(
      firstConsumerMessages.length === 4 || secondConsumerMessages.length === 4,
      "recovered queue delivered to more than one active consumer",
    );
    await Promise.all([publisher.close(), firstConsumer.close(), secondConsumer.close()]);
    const restartedPublish = new Promise((resolve, reject) => {
      channel.publish("durable-events", "job.created", Buffer.from("after-restart"), { deliveryMode: 2 }, (error) => {
        if (error) reject(error);
        else resolve();
      });
    });
    await restartedPublish;
    assert.equal((await channel.checkQueue(recoveredQueue.queue)).messageCount, 2);
    const firstDelivery = await channel.get(recoveredQueue.queue, { noAck: false });
    assert.ok(firstDelivery);
    assert.equal(firstDelivery.content.toString(), "keep");
    assert.equal(firstDelivery.fields.redelivered, false);
    const routedAfterRestart = await channel.get(recoveredQueue.queue, { noAck: false });
    assert.ok(routedAfterRestart);
    assert.equal(routedAfterRestart.content.toString(), "after-restart");
    channel.ack(routedAfterRestart);
    await channel.close();
    await connection.close();
    await server.close();

    address = await startServer();
    connection = await connect(address.host, address.port);
    channel = await connection.createChannel();
    const redeliveredQueue = await channel.checkQueue("durable-jobs");
    assert.equal(redeliveredQueue.messageCount, 1);
    const redelivered = await channel.get(redeliveredQueue.queue, { noAck: false });
    assert.ok(redelivered);
    assert.equal(redelivered.content.toString(), "keep");
    assert.equal(redelivered.fields.redelivered, true);
    channel.ack(redelivered);
    await channel.close();
    await connection.close();
    await server.close();

    address = await startServer();
    connection = await connect(address.host, address.port);
    channel = await connection.createChannel();
    assert.equal((await channel.checkQueue("durable-jobs")).messageCount, 0);
    await channel.close();
    await connection.close();
    await server.close();
  } finally {
    await server?.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("recovers each virtual host from its own journal", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-vhost-journal-"));
  let server;
  try {
    const startServer = async () => {
      server = createRabbitMqServer({
        port: 0,
        heartbeat: 0,
        dataDirectory,
        virtualHosts: ["/", "/secondary"],
      });
      const address = await server.listen();
      return { host: "127.0.0.1", port: address.port };
    };

    let address = await startServer();
    const primary = await connect(address.host, address.port);
    const secondary = await connect(address.host, address.port, "guest", "guest", "/secondary");
    const primaryChannel = await primary.createConfirmChannel();
    const secondaryChannel = await secondary.createConfirmChannel();
    for (const [channel, exchangeType] of [
      [primaryChannel, "direct"],
      [secondaryChannel, "topic"],
    ]) {
      await channel.assertExchange("vhost-journal-events", exchangeType, { durable: true });
      const queue = await channel.assertQueue("vhost-journal-queue", { durable: true });
      await channel.bindQueue(queue.queue, "vhost-journal-events", "route");
      await new Promise((resolve, reject) => {
        channel.publish("vhost-journal-events", "route", Buffer.from(exchangeType), {
          deliveryMode: 2,
        }, (error) => error ? reject(error) : resolve());
      });
    }
    await Promise.all([primaryChannel.close(), secondaryChannel.close()]);
    await Promise.all([primary.close(), secondary.close()]);
    await server.close();

    address = await startServer();
    const recoveredPrimary = await connect(address.host, address.port);
    const recoveredSecondary = await connect(address.host, address.port, "guest", "guest", "/secondary");
    try {
      const recoveredPrimaryChannel = await recoveredPrimary.createChannel();
      const recoveredSecondaryChannel = await recoveredSecondary.createChannel();
      await recoveredPrimaryChannel.checkExchange("vhost-journal-events");
      await recoveredSecondaryChannel.checkExchange("vhost-journal-events");
      assert.equal((await recoveredPrimaryChannel.checkQueue("vhost-journal-queue")).messageCount, 1);
      assert.equal((await recoveredSecondaryChannel.checkQueue("vhost-journal-queue")).messageCount, 1);
      const primaryMessage = await recoveredPrimaryChannel.get("vhost-journal-queue", { noAck: true });
      const secondaryMessage = await recoveredSecondaryChannel.get("vhost-journal-queue", { noAck: true });
      assert.ok(primaryMessage);
      assert.ok(secondaryMessage);
      assert.equal(primaryMessage.content.toString(), "direct");
      assert.equal(secondaryMessage.content.toString(), "topic");
      await Promise.all([recoveredPrimaryChannel.close(), recoveredSecondaryChannel.close()]);
    } finally {
      await Promise.all([recoveredPrimary.close(), recoveredSecondary.close()]);
      await server.close();
    }
  } finally {
    await server?.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("retries startup after a later virtual-host journal fails to open", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-vhost-startup-retry-"));
  const virtualHostDirectory = join(
    dataDirectory,
    "vhosts",
    createHash("sha256").update("/secondary", "utf8").digest("hex"),
  );
  mkdirSync(join(dataDirectory, "vhosts"), { recursive: true });
  writeFileSync(virtualHostDirectory, "temporary file blocking the vhost directory");
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    dataDirectory,
    virtualHosts: ["/", "/secondary"],
  });

  try {
    await assert.rejects(server.listen(), /(EEXIST|ENOTDIR)/);
    assert.equal(existsSync(join(dataDirectory, "rabbitmq-typescript.lock")), false);

    rmSync(virtualHostDirectory);
    const address = await server.listen();
    assert.equal(typeof address.port, "number");
    assert.ok(address.port > 0);
  } finally {
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("removes a durable auto-delete exchange when restart removes its transient binding", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-auto-delete-exchange-"));
  let server;
  try {
    const startServer = async () => {
      server = createRabbitMqServer({
        port: 0,
        heartbeat: 0,
        dataDirectory,
        allowTransientNonExclusiveQueues: true,
      });
      const address = await server.listen();
      return { host: "127.0.0.1", port: address.port };
    };

    let address = await startServer();
    let connection = await connect(address.host, address.port);
    let channel = await connection.createChannel();
    const queue = await channel.assertQueue("transient-auto-delete-binding", { durable: false });
    await channel.assertExchange("durable-auto-delete-exchange", "direct", {
      durable: true,
      autoDelete: true,
    });
    await channel.bindQueue(queue.queue, "durable-auto-delete-exchange", "key");
    await connection.close();
    await server.close();

    address = await startServer();
    connection = await connect(address.host, address.port);
    channel = await connection.createChannel();
    channel.on("error", () => undefined);
    await assert.rejects(
      channel.checkExchange("durable-auto-delete-exchange"),
      (error) => error.code === 404,
    );
    await connection.close();
    await server.close();
  } finally {
    await server?.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("preserves durable queue expiry deadlines across broker restarts", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-queue-expiry-"));
  let server;
  try {
    const startServer = async () => {
      server = createRabbitMqServer({ port: 0, heartbeat: 0, dataDirectory });
      const address = await server.listen();
      return { host: "127.0.0.1", port: address.port };
    };

    let address = await startServer();
    let connection = await connect(address.host, address.port);
    let channel = await connection.createChannel();
    await channel.assertQueue("durable-queue-lease", {
      durable: true,
      arguments: { "x-expires": 250 },
    });
    await channel.close();
    await connection.close();
    await server.close();

    await pause(150);
    address = await startServer();
    await pause(150);
    connection = await connect(address.host, address.port);
    channel = await connection.createChannel();
    channel.on("error", () => undefined);
    await assert.rejects(channel.checkQueue("durable-queue-lease"));
    await connection.close();
    await server.close();
  } finally {
    await server?.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("recovers a confirmed persistent publish after abrupt process termination", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-crash-recovery-"));
  const childSource = `
    import amqplib from 'amqplib';
    import { createRabbitMqServer } from './dist/index.js';
    const server = createRabbitMqServer({ host: '127.0.0.1', port: 0, heartbeat: 0, dataDirectory: ${JSON.stringify(dataDirectory)} });
    const address = await server.listen();
    const connection = await amqplib.connect({ hostname: '127.0.0.1', port: address.port, heartbeat: 0 });
    const channel = await connection.createConfirmChannel();
    await channel.assertExchange('crash-source', 'topic', { durable: true });
    await channel.assertExchange('crash-forwarder', 'direct', { durable: true });
    await channel.assertQueue('crash-recovery', { durable: true });
    await channel.assertQueue('crash-priority', { durable: true, arguments: { 'x-max-priority': 4 } });
    await channel.assertQueue('crash-limited', { durable: true, arguments: { 'x-max-length': 2 } });
    await channel.assertQueue('crash-quorum', { durable: true, arguments: { 'x-queue-type': 'quorum', 'x-delivery-limit': 1 } });
    await channel.bindExchange('crash-forwarder', 'crash-source', 'crash.*');
    await channel.bindQueue('crash-recovery', 'crash-forwarder', 'crash.event');
    await new Promise((resolve, reject) => channel.publish('crash-source', 'crash.event', Buffer.from('survived'), { deliveryMode: 2 }, error => error ? reject(error) : resolve()));
    for (const [body, priority] of [['low', 1], ['high', 4], ['middle', 2]]) {
      await new Promise((resolve, reject) => channel.sendToQueue('crash-priority', Buffer.from(body), { deliveryMode: 2, priority }, error => error ? reject(error) : resolve()));
    }
    for (const body of ['old', 'middle', 'new']) {
      await new Promise((resolve, reject) => channel.sendToQueue('crash-limited', Buffer.from(body), { deliveryMode: 2 }, error => error ? reject(error) : resolve()));
    }
    await new Promise((resolve, reject) => channel.sendToQueue('crash-quorum', Buffer.from('recovered poison'), {}, error => error ? reject(error) : resolve()));
    const unacknowledgedQuorumMessage = await channel.get('crash-quorum');
    if (!unacknowledgedQuorumMessage) throw new Error('The quorum message was not delivered before termination');
    process.stdout.write('READY\\n');
    await new Promise(() => {});
  `;
  const child = spawn(process.execPath, ["--input-type=module", "-e", childSource], {
    cwd: process.cwd(),
    stdio: ["ignore", "pipe", "pipe"],
  });
  let childOutput = "";
  let server;
  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("Timed out waiting for the confirmed child publish. " + childOutput)), 5000);
      child.stdout.on("data", (chunk) => {
        childOutput += chunk.toString();
        if (childOutput.includes("READY")) {
          clearTimeout(timer);
          resolve();
        }
      });
      child.stderr.on("data", (chunk) => { childOutput += chunk.toString(); });
      child.once("error", (error) => {
        clearTimeout(timer);
        reject(error);
      });
      child.once("exit", (code, signal) => {
        if (code !== null || signal !== "SIGKILL") {
          clearTimeout(timer);
          reject(new Error("Child broker exited before the forced termination. " + childOutput));
        }
      });
    });
    child.kill("SIGKILL");
    const [, signal] = await once(child, "exit");
    assert.equal(signal, "SIGKILL");

    server = createRabbitMqServer({ port: 0, heartbeat: 0, dataDirectory });
    const address = await server.listen();
    const connection = await connect("127.0.0.1", address.port);
    const channel = await connection.createConfirmChannel();
    assert.equal((await channel.checkQueue("crash-recovery")).messageCount, 1);
    assert.equal((await channel.checkQueue("crash-priority")).messageCount, 3);
    const prioritized = [];
    for (let index = 0; index < 3; index += 1) {
      const message = await channel.get("crash-priority", { noAck: true });
      assert.ok(message);
      prioritized.push(message.content.toString());
    }
    assert.deepEqual(prioritized, ["high", "middle", "low"]);
    assert.equal((await channel.checkQueue("crash-limited")).messageCount, 2);
    const limited = [
      await channel.get("crash-limited", { noAck: true }),
      await channel.get("crash-limited", { noAck: true }),
    ];
    assert.deepEqual(limited.map((message) => message.content.toString()), ["middle", "new"]);
    assert.equal((await channel.checkQueue("crash-quorum")).messageCount, 1);
    const recoveredQuorumMessage = await channel.get("crash-quorum");
    assert.ok(recoveredQuorumMessage);
    assert.equal(recoveredQuorumMessage.content.toString(), "recovered poison");
    assert.equal(recoveredQuorumMessage.properties.headers["x-acquired-count"], 2);
    assert.equal(recoveredQuorumMessage.properties.headers["x-delivery-count"], 1);
    channel.reject(recoveredQuorumMessage, true);
    assert.equal((await channel.checkQueue("crash-quorum")).messageCount, 0);
    await new Promise((resolve, reject) => channel.publish('crash-source', 'crash.event', Buffer.from('after-crash'), { deliveryMode: 2 }, error => error ? reject(error) : resolve()));
    assert.equal((await channel.checkQueue("crash-recovery")).messageCount, 2);
    const message = await channel.get("crash-recovery", { noAck: true });
    assert.ok(message);
    assert.equal(message.content.toString(), "survived");
    const routedAfterCrash = await channel.get("crash-recovery", { noAck: true });
    assert.ok(routedAfterCrash);
    assert.equal(routedAfterCrash.content.toString(), "after-crash");
    await connection.close();
    await server.close();
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill("SIGKILL");
      await once(child, "exit");
    }
    await server?.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("recovers dead-letter settlement and routing as one journal transaction", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-dead-letter-crash-"));
  const childSource = `
    import amqplib from 'amqplib';
    import { createRabbitMqServer } from './dist/index.js';
    const server = createRabbitMqServer({ host: '127.0.0.1', port: 0, heartbeat: 0, dataDirectory: ${JSON.stringify(dataDirectory)} });
    const address = await server.listen();
    const connection = await amqplib.connect({ hostname: '127.0.0.1', port: address.port, heartbeat: 0 });
    const channel = await connection.createConfirmChannel();
    await channel.assertExchange('failed-exchange', 'direct', { durable: true });
    await channel.assertQueue('failed-messages', { durable: true });
    await channel.bindQueue('failed-messages', 'failed-exchange', 'failed');
    await channel.assertQueue('incoming-messages', { durable: true, arguments: {
      'x-dead-letter-exchange': 'failed-exchange',
      'x-dead-letter-routing-key': 'failed',
    }});
    await new Promise((resolve, reject) => channel.sendToQueue('incoming-messages', Buffer.from('durable-dead-letter'), { deliveryMode: 2 }, error => error ? reject(error) : resolve()));
    const message = await channel.get('incoming-messages', { noAck: false });
    channel.reject(message, false);
    await channel.close();
    process.stdout.write('READY\\n');
    await new Promise(() => {});
  `;
  const child = spawn(process.execPath, ["--input-type=module", "-e", childSource], {
    cwd: process.cwd(),
    stdio: ["ignore", "pipe", "pipe"],
  });
  let childOutput = "";
  let server;
  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("Timed out waiting for the dead-letter child publish. " + childOutput)), 5000);
      child.stdout.on("data", (chunk) => {
        childOutput += chunk.toString();
        if (childOutput.includes("READY")) {
          clearTimeout(timer);
          resolve();
        }
      });
      child.stderr.on("data", (chunk) => { childOutput += chunk.toString(); });
      child.once("error", (error) => {
        clearTimeout(timer);
        reject(error);
      });
      child.once("exit", (code, signal) => {
        if (code !== null || signal !== "SIGKILL") {
          clearTimeout(timer);
          reject(new Error("Child broker exited before the forced termination. " + childOutput));
        }
      });
    });
    child.kill("SIGKILL");
    const [, signal] = await once(child, "exit");
    assert.equal(signal, "SIGKILL");

    server = createRabbitMqServer({ port: 0, heartbeat: 0, dataDirectory });
    const address = await server.listen();
    const connection = await connect("127.0.0.1", address.port);
    const channel = await connection.createChannel();
    assert.equal((await channel.checkQueue("incoming-messages")).messageCount, 0);
    assert.equal((await channel.checkQueue("failed-messages")).messageCount, 1);
    const deadLetter = await channel.get("failed-messages", { noAck: true });
    assert.ok(deadLetter);
    assert.equal(deadLetter.content.toString(), "durable-dead-letter");
    assert.equal(deadLetter.fields.exchange, "failed-exchange");
    assert.equal(deadLetter.properties.headers["x-death"][0].reason, "rejected");
    await connection.close();
    await server.close();
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill("SIGKILL");
      await once(child, "exit");
    }
    await server?.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});
