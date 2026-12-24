import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createConnection } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
  AMQP10_AMQP_HEADER,
  AMQP10_FRAME_TYPE_AMQP,
  AMQP10_FRAME_TYPE_SASL,
  AMQP10_SASL_HEADER,
  Amqp10FrameDecoder,
  createRabbitMqServer,
  decodeAmqp10Performative,
  decodeAmqp10Message,
  encodeAmqp10Frame,
  encodeAmqp10Message,
  encodeAmqp10Performative,
  encodeAmqp10ProtocolHeader,
} from "../dist/index.js";

function createFrameReader(socket) {
  const iterator = socket[Symbol.asyncIterator]();
  const decoder = new Amqp10FrameDecoder({ maxFrameSize: 131_072 });
  const frames = [];
  let pending = Buffer.alloc(0);

  async function readChunk() {
    const next = await iterator.next();
    if (next.done) throw new Error("AMQP 1.0 peer closed the socket");
    pending = pending.byteLength === 0
      ? Buffer.from(next.value)
      : Buffer.concat([pending, Buffer.from(next.value)]);
  }

  return {
    async readExactly(size) {
      while (pending.byteLength < size) await readChunk();
      const value = Buffer.from(pending.subarray(0, size));
      pending = Buffer.from(pending.subarray(size));
      return value;
    },
    async readFrame() {
      while (frames.length === 0) {
        if (pending.byteLength > 0) {
          const bytes = pending;
          pending = Buffer.alloc(0);
          frames.push(...decoder.push(bytes));
          if (frames.length > 0) break;
        }
        await readChunk();
      }
      return frames.shift();
    },
  };
}

async function readFrameWithTimeout(reader, timeoutMs) {
  let timer;
  try {
    return await Promise.race([
      reader.readFrame(),
      new Promise((_, reject) => {
        timer = setTimeout(() => reject(new Error("AMQP 1.0 frame timed out")), timeoutMs);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

async function withServer(run, options = {}) {
  const server = createRabbitMqServer({ port: 0, heartbeat: 0, ...options });
  const address = await server.listen();
  const socket = createConnection({ host: "127.0.0.1", port: address.port });
  const sockets = new Set([socket]);
  const connected = once(socket, "connect");
  const reader = createFrameReader(socket);
  const connectClient = async () => {
    const clientSocket = createConnection({ host: "127.0.0.1", port: address.port });
    sockets.add(clientSocket);
    const clientReader = createFrameReader(clientSocket);
    await once(clientSocket, "connect");
    return { socket: clientSocket, reader: clientReader };
  };
  try {
    await connected;
    await run({ server, socket, reader, connectClient });
  } finally {
    for (const clientSocket of sockets) clientSocket.destroy();
    await server.close();
  }
}

async function withStreamServer(run) {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-amqp10-stream-"));
  try {
    await withServer(run, { dataDirectory });
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
}

async function startSasl(socket, reader, mechanism = "PLAIN", response = Buffer.from("\0guest\0guest")) {
  socket.write(encodeAmqp10ProtocolHeader(AMQP10_SASL_HEADER));
  assert.deepEqual(await reader.readExactly(8), encodeAmqp10ProtocolHeader(AMQP10_SASL_HEADER));
  const mechanismsFrame = await reader.readFrame();
  assert.equal(mechanismsFrame.type, AMQP10_FRAME_TYPE_SASL);
  assert.equal(mechanismsFrame.channel, 0);
  const mechanisms = decodeAmqp10Performative(mechanismsFrame.payload);
  assert.equal(mechanisms.name, "sasl-mechanisms");
  socket.write(encodeAmqp10Frame({
    type: AMQP10_FRAME_TYPE_SASL,
    channel: 0,
    payload: encodeAmqp10Performative("sasl-init", [
      { type: "symbol", value: mechanism },
      ...(response === null ? [] : [{ type: "binary", value: response }]),
    ]),
  }));
  const outcomeFrame = await reader.readFrame();
  assert.equal(outcomeFrame.type, AMQP10_FRAME_TYPE_SASL);
  const outcome = decodeAmqp10Performative(outcomeFrame.payload);
  assert.equal(outcome.name, "sasl-outcome");
  return { mechanisms, outcome };
}

async function openConnection(
  socket,
  reader,
  hostname = "/",
  maxFrameSize = 131_072,
  idleTimeoutMs,
  { containerId = "typescript-client", soleConnection = false, policy } = {},
) {
  socket.write(encodeAmqp10ProtocolHeader(AMQP10_AMQP_HEADER));
  assert.deepEqual(await reader.readExactly(8), encodeAmqp10ProtocolHeader(AMQP10_AMQP_HEADER));
  const fields = [
    { type: "string", value: containerId },
    { type: "string", value: hostname },
    { type: "uint", value: maxFrameSize },
    { type: "ushort", value: 32 },
    ...(idleTimeoutMs === undefined ? [] : [{ type: "uint", value: idleTimeoutMs }]),
  ];
  if (soleConnection || policy !== undefined) {
    while (fields.length < 8) fields.push({ type: "null" });
    fields.push(soleConnection
      ? {
        type: "array",
        elementType: "symbol",
        value: [{ type: "symbol", value: "sole-connection-for-container" }],
      }
      : { type: "null" });
    fields.push(policy === undefined
      ? { type: "null" }
      : {
        type: "map",
        value: [[
          { type: "symbol", value: "sole-connection-enforcement-policy" },
          { type: "uint", value: policy === "close-existing" ? 1 : 0 },
        ]],
      });
  }
  socket.write(encodeAmqp10Frame({
    type: AMQP10_FRAME_TYPE_AMQP,
    channel: 0,
    payload: encodeAmqp10Performative("open", fields),
  }));
  const frame = await reader.readFrame();
  assert.equal(frame.type, AMQP10_FRAME_TYPE_AMQP);
  assert.equal(frame.channel, 0);
  return decodeAmqp10Performative(frame.payload);
}

async function beginSession(socket, reader, channel = 1, outgoingWindow = 32, incomingWindow = 32) {
  socket.write(encodeAmqp10Frame({
    type: AMQP10_FRAME_TYPE_AMQP,
    channel,
    payload: encodeAmqp10Performative("begin", [
      { type: "null" },
      { type: "uint", value: 0 },
      { type: "uint", value: incomingWindow },
      { type: "uint", value: outgoingWindow },
      { type: "uint", value: 32 },
    ]),
  }));
  const frame = await reader.readFrame();
  return { frame, performative: decodeAmqp10Performative(frame.payload) };
}

function terminus(descriptor, address, filters, durable = 0) {
  const fields = [
    { type: "string", value: address },
    { type: "ubyte", value: durable },
    { type: "null" },
    { type: "null" },
    { type: "boolean", value: false },
  ];
  if (descriptor === 0x28) {
    fields.push(
      { type: "null" },
      { type: "null" },
      filters ?? { type: "null" },
    );
  }
  return {
    type: "described",
    descriptor: { type: "ulong", value: BigInt(descriptor) },
    value: { type: "list", value: fields },
  };
}

function dynamicTerminus(descriptor, capability = "temporary-queue") {
  const fields = [
    { type: "null" },
    { type: "ubyte", value: 0 },
    { type: "symbol", value: "link-detach" },
    { type: "uint", value: 0 },
    { type: "boolean", value: true },
    { type: "null" },
  ];
  if (descriptor === 0x28) {
    fields.push(
      { type: "symbol", value: "move" },
      { type: "null" },
      { type: "null" },
      { type: "null" },
    );
  }
  fields.push({
    type: "array",
    elementType: "symbol",
    value: [{ type: "symbol", value: capability }],
  });
  return {
    type: "described",
    descriptor: { type: "ulong", value: BigInt(descriptor) },
    value: { type: "list", value: fields },
  };
}

async function attachLink(socket, reader, {
  channel = 1,
  name,
  handle,
  role,
  source = null,
  target = null,
  senderSettleMode = 0,
  receiverSettleMode = 0,
  properties = { type: "map", value: [] },
}) {
  const fields = [
    { type: "string", value: name },
    { type: "uint", value: handle },
    { type: "boolean", value: role },
    { type: "ubyte", value: senderSettleMode },
    { type: "ubyte", value: receiverSettleMode },
    source ?? { type: "null" },
    target ?? { type: "null" },
    { type: "map", value: [] },
    { type: "boolean", value: false },
    ...(role ? [{ type: "uint", value: 0 }] : [{ type: "null" }]),
  ];
  while (fields.length < 13) fields.push({ type: "null" });
  fields.push(properties);
  socket.write(encodeAmqp10Frame({
    type: AMQP10_FRAME_TYPE_AMQP,
    channel,
    payload: encodeAmqp10Performative("attach", fields),
  }));
  const frame = await reader.readFrame();
  return { frame, performative: decodeAmqp10Performative(frame.payload) };
}

/** Attaches a link the broker refuses: an attach without a terminus, then a closing detach. */
async function attachRefusedLink(socket, reader, options) {
  const { performative: attach } = await attachLink(socket, reader, options);
  assert.equal(attach.name, "attach");
  assert.equal(attach.fields[0]?.value, options.name);
  assert.equal(attach.fields[1]?.value, options.handle);
  assert.equal(attach.fields[2]?.value, !options.role);
  assert.equal(attach.fields[5]?.type, "null");
  assert.equal(attach.fields[6]?.type, "null");
  const frame = await reader.readFrame();
  return { frame, performative: decodeAmqp10Performative(frame.payload) };
}

function amqp10Message(body, { contentType, subject } = {}) {
  const sections = [];
  if (contentType !== undefined || subject !== undefined) {
    const properties = Array.from({ length: 7 }, () => ({ type: "null" }));
    if (subject !== undefined) properties[3] = { type: "string", value: subject };
    if (contentType !== undefined) properties[6] = { type: "symbol", value: contentType };
    sections.push(["properties", {
      type: "list",
      value: properties,
    }]);
  }
  sections.push(["data", { type: "binary", value: body }]);
  return encodeAmqp10Message(sections);
}

function amqp10ManagementRequest({ id, target, method, body = { type: "null" } }) {
  return encodeAmqp10Message([
    ["properties", {
      type: "list",
      value: [
        { type: "string", value: id },
        { type: "null" },
        { type: "string", value: target },
        { type: "string", value: method },
        { type: "string", value: "$me" },
      ],
    }],
    ["value", body],
  ]);
}

function amqp10ManagementMap(entries = []) {
  return {
    type: "map",
    value: entries.map(([key, value]) => [{ type: "string", value: key }, value]),
  };
}

function outcomeName(value) {
  if (value?.type !== "described" || value.descriptor?.type !== "ulong") return undefined;
  return new Map([[0x24n, "accepted"], [0x25n, "rejected"], [0x26n, "released"]]).get(value.descriptor.value);
}

test("shares the AMQP listener and negotiates AMQP 1.0 SASL PLAIN and connection open", async () => {
  await withServer(async ({ server, socket, reader }) => {
    const { mechanisms, outcome } = await startSasl(socket, reader);
    assert.deepEqual(mechanisms.fields[0]?.value, [
      { type: "symbol", value: "PLAIN" },
      { type: "symbol", value: "ANONYMOUS" },
    ]);
    assert.deepEqual(outcome.fields, [{ type: "ubyte", value: 0 }]);

    const open = await openConnection(socket, reader);
    assert.equal(open.name, "open");
    assert.equal(open.fields[0]?.type, "string");
    assert.equal(open.fields[2]?.type, "uint");
    assert.equal(open.fields[3]?.type, "ushort");
    assert.ok(open.fields[7]?.value.some((capability) => capability.value === "LINK_PAIR_V1_0"));
    const properties = new Map(open.fields[9]?.value.map(([key, value]) => [key.value, value.value]));
    assert.equal(properties.get("version"), "4.4.2");
    assert.equal(properties.get("node"), "rabbit@localhost");
    assert.equal(server.getBroker("/").hasQueue("amqp10-handshake-check"), false);

    const { frame: beginFrame, performative: begin } = await beginSession(socket, reader);
    assert.equal(beginFrame.channel, 1);
    assert.equal(begin.name, "begin");
    assert.deepEqual(begin.fields.slice(0, 4), [
      { type: "ushort", value: 1 },
      { type: "uint", value: 0 },
      { type: "uint", value: 2_048 },
      { type: "uint", value: 2_048 },
    ]);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("end", []),
    }));
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "end");

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 0,
      payload: encodeAmqp10Performative("close", []),
    }));
    const close = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(close.name, "close");
    await once(socket, "close");
  });
});

test("runs AMQP 1.0 sessions on channel 0 next to connection frames", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await server.broker.declareQueue("channel-zero", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    });
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    const { frame, performative } = await beginSession(socket, reader, 0);
    assert.equal(frame.channel, 0);
    assert.equal(performative.name, "begin");
    assert.deepEqual(performative.fields[0], { type: "ushort", value: 0 });
    const { performative: attach } = await attachLink(socket, reader, {
      channel: 0,
      name: "channel-zero-sender",
      handle: 0,
      role: false,
      target: terminus(0x29, "/queues/channel-zero"),
    });
    assert.equal(attach.name, "attach");
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "flow");
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 0,
      payload: encodeAmqp10Performative("close", []),
    }));
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "close");
    await once(socket, "close");
  });
});

test("keeps an AMQP 1.0 session usable after refusing one of its links", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await server.broker.declareQueue("after-refusal", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    });
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    const { performative: refusal } = await attachRefusedLink(socket, reader, {
      name: "missing-queue",
      handle: 0,
      role: true,
      source: terminus(0x28, "/queues/does-not-exist"),
    });
    assert.equal(refusal.name, "detach");
    assert.equal(refusal.fields[2]?.value.value[0]?.value, "amqp:not-found");
    // The peer still grants credit and confirms the detach. Neither is answered.
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 0 },
        { type: "uint", value: 0 },
        { type: "uint", value: 10 },
      ]),
    }));
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("detach", [
        { type: "uint", value: 0 },
        { type: "boolean", value: true },
      ]),
    }));
    const { performative: attach } = await attachLink(socket, reader, {
      name: "existing-queue",
      handle: 0,
      role: false,
      target: terminus(0x29, "/queues/after-refusal"),
    });
    assert.equal(attach.name, "attach");
    assert.equal(attach.fields[0]?.value, "existing-queue");
    assert.notEqual(attach.fields[6]?.type, "null");
  });
});

test("advertises sole-connection support and refuses a live duplicate container ID", async () => {
  await withServer(async ({ socket, reader, connectClient }) => {
    await startSasl(socket, reader);
    const firstOpen = await openConnection(socket, reader, "/", 131_072, undefined, {
      containerId: "unique-service",
      soleConnection: true,
    });
    assert.equal(firstOpen.name, "open");
    assert.deepEqual(firstOpen.fields[7]?.value, [
      { type: "symbol", value: "LINK_PAIR_V1_0" },
      { type: "symbol", value: "sole-connection-for-container" },
    ]);
    assert.deepEqual(firstOpen.fields[9]?.value.at(-1), [
      { type: "symbol", value: "sole-connection-detection-policy" },
      { type: "uint", value: 1 },
    ]);

    const second = await connectClient();
    await startSasl(second.socket, second.reader);
    const refusedOpen = await openConnection(second.socket, second.reader, "/", 131_072, undefined, {
      containerId: "unique-service",
      soleConnection: true,
    });
    assert.equal(refusedOpen.name, "open");
    assert.deepEqual(refusedOpen.fields[9]?.value.at(-1), [
      { type: "symbol", value: "amqp:connection-establishment-failed" },
      { type: "boolean", value: true },
    ]);
    const close = decodeAmqp10Performative((await second.reader.readFrame()).payload);
    assert.equal(close.name, "close");
    const errorFields = close.fields[0]?.value.value;
    assert.equal(errorFields?.[0]?.value, "amqp:invalid-field");
    assert.deepEqual(errorFields?.[2]?.value, [[
      { type: "symbol", value: "invalid-field" },
      { type: "symbol", value: "container-id" },
    ]]);
    await assert.rejects(readFrameWithTimeout(reader, 100), /AMQP 1\.0 frame timed out/);
  });
});

test("closes the existing same-user connection for the close-existing policy", async () => {
  await withServer(async ({ socket, reader, connectClient }) => {
    await startSasl(socket, reader);
    assert.equal((await openConnection(socket, reader, "/", 131_072, undefined, {
      containerId: "replaceable-service",
      soleConnection: true,
    })).name, "open");

    const second = await connectClient();
    await startSasl(second.socket, second.reader);
    const accepted = await openConnection(second.socket, second.reader, "/", 131_072, undefined, {
      containerId: "replaceable-service",
      soleConnection: true,
      policy: "close-existing",
    });
    assert.equal(accepted.name, "open");

    const displaced = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(displaced.name, "close");
    const errorFields = displaced.fields[0]?.value.value;
    assert.equal(errorFields?.[0]?.value, "amqp:resource-locked");
    assert.deepEqual(errorFields?.[2]?.value, [[
      { type: "symbol", value: "sole-connection-enforcement" },
      { type: "boolean", value: true },
    ]]);
  });
});

test("scopes sole AMQP 1.0 connections by virtual host and authenticated user", async () => {
  await withServer(async ({ socket, reader, connectClient }) => {
    await startSasl(socket, reader);
    const first = await openConnection(socket, reader, "/", 131_072, undefined, {
      containerId: "scoped-service",
      soleConnection: true,
    });
    assert.equal(first.name, "open");

    const second = await connectClient();
    await startSasl(second.socket, second.reader);
    const separateVhost = await openConnection(second.socket, second.reader, "vhost:team", 131_072, undefined, {
      containerId: "scoped-service",
      soleConnection: true,
    });
    assert.equal(separateVhost.name, "open");
  }, { virtualHosts: ["/", "team"] });

  await withServer(async ({ socket, reader, connectClient }) => {
    await startSasl(socket, reader);
    assert.equal((await openConnection(socket, reader, "/", 131_072, undefined, {
      containerId: "protected-service",
      soleConnection: true,
    })).name, "open");

    const second = await connectClient();
    await startSasl(second.socket, second.reader, "PLAIN", Buffer.from("\0other\0other"));
    const refused = await openConnection(second.socket, second.reader, "/", 131_072, undefined, {
      containerId: "protected-service",
      soleConnection: true,
      policy: "close-existing",
    });
    assert.equal(refused.name, "open");
    const close = decodeAmqp10Performative((await second.reader.readFrame()).payload);
    assert.equal(close.name, "close");
    assert.equal(close.fields[0]?.value.value[0]?.value, "amqp:invalid-field");
    await assert.rejects(readFrameWithTimeout(reader, 100), /AMQP 1\.0 frame timed out/);
  }, { users: { guest: "guest", other: "other" } });
});

test("uses the configured anonymous identity for AMQP 1.0 SASL", async () => {
  await withServer(async ({ socket, reader }) => {
    const { mechanisms } = await startSasl(socket, reader, "ANONYMOUS", null);
    assert.deepEqual(mechanisms.fields[0]?.value, [
      { type: "symbol", value: "PLAIN" },
      { type: "symbol", value: "ANONYMOUS" },
    ]);
    assert.deepEqual((await openConnection(socket, reader)).name, "open");
  }, {
    users: { service: "service-secret" },
    anonymousLogin: { username: "service", secret: "service-secret" },
  });
});

test("returns a SASL authentication outcome for refused credentials", async () => {
  await withServer(async ({ socket, reader }) => {
    const { outcome } = await startSasl(socket, reader, "PLAIN", Buffer.from("\0guest\0wrong"));
    assert.deepEqual(outcome.fields, [{ type: "ubyte", value: 1 }]);
    await once(socket, "close");
  });
});

test("requires the SASL protocol header before AMQP 1.0", async () => {
  await withServer(async ({ socket, reader }) => {
    socket.write(encodeAmqp10ProtocolHeader(AMQP10_AMQP_HEADER));
    assert.deepEqual(await reader.readExactly(8), encodeAmqp10ProtocolHeader(AMQP10_SASL_HEADER));
    await once(socket, "close");
  });
});

test("advertises the shared heartbeat as AMQP 1.0 idle timeout and exchanges empty keepalives", async () => {
  await withServer(async ({ socket, reader }) => {
    await startSasl(socket, reader);
    const open = await openConnection(socket, reader, "/", 131_072, 1_000);
    assert.equal(open.fields[4]?.value, 1_000);
    await beginSession(socket, reader);

    const keepalive = await readFrameWithTimeout(reader, 1_500);
    assert.equal(keepalive.type, AMQP10_FRAME_TYPE_AMQP);
    assert.equal(keepalive.channel, 0);
    assert.equal(keepalive.payload.byteLength, 0);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: Buffer.alloc(0),
    }));
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "boolean", value: true },
      ]),
    }));
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "flow");
  }, { heartbeat: 2 });
});

test("uses the existing heartbeat setting for AMQP 1.0 timeout and closes idle connections", async () => {
  await withServer(async ({ socket, reader }) => {
    await startSasl(socket, reader);
    const open = await openConnection(socket, reader);
    assert.equal(open.fields[4]?.value, 500);

    const close = decodeAmqp10Performative((await readFrameWithTimeout(reader, 2_000)).payload);
    assert.equal(close.name, "close");
    assert.equal(close.fields[0]?.value.value[0]?.value, "amqp:resource-limit-exceeded");
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 0,
      payload: encodeAmqp10Performative("close", []),
    }));
  }, { heartbeat: 1 });
});

test("rejects an AMQP 1.0 idle timeout below RabbitMQ's minimum", async () => {
  await withServer(async ({ socket, reader }) => {
    await startSasl(socket, reader);
    const close = await openConnection(socket, reader, "/", 131_072, 999);
    assert.equal(close.name, "close");
    assert.equal(close.fields[0]?.value.value[0]?.value, "amqp:invalid-field");
  });
});

test("maps the AMQP 1.0 hostname vhost prefix and returns an AMQP error for missing vhosts", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    const open = await openConnection(socket, reader, "vhost:team");
    assert.equal(open.name, "open");
    assert.notEqual(server.getBroker("team"), server.broker);
  }, { virtualHosts: ["/", "team"] });

  await withServer(async ({ socket, reader }) => {
    await startSasl(socket, reader);
    const close = await openConnection(socket, reader, "vhost:missing");
    assert.equal(close.name, "close");
    assert.equal(close.fields[0]?.type, "described");
    await once(socket, "close");
  });
});

test("limits AMQP 1.0 session channels to the configured channelMax", async () => {
  await withServer(async ({ socket, reader }) => {
    await startSasl(socket, reader);
    const open = await openConnection(socket, reader);
    assert.equal(open.fields[3]?.value, 1);
    const { performative } = await beginSession(socket, reader, 2);
    assert.equal(performative.name, "close");
    assert.equal(performative.fields[0]?.type, "described");
    await once(socket, "close");
  }, { channelMax: 1 });
});

test("publishes AMQP 1.0 data through a RabbitMQ address v2 sender link", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    await server.broker.declareQueue("orders/ready", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    await server.broker.declareQueue("amqp10-trace", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    await server.broker.bindQueue("amqp10-trace", "amq.rabbitmq.trace", "publish.#", [], "test-client");
    server.broker.setTracingEnabled(true);

    const { performative: attached } = await attachLink(socket, reader, {
      name: "orders-publisher",
      handle: 3,
      role: false,
      target: terminus(0x29, "/queues/orders%2Fready"),
    });
    assert.equal(attached.name, "attach");
    assert.equal(attached.fields[2]?.value, true);
    const flow = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(flow.name, "flow");
    assert.equal(flow.fields[6]?.value, 32);

    const message = amqp10Message(Buffer.from("order-17"), { contentType: "text/plain" });
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("transfer", [
        { type: "uint", value: 3 },
        { type: "uint", value: 0 },
        { type: "binary", value: Buffer.from("delivery-0") },
        { type: "uint", value: 0 },
        { type: "boolean", value: false },
      ], message),
    }));
    const disposition = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(disposition.name, "disposition");
    assert.equal(disposition.fields[0]?.value, true);
    assert.equal(disposition.fields[3]?.value, true);
    assert.equal(outcomeName(disposition.fields[4]), "accepted");

    server.broker.setTracingEnabled(false);
    const trace = await server.broker.takeMessage("amqp10-trace", "test-client");
    assert.equal(trace.message?.routingKey, "publish.");
    const traceHeaders = trace.message?.properties.headers ?? [];
    const connectionHeader = traceHeaders.find(([name]) => name === "connection")?.[1].value;
    assert.equal(typeof connectionHeader, "string");
    assert.ok(connectionHeader.startsWith("127.0.0.1:"));
    assert.equal(traceHeaders.find(([name]) => name === "channel")?.[1].value, 1);
    assert.equal(traceHeaders.find(([name]) => name === "user")?.[1].value, "guest");

    const taken = await server.broker.takeMessage("orders/ready", "test-client");
    assert.equal(taken.message?.body.toString(), "order-17");
    assert.equal(taken.message?.properties.contentType, "text/plain");
    assert.deepEqual(taken.message?.amqp10Message, message);
  });
});

test("serves AMQP 1.0 management requests over paired management links", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    const paired = {
      type: "map",
      value: [[{ type: "symbol", value: "paired" }, { type: "boolean", value: true }]],
    };
    const responseAttach = await attachLink(socket, reader, {
      name: "management-pair",
      handle: 4,
      role: true,
      source: terminus(0x28, "/management"),
      properties: paired,
    });
    assert.equal(responseAttach.performative.name, "attach");
    const requestAttach = await attachLink(socket, reader, {
      name: "management-pair",
      handle: 3,
      role: false,
      senderSettleMode: 1,
      target: terminus(0x29, "/management"),
      properties: paired,
    });
    assert.equal(requestAttach.performative.name, "attach");
    const requestCredit = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(requestCredit.name, "flow");
    assert.equal(requestCredit.fields[4]?.value, 3);
    assert.equal(requestCredit.fields[6]?.value, 8);
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 4 },
        { type: "uint", value: 0 },
        { type: "uint", value: 8 },
      ]),
    }));

    let nextRequestDeliveryId = 0;
    let nextResponseDeliveryId = 0;
    async function roundTrip({ id, target, method, body }) {
      const request = amqp10ManagementRequest({ id, target, method, body });
      socket.write(encodeAmqp10Frame({
        type: AMQP10_FRAME_TYPE_AMQP,
        channel: 1,
        payload: encodeAmqp10Performative("transfer", [
          { type: "uint", value: 3 },
          { type: "uint", value: nextRequestDeliveryId },
          { type: "binary", value: Buffer.from("request-" + id) },
          { type: "uint", value: 0 },
          { type: "boolean", value: true },
        ], request),
      }));
      nextRequestDeliveryId += 1;
      const responseFrame = await reader.readFrame();
      const responseTransfer = decodeAmqp10Performative(responseFrame.payload);
      assert.equal(responseFrame.channel, 1);
      assert.equal(responseTransfer.name, "transfer", JSON.stringify(
        responseTransfer,
        (_key, value) => typeof value === "bigint" ? value.toString() : value,
      ));
      assert.equal(responseTransfer.fields[0]?.value, 4);
      assert.equal(responseTransfer.fields[4]?.value, true);
      const responseMessage = decodeAmqp10Message(responseTransfer.payload);
      assert.equal(responseMessage.properties?.[3]?.type, "string");
      assert.equal(responseMessage.properties?.[5]?.value, id);
      if (nextRequestDeliveryId % 4 === 0) {
        const requestCreditUpdate = decodeAmqp10Performative((await reader.readFrame()).payload);
        assert.equal(requestCreditUpdate.name, "flow");
        assert.equal(requestCreditUpdate.fields[4]?.value, 3);
        assert.equal(requestCreditUpdate.fields[6]?.value, 8);
      }

      nextResponseDeliveryId += 1;
      socket.write(encodeAmqp10Frame({
        type: AMQP10_FRAME_TYPE_AMQP,
        channel: 1,
        payload: encodeAmqp10Performative("flow", [
          { type: "uint", value: nextResponseDeliveryId },
          { type: "uint", value: 32 },
          { type: "uint", value: nextRequestDeliveryId },
          { type: "uint", value: 32 },
          { type: "uint", value: 4 },
          { type: "uint", value: nextResponseDeliveryId },
          { type: "uint", value: 8 },
        ]),
      }));
      return { responseMessage, body: responseMessage.bodySections[0] };
    }

    const createdQueue = await roundTrip({
      id: "queue-create",
      target: "/queues/management-orders",
      method: "PUT",
      body: amqp10ManagementMap([
        ["durable", { type: "boolean", value: true }],
        ["arguments", amqp10ManagementMap([
          ["x-queue-type", { type: "string", value: "classic" }],
        ])],
      ]),
    });
    assert.equal(createdQueue.responseMessage.properties?.[3]?.value, "201");
    assert.equal(createdQueue.body?.type, "map");
    assert.equal(server.broker.hasQueue("management-orders"), true);

    const readQueue = await roundTrip({
      id: "queue-read",
      target: "/queues/management-orders",
      method: "GET",
    });
    assert.equal(readQueue.responseMessage.properties?.[3]?.value, "200");
    assert.equal(readQueue.body?.type, "map");

    const declaredExchange = await roundTrip({
      id: "exchange-create",
      target: "/exchanges/management.direct",
      method: "PUT",
      body: amqp10ManagementMap([
        ["type", { type: "string", value: "direct" }],
        ["durable", { type: "boolean", value: true }],
      ]),
    });
    assert.equal(declaredExchange.responseMessage.properties?.[3]?.value, "204");

    const createdBinding = await roundTrip({
      id: "binding-create",
      target: "/bindings",
      method: "POST",
      body: amqp10ManagementMap([
        ["source", { type: "string", value: "management.direct" }],
        ["destination_queue", { type: "string", value: "management-orders" }],
        ["binding_key", { type: "string", value: "orders with space/%created/path" }],
        ["arguments", amqp10ManagementMap([
          ["x-binding", { type: "string", value: "management-test" }],
        ])],
      ]),
    });
    assert.equal(createdBinding.responseMessage.properties?.[3]?.value, "204");
    assert.equal(server.broker.getExchange("management.direct").queueBindings.length, 1);

    const readBinding = await roundTrip({
      id: "binding-read",
      target: "/bindings?src=management.direct&dstq=management-orders&key=orders%20with%20space%2F%25created%2Fpath",
      method: "GET",
    });
    assert.equal(readBinding.responseMessage.properties?.[3]?.value, "200");
    assert.equal(readBinding.body?.type, "list");
    assert.equal(readBinding.body?.value.length, 1);
    const location = readBinding.body?.value[0]?.value.find(([key]) => key.value === "location")?.[1]?.value;
    assert.equal(typeof location, "string");

    const removedBinding = await roundTrip({
      id: "binding-delete",
      target: location,
      method: "DELETE",
    });
    assert.equal(removedBinding.responseMessage.properties?.[3]?.value, "204");
    assert.equal(server.broker.getExchange("management.direct").queueBindings.length, 0);

    await server.broker.publish("", "management-orders", {
      id: "management-purge-seed",
      body: Buffer.from("to-purge"),
      properties: {},
      exchange: "",
      routingKey: "management-orders",
      redelivered: false,
      deliveryAttempted: false,
    });
    const purgedQueue = await roundTrip({
      id: "queue-purge",
      target: "/queues/management-orders/messages",
      method: "DELETE",
    });
    assert.equal(purgedQueue.responseMessage.properties?.[3]?.value, "200");
    assert.equal(purgedQueue.body?.value[0]?.[1]?.value, 1n);

    const deletedQueue = await roundTrip({
      id: "queue-delete",
      target: "/queues/management-orders",
      method: "DELETE",
    });
    assert.equal(deletedQueue.responseMessage.properties?.[3]?.value, "200");
    assert.equal(server.broker.hasQueue("management-orders"), false);

    const deletedExchange = await roundTrip({
      id: "exchange-delete",
      target: "/exchanges/management.direct",
      method: "DELETE",
    });
    assert.equal(deletedExchange.responseMessage.properties?.[3]?.value, "204");
    assert.equal(server.broker.hasExchange("management.direct"), false);

    const missingResource = await roundTrip({
      id: "route-not-found",
      target: "/queues/missing-management-queue",
      method: "GET",
    });
    assert.equal(missingResource.responseMessage.properties?.[3]?.value, "404");
    assert.equal(missingResource.body?.type, "string");
  });
});

test("requires paired properties for AMQP 1.0 management links", async () => {
  await withServer(async ({ socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    const { performative } = await attachRefusedLink(socket, reader, {
      name: "unpaired-management",
      handle: 3,
      role: false,
      senderSettleMode: 1,
      target: terminus(0x29, "/management"),
    });
    assert.equal(performative.name, "detach");
    assert.equal(performative.fields[2]?.value.value[0]?.value, "amqp:invalid-field");
  });
});

test("keeps AMQP 1.0 address v1 disabled by default", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    const { performative } = await attachRefusedLink(socket, reader, {
      name: "legacy-address-publisher",
      handle: 3,
      role: false,
      target: terminus(0x29, "/topic/legacy.events"),
    });
    assert.equal(performative.name, "detach");
    assert.equal(performative.fields[2]?.value.value[0]?.value, "amqp:invalid-field");
    assert.equal((await server.broker.listQueues()).length, 0);
  });
});

test("supports opted-in AMQP 1.0 address v1 routing and queue declaration", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    await server.broker.declareQueue("legacy-subject-route", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    await server.broker.bindQueue("legacy-subject-route", "amq.direct", "subject.route", [], "test-client");

    const { performative: exchangeAttached } = await attachLink(socket, reader, {
      name: "legacy-subject-publisher",
      handle: 3,
      role: false,
      target: terminus(0x29, "/exchange/amq.direct"),
    });
    assert.equal(exchangeAttached.name, "attach");
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "flow");
    const message = amqp10Message(Buffer.from("legacy-route-body"), { subject: "subject.route" });
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("transfer", [
        { type: "uint", value: 3 },
        { type: "uint", value: 0 },
        { type: "binary", value: Buffer.from("legacy-route") },
        { type: "uint", value: 0 },
        { type: "boolean", value: false },
      ], message),
    }));
    const disposition = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(disposition.name, "disposition");
    assert.equal(outcomeName(disposition.fields[4]), "accepted");
    const delivered = await server.broker.takeMessage("legacy-subject-route", "test-client");
    assert.equal(delivered.message?.routingKey, "subject.route");
    assert.equal(delivered.message?.body.toString(), "legacy-route-body");

    const { performative: queueAttached } = await attachLink(socket, reader, {
      name: "legacy-queue-publisher",
      handle: 4,
      role: false,
      target: terminus(0x29, "/queue/legacy-auto-queue", undefined, 1),
    });
    assert.equal(queueAttached.name, "attach");
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "flow");
    const queue = server.broker.getQueue("legacy-auto-queue", "test-client");
    assert.equal(queue.options.durable, true);
    assert.equal(queue.queueType, "classic");
  }, { allowDeprecatedAmqp10AddressV1: true, defaultQueueType: "quorum" });
});

test("creates and binds a classic queue for an opted-in AMQP 1.0 v1 source", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    const { performative } = await attachLink(socket, reader, {
      name: "legacy-topic-consumer",
      handle: 5,
      role: true,
      receiverSettleMode: 1,
      source: terminus(0x28, "/topic/orders.*", undefined, 1),
    });
    assert.equal(performative.name, "attach");
    const queues = await server.broker.listQueues();
    assert.equal(queues.length, 1);
    assert.match(queues[0].name, /^amq\.gen-/);
    assert.equal(queues[0].options.durable, true);
    assert.equal(queues[0].queueType, "classic");

    await server.broker.publish("amq.topic", "orders.created", {
      id: "legacy-topic-message",
      body: Buffer.from("legacy-topic-body"),
      properties: {},
      exchange: "amq.topic",
      routingKey: "orders.created",
      redelivered: false,
      deliveryAttempted: false,
    });
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 1 },
      ]),
    }));
    const delivery = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(delivery.name, "transfer");
    assert.equal(decodeAmqp10Message(delivery.payload).bodySections[0].value.toString(), "legacy-topic-body");
  }, { allowDeprecatedAmqp10AddressV1: true, defaultQueueType: "quorum" });
});

test("creates dynamic AMQP 1.0 source queues and removes them with their links", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader, "/", undefined, undefined, { containerId: "dyn-client" });
    await beginSession(socket, reader);

    const { performative: attached } = await attachLink(socket, reader, {
      name: "reply receiver",
      handle: 5,
      role: true,
      receiverSettleMode: 1,
      source: dynamicTerminus(0x28),
    });
    assert.equal(attached.name, "attach");
    const source = attached.fields[5]?.value;
    assert.equal(source?.type, "list");
    assert.equal(source.value[4]?.value, true);
    assert.equal(source.value[2]?.value, "link-detach");
    assert.equal(source.value[5]?.type, "map");
    assert.equal(source.value[10]?.type, "array");
    assert.deepEqual(source.value[10].value.map((capability) => capability.value), ["temporary-queue"]);
    const address = source.value[0]?.value;
    assert.equal(typeof address, "string");
    assert.match(address, /^\/queues\/amq\.dyn-dyn-client-reply%20receiver-/);
    const queueName = decodeURIComponent(address.slice("/queues/".length));
    assert.equal(server.broker.hasQueue(queueName), true);

    const message = amqp10Message(Buffer.from("reply"));
    await server.broker.publish("", queueName, {
      id: "dynamic-source-message",
      body: Buffer.from("reply"),
      properties: {},
      amqp10Message: message,
      exchange: "",
      routingKey: queueName,
      redelivered: false,
      deliveryAttempted: false,
    });
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 1 },
      ]),
    }));
    const delivery = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(delivery.name, "transfer");
    assert.equal(decodeAmqp10Message(delivery.payload).bodySections[0].value.toString(), "reply");

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("detach", [
        { type: "uint", value: 5 },
        { type: "boolean", value: false },
      ]),
    }));
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "detach");
    assert.equal(server.broker.hasQueue(queueName), false);
  }, { defaultQueueType: "quorum" });
});

test("supports RabbitMQ volatile dynamic AMQP 1.0 source queues with settled sends", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader, "/", undefined, undefined, { containerId: "dyn-client" });
    await beginSession(socket, reader);

    const { performative: attached } = await attachLink(socket, reader, {
      name: "volatile reply receiver",
      handle: 5,
      role: true,
      senderSettleMode: 1,
      receiverSettleMode: 1,
      source: dynamicTerminus(0x28, "rabbitmq:volatile-queue"),
    });
    assert.equal(attached.name, "attach");
    const source = attached.fields[5]?.value;
    assert.equal(source?.type, "list");
    assert.deepEqual(source.value[10].value.map((capability) => capability.value), ["rabbitmq:volatile-queue"]);
    const queueName = decodeURIComponent(source.value[0].value.slice("/queues/".length));
    assert.equal(server.broker.hasQueue(queueName), true);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("detach", [
        { type: "uint", value: 5 },
        { type: "boolean", value: false },
      ]),
    }));
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "detach");
    assert.equal(server.broker.hasQueue(queueName), false);
  }, { defaultQueueType: "quorum" });
});

test("returns not-implemented for dynamic AMQP 1.0 termini without a supported queue capability", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);

    const { performative } = await attachRefusedLink(socket, reader, {
      name: "unsupported dynamic source",
      handle: 5,
      role: true,
      source: dynamicTerminus(0x28, "unsupported-queue"),
    });
    assert.equal(performative.name, "detach");
    assert.equal(performative.fields[2]?.value.value[0]?.value, "amqp:not-implemented");
    assert.equal((await server.broker.listQueues()).length, 0);
  });
});

test("creates dynamic AMQP 1.0 target queues, routes messages, and detaches dependent links on deletion", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader, "/", undefined, undefined, { containerId: "dyn-client" });
    await beginSession(socket, reader);

    const { performative: senderAttached } = await attachLink(socket, reader, {
      name: "dynamic sender",
      handle: 6,
      role: false,
      target: dynamicTerminus(0x29),
    });
    assert.equal(senderAttached.name, "attach");
    const target = senderAttached.fields[6]?.value;
    assert.equal(target?.type, "list");
    assert.equal(target.value[4]?.value, true);
    assert.equal(target.value[5]?.type, "map");
    assert.equal(target.value[6]?.type, "array");
    assert.deepEqual(target.value[6].value.map((capability) => capability.value), ["temporary-queue"]);
    const address = target.value[0]?.value;
    assert.equal(typeof address, "string");
    const queueName = decodeURIComponent(address.slice("/queues/".length));
    assert.equal(server.broker.hasQueue(queueName), true);
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "flow");

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("transfer", [
        { type: "uint", value: 6 },
        { type: "uint", value: 0 },
        { type: "binary", value: Buffer.from("dynamic-delivery") },
        { type: "uint", value: 0 },
        { type: "boolean", value: false },
      ], amqp10Message(Buffer.from("queued response"))),
    }));
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "disposition");

    const { performative: receiverAttached } = await attachLink(socket, reader, {
      name: "dynamic target reader",
      handle: 7,
      role: true,
      receiverSettleMode: 1,
      source: terminus(0x28, address),
    });
    assert.equal(receiverAttached.name, "attach");
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 7 },
        { type: "uint", value: 0 },
        { type: "uint", value: 1 },
      ]),
    }));
    const delivery = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(delivery.name, "transfer");
    assert.equal(decodeAmqp10Message(delivery.payload).bodySections[0].value.toString(), "queued response");

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("detach", [
        { type: "uint", value: 6 },
        { type: "boolean", value: false },
      ]),
    }));
    const dependentDetach = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(dependentDetach.name, "detach");
    assert.equal(dependentDetach.fields[0]?.value, 7);
    assert.equal(dependentDetach.fields[2]?.value.value[0]?.value, "amqp:resource-deleted");
    const senderDetach = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(senderDetach.name, "detach");
    assert.equal(senderDetach.fields[0]?.value, 6);
    assert.equal(server.broker.hasQueue(queueName), false);
  });
});

test("delivers queue messages through an AMQP 1.0 receiver link and settles accepted outcomes", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    await server.broker.declareQueue("incoming", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    await server.broker.publish("", "incoming", {
      id: "seed-message",
      body: Buffer.from("queued-body"),
      properties: { contentType: "text/plain", messageId: "seed-1" },
      exchange: "",
      routingKey: "incoming",
      redelivered: false,
      deliveryAttempted: false,
    });

    const { performative: attached } = await attachLink(socket, reader, {
      name: "incoming-consumer",
      handle: 5,
      role: true,
      receiverSettleMode: 1,
      source: terminus(0x28, "/queues/incoming"),
    });
    assert.equal(attached.name, "attach");
    assert.equal(attached.fields[2]?.value, false);

    const managementAddress = server.managementAddress();
    assert.ok(managementAddress && typeof managementAddress === "object");
    const consumerResponse = await fetch(`http://127.0.0.1:${managementAddress.port}/api/consumers`, {
      headers: { authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}` },
    });
    const consumerDetails = await consumerResponse.json();
    assert.equal(consumerResponse.status, 200);
    assert.equal(consumerDetails.length, 1);
    assert.equal(consumerDetails[0].consumer_tag, "incoming-consumer");
    assert.equal(consumerDetails[0].ack_required, true);
    assert.equal(consumerDetails[0].channel_details.number, 1);
    const connectionsResponse = await fetch(`http://127.0.0.1:${managementAddress.port}/api/connections`, {
      headers: { authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}` },
    });
    const connectionDetails = await connectionsResponse.json();
    assert.equal(connectionDetails.length, 1);
    assert.equal(connectionDetails[0].protocol, "AMQP 1.0");
    assert.equal(connectionDetails[0].channels, 1);
    const channelsResponse = await fetch(`http://127.0.0.1:${managementAddress.port}/api/channels`, {
      headers: { authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}` },
    });
    const channelDetails = await channelsResponse.json();
    assert.equal(channelDetails.length, 1);
    assert.equal(channelDetails[0].connection_details.protocol, "AMQP 1.0");
    assert.equal(channelDetails[0].consumer_details.length, 1);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 3 },
      ]),
    }));
    const deliveryFrame = await reader.readFrame();
    const delivery = decodeAmqp10Performative(deliveryFrame.payload);
    assert.equal(deliveryFrame.channel, 1);
    assert.equal(delivery.name, "transfer");
    assert.equal(delivery.fields[0]?.value, 5);
    assert.equal(delivery.fields[4]?.value, false);
    const message = decodeAmqp10Message(delivery.payload);
    assert.deepEqual(message.bodySections, [{ type: "binary", value: Buffer.from("queued-body") }]);
    assert.deepEqual(message.properties?.slice(0, 1), [{ type: "string", value: "seed-1" }]);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("disposition", [
        { type: "boolean", value: true },
        { type: "uint", value: delivery.fields[1].value },
        { type: "null" },
        { type: "boolean", value: true },
        { type: "described", descriptor: { type: "ulong", value: 0x24n }, value: { type: "list", value: [] } },
      ]),
    }));
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("end", []),
    }));
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "end");
    const stats = await server.broker.queueStats("incoming", "test-client");
    assert.equal(stats.messageCount, 0);
  }, { management: { host: "127.0.0.1", port: 0 } });
});

test("applies AMQP 1.0 stream offset and Bloom-value source filters", async () => {
  await withStreamServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    const queueName = "amqp10-stream-filters";
    await server.broker.declareQueue(queueName, {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-queue-type", { type: "longstr", value: "stream" }]],
    }, "test-client", false);

    for (const [id, body, filterValue] of [
      ["invoice", "invoice", "invoices"],
      ["order", "order", "orders"],
      ["unfiltered", "unfiltered", undefined],
    ]) {
      await server.broker.publish("", queueName, {
        id,
        body: Buffer.from(body),
        properties: {
          headers: filterValue === undefined
            ? []
            : [["x-stream-filter-value", { type: "longstr", value: filterValue }]],
        },
        exchange: "",
        routingKey: queueName,
        redelivered: false,
        deliveryAttempted: false,
      });
    }

    const sourceFilters = {
      type: "map",
      value: [
        [
          { type: "symbol", value: "offset" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "rabbitmq:stream-offset-spec" },
            value: { type: "string", value: "first" },
          },
        ],
        [
          { type: "symbol", value: "values" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "rabbitmq:stream-filter" },
            value: {
              type: "list",
              value: [
                { type: "string", value: "invoices" },
                { type: "uint", value: 1 },
              ],
            },
          },
        ],
        [
          { type: "symbol", value: "unfiltered" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "rabbitmq:stream-match-unfiltered" },
            value: { type: "boolean", value: true },
          },
        ],
      ],
    };
    const { performative: attached } = await attachLink(socket, reader, {
      name: "stream-consumer",
      handle: 5,
      role: true,
      source: terminus(0x28, "/queues/" + queueName, sourceFilters),
    });
    assert.equal(attached.name, "attach");
    assert.equal(attached.fields[5]?.value.value[7]?.type, "map");
    assert.equal(attached.fields[5]?.value.value[7]?.value.length, 3);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 2 },
      ]),
    }));

    const bodies = [];
    for (let index = 0; index < 2; index += 1) {
      const frame = await readFrameWithTimeout(reader, 1_000);
      const transfer = decodeAmqp10Performative(frame.payload);
      assert.equal(transfer.name, "transfer");
      bodies.push(decodeAmqp10Message(transfer.payload).bodySections[0].value.toString());
    }
    assert.deepEqual(bodies, ["invoice", "unfiltered"]);
  });
});

test("uses numeric and timestamp AMQP 1.0 stream offsets", async () => {
  await withStreamServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    const queueName = "amqp10-stream-offsets";
    await server.broker.declareQueue(queueName, {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-queue-type", { type: "longstr", value: "stream" }]],
    }, "test-client", false);

    for (const [id, timestamp, body] of [
      ["offset-0", 1_000n, "first"],
      ["offset-1", 2_500n, "second"],
      ["offset-2", 4_000n, "third"],
    ]) {
      await server.broker.publish("", queueName, {
        id,
        body: Buffer.from(body),
        properties: {},
        exchange: "",
        routingKey: queueName,
        redelivered: false,
        deliveryAttempted: false,
        streamTimestampMs: timestamp,
      });
    }

    const { performative: attached } = await attachLink(socket, reader, {
      name: "timestamp-stream-consumer",
      handle: 5,
      role: true,
      source: terminus(0x28, "/queues/" + queueName, {
        type: "map",
        value: [[
          { type: "symbol", value: "timestamp-offset" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "rabbitmq:stream-offset-spec" },
            value: { type: "timestamp", value: 1_500n },
          },
        ]],
      }),
    });
    assert.equal(attached.name, "attach");
    assert.equal(attached.fields[5]?.value.value[7]?.value.length, 1);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 1 },
      ]),
    }));
    const transfer = decodeAmqp10Performative(
      (await readFrameWithTimeout(reader, 1_000)).payload,
    );
    assert.equal(transfer.name, "transfer");
    assert.equal(decodeAmqp10Message(transfer.payload).bodySections[0].value.toString(), "first");

    const { performative: offsetAttached } = await attachLink(socket, reader, {
      name: "numeric-stream-consumer",
      handle: 6,
      role: true,
      source: terminus(0x28, "/queues/" + queueName, {
        type: "map",
        value: [[
          { type: "symbol", value: "numeric-offset" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "rabbitmq:stream-offset-spec" },
            value: { type: "ulong", value: 1n },
          },
        ]],
      }),
    });
    assert.equal(offsetAttached.name, "attach");
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 6 },
        { type: "uint", value: 0 },
        { type: "uint", value: 1 },
      ]),
    }));
    const offsetTransfer = decodeAmqp10Performative(
      (await readFrameWithTimeout(reader, 1_000)).payload,
    );
    assert.equal(offsetTransfer.name, "transfer");
    assert.equal(
      decodeAmqp10Message(offsetTransfer.payload).bodySections[0].value.toString(),
      "second",
    );
  });
});

test("applies AMQP 1.0 property and application-property stream filters", async () => {
  await withStreamServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    const queueName = "amqp10-property-filters";
    await server.broker.declareQueue(queueName, {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-queue-type", { type: "longstr", value: "stream" }]],
    }, "test-client", false);

    for (const [id, body, subject, region] of [
      ["invoice-emea", "invoice-emea", "invoice.created", "EMEA"],
      ["invoice-apac", "invoice-apac", "invoice.paid", "APAC"],
      ["order-emea", "order-emea", "order.created", "EMEA"],
    ]) {
      const wireMessage = encodeAmqp10Message([
        ["properties", {
          type: "list",
          value: [
            { type: "string", value: id },
            { type: "null" },
            { type: "null" },
            { type: "string", value: subject },
          ],
        }],
        ["application-properties", {
          type: "map",
          value: [[
            { type: "string", value: "region" },
            { type: "string", value: region },
          ]],
        }],
        ["data", { type: "binary", value: Buffer.from(body) }],
      ]);
      await server.broker.publish("", queueName, {
        id,
        body: Buffer.from(body),
        properties: {},
        amqp10Message: wireMessage,
        exchange: "",
        routingKey: queueName,
        redelivered: false,
        deliveryAttempted: false,
      });
    }

    const filters = {
      type: "map",
      value: [
        [
          { type: "symbol", value: "offset" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "rabbitmq:stream-offset-spec" },
            value: { type: "string", value: "first" },
          },
        ],
        [
          { type: "symbol", value: "subject-filter" },
          {
            type: "described",
            descriptor: { type: "ulong", value: 0x173n },
            value: {
              type: "map",
              value: [[
                { type: "symbol", value: "subject" },
                { type: "string", value: "&p:invoice." },
              ], [
                { type: "symbol", value: "message-id" },
                { type: "string", value: "&s:emea" },
              ]],
            },
          },
        ],
        [
          { type: "symbol", value: "region-filter" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "amqp:application-properties-filter" },
            value: {
              type: "map",
              value: [[
                { type: "string", value: "region" },
                { type: "string", value: "EMEA" },
              ]],
            },
          },
        ],
      ],
    };
    const { performative: attached } = await attachLink(socket, reader, {
      name: "property-filter-consumer",
      handle: 5,
      role: true,
      source: terminus(0x28, "/queues/" + queueName, filters),
    });
    assert.equal(attached.name, "attach");
    assert.equal(attached.fields[5]?.value.value[7]?.value.length, 3);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 3 },
      ]),
    }));
    const transfer = decodeAmqp10Performative(
      (await readFrameWithTimeout(reader, 1_000)).payload,
    );
    assert.equal(transfer.name, "transfer");
    assert.equal(
      decodeAmqp10Message(transfer.payload).bodySections[0].value.toString(),
      "invoice-emea",
    );
    await assert.rejects(
      readFrameWithTimeout(reader, 100),
      /AMQP 1\.0 frame timed out/,
    );
  });
});

test("matches AMQP 0-9-1 stream properties through AMQP 1.0 property filters", async () => {
  await withStreamServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    const queueName = "amqp10-filter-amqp091-messages";
    await server.broker.declareQueue(queueName, {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-queue-type", { type: "longstr", value: "stream" }]],
    }, "test-client", false);

    for (const [id, body, region] of [
      ["invoice-1", "matching", "EMEA"],
      ["invoice-2", "region-mismatch", "APAC"],
      ["order-1", "id-mismatch", "EMEA"],
    ]) {
      await server.broker.publish("", queueName, {
        id,
        body: Buffer.from(body),
        properties: {
          messageId: id,
          headers: [["region", { type: "longstr", value: region }]],
        },
        exchange: "",
        routingKey: queueName,
        redelivered: false,
        deliveryAttempted: false,
      });
    }

    const filters = {
      type: "map",
      value: [
        [
          { type: "symbol", value: "offset" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "rabbitmq:stream-offset-spec" },
            value: { type: "string", value: "first" },
          },
        ],
        [
          { type: "symbol", value: "properties" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "amqp:properties-filter" },
            value: {
              type: "map",
              value: [[
                { type: "symbol", value: "message-id" },
                { type: "string", value: "invoice-1" },
              ]],
            },
          },
        ],
        [
          { type: "symbol", value: "application-properties" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "amqp:application-properties-filter" },
            value: {
              type: "map",
              value: [[
                { type: "string", value: "region" },
                { type: "string", value: "EMEA" },
              ]],
            },
          },
        ],
      ],
    };
    const { performative: attached } = await attachLink(socket, reader, {
      name: "amqp091-property-filter-consumer",
      handle: 5,
      role: true,
      source: terminus(0x28, "/queues/" + queueName, filters),
    });
    assert.equal(attached.name, "attach");

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 3 },
      ]),
    }));
    const transfer = decodeAmqp10Performative(
      (await readFrameWithTimeout(reader, 1_000)).payload,
    );
    assert.equal(transfer.name, "transfer");
    assert.equal(decodeAmqp10Message(transfer.payload).bodySections[0].value.toString(), "matching");
    await assert.rejects(
      readFrameWithTimeout(reader, 100),
      /AMQP 1\.0 frame timed out/,
    );
  });
});

test("applies AMQP 1.0 SQL stream filters to message sections and echoes accepted filters", async () => {
  await withStreamServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    const queueName = "amqp10-sql-filters";
    await server.broker.declareQueue(queueName, {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-queue-type", { type: "longstr", value: "stream" }]],
    }, "test-client", false);

    for (const [id, body, priority, subject, region] of [
      ["order-emea", "matching", 3, "order.created", "EMEA"],
      ["order-low-priority", "priority-mismatch", 2, "order.cancelled", "EMEA"],
      ["invoice-emea", "subject-mismatch", 3, "invoice.created", "EMEA"],
      ["order-apac", "region-mismatch", 3, "order.created", "APAC"],
    ]) {
      const wireMessage = encodeAmqp10Message([
        ["header", {
          type: "list",
          value: [
            { type: "boolean", value: true },
            { type: "ubyte", value: priority },
          ],
        }],
        ["properties", {
          type: "list",
          value: [
            { type: "string", value: id },
            { type: "null" },
            { type: "null" },
            { type: "string", value: subject },
          ],
        }],
        ["application-properties", {
          type: "map",
          value: [
            [{ type: "string", value: "region" }, { type: "string", value: region }],
            [{ type: "string", value: "attempts" }, { type: "uint", value: 3 }],
          ],
        }],
        ["data", { type: "binary", value: Buffer.from(body) }],
      ]);
      await server.broker.publish("", queueName, {
        id,
        body: Buffer.from(body),
        properties: {},
        amqp10Message: wireMessage,
        exchange: "",
        routingKey: queueName,
        redelivered: false,
        deliveryAttempted: false,
      });
    }

    const filters = {
      type: "map",
      value: [
        [
          { type: "symbol", value: "offset" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "rabbitmq:stream-offset-spec" },
            value: { type: "string", value: "first" },
          },
        ],
        [
          { type: "symbol", value: "sql-filter" },
          {
            type: "described",
            descriptor: { type: "ulong", value: 0x120n },
            value: {
              type: "string",
              value: "header.priority >= 3 AND properties.subject LIKE 'order.%' "
                + "AND application_properties.region = 'EMEA' AND attempts + 2 = 5",
            },
          },
        ],
      ],
    };
    const { performative: attached } = await attachLink(socket, reader, {
      name: "sql-filter-consumer",
      handle: 5,
      role: true,
      source: terminus(0x28, "/queues/" + queueName, filters),
    });
    assert.equal(attached.name, "attach");
    assert.equal(attached.fields[5]?.value.value[7]?.value.length, 2);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 4 },
      ]),
    }));
    const transfer = decodeAmqp10Performative(
      (await readFrameWithTimeout(reader, 1_000)).payload,
    );
    assert.equal(transfer.name, "transfer");
    assert.equal(decodeAmqp10Message(transfer.payload).bodySections[0].value.toString(), "matching");
    await assert.rejects(
      readFrameWithTimeout(reader, 100),
      /AMQP 1\.0 frame timed out/,
    );
  });
});

test("keeps the first valid AMQP 1.0 message filter when SQL and property filters are combined", async () => {
  await withStreamServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    const queueName = "amqp10-mixed-filters";
    await server.broker.declareQueue(queueName, {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-queue-type", { type: "longstr", value: "stream" }]],
    }, "test-client", false);

    for (const [id, body, region] of [
      ["emea", "property-filter-match", "EMEA"],
      ["apac", "sql-filter-match", "APAC"],
    ]) {
      const wireMessage = encodeAmqp10Message([
        ["application-properties", {
          type: "map",
          value: [[{ type: "string", value: "region" }, { type: "string", value: region }]],
        }],
        ["data", { type: "binary", value: Buffer.from(body) }],
      ]);
      await server.broker.publish("", queueName, {
        id,
        body: Buffer.from(body),
        properties: {},
        amqp10Message: wireMessage,
        exchange: "",
        routingKey: queueName,
        redelivered: false,
        deliveryAttempted: false,
      });
    }

    const filters = {
      type: "map",
      value: [
        [
          { type: "symbol", value: "offset" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "rabbitmq:stream-offset-spec" },
            value: { type: "string", value: "first" },
          },
        ],
        [
          { type: "symbol", value: "property-filter" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "amqp:application-properties-filter" },
            value: {
              type: "map",
              value: [[{ type: "string", value: "region" }, { type: "string", value: "EMEA" }]],
            },
          },
        ],
        [
          { type: "symbol", value: "sql-filter" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "amqp:sql-filter" },
            value: { type: "string", value: "application_properties.region = 'APAC'" },
          },
        ],
      ],
    };
    const { performative: attached } = await attachLink(socket, reader, {
      name: "mixed-filter-consumer",
      handle: 5,
      role: true,
      source: terminus(0x28, "/queues/" + queueName, filters),
    });
    assert.equal(attached.name, "attach");
    assert.equal(attached.fields[5]?.value.value[7]?.value.length, 2);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 2 },
      ]),
    }));
    const transfer = decodeAmqp10Performative(
      (await readFrameWithTimeout(reader, 1_000)).payload,
    );
    assert.equal(transfer.name, "transfer");
    assert.equal(
      decodeAmqp10Message(transfer.payload).bodySections[0].value.toString(),
      "property-filter-match",
    );
    await assert.rejects(
      readFrameWithTimeout(reader, 100),
      /AMQP 1\.0 frame timed out/,
    );
  });
});

test("omits malformed AMQP 1.0 stream filters from the accepted source", async () => {
  await withStreamServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    const queueName = "amqp10-invalid-stream-filter";
    await server.broker.declareQueue(queueName, {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-queue-type", { type: "longstr", value: "stream" }]],
    }, "test-client", false);

    const { performative: attached } = await attachLink(socket, reader, {
      name: "invalid-stream-consumer",
      handle: 5,
      role: true,
      source: terminus(0x28, "/queues/" + queueName, {
        type: "map",
        value: [[
          { type: "symbol", value: "values" },
          {
            type: "described",
            descriptor: { type: "symbol", value: "rabbitmq:stream-filter" },
            value: { type: "uint", value: 1 },
          },
        ]],
      }),
    });
    assert.equal(attached.name, "attach");
    assert.equal(attached.fields[5]?.value.value[7]?.type, "map");
    assert.equal(attached.fields[5]?.value.value[7]?.value.length, 0);
  });
});

test("drains unused AMQP 1.0 receiver link credit after available deliveries", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    await server.broker.declareQueue("drain-credit", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    await server.broker.publish("", "drain-credit", {
      id: "drain-message",
      body: Buffer.from("available"),
      properties: {},
      exchange: "",
      routingKey: "drain-credit",
      redelivered: false,
      deliveryAttempted: false,
    });
    await attachLink(socket, reader, {
      name: "drain-consumer",
      handle: 5,
      role: true,
      receiverSettleMode: 1,
      source: terminus(0x28, "/queues/drain-credit"),
    });

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 3 },
        { type: "null" },
        { type: "boolean", value: true },
      ]),
    }));

    const delivery = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(delivery.name, "transfer");
    assert.deepEqual(decodeAmqp10Message(delivery.payload).bodySections, [
      { type: "binary", value: Buffer.from("available") },
    ]);
    const drained = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(drained.name, "flow");
    assert.equal(drained.fields[4]?.value, 5);
    assert.equal(drained.fields[5]?.value, 3);
    assert.equal(drained.fields[6]?.value, 3);
    assert.equal(drained.fields[8]?.value, true);
  });
});

test("echoes sender link state and drains credit when a flow omits unchanged credit", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    await server.broker.declareQueue("empty-drain", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    await attachLink(socket, reader, {
      name: "empty-drain-consumer",
      handle: 5,
      role: true,
      source: terminus(0x28, "/queues/empty-drain"),
    });

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 3 },
        { type: "null" },
        { type: "boolean", value: false },
        { type: "boolean", value: true },
      ]),
    }));
    const echoed = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(echoed.name, "flow");
    assert.equal(echoed.fields[5]?.value, 0);
    assert.equal(echoed.fields[6]?.value, 3);
    assert.equal(echoed.fields[8]?.value, false);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "null" },
        { type: "null" },
        { type: "boolean", value: true },
      ]),
    }));
    const drained = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(drained.name, "flow");
    assert.equal(drained.fields[5]?.value, 3);
    assert.equal(drained.fields[6]?.value, 3);
    assert.equal(drained.fields[8]?.value, true);
  });
});

test("waits for active queue dispatch before completing AMQP 1.0 drain", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    await server.broker.declareQueue("drain-race", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);

    let beginSlowDelivery;
    const slowDeliveryStarted = new Promise((resolve) => {
      beginSlowDelivery = resolve;
    });
    let releaseSlowDelivery;
    const slowDeliveryGate = new Promise((resolve) => {
      releaseSlowDelivery = resolve;
    });
    let slowConsumerCanReceive = true;
    await server.broker.addConsumer("drain-race", "slow-client", {
      tag: "slow-consumer",
      noAck: true,
      exclusive: false,
      priority: 0n,
      canReceive: () => slowConsumerCanReceive,
      isConnected: () => true,
      beginDelivery: () => undefined,
      deliver: async () => {
        slowConsumerCanReceive = false;
        beginSlowDelivery();
        await slowDeliveryGate;
      },
      endDelivery: () => undefined,
      cancel: () => undefined,
    });

    const makeMessage = (id, body) => ({
      id,
      body: Buffer.from(body),
      properties: {},
      exchange: "",
      routingKey: "drain-race",
      redelivered: false,
      deliveryAttempted: false,
    });
    const firstPublish = server.broker.publish("", "drain-race", makeMessage("first", "in-flight"));
    await slowDeliveryStarted;
    try {
      await attachLink(socket, reader, {
        name: "drain-race-consumer",
        handle: 5,
        role: true,
        receiverSettleMode: 1,
        source: terminus(0x28, "/queues/drain-race"),
      });
      await server.broker.publish("", "drain-race", makeMessage("second", "queued"));

      let drainWaitStarted;
      const drainWait = new Promise((resolve) => {
        drainWaitStarted = resolve;
      });
      const dispatchQueueAndWaitForIdle = server.broker.dispatchQueueAndWaitForIdle.bind(server.broker);
      server.broker.dispatchQueueAndWaitForIdle = async (queueName) => {
        drainWaitStarted();
        await dispatchQueueAndWaitForIdle(queueName);
      };
      socket.write(encodeAmqp10Frame({
        type: AMQP10_FRAME_TYPE_AMQP,
        channel: 1,
        payload: encodeAmqp10Performative("flow", [
          { type: "uint", value: 0 },
          { type: "uint", value: 32 },
          { type: "uint", value: 0 },
          { type: "uint", value: 32 },
          { type: "uint", value: 5 },
          { type: "uint", value: 0 },
          { type: "uint", value: 2 },
          { type: "null" },
          { type: "boolean", value: true },
        ]),
      }));
      await drainWait;
      releaseSlowDelivery();
      await firstPublish;

      const delivery = decodeAmqp10Performative((await reader.readFrame()).payload);
      assert.equal(delivery.name, "transfer");
      assert.deepEqual(decodeAmqp10Message(delivery.payload).bodySections, [
        { type: "binary", value: Buffer.from("queued") },
      ]);
      const drained = decodeAmqp10Performative((await reader.readFrame()).payload);
      assert.equal(drained.name, "flow");
      assert.equal(drained.fields[5]?.value, 2);
      assert.equal(drained.fields[8]?.value, true);
    } finally {
      releaseSlowDelivery();
      await firstPublish;
    }
  });
});

test("echoes AMQP 1.0 session flow state when no link handle is supplied", async () => {
  await withServer(async ({ socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "boolean", value: true },
      ]),
    }));
    const echoed = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(echoed.name, "flow");
    assert.deepEqual(echoed.fields.slice(0, 4), [
      { type: "uint", value: 0 },
      { type: "uint", value: 2_048 },
      { type: "uint", value: 0 },
      { type: "uint", value: 2_048 },
    ]);
    assert.equal(echoed.fields[4], undefined);
  });
});

test("ends an AMQP 1.0 session when flow references an unattached handle", async () => {
  await withServer(async ({ socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 99 },
      ]),
    }));
    const ended = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(ended.name, "end");
    assert.equal(ended.fields[0]?.value.value[0]?.value, "amqp:session:unattached-handle");
  });
});

test("fragments large inbound AMQP 1.0 transfers within the negotiated frame size", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader, "/", 8_192);
    await beginSession(socket, reader);
    await server.broker.declareQueue("large-in", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    await attachLink(socket, reader, {
      name: "large-publisher",
      handle: 3,
      role: false,
      target: terminus(0x29, "/queues/large-in"),
    });
    await reader.readFrame();

    const body = Buffer.alloc(20_000, 0x61);
    const message = amqp10Message(body);
    const chunks = [];
    for (let offset = 0; offset < message.byteLength; offset += 7_000) {
      chunks.push(message.subarray(offset, Math.min(message.byteLength, offset + 7_000)));
    }
    for (let index = 0; index < chunks.length; index += 1) {
      const first = index === 0;
      const more = index < chunks.length - 1;
      const fields = first
        ? [
          { type: "uint", value: 3 },
          { type: "uint", value: 0 },
          { type: "binary", value: Buffer.from("large-delivery") },
          { type: "uint", value: 0 },
          { type: "boolean", value: false },
          { type: "boolean", value: more },
        ]
        : [
          { type: "uint", value: 3 },
          { type: "null" },
          { type: "null" },
          { type: "null" },
          { type: "null" },
          { type: "boolean", value: more },
        ];
      const frame = encodeAmqp10Frame({
        type: AMQP10_FRAME_TYPE_AMQP,
        channel: 1,
        payload: encodeAmqp10Performative("transfer", fields, chunks[index]),
      });
      assert.ok(frame.byteLength <= 8_192);
      socket.write(frame);
    }

    const disposition = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(disposition.name, "disposition");
    assert.equal(outcomeName(disposition.fields[4]), "accepted");
    const taken = await server.broker.takeMessage("large-in", "test-client");
    assert.deepEqual(taken.message?.body, body);
    assert.deepEqual(taken.message?.amqp10Message, message);
  }, { frameMax: 8_192 });
});

test("fragments large AMQP 1.0 deliveries within the negotiated frame size", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader, "/", 8_192);
    await beginSession(socket, reader);
    await server.broker.declareQueue("large-out", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    const body = Buffer.alloc(20_000, 0x62);
    await server.broker.publish("", "large-out", {
      id: "large-message",
      body,
      properties: { contentType: "application/octet-stream" },
      exchange: "",
      routingKey: "large-out",
      redelivered: false,
      deliveryAttempted: false,
    });
    await attachLink(socket, reader, {
      name: "large-consumer",
      handle: 5,
      role: true,
      receiverSettleMode: 1,
      source: terminus(0x28, "/queues/large-out"),
    });
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 3 },
      ]),
    }));

    const transferPayloads = [];
    let deliveryId;
    let more;
    do {
      const frame = await reader.readFrame();
      assert.ok(frame.payload.byteLength + 8 <= 8_192);
      const transfer = decodeAmqp10Performative(frame.payload);
      assert.equal(transfer.name, "transfer");
      if (deliveryId === undefined) deliveryId = transfer.fields[1].value;
      more = transfer.fields[5]?.value === true;
      transferPayloads.push(transfer.payload);
    } while (more);
    const message = decodeAmqp10Message(Buffer.concat(transferPayloads));
    assert.deepEqual(message.bodySections, [{ type: "binary", value: body }]);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("disposition", [
        { type: "boolean", value: true },
        { type: "uint", value: deliveryId },
        { type: "null" },
        { type: "boolean", value: true },
        { type: "described", descriptor: { type: "ulong", value: 0x24n }, value: { type: "list", value: [] } },
      ]),
    }));
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("end", []),
    }));
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "end");
  }, { frameMax: 8_192 });
});

test("enforces a zero peer AMQP 1.0 outgoing session window", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader, 1, 0);
    await server.broker.declareQueue("window-check", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    await attachLink(socket, reader, {
      name: "window-publisher",
      handle: 3,
      role: false,
      target: terminus(0x29, "/queues/window-check"),
    });
    await reader.readFrame();
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("transfer", [
        { type: "uint", value: 3 },
        { type: "uint", value: 0 },
        { type: "binary", value: Buffer.from("window-delivery") },
        { type: "uint", value: 0 },
        { type: "boolean", value: false },
      ], amqp10Message(Buffer.from("must-not-arrive"))),
    }));
    const ended = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(ended.name, "end");
    assert.equal(ended.fields[0]?.value.value[0]?.value, "amqp:session:window-violation");
    assert.equal((await server.broker.queueStats("window-check", "test-client")).messageCount, 0);
  });
});

test("does not increase remote transfer capacity from a stale AMQP 1.0 flow", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader, 1, 32, 1);
    await server.broker.declareQueue("stale-window", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    for (const [id, body] of [["first", "one"], ["second", "two"]]) {
      await server.broker.publish("", "stale-window", {
        id,
        body: Buffer.from(body),
        properties: {},
        exchange: "",
        routingKey: "stale-window",
        redelivered: false,
        deliveryAttempted: false,
      });
    }
    await attachLink(socket, reader, {
      name: "stale-window-consumer",
      handle: 5,
      role: true,
      receiverSettleMode: 1,
      source: terminus(0x28, "/queues/stale-window"),
    });
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: 0 },
        { type: "uint", value: 1 },
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 2 },
      ]),
    }));
    const first = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(first.name, "transfer");
    assert.deepEqual(decodeAmqp10Message(first.payload).bodySections, [{ type: "binary", value: Buffer.from("one") }]);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: 0 },
        { type: "uint", value: 1 },
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 2 },
      ]),
    }));
    const frameResult = await Promise.race([
      reader.readFrame().then((frame) => ({ frame })),
      new Promise((resolve) => setTimeout(() => resolve({ timeout: true }), 150)),
    ]);
    assert.deepEqual(frameResult, { timeout: true });
  });
});

test("completes AMQP 1.0 sender settlement in the receiver second phase", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    await server.broker.declareQueue("second-phase", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    await attachLink(socket, reader, {
      name: "second-phase-publisher",
      handle: 3,
      role: false,
      receiverSettleMode: 1,
      target: terminus(0x29, "/queues/second-phase"),
    });
    await reader.readFrame();
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("transfer", [
        { type: "uint", value: 3 },
        { type: "uint", value: 0 },
        { type: "binary", value: Buffer.from("second-phase-delivery") },
        { type: "uint", value: 0 },
        { type: "boolean", value: false },
      ], amqp10Message(Buffer.from("accepted"))),
    }));
    const firstDisposition = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(firstDisposition.name, "disposition");
    assert.equal(firstDisposition.fields[0]?.value, true);
    assert.equal(firstDisposition.fields[3]?.value, false);
    assert.equal(outcomeName(firstDisposition.fields[4]), "accepted");

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("disposition", [
        { type: "boolean", value: false },
        { type: "uint", value: 0 },
        { type: "null" },
        { type: "boolean", value: true },
        { type: "described", descriptor: { type: "ulong", value: 0x24n }, value: { type: "list", value: [] } },
      ]),
    }));
    const secondDisposition = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(secondDisposition.name, "disposition");
    assert.equal(secondDisposition.fields[0]?.value, true);
    assert.equal(secondDisposition.fields[3]?.value, true);
    assert.equal(outcomeName(secondDisposition.fields[4]), "accepted");
    assert.equal((await server.broker.takeMessage("second-phase", "test-client")).message?.body.toString(), "accepted");
  });
});

test("requeues AMQP 1.0 modified quorum deliveries with updated message annotations", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    await server.broker.declareQueue("modified-quorum", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    await server.broker.publish("", "modified-quorum", {
      id: "modified-quorum-message",
      body: Buffer.from("retry-me"),
      properties: { headers: [["x-original", { type: "longstr", value: "kept" }]] },
      exchange: "",
      routingKey: "modified-quorum",
      redelivered: false,
      deliveryAttempted: false,
    });
    await attachLink(socket, reader, {
      name: "modified-quorum-consumer",
      handle: 5,
      role: true,
      receiverSettleMode: 1,
      source: terminus(0x28, "/queues/modified-quorum"),
    });
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 1 },
      ]),
    }));
    const first = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(first.name, "transfer");
    const firstDeliveryId = first.fields[1].value;

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("disposition", [
        { type: "boolean", value: true },
        { type: "uint", value: firstDeliveryId },
        { type: "null" },
        { type: "boolean", value: false },
        {
          type: "described",
          descriptor: { type: "ulong", value: 0x27n },
          value: { type: "list", value: [
            { type: "boolean", value: true },
            { type: "boolean", value: false },
            { type: "map", value: [[
              { type: "symbol", value: "x-retry-note" },
              { type: "string", value: "attempt-two" },
            ]] },
          ] },
        },
      ]),
    }));
    const settlement = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(settlement.name, "disposition");
    assert.equal(settlement.fields[0]?.value, false);
    assert.equal(settlement.fields[3]?.value, true);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: 1 },
        { type: "uint", value: 32 },
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 5 },
        { type: "uint", value: 1 },
        { type: "uint", value: 1 },
      ]),
    }));
    const redelivery = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(redelivery.name, "transfer");
    assert.equal(redelivery.fields[1]?.value, (firstDeliveryId + 1) >>> 0);
    const redeliveredMessage = decodeAmqp10Message(redelivery.payload);
    assert.deepEqual(redeliveredMessage.annotations?.filter(([key]) => (
      key.type === "symbol" && (key.value === "x-original" || key.value === "x-retry-note")
    )), [
      [{ type: "symbol", value: "x-original" }, { type: "string", value: "kept" }],
      [{ type: "symbol", value: "x-retry-note" }, { type: "string", value: "attempt-two" }],
    ]);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("disposition", [
        { type: "boolean", value: true },
        { type: "uint", value: redelivery.fields[1].value },
        { type: "null" },
        { type: "boolean", value: true },
        { type: "described", descriptor: { type: "ulong", value: 0x24n }, value: { type: "list", value: [] } },
      ]),
    }));
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("end", []),
    }));
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "end");
    assert.equal((await server.broker.queueStats("modified-quorum", "test-client")).messageCount, 0);
  }, { defaultQueueType: "quorum" });
});

test("claims AMQP 1.0 deferred quorum messages before available backlog", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    await server.broker.declareQueue("deferred-quorum", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    for (const [id, body] of [
      ["deferred-message", "wait-for-order"],
      ["backlog-message", "ordinary-backlog"],
    ]) {
      await server.broker.publish("", "deferred-quorum", {
        id,
        body: Buffer.from(body),
        ...(id === "deferred-message" ? { amqp10Message: amqp10Message(Buffer.from(body)) } : {}),
        properties: {},
        exchange: "",
        routingKey: "deferred-quorum",
        redelivered: false,
        deliveryAttempted: false,
      });
    }
    const attached = await attachLink(socket, reader, {
      name: "deferred-quorum-consumer",
      handle: 5,
      role: true,
      receiverSettleMode: 1,
      source: terminus(0x28, "/queues/deferred-quorum"),
    });
    const source = attached.performative.fields[5];
    assert.equal(source?.type, "described");
    assert.equal(source.value.type, "list");
    const capabilities = source.value.value[10];
    assert.equal(capabilities?.type, "array");
    assert.ok(capabilities.value.some((item) => (
      item.type === "symbol" && item.value === "rabbitmq:deferral-tokens"
    )));

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 1 },
      ]),
    }));
    const first = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(first.name, "transfer");
    assert.equal(decodeAmqp10Message(first.payload).bodySections[0].value.toString(), "wait-for-order");

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("disposition", [
        { type: "boolean", value: true },
        { type: "uint", value: first.fields[1].value },
        { type: "null" },
        { type: "boolean", value: false },
        {
          type: "described",
          descriptor: { type: "ulong", value: 0x27n },
          value: { type: "list", value: [
            { type: "boolean", value: true },
            { type: "boolean", value: false },
            { type: "map", value: [
              [{ type: "symbol", value: "x-opt-deferral-token" }, { type: "string", value: "order-42" }],
              [{ type: "symbol", value: "x-opt-delivery-time" }, { type: "timestamp", value: BigInt(Date.now() + 60_000) }],
            ] },
          ] },
        },
      ]),
    }));
    const settlement = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(settlement.name, "disposition");
    assert.equal(settlement.fields[0]?.value, false);
    assert.equal(settlement.fields[3]?.value, true);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: 1 },
        { type: "uint", value: 32 },
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 5 },
        { type: "uint", value: 1 },
        { type: "uint", value: 2 },
        { type: "null" },
        { type: "boolean", value: false },
        { type: "null" },
        { type: "map", value: [[
          { type: "symbol", value: "rabbitmq:deferral-tokens" },
          {
            type: "array",
            elementType: "string",
            value: [{ type: "string", value: "order-42" }],
          },
        ]] },
      ]),
    }));
    const deferred = decodeAmqp10Performative((await reader.readFrame()).payload);
    const backlog = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(deferred.name, "transfer");
    assert.equal(backlog.name, "transfer");
    const deferredMessage = decodeAmqp10Message(deferred.payload);
    assert.equal(deferredMessage.bodySections[0].value.toString(), "wait-for-order");
    assert.ok(deferredMessage.annotations.some(([key, value]) => (
      key.type === "symbol"
      && key.value === "x-opt-deferral-token"
      && value.type === "string"
      && value.value === "order-42"
    )));
    assert.ok(deferredMessage.annotations.some(([key, value]) => (
      key.type === "symbol"
      && key.value === "x-delivery-count"
      && value.type === "long"
      && value.value === 1n
    )));
    assert.equal(decodeAmqp10Message(backlog.payload).bodySections[0].value.toString(), "ordinary-backlog");

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("disposition", [
        { type: "boolean", value: true },
        { type: "uint", value: deferred.fields[1].value },
        { type: "null" },
        { type: "boolean", value: false },
        { type: "described", descriptor: { type: "ulong", value: 0x26n }, value: { type: "list", value: [] } },
      ]),
    }));
    const released = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(released.name, "disposition");
    assert.equal(released.fields[0]?.value, false);
    assert.equal(released.fields[3]?.value, true);

    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: 2 },
        { type: "uint", value: 32 },
        { type: "uint", value: 0 },
        { type: "uint", value: 32 },
        { type: "uint", value: 5 },
        { type: "uint", value: 2 },
        { type: "uint", value: 3 },
        { type: "null" },
        { type: "boolean", value: false },
        { type: "null" },
        { type: "map", value: [[
          { type: "symbol", value: "rabbitmq:deferral-tokens" },
          {
            type: "array",
            elementType: "string",
            value: [{ type: "string", value: "order-42" }],
          },
        ]] },
      ]),
    }));
    const reclaimed = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(reclaimed.name, "transfer");
    assert.equal(decodeAmqp10Message(reclaimed.payload).bodySections[0].value.toString(), "wait-for-order");

    for (const delivery of [reclaimed, backlog]) {
      socket.write(encodeAmqp10Frame({
        type: AMQP10_FRAME_TYPE_AMQP,
        channel: 1,
        payload: encodeAmqp10Performative("disposition", [
          { type: "boolean", value: true },
          { type: "uint", value: delivery.fields[1].value },
          { type: "null" },
          { type: "boolean", value: false },
          { type: "described", descriptor: { type: "ulong", value: 0x24n }, value: { type: "list", value: [] } },
        ]),
      }));
      const accepted = decodeAmqp10Performative((await reader.readFrame()).payload);
      assert.equal(accepted.name, "disposition");
      assert.equal(accepted.fields[3]?.value, true);
    }
    assert.equal((await server.broker.queueStats("deferred-quorum", "test-client")).messageCount, 0);
  }, { defaultQueueType: "quorum" });
});

test("drops an AMQP 1.0 modified delivery marked undeliverable here", async () => {
  await withServer(async ({ server, socket, reader }) => {
    await startSasl(socket, reader);
    await openConnection(socket, reader);
    await beginSession(socket, reader);
    await server.broker.declareQueue("undeliverable", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "test-client", false);
    await server.broker.publish("", "undeliverable", {
      id: "undeliverable-message",
      body: Buffer.from("drop-me"),
      properties: {},
      exchange: "",
      routingKey: "undeliverable",
      redelivered: false,
      deliveryAttempted: false,
    });
    await attachLink(socket, reader, {
      name: "undeliverable-consumer",
      handle: 5,
      role: true,
      receiverSettleMode: 1,
      source: terminus(0x28, "/queues/undeliverable"),
    });
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("flow", [
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "uint", value: 5 },
        { type: "uint", value: 0 },
        { type: "uint", value: 1 },
      ]),
    }));
    const delivery = decodeAmqp10Performative((await reader.readFrame()).payload);
    assert.equal(delivery.name, "transfer");
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("disposition", [
        { type: "boolean", value: true },
        { type: "uint", value: delivery.fields[1].value },
        { type: "null" },
        { type: "boolean", value: true },
        {
          type: "described",
          descriptor: { type: "ulong", value: 0x27n },
          value: { type: "list", value: [
            { type: "boolean", value: false },
            { type: "boolean", value: true },
          ] },
        },
      ]),
    }));
    socket.write(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 1,
      payload: encodeAmqp10Performative("end", []),
    }));
    assert.equal(decodeAmqp10Performative((await reader.readFrame()).payload).name, "end");
    assert.equal((await server.broker.queueStats("undeliverable", "test-client")).messageCount, 0);
  });
});
