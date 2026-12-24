import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createConnection, createServer } from "node:net";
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
  encodeAmqp10Frame,
  encodeAmqp10Performative,
  encodeAmqp10ProtocolHeader,
} from "../dist/index.js";

const certificate = readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url));
const privateKey = readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url));
const tls = { key: privateKey, cert: certificate, ca: certificate };
const secret = "rabbitmq-typescript-sole-connection-cluster-test-secret";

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

async function allocatePorts(count) {
  const ports = [];
  for (let index = 0; index < count; index += 1) {
    const listener = createServer();
    listener.listen(0, "127.0.0.1");
    await once(listener, "listening");
    ports.push(listener.address().port);
    await new Promise((resolve, reject) => listener.close((error) => error ? reject(error) : resolve()));
  }
  return ports;
}

async function openSoleConnection(port, containerId, policy) {
  const socket = createConnection({ host: "127.0.0.1", port });
  const reader = createFrameReader(socket);
  await once(socket, "connect");
  socket.write(encodeAmqp10ProtocolHeader(AMQP10_SASL_HEADER));
  assert.deepEqual(await reader.readExactly(8), encodeAmqp10ProtocolHeader(AMQP10_SASL_HEADER));
  const mechanisms = await reader.readFrame();
  assert.equal(mechanisms.type, AMQP10_FRAME_TYPE_SASL);
  socket.write(encodeAmqp10Frame({
    type: AMQP10_FRAME_TYPE_SASL,
    channel: 0,
    payload: encodeAmqp10Performative("sasl-init", [
      { type: "symbol", value: "PLAIN" },
      { type: "binary", value: Buffer.from("\0guest\0guest") },
    ]),
  }));
  const outcome = decodeAmqp10Performative((await reader.readFrame()).payload);
  assert.deepEqual(outcome.fields, [{ type: "ubyte", value: 0 }]);

  socket.write(encodeAmqp10ProtocolHeader(AMQP10_AMQP_HEADER));
  assert.deepEqual(await reader.readExactly(8), encodeAmqp10ProtocolHeader(AMQP10_AMQP_HEADER));
  const properties = policy === undefined
    ? { type: "null" }
    : {
      type: "map",
      value: [[
        { type: "symbol", value: "sole-connection-enforcement-policy" },
        { type: "uint", value: policy === "close-existing" ? 1 : 0 },
      ]],
    };
  socket.write(encodeAmqp10Frame({
    type: AMQP10_FRAME_TYPE_AMQP,
    channel: 0,
    payload: encodeAmqp10Performative("open", [
      { type: "string", value: containerId },
      { type: "string", value: "/" },
      { type: "uint", value: 131_072 },
      { type: "ushort", value: 32 },
      { type: "null" },
      { type: "null" },
      { type: "null" },
      { type: "null" },
      {
        type: "array",
        elementType: "symbol",
        value: [{ type: "symbol", value: "sole-connection-for-container" }],
      },
      properties,
    ]),
  }));
  return { socket, reader, open: decodeAmqp10Performative((await reader.readFrame()).payload) };
}

function soleConnectionError(performative) {
  assert.equal(performative.name, "close");
  const fields = performative.fields[0]?.value?.value;
  return {
    condition: fields?.[0]?.value,
    info: fields?.[2]?.value,
  };
}

test("enforces AMQP 1.0 container uniqueness across clustered broker nodes", { timeout: 60_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-sole-connection-"));
  const ports = await allocatePorts(3);
  const members = ["node-a", "node-b", "node-c"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: ports[index],
  }));
  const servers = members.map((member) => createRabbitMqServer({
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    cluster: {
      nodeId: member.id,
      members,
      secret,
      tls,
    },
  }));
  const clients = [];
  try {
    const addresses = await Promise.all(servers.map((server) => server.listen()));
    const first = await openSoleConnection(addresses[0].port, "cluster-service");
    clients.push(first.socket);
    assert.equal(first.open.name, "open");
    assert.deepEqual(first.open.fields[7]?.value, [
      { type: "symbol", value: "LINK_PAIR_V1_0" },
      { type: "symbol", value: "sole-connection-for-container" },
    ]);

    const refused = await openSoleConnection(addresses[1].port, "cluster-service");
    clients.push(refused.socket);
    assert.equal(refused.open.name, "open");
    assert.equal(refused.open.fields[9]?.value.at(-1)?.[0]?.value, "amqp:connection-establishment-failed");
    const refusedError = soleConnectionError(decodeAmqp10Performative((await refused.reader.readFrame()).payload));
    assert.equal(refusedError.condition, "amqp:invalid-field");
    assert.deepEqual(refusedError.info, [[
      { type: "symbol", value: "invalid-field" },
      { type: "symbol", value: "container-id" },
    ]]);
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert.equal(first.socket.destroyed, false);

    const openOrder = [];
    const displacedFramePromise = readFrameWithTimeout(first.reader, 5_000).then((frame) => {
      openOrder.push("displaced");
      return frame;
    });
    const replacementPromise = openSoleConnection(addresses[2].port, "cluster-service", "close-existing")
      .then((connection) => {
        openOrder.push("replacement");
        return connection;
      });
    const [displacedFrame, replacement] = await Promise.all([displacedFramePromise, replacementPromise]);
    clients.push(replacement.socket);
    assert.equal(replacement.open.name, "open");
    assert.deepEqual(openOrder, ["displaced", "replacement"]);
    const displacedError = soleConnectionError(
      decodeAmqp10Performative(displacedFrame.payload),
    );
    assert.equal(displacedError.condition, "amqp:resource-locked");
    assert.deepEqual(displacedError.info, [[
      { type: "symbol", value: "sole-connection-enforcement" },
      { type: "boolean", value: true },
    ]]);
  } finally {
    for (const socket of clients) socket.destroy();
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});
