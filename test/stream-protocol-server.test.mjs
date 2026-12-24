import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createConnection } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { connect as createTlsConnection } from "node:tls";
import test from "node:test";
import amqplib from "amqplib";
import {
  RabbitMqStreamFrameDecoder,
  RabbitMqStreamReader,
  RabbitMqStreamWriter,
  createRabbitMqServer,
  encodeAmqp10Message,
  encodeRabbitMqStreamFrame,
} from "../dist/index.js";

function createFrameReader(socket) {
  const decoder = new RabbitMqStreamFrameDecoder({ maxFrameSize: 0 });
  const frames = [];
  const waiters = [];
  let failure;
  socket.on("data", (chunk) => {
    try {
      frames.push(...decoder.push(chunk));
      while (frames.length > 0 && waiters.length > 0) waiters.shift().resolve(frames.shift());
    } catch (error) {
      failure = error;
      for (const waiter of waiters.splice(0)) waiter.reject(error);
    }
  });
  socket.on("error", (error) => {
    failure = error;
    for (const waiter of waiters.splice(0)) waiter.reject(error);
  });
  socket.on("close", () => {
    failure ??= new Error("Stream server closed the socket");
    for (const waiter of waiters.splice(0)) waiter.reject(failure);
  });
  return () => {
    const frame = frames.shift();
    if (frame !== undefined) return Promise.resolve(frame);
    if (failure !== undefined) return Promise.reject(failure);
    return new Promise((resolve, reject) => waiters.push({ resolve, reject }));
  };
}

function sendFrame(socket, key, payload = Buffer.alloc(0), version = 1) {
  socket.write(encodeRabbitMqStreamFrame({ key, version, payload }, { maxFrameSize: 0 }));
}

function requestPayload(correlationId, build = () => undefined) {
  const writer = new RabbitMqStreamWriter().writeUint32(correlationId);
  build(writer);
  return writer.toBuffer();
}

async function connectAndOpen(
  server,
  username = "guest",
  password = "guest",
  virtualHost = "/",
  useTls = false,
  expectedOpenCode = 1,
  tuneKey = 0x8014,
) {
  const address = await server.listen();
  const streamAddress = useTls ? server.streamTlsAddress() : server.streamAddress();
  const socket = useTls
    ? createTlsConnection({ host: "127.0.0.1", port: streamAddress.port, rejectUnauthorized: false })
    : createConnection(streamAddress.port, "127.0.0.1");
  await once(socket, useTls ? "secureConnect" : "connect");
  const readFrame = createFrameReader(socket);

  sendFrame(socket, 0x0011, requestPayload(1, (writer) => writer.writeArray([], () => undefined)));
  let frame = await readFrame();
  assert.equal(frame.key, 0x8011);
  let reader = new RabbitMqStreamReader(frame.payload);
  assert.equal(reader.readUint32(), 1);
  assert.equal(reader.readUint16(), 1);
  const properties = new Map(reader.readArray((values) => [values.readString(), values.readString()]));
  assert.equal(properties.get("version"), "4.4.2");
  reader.expectEnd();

  sendFrame(socket, 0x0012, requestPayload(2));
  frame = await readFrame();
  assert.equal(frame.key, 0x8012);
  reader = new RabbitMqStreamReader(frame.payload);
  assert.equal(reader.readUint32(), 2);
  assert.equal(reader.readUint16(), 1);
  assert.deepEqual(reader.readArray((values) => values.readString()), ["PLAIN"]);
  reader.expectEnd();

  sendFrame(socket, 0x0013, requestPayload(3, (writer) => {
    writer.writeString("PLAIN").writeBytes(Buffer.from(`\0${username}\0${password}`));
  }));
  frame = await readFrame();
  assert.equal(frame.key, 0x8013);
  reader = new RabbitMqStreamReader(frame.payload);
  assert.equal(reader.readUint32(), 3);
  assert.equal(reader.readUint16(), 1);
  assert.equal(reader.readBytes(), null);
  reader.expectEnd();

  frame = await readFrame();
  assert.equal(frame.key, 0x0014);
  reader = new RabbitMqStreamReader(frame.payload);
  const frameMax = reader.readUint32();
  const heartbeat = reader.readUint32();
  reader.expectEnd();
  sendFrame(socket, tuneKey, new RabbitMqStreamWriter().writeUint32(frameMax).writeUint32(heartbeat).toBuffer());

  sendFrame(socket, 0x0015, requestPayload(4, (writer) => writer.writeString(virtualHost)));
  frame = await readFrame();
  assert.equal(frame.key, 0x8015);
  reader = new RabbitMqStreamReader(frame.payload);
  assert.equal(reader.readUint32(), 4);
  assert.equal(reader.readUint16(), expectedOpenCode);
  assert.deepEqual(reader.readArray((values) => [values.readString(), values.readString()]), []);
  reader.expectEnd();
  assert.ok(address.port > 0);
  return { socket, readFrame, streamAddress };
}

test("accepts a Tune answer that uses the request key", async () => {
  const server = createRabbitMqServer({ host: "127.0.0.1", port: 0, stream: { host: "127.0.0.1", port: 0 } });
  try {
    const { socket } = await connectAndOpen(server, "guest", "guest", "/", false, 1, 0x0014);
    socket.destroy();
  } finally {
    await server.close();
  }
});

test("serves Stream authentication, tuning, open, metadata, create, and delete", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-stream-protocol-"));
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    stream: { port: 0, heartbeat: 0 },
    management: { host: "127.0.0.1", port: 0 },
    dataDirectory,
    onError: (error) => assert.fail(error.message),
  });
  let socket;
  let amqpConnection;
  let channel;
  try {
    const connection = await connectAndOpen(server);
    socket = connection.socket;
    assert.ok(connection.streamAddress.port > 0);

    sendFrame(socket, 0x000d, requestPayload(5, (writer) => {
      writer.writeString("stream-test").writeArray([
        ["max-length-bytes", "10000"],
        ["max-age", "7D"],
      ], (values, [key, value]) => values.writeString(key).writeString(value));
    }));
    let frame = await connection.readFrame();
    assert.equal(frame.key, 0x800d);
    let reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 5);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();
    assert.equal(server.broker.getQueue("stream-test", "stream-protocol-test").queueType, "stream");

    sendFrame(socket, 0x001c, requestPayload(52, (writer) => writer.writeString("stream-test")));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x801c);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 52);
    assert.equal(reader.readUint16(), 0x13);
    assert.deepEqual(reader.readArray((values) => [values.readString(), values.readInt64()]), []);
    reader.expectEnd();

    sendFrame(socket, 0x001f, requestPayload(53, (writer) => writer
      .writeString("stream-test")
      .writeUint16(1)
      .writeArray([], () => undefined)));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x801f);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 53);
    assert.equal(reader.readUint16(), 1);
    assert.equal(reader.readUint16(), 4);
    assert.equal(reader.readUint64(), 0n);
    reader.expectEnd();

    sendFrame(socket, 0x000d, requestPayload(51, (writer) => writer
      .writeString("stream-test")
      .writeArray([], () => undefined)));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x800d);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 51);
    assert.equal(reader.readUint16(), 0x05);
    reader.expectEnd();

    sendFrame(socket, 0x0001, requestPayload(8, (writer) => writer
      .writeUint8(9)
      .writeString("protocol-test")
      .writeString("stream-test")));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x8001);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 8);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();

    const streamMessage = encodeAmqp10Message([[
      "data",
      { type: "binary", value: Buffer.from("published over the Stream protocol") },
    ]]);
    sendFrame(socket, 0x0002, new RabbitMqStreamWriter()
      .writeUint8(9)
      .writeArray([{ publishingId: 100n, filterValue: "events", message: streamMessage }], (writer, item) => {
        writer.writeUint64(item.publishingId)
          .writeString(item.filterValue)
          .writeBytes(item.message);
      })
      .toBuffer(), 2);
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x0003);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint8(), 9);
    assert.deepEqual(reader.readArray((values) => values.readUint64()), [100n]);
    reader.expectEnd();

    sendFrame(socket, 0x0005, requestPayload(9, (writer) => writer
      .writeString("protocol-test")
      .writeString("stream-test")));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x8005);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 9);
    assert.equal(reader.readUint16(), 1);
    assert.equal(reader.readUint64(), 100n);
    reader.expectEnd();

    const secondPublisherConnection = await connectAndOpen(server);
    sendFrame(secondPublisherConnection.socket, 0x0005, requestPayload(91, (writer) => writer
      .writeString("protocol-test")
      .writeString("stream-test")));
    frame = await secondPublisherConnection.readFrame();
    assert.equal(frame.key, 0x8005);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 91);
    assert.equal(reader.readUint16(), 1);
    assert.equal(reader.readUint64(), 100n);
    reader.expectEnd();
    secondPublisherConnection.socket.destroy();

    const secondStreamMessage = encodeAmqp10Message([[
      "data",
      { type: "binary", value: Buffer.from("second Stream protocol message") },
    ]]);
    sendFrame(socket, 0x0002, new RabbitMqStreamWriter()
      .writeUint8(9)
      .writeArray([{ publishingId: 101n, filterValue: "ignored", message: secondStreamMessage }], (writer, item) => {
        writer.writeUint64(item.publishingId)
          .writeString(item.filterValue)
          .writeBytes(item.message);
      })
      .toBuffer(), 2);
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x0003);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint8(), 9);
    assert.deepEqual(reader.readArray((values) => values.readUint64()), [101n]);
    reader.expectEnd();

    const thirdStreamMessage = encodeAmqp10Message([[
      "data",
      { type: "binary", value: Buffer.from("third Stream protocol message") },
    ]]);
    sendFrame(socket, 0x0002, new RabbitMqStreamWriter()
      .writeUint8(9)
      .writeArray([{ publishingId: 102n, filterValue: "events", message: thirdStreamMessage }], (writer, item) => {
        writer.writeUint64(item.publishingId)
          .writeString(item.filterValue)
          .writeBytes(item.message);
      })
      .toBuffer(), 2);
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x0003);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint8(), 9);
    assert.deepEqual(reader.readArray((values) => values.readUint64()), [102n]);
    reader.expectEnd();

    sendFrame(socket, 0x001c, requestPayload(54, (writer) => writer.writeString("stream-test")));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x801c);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 54);
    assert.equal(reader.readUint16(), 1);
    assert.deepEqual(reader.readArray((values) => [values.readString(), values.readInt64()]), [
      ["first_chunk_id", 0n],
      ["last_chunk_id", 2n],
      ["committed_chunk_id", 2n],
    ]);
    reader.expectEnd();

    sendFrame(socket, 0x001f, requestPayload(55, (writer) => writer
      .writeString("stream-test")
      .writeUint16(4)
      .writeUint64(1n)
      .writeArray([["filter.0", "events"]], (values, [key, value]) => values.writeString(key).writeString(value))));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x801f);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 55);
    assert.equal(reader.readUint16(), 1);
    assert.equal(reader.readUint16(), 4);
    assert.equal(reader.readUint64(), 2n);
    reader.expectEnd();

    sendFrame(socket, 0x0007, requestPayload(10, (writer) => writer
      .writeUint8(7)
      .writeString("stream-test")
      .writeUint16(1)
      .writeUint16(1)
      .writeArray([["filter.0", "events"]], (values, [key, value]) => values.writeString(key).writeString(value))));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x8007);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 10);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();

    frame = await connection.readFrame();
    assert.equal(frame.key, 0x0008);
    const firstDelivery = decodeStreamDelivery(frame);
    assert.equal(firstDelivery.subscriptionId, 7);
    assert.equal(firstDelivery.offset, 0n);
    assert.ok(firstDelivery.message.includes(Buffer.from("published over the Stream protocol")));

    sendFrame(socket, 0x0007, requestPayload(11, (writer) => writer
      .writeUint8(7)
      .writeString("stream-test")
      .writeUint16(1)
      .writeUint16(0)
      .writeArray([], () => undefined)));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x8007);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 11);
    assert.equal(reader.readUint16(), 0x03);
    reader.expectEnd();

    sendFrame(socket, 0x000b, requestPayload(12, (writer) => writer
      .writeString("missing-reader")
      .writeString("stream-test")));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x800b);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 12);
    assert.equal(reader.readUint16(), 0x13);
    assert.equal(reader.readUint64(), 0n);
    reader.expectEnd();

    sendFrame(socket, 0x0009, new RabbitMqStreamWriter().writeUint8(7).writeInt16(1).toBuffer());
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x0008);
    const secondDelivery = decodeStreamDelivery(frame);
    assert.equal(secondDelivery.subscriptionId, 7);
    assert.equal(secondDelivery.offset, 2n);
    assert.ok(secondDelivery.message.includes(Buffer.from("third Stream protocol message")));

    sendFrame(socket, 0x000a, new RabbitMqStreamWriter()
      .writeString("protocol-reader")
      .writeString("stream-test")
      .writeUint64(secondDelivery.offset)
      .toBuffer());
    sendFrame(socket, 0x000b, requestPayload(13, (writer) => writer
      .writeString("protocol-reader")
      .writeString("stream-test")));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x800b);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 13);
    assert.equal(reader.readUint16(), 1);
    assert.equal(reader.readUint64(), 2n);
    reader.expectEnd();

    const offsetReaderConnection = await connectAndOpen(server);
    sendFrame(offsetReaderConnection.socket, 0x000b, requestPayload(201, (writer) => writer
      .writeString("protocol-reader")
      .writeString("stream-test")));
    frame = await offsetReaderConnection.readFrame();
    assert.equal(frame.key, 0x800b);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 201);
    assert.equal(reader.readUint16(), 1);
    assert.equal(reader.readUint64(), 2n);
    reader.expectEnd();
    offsetReaderConnection.socket.destroy();

    sendFrame(socket, 0x000c, requestPayload(14, (writer) => writer.writeUint8(7)));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x800c);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 14);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();

    sendFrame(socket, 0x0009, new RabbitMqStreamWriter().writeUint8(7).writeInt16(1).toBuffer());
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x8009);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint16(), 0x04);
    assert.equal(reader.readUint8(), 7);
    reader.expectEnd();

    amqpConnection = await amqplib.connect({
      hostname: "127.0.0.1",
      port: server.address().port,
      username: "guest",
      password: "guest",
      heartbeat: 0,
    });
    channel = await amqpConnection.createChannel();
    await channel.prefetch(1);
    let resolveDelivery;
    const deliveryPromise = new Promise((resolve) => { resolveDelivery = resolve; });
    await channel.consume("stream-test", (message) => {
      if (message !== null) resolveDelivery(message);
    }, { noAck: false, arguments: { "x-stream-offset": "first" } });
    const delivery = await Promise.race([
      deliveryPromise,
      new Promise((_, reject) => setTimeout(() => reject(new Error("Stream message was not delivered over AMQP")), 2_000)),
    ]);
    assert.equal(delivery.content.toString(), "published over the Stream protocol");
    assert.equal(delivery.properties.headers["x-stream-filter-value"], "events");
    channel.ack(delivery);
    await channel.close();
    await amqpConnection.close();

    const managementAddress = server.managementAddress();
    assert.ok(managementAddress && typeof managementAddress === "object");
    const connectionResponse = await fetch(`http://127.0.0.1:${managementAddress.port}/api/connections`, {
      headers: { authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}` },
    });
    const connectionDetails = await connectionResponse.json();
    assert.equal(connectionResponse.status, 200);
    assert.equal(connectionDetails.length, 1);
    assert.equal(connectionDetails[0].protocol, "RabbitMQ Stream");
    assert.equal(connectionDetails[0].vhost, "/");

    sendFrame(socket, 0x000f, requestPayload(6, (writer) => writer.writeArray(
      ["stream-test", "missing", "ordinary"],
      (values, stream) => values.writeString(stream),
    )));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x800f);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 6);
    assert.deepEqual(reader.readArray((values) => [values.readUint16(), values.readString(), values.readUint32()]), [
      [0, connection.streamAddress.address, connection.streamAddress.port],
    ]);
    assert.deepEqual(reader.readArray((values) => ({
      stream: values.readString(),
      code: values.readUint16(),
      leader: values.readUint16(),
      replicas: values.readArray((replicas) => replicas.readUint16()),
    })), [
      { stream: "stream-test", code: 1, leader: 0, replicas: [] },
      { stream: "missing", code: 2, leader: 0xffff, replicas: [] },
      { stream: "ordinary", code: 2, leader: 0xffff, replicas: [] },
    ]);
    reader.expectEnd();

    sendFrame(socket, 0x000e, requestPayload(7, (writer) => writer.writeString("stream-test")));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x800e);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 7);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();
    assert.equal(server.broker.hasQueue("stream-test"), false);
  } finally {
    socket?.destroy();
    await channel?.close().catch(() => undefined);
    await amqpConnection?.close().catch(() => undefined);
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("routes Stream publisher context through the RabbitMQ firehose exchange", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-stream-firehose-"));
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    stream: { port: 0, heartbeat: 0 },
    dataDirectory,
    onError: (error) => assert.fail(error.message),
  });
  let socket;
  try {
    const connection = await connectAndOpen(server);
    socket = connection.socket;
    await server.broker.declareQueue("stream-firehose-events", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "stream-firehose-test", false);
    await server.broker.bindQueue(
      "stream-firehose-events",
      "amq.rabbitmq.trace",
      "publish.#",
      [],
      "stream-firehose-test",
    );
    await server.broker.bindQueue(
      "stream-firehose-events",
      "amq.rabbitmq.trace",
      "deliver.#",
      [],
      "stream-firehose-test",
    );

    sendFrame(socket, 0x000d, requestPayload(5, (writer) => writer
      .writeString("stream-firehose-source")
      .writeArray([], () => undefined)));
    let frame = await connection.readFrame();
    let reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x800d);
    assert.equal(reader.readUint32(), 5);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();

    sendFrame(socket, 0x0001, requestPayload(6, (writer) => writer
      .writeUint8(9)
      .writeString("firehose-publisher")
      .writeString("stream-firehose-source")));
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x8001);
    assert.equal(reader.readUint32(), 6);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();

    server.broker.setTracingEnabled(true);
    const body = Buffer.from("Stream firehose payload");
    const streamMessage = encodeAmqp10Message([["data", { type: "binary", value: body }]]);
    sendFrame(socket, 0x0002, new RabbitMqStreamWriter()
      .writeUint8(9)
      .writeArray([{ publishingId: 1n, message: streamMessage }], (writer, item) => {
        writer.writeUint64(item.publishingId).writeBytes(item.message);
      })
      .toBuffer());
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x0003);
    assert.equal(reader.readUint8(), 9);
    assert.deepEqual(reader.readArray((values) => values.readUint64()), [1n]);
    reader.expectEnd();

    sendFrame(socket, 0x0007, requestPayload(7, (writer) => writer
      .writeUint8(3)
      .writeString("stream-firehose-source")
      .writeUint16(1)
      .writeUint16(1)
      .writeArray([], () => undefined)));
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x8007);
    assert.equal(reader.readUint32(), 7);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x0008);
    const delivery = decodeStreamDelivery(frame);
    assert.equal(delivery.subscriptionId, 3);
    assert.equal(delivery.offset, 0n);
    assert.ok(delivery.message.includes(body));

    server.broker.setTracingEnabled(false);
    const publishTrace = await server.broker.takeMessage("stream-firehose-events", "stream-firehose-test");
    const deliveryTrace = await server.broker.takeMessage("stream-firehose-events", "stream-firehose-test");
    assert.equal(publishTrace.message?.routingKey, "publish.");
    assert.equal(publishTrace.message?.body.toString(), body.toString());
    assert.equal(deliveryTrace.message?.routingKey, "deliver.stream-firehose-source");
    assert.equal(deliveryTrace.message?.body.toString(), body.toString());
    const publishTraceHeaders = publishTrace.message?.properties.headers ?? [];
    const deliveryTraceHeaders = deliveryTrace.message?.properties.headers ?? [];
    const connectionHeader = publishTraceHeaders.find(([name]) => name === "connection")?.[1].value;
    assert.equal(typeof connectionHeader, "string");
    assert.ok(connectionHeader.length > 0);
    assert.equal(publishTraceHeaders.find(([name]) => name === "channel")?.[1].value, 9);
    assert.equal(publishTraceHeaders.find(([name]) => name === "user")?.[1].value, "guest");
    assert.deepEqual(
      publishTraceHeaders.find(([name]) => name === "routed_queues")?.[1].value,
      [{ type: "longstr", value: "stream-firehose-source" }],
    );
    assert.equal(deliveryTraceHeaders.find(([name]) => name === "channel")?.[1].value, 3);
    assert.equal(deliveryTraceHeaders.find(([name]) => name === "user")?.[1].value, "guest");
    assert.equal(deliveryTraceHeaders.find(([name]) => name === "connection")?.[1].value, connectionHeader);
  } finally {
    server.broker.setTracingEnabled(false);
    socket?.destroy();
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("shares user connection limits between AMQP and Stream connections", async () => {
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    stream: { port: 0, heartbeat: 0 },
    management: { host: "127.0.0.1", port: 0 },
    users: { guest: "guest", limited: "limited-secret" },
    onError: (error) => assert.fail(error.message),
  });
  let amqpConnection;
  const streamSockets = [];
  try {
    await server.listen();
    const managementAddress = server.managementAddress();
    assert.ok(managementAddress && typeof managementAddress === "object");
    const configured = await fetch(
      `http://127.0.0.1:${managementAddress.port}/api/user-limits/limited/max-connections`,
      {
        method: "PUT",
        headers: {
          authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}`,
          "content-type": "application/json",
        },
        body: JSON.stringify({ value: 1 }),
      },
    );
    assert.equal(configured.status, 204);

    amqpConnection = await amqplib.connect({
      hostname: "127.0.0.1",
      port: server.address().port,
      username: "limited",
      password: "limited-secret",
      heartbeat: 0,
    });
    amqpConnection.on("error", () => undefined);
    const rejected = await connectAndOpen(server, "limited", "limited-secret", "/", false, 0x10);
    streamSockets.push(rejected.socket);
    await amqpConnection.close();

    const accepted = await connectAndOpen(server, "limited", "limited-secret");
    streamSockets.push(accepted.socket);
  } finally {
    for (const socket of streamSockets) socket.destroy();
    await amqpConnection?.close().catch(() => undefined);
    await server.close();
  }
});

test("lists cluster Stream connections, publishers, and consumers through the Management API", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-stream-management-"));
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    stream: { port: 0, heartbeat: 0 },
    management: { host: "127.0.0.1", port: 0 },
    dataDirectory,
    onError: (error) => assert.fail(error.message),
  });
  let socket;
  try {
    const connection = await connectAndOpen(server);
    socket = connection.socket;
    sendFrame(socket, 0x000d, requestPayload(5, (writer) => writer
      .writeString("stream-management-test")
      .writeArray([], () => undefined)));
    let frame = await connection.readFrame();
    assert.equal(frame.key, 0x800d);
    sendFrame(socket, 0x0001, requestPayload(6, (writer) => writer
      .writeUint8(4)
      .writeString("orders-producer")
      .writeString("stream-management-test")));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x8001);

    sendFrame(socket, 0x0002, new RabbitMqStreamWriter()
      .writeUint8(4)
      .writeArray([{ publishingId: 10n, message: encodeAmqp10Message([["data", { type: "binary", value: Buffer.from("order") }]]) }],
        (writer, item) => writer.writeUint64(item.publishingId).writeBytes(item.message))
      .toBuffer());
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x0003);

    sendFrame(socket, 0x0007, requestPayload(7, (writer) => writer
      .writeUint8(8)
      .writeString("stream-management-test")
      .writeUint16(1)
      .writeUint16(1)
      .writeArray([["consumer", "orders-reader"]], (values, [key, value]) => values.writeString(key).writeString(value))));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x8007);
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x0008);

    const managementAddress = server.managementAddress();
    assert.ok(managementAddress && typeof managementAddress === "object");
    const auth = `Basic ${Buffer.from("guest:guest").toString("base64")}`;
    const fetchJson = async (path) => {
      const response = await fetch(`http://127.0.0.1:${managementAddress.port}${path}`, {
        headers: { authorization: auth },
      });
      return { status: response.status, body: await response.json() };
    };

    const connections = await fetchJson("/api/stream/connections");
    assert.equal(connections.status, 200);
    assert.equal(connections.body.length, 1);
    assert.equal(connections.body[0].protocol, "RabbitMQ Stream");
    assert.equal(typeof connections.body[0].connected_at, "number");
    assert.equal(connections.body[0].publishers, 1);
    assert.equal(connections.body[0].subscriptions, 1);

    const publishers = await fetchJson("/api/stream/publishers/%2F/stream-management-test");
    assert.equal(publishers.status, 200);
    assert.deepEqual(publishers.body.map((publisher) => ({
      publisher_id: publisher.publisher_id,
      stream: publisher.stream,
      reference: publisher.reference,
      messages_published: publisher.messages_published,
      messages_confirmed: publisher.messages_confirmed,
      messages_errored: publisher.messages_errored,
    })), [{
      publisher_id: 4,
      stream: "stream-management-test",
      reference: "orders-producer",
      messages_published: 1,
      messages_confirmed: 1,
      messages_errored: 0,
    }]);

    const consumers = await fetchJson("/api/stream/consumers/%2F");
    assert.equal(consumers.status, 200);
    assert.equal(consumers.body.length, 1);
    assert.equal(consumers.body[0].subscription_id, 8);
    assert.equal(consumers.body[0].stream, "stream-management-test");
    assert.equal(consumers.body[0].messages_consumed, 1);
    assert.equal(consumers.body[0].offset, 0);
    assert.equal(consumers.body[0].offset_lag, 0);
    assert.equal(consumers.body[0].active, true);
    assert.equal(consumers.body[0].activity_status, "up");
    assert.equal(consumers.body[0].properties.consumer, "orders-reader");
    assert.equal(consumers.body[0].connection_details.user, "guest");

    const connectionConsumers = await fetchJson(
      `/api/stream/connections/%2F/${encodeURIComponent(connections.body[0].name)}/consumers?page_size=1`,
    );
    assert.equal(connectionConsumers.status, 200);
    assert.equal(connectionConsumers.body.length, 1);
    assert.equal(connectionConsumers.body[0].subscription_id, 8);

    const connectionPath = `/api/stream/connections/%2F/${encodeURIComponent(connections.body[0].name)}`;
    const closed = await fetch(`http://127.0.0.1:${managementAddress.port}${connectionPath}`, {
      method: "DELETE",
      headers: { authorization: auth },
    });
    assert.equal(closed.status, 204);
    if (!socket.destroyed) await new Promise((resolve) => socket.once("close", resolve));
    assert.equal(socket.destroyed, true);
  } finally {
    socket?.destroy();
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("closes Stream connections through the generic Management API route", async () => {
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    stream: { port: 0, heartbeat: 0 },
    management: { host: "127.0.0.1", port: 0 },
  });
  let connection;
  await server.listen();
  try {
    connection = await connectAndOpen(server);
    const managementAddress = server.managementAddress();
    assert.ok(managementAddress && typeof managementAddress === "object");
    const authorization = `Basic ${Buffer.from("guest:guest").toString("base64")}`;
    const connectionsResponse = await fetch(`http://127.0.0.1:${managementAddress.port}/api/connections`, {
      headers: { authorization },
    });
    const connections = await connectionsResponse.json();
    assert.equal(connectionsResponse.status, 200);
    assert.equal(connections.length, 1);
    assert.equal(connections[0].protocol, "RabbitMQ Stream");

    const closed = once(connection.socket, "close");
    const closeResponse = await fetch(
      `http://127.0.0.1:${managementAddress.port}/api/connections/${encodeURIComponent(connections[0].name)}`,
      { method: "DELETE", headers: { authorization, "x-reason": "stream maintenance" } },
    );
    assert.equal(closeResponse.status, 204);
    await closed;
  } finally {
    connection?.socket.destroy();
    await server.close();
  }
});

test("serves the Stream protocol through a dedicated TLS listener", async () => {
  const tlsOptions = {
    key: readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url)),
    cert: readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url)),
  };
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-stream-tls-metadata-"));
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    dataDirectory,
    stream: { port: 0, heartbeat: 0, tls: { port: 0, options: tlsOptions } },
    onError: (error) => assert.fail(error.message),
  });
  let socket;
  try {
    const connection = await connectAndOpen(server, "guest", "guest", "/", true);
    socket = connection.socket;
    const streamTlsAddress = server.streamTlsAddress();
    assert.ok(streamTlsAddress && typeof streamTlsAddress !== "string");
    assert.ok(connection.streamAddress.port > 0);
    assert.equal(connection.streamAddress.port, streamTlsAddress.port);
    await server.broker.declareQueue("stream-tls-metadata", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-queue-type", { type: "longstr", value: "stream" }]],
    }, "stream-tls-metadata-test", false);

    sendFrame(socket, 0x000f, requestPayload(5, (writer) => writer.writeArray(
      ["stream-tls-metadata"],
      (values, stream) => values.writeString(stream),
    )));
    const frame = await connection.readFrame();
    assert.equal(frame.key, 0x800f);
    const reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 5);
    assert.deepEqual(reader.readArray((values) => ({
      reference: values.readUint16(),
      host: values.readString(),
      port: values.readUint32(),
    })), [{ reference: 0, host: "127.0.0.1", port: streamTlsAddress.port }]);
    assert.deepEqual(reader.readArray((values) => ({
      name: values.readString(),
      code: values.readUint16(),
      leader: values.readUint16(),
      replicas: values.readArray((replicas) => replicas.readUint16()),
    })), [{ name: "stream-tls-metadata", code: 1, leader: 0, replicas: [] }]);
    reader.expectEnd();
  } finally {
    socket?.destroy();
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("reuses the main TLS certificates for the Stream TLS listener", async () => {
  const tlsOptions = {
    key: readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url)),
    cert: readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url)),
  };
  const server = createRabbitMqServer({
    port: 0,
    tls: { port: 0, options: tlsOptions },
    stream: { port: 0, tls: { port: 0 } },
    onError: (error) => assert.fail(error.message),
  });
  let socket;
  try {
    const connection = await connectAndOpen(server, "guest", "guest", "/", true);
    socket = connection.socket;
    assert.ok(server.tlsAddress());
    assert.ok(server.streamTlsAddress());
  } finally {
    socket?.destroy();
    await server.close();
  }
});

test("serves the Stream protocol in TLS-only mode", async () => {
  const tlsOptions = {
    key: readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url)),
    cert: readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url)),
  };
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    stream: { port: false, heartbeat: 0, tls: { port: 0, options: tlsOptions } },
    onError: (error) => assert.fail(error.message),
  });
  let socket;
  try {
    const connection = await connectAndOpen(server, "guest", "guest", "/", true);
    socket = connection.socket;
    assert.equal(server.streamAddress(), null);
    assert.ok(server.streamTlsAddress());
  } finally {
    socket?.destroy();
    await server.close();
  }
});

test("requires TLS certificates for a Stream TLS listener", () => {
  assert.throws(
    () => createRabbitMqServer({ stream: { tls: { port: 0 } } }),
    /stream\.tls\.options or tls\.options is required/,
  );
});

test("requires at least one Stream listener", () => {
  assert.throws(
    () => createRabbitMqServer({ stream: { port: false } }),
    /stream must configure a TCP or TLS listener/,
  );
});

test("serves super-stream topology, routing, and command versions", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-super-stream-"));
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    stream: { port: 0, heartbeat: 0, maxSuperStreamPartitions: 3 },
    dataDirectory,
    onError: (error) => assert.fail(error.message),
  });
  let socket;
  try {
    const connection = await connectAndOpen(server);
    socket = connection.socket;

    sendFrame(socket, 0x001b, requestPayload(301, (writer) => writer.writeArray([
      [0x0002, 1, 2],
      [0x0018, 1, 1],
    ], (values, [key, minVersion, maxVersion]) => {
      values.writeUint16(key).writeUint16(minVersion).writeUint16(maxVersion);
    })));
    let frame = await connection.readFrame();
    assert.equal(frame.key, 0x801b);
    let reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 301);
    assert.equal(reader.readUint16(), 1);
    const commandVersions = reader.readArray((values) => [
      values.readUint16(),
      values.readUint16(),
      values.readUint16(),
    ]);
    assert.deepEqual(commandVersions.find(([key]) => key === 0x0002), [0x0002, 1, 2]);
    assert.deepEqual(commandVersions.find(([key]) => key === 0x0018), [0x0018, 1, 1]);
    assert.deepEqual(commandVersions.find(([key]) => key === 0x001d), [0x001d, 1, 1]);
    reader.expectEnd();

    const partitions = ["orders-eu", "orders-us", "orders-apac"];
    const bindingKeys = ["eu", "us", "apac"];
    sendFrame(socket, 0x001d, requestPayload(302, (writer) => writer
      .writeString("orders")
      .writeArray(partitions, (values, partition) => values.writeString(partition))
      .writeArray(bindingKeys, (values, bindingKey) => values.writeString(bindingKey))
      .writeArray([["max-age", "7D"]], (values, [key, value]) => values.writeString(key).writeString(value))));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x801d);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 302);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();

    const exchange = server.broker.getExchange("orders");
    assert.equal(exchange.options.type, "direct");
    assert.deepEqual(exchange.options.arguments, [["x-super-stream", { type: "bool", value: true }]]);
    for (const partition of partitions) {
      const queue = server.broker.getQueue(partition, "super-stream-test");
      assert.equal(queue.queueType, "stream");
      assert.deepEqual(queue.options.arguments.find(([key]) => key === "x-queue-leader-locator"), [
        "x-queue-leader-locator",
        { type: "longstr", value: "balanced" },
      ]);
    }
    assert.deepEqual(exchange.queueBindings.map((binding) => binding.arguments[0]), [
      ["x-stream-partition-order", { type: "long", value: 0n }],
      ["x-stream-partition-order", { type: "long", value: 1n }],
      ["x-stream-partition-order", { type: "long", value: 2n }],
    ]);

    sendFrame(socket, 0x0019, requestPayload(303, (writer) => writer.writeString("orders")));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x8019);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 303);
    assert.equal(reader.readUint16(), 1);
    assert.deepEqual(reader.readArray((values) => values.readString()), partitions);
    reader.expectEnd();

    sendFrame(socket, 0x0018, requestPayload(304, (writer) => writer.writeString("us").writeString("orders")));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x8018);
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 304);
    assert.equal(reader.readUint16(), 1);
    assert.deepEqual(reader.readArray((values) => values.readString()), ["orders-us"]);
    reader.expectEnd();

    sendFrame(socket, 0x0018, requestPayload(305, (writer) => writer.writeString("missing-key").writeString("orders")));
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x8018);
    assert.equal(reader.readUint32(), 305);
    assert.equal(reader.readUint16(), 1);
    assert.deepEqual(reader.readArray((values) => values.readString()), []);
    reader.expectEnd();

    sendFrame(socket, 0x001d, requestPayload(306, (writer) => writer
      .writeString("orders")
      .writeArray(partitions, (values, partition) => values.writeString(partition))
      .writeArray(bindingKeys, (values, bindingKey) => values.writeString(bindingKey))
      .writeArray([], () => undefined)));
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x801d);
    assert.equal(reader.readUint32(), 306);
    assert.equal(reader.readUint16(), 0x05);
    reader.expectEnd();

    sendFrame(socket, 0x001d, requestPayload(307, (writer) => writer
      .writeString("too-many")
      .writeArray(["one", "two", "three", "four"], (values, partition) => values.writeString(partition))
      .writeArray(["one", "two", "three", "four"], (values, bindingKey) => values.writeString(bindingKey))
      .writeArray([], () => undefined)));
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x801d);
    assert.equal(reader.readUint32(), 307);
    assert.equal(reader.readUint16(), 0x11);
    reader.expectEnd();
    assert.equal(server.broker.hasExchange("too-many"), false);

    sendFrame(socket, 0x001d, requestPayload(308, (writer) => writer
      .writeString("rolled-back")
      .writeArray([], () => undefined)
      .writeArray([], () => undefined)
      .writeArray([["unsupported", "value"]], (values, [key, value]) => values.writeString(key).writeString(value))));
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x801d);
    assert.equal(reader.readUint32(), 308);
    assert.equal(reader.readUint16(), 0x11);
    reader.expectEnd();
    assert.equal(server.broker.hasExchange("rolled-back"), false);

    sendFrame(socket, 0x001e, requestPayload(309, (writer) => writer.writeString("orders")));
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x801e);
    assert.equal(reader.readUint32(), 309);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();
    assert.equal(server.broker.hasExchange("orders"), false);
    assert.ok(partitions.every((partition) => !server.broker.hasQueue(partition)));

    sendFrame(socket, 0x001e, requestPayload(310, (writer) => writer.writeString("orders")));
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x801e);
    assert.equal(reader.readUint32(), 310);
    assert.equal(reader.readUint16(), 0x02);
    reader.expectEnd();
  } finally {
    socket?.destroy();
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("restores super-stream partitions and routing after a broker restart", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-super-stream-recovery-"));
  const createServer = () => createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    stream: { port: 0, heartbeat: 0 },
    dataDirectory,
  });
  let server = createServer();
  let socket;
  try {
    let connection = await connectAndOpen(server);
    socket = connection.socket;
    sendFrame(socket, 0x001d, requestPayload(401, (writer) => writer
      .writeString("recoverable")
      .writeArray(["recoverable-0", "recoverable-1"], (values, partition) => values.writeString(partition))
      .writeArray(["zero", "one"], (values, bindingKey) => values.writeString(bindingKey))
      .writeArray([], () => undefined)));
    let frame = await connection.readFrame();
    let reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x801d);
    assert.equal(reader.readUint32(), 401);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();

    socket.destroy();
    socket = undefined;
    await server.close();
    server = createServer();
    connection = await connectAndOpen(server);
    socket = connection.socket;
    sendFrame(socket, 0x0019, requestPayload(402, (writer) => writer.writeString("recoverable")));
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x8019);
    assert.equal(reader.readUint32(), 402);
    assert.equal(reader.readUint16(), 1);
    assert.deepEqual(reader.readArray((values) => values.readString()), ["recoverable-0", "recoverable-1"]);
    reader.expectEnd();

    sendFrame(socket, 0x0018, requestPayload(403, (writer) => writer.writeString("one").writeString("recoverable")));
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x8018);
    assert.equal(reader.readUint32(), 403);
    assert.equal(reader.readUint16(), 1);
    assert.deepEqual(reader.readArray((values) => values.readString()), ["recoverable-1"]);
    reader.expectEnd();
  } finally {
    socket?.destroy();
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("restores Stream offsets and publisher sequences after a broker restart", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-stream-offset-"));
  let server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    stream: { port: 0, heartbeat: 0 },
    dataDirectory,
  });
  let socket;
  try {
    const connection = await connectAndOpen(server);
    socket = connection.socket;
    sendFrame(socket, 0x000d, requestPayload(31, (writer) => writer
      .writeString("offset-recovery")
      .writeArray([], () => undefined)));
    let frame = await connection.readFrame();
    let reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x800d);
    assert.equal(reader.readUint32(), 31);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();

    sendFrame(socket, 0x0001, requestPayload(34, (writer) => writer
      .writeUint8(8)
      .writeString("durable-producer")
      .writeString("offset-recovery")));
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x8001);
    assert.equal(reader.readUint32(), 34);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();

    const persistedMessage = encodeAmqp10Message([[
      "data",
      { type: "binary", value: Buffer.from("persistent producer sequence") },
    ]]);
    const journal = server.broker.journal;
    const appendJournalEvent = journal.append.bind(journal);
    journal.append = async (event) => {
      const mutations = event.type === "batch" ? event.events : [event];
      assert.ok(mutations.some((mutation) => mutation.type === "stream.append"));
      assert.ok(mutations.some((mutation) => mutation.type === "stream.publisher.sequence.store"));
      throw new Error("simulated journal write failure");
    };
    sendFrame(socket, 0x0002, new RabbitMqStreamWriter()
      .writeUint8(8)
      .writeArray([{ publishingId: 77n, message: persistedMessage }], (writer, item) => {
        writer.writeUint64(item.publishingId).writeBytes(item.message);
      })
      .toBuffer());
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x0004);
    assert.equal(reader.readUint8(), 8);
    assert.deepEqual(reader.readArray((values) => [values.readUint64(), values.readUint16()]), [[77n, 0x0f]]);
    reader.expectEnd();
    journal.append = appendJournalEvent;
    assert.equal(server.broker.getQueue("offset-recovery", "stream-protocol-test").streamStateMachine.nextOffset, 0n);

    sendFrame(socket, 0x0002, new RabbitMqStreamWriter()
      .writeUint8(8)
      .writeArray([{ publishingId: 77n, message: persistedMessage }], (writer, item) => {
        writer.writeUint64(item.publishingId).writeBytes(item.message);
      })
      .toBuffer());
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x0003);
    assert.equal(reader.readUint8(), 8);
    assert.deepEqual(reader.readArray((values) => values.readUint64()), [77n]);
    reader.expectEnd();

    sendFrame(socket, 0x000a, new RabbitMqStreamWriter()
      .writeString("durable-reader")
      .writeString("offset-recovery")
      .writeUint64(42n)
      .toBuffer());
    sendFrame(socket, 0x000b, requestPayload(32, (writer) => writer
      .writeString("durable-reader")
      .writeString("offset-recovery")));
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x800b);
    assert.equal(reader.readUint32(), 32);
    assert.equal(reader.readUint16(), 1);
    assert.equal(reader.readUint64(), 42n);
    reader.expectEnd();

    sendFrame(socket, 0x0005, requestPayload(35, (writer) => writer
      .writeString("durable-producer")
      .writeString("offset-recovery")));
    frame = await connection.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x8005);
    assert.equal(reader.readUint32(), 35);
    assert.equal(reader.readUint16(), 1);
    assert.equal(reader.readUint64(), 77n);
    reader.expectEnd();

    socket.destroy();
    socket = undefined;
    await server.close();
    server = createRabbitMqServer({
      port: 0,
      heartbeat: 0,
      stream: { port: 0, heartbeat: 0 },
      dataDirectory,
    });
    const recovered = await connectAndOpen(server);
    socket = recovered.socket;
    sendFrame(socket, 0x000b, requestPayload(33, (writer) => writer
      .writeString("durable-reader")
      .writeString("offset-recovery")));
    frame = await recovered.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x800b);
    assert.equal(reader.readUint32(), 33);
    assert.equal(reader.readUint16(), 1);
    assert.equal(reader.readUint64(), 42n);
    reader.expectEnd();

    sendFrame(socket, 0x0005, requestPayload(36, (writer) => writer
      .writeString("durable-producer")
      .writeString("offset-recovery")));
    frame = await recovered.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x8005);
    assert.equal(reader.readUint32(), 36);
    assert.equal(reader.readUint16(), 1);
    assert.equal(reader.readUint64(), 77n);
    reader.expectEnd();

    sendFrame(socket, 0x0001, requestPayload(37, (writer) => writer
      .writeUint8(8)
      .writeString("durable-producer")
      .writeString("offset-recovery")));
    frame = await recovered.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x8001);
    assert.equal(reader.readUint32(), 37);
    assert.equal(reader.readUint16(), 1);
    reader.expectEnd();

    sendFrame(socket, 0x0002, new RabbitMqStreamWriter()
      .writeUint8(8)
      .writeArray([{ publishingId: 77n, message: persistedMessage }], (writer, item) => {
        writer.writeUint64(item.publishingId).writeBytes(item.message);
      })
      .toBuffer());
    frame = await recovered.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x0003);
    assert.equal(reader.readUint8(), 8);
    assert.deepEqual(reader.readArray((values) => values.readUint64()), [77n]);
    reader.expectEnd();
    assert.equal(server.broker.getQueue("offset-recovery", "stream-protocol-test").streamStateMachine.nextOffset, 1n);

    sendFrame(socket, 0x001c, requestPayload(38, (writer) => writer.writeString("offset-recovery")));
    frame = await recovered.readFrame();
    reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(frame.key, 0x801c);
    assert.equal(reader.readUint32(), 38);
    assert.equal(reader.readUint16(), 1);
    assert.deepEqual(reader.readArray((values) => [values.readString(), values.readInt64()]), [
      ["first_chunk_id", 0n],
      ["last_chunk_id", 0n],
      ["committed_chunk_id", 0n],
    ]);
    reader.expectEnd();
  } finally {
    socket?.destroy();
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

function decodeStreamDelivery(frame) {
  assert.equal(frame.version, 1);
  const reader = new RabbitMqStreamReader(frame.payload);
  const subscriptionId = reader.readUint8();
  assert.equal(reader.readUint8(), 0x51);
  assert.equal(reader.readUint8(), 0);
  assert.equal(reader.readUint16(), 1);
  assert.equal(reader.readUint32(), 1);
  reader.readInt64();
  assert.equal(reader.readUint64(), 0n);
  const offset = reader.readUint64();
  reader.readUint32();
  const dataLength = reader.readUint32();
  assert.equal(reader.readUint32(), 0);
  assert.equal(reader.readUint8(), 0);
  assert.equal(reader.readUint8(), 0);
  assert.equal(reader.readUint16(), 0);
  const entry = frame.payload.subarray(49);
  assert.equal(entry.byteLength, dataLength);
  assert.equal(entry.readUint8(0), 0);
  const messageLength = entry.readUInt32BE(1);
  const message = entry.subarray(5);
  assert.equal(message.byteLength, messageLength);
  return { subscriptionId, offset, message };
}

test("keeps the Stream listener opt-in", () => {
  const server = createRabbitMqServer({ port: 0, heartbeat: 0 });
  assert.equal(server.streamAddress(), null);
  return server.close();
});

test("refuses stream creation through resource permissions", async () => {
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    stream: { port: 0, heartbeat: 0 },
    permissions: {
      guest: {
        "/": { configure: "^allowed$", write: "^allowed$", read: "^allowed$" },
      },
    },
  });
  let socket;
  try {
    const connection = await connectAndOpen(server);
    socket = connection.socket;
    sendFrame(socket, 0x000d, requestPayload(10, (writer) => writer
      .writeString("denied")
      .writeArray([], () => undefined)));
    let frame = await connection.readFrame();
    assert.equal(frame.key, 0x800d);
    let reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 10);
    assert.equal(reader.readUint16(), 0x10);
    reader.expectEnd();
    assert.equal(server.broker.hasQueue("denied"), false);

    sendFrame(socket, 0x001d, requestPayload(11, (writer) => writer
      .writeString("denied-super")
      .writeArray([], () => undefined)
      .writeArray([], () => undefined)
      .writeArray([], () => undefined)));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x801d);
    let superStreamReader = new RabbitMqStreamReader(frame.payload);
    assert.equal(superStreamReader.readUint32(), 11);
    assert.equal(superStreamReader.readUint16(), 0x10);
    superStreamReader.expectEnd();
    assert.equal(server.broker.hasExchange("denied-super"), false);

    sendFrame(socket, 0x0018, requestPayload(12, (writer) => writer.writeString("key").writeString("denied-super")));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x8018);
    superStreamReader = new RabbitMqStreamReader(frame.payload);
    assert.equal(superStreamReader.readUint32(), 12);
    assert.equal(superStreamReader.readUint16(), 0x10);
    assert.deepEqual(superStreamReader.readArray((values) => values.readString()), []);
    superStreamReader.expectEnd();

    sendFrame(socket, 0x0019, requestPayload(13, (writer) => writer.writeString("denied-super")));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x8019);
    superStreamReader = new RabbitMqStreamReader(frame.payload);
    assert.equal(superStreamReader.readUint32(), 13);
    assert.equal(superStreamReader.readUint16(), 0x10);
    assert.deepEqual(superStreamReader.readArray((values) => values.readString()), []);
    superStreamReader.expectEnd();
  } finally {
    socket?.destroy();
    await server.close();
  }
});

test("rejects invalid Stream credentials before tuning", async () => {
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    stream: { port: 0, heartbeat: 0 },
  });
  let socket;
  try {
    await server.listen();
    const address = server.streamAddress();
    socket = createConnection(address.port, "127.0.0.1");
    await once(socket, "connect");
    const readFrame = createFrameReader(socket);
    sendFrame(socket, 0x0012, requestPayload(1));
    await readFrame();
    sendFrame(socket, 0x0013, requestPayload(2, (writer) => {
      writer.writeString("PLAIN").writeBytes(Buffer.from("\0guest\0wrong"));
    }));
    const frame = await readFrame();
    assert.equal(frame.key, 0x8013);
    const reader = new RabbitMqStreamReader(frame.payload);
    assert.equal(reader.readUint32(), 2);
    assert.equal(reader.readUint16(), 0x08);
    assert.equal(reader.readBytes(), null);
    reader.expectEnd();
  } finally {
    socket?.destroy();
    await server.close();
  }
});
