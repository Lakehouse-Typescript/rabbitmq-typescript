import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { once } from "node:events";
import { createConnection } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import amqplib from "amqplib";
import WebSocket from "ws";
import {
  MqttControlPacketType,
  MqttPacketDecoder,
  MqttPacketReader,
  MqttPacketWriter,
  decodeMqttPublish,
  encodeMqttPacket,
} from "../dist/index.js";
import { createRabbitMqServer } from "../dist/index.js";

class MqttClient {
  constructor(socket) {
    this.socket = socket;
    this.decoder = new MqttPacketDecoder();
    this.packets = [];
    this.waiters = [];
    this.error = undefined;
    socket.on("data", (chunk) => {
      try {
        this.packets.push(...this.decoder.push(chunk));
        this.flushWaiters();
      } catch (error) {
        this.error = error;
        this.flushWaiters();
      }
    });
    socket.on("error", (error) => {
      this.error = error;
      this.flushWaiters();
    });
  }

  send(type, flags, body) {
    this.socket.write(encodeMqttPacket(type, flags, body));
  }

  nextPacket(timeoutMs = 3000) {
    if (this.packets.length > 0) return Promise.resolve(this.packets.shift());
    if (this.error !== undefined) return Promise.reject(this.error);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const index = this.waiters.findIndex((waiter) => waiter.resolve === resolve);
        if (index >= 0) this.waiters.splice(index, 1);
        reject(new Error("MQTT packet was not received in time"));
      }, timeoutMs);
      this.waiters.push({ resolve, reject, timer });
    });
  }

  async waitForPacket(type, timeoutMs = 3000) {
    const deadline = Date.now() + timeoutMs;
    const unmatched = [];
    try {
      while (Date.now() < deadline) {
        const packet = await this.nextPacket(Math.max(1, deadline - Date.now()));
        if (packet.type === type) {
          this.packets.unshift(...unmatched);
          return packet;
        }
        unmatched.push(packet);
      }
    } catch (error) {
      this.packets.unshift(...unmatched);
      throw error;
    }
    this.packets.unshift(...unmatched);
    throw new Error("MQTT packet type " + String(type) + " was not received in time");
  }

  flushWaiters() {
    while (this.packets.length > 0 && this.waiters.length > 0) {
      const waiter = this.waiters.shift();
      clearTimeout(waiter.timer);
      waiter.resolve(this.packets.shift());
    }
    if (this.error !== undefined) {
      for (const waiter of this.waiters.splice(0)) {
        clearTimeout(waiter.timer);
        waiter.reject(this.error);
      }
    }
  }

  closeAbruptly() {
    this.socket.destroy();
    return once(this.socket, "close").catch(() => undefined);
  }

  closeGracefully(protocolLevel = 4) {
    const body = protocolLevel === 5 ? Buffer.from([0, 0]) : Buffer.alloc(0);
    this.send(MqttControlPacketType.Disconnect, 0, body);
    this.socket.end();
    return once(this.socket, "close").catch(() => undefined);
  }
}

class MqttWebSocketClient {
  constructor(websocket) {
    this.websocket = websocket;
    this.decoder = new MqttPacketDecoder();
    this.packets = [];
    this.waiters = [];
    this.error = undefined;
    websocket.on("message", (data, isBinary) => {
      if (!isBinary) {
        this.error = new Error("MQTT WebSocket message is not binary");
      } else {
        const bytes = Buffer.isBuffer(data)
          ? data
          : data instanceof ArrayBuffer
            ? Buffer.from(data)
            : Buffer.concat(data);
        try {
          this.packets.push(...this.decoder.push(bytes));
        } catch (error) {
          this.error = error;
        }
      }
      this.flushWaiters();
    });
    websocket.on("error", (error) => {
      this.error = error;
      this.flushWaiters();
    });
    websocket.on("close", () => {
      if (this.error === undefined) this.error = new Error("MQTT WebSocket is closed");
      this.flushWaiters();
    });
  }

  send(type, flags, body) {
    this.websocket.send(encodeMqttPacket(type, flags, body), { binary: true });
  }

  nextPacket(timeoutMs = 3000) {
    if (this.packets.length > 0) return Promise.resolve(this.packets.shift());
    if (this.error !== undefined) return Promise.reject(this.error);
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const index = this.waiters.findIndex((waiter) => waiter.resolve === resolve);
        if (index >= 0) this.waiters.splice(index, 1);
        reject(new Error("MQTT WebSocket packet was not received in time"));
      }, timeoutMs);
      this.waiters.push({ resolve, reject, timer });
    });
  }

  async waitForPacket(type, timeoutMs = 3000) {
    const deadline = Date.now() + timeoutMs;
    const unmatched = [];
    try {
      while (Date.now() < deadline) {
        const packet = await this.nextPacket(Math.max(1, deadline - Date.now()));
        if (packet.type === type) {
          this.packets.unshift(...unmatched);
          return packet;
        }
        unmatched.push(packet);
      }
    } catch (error) {
      this.packets.unshift(...unmatched);
      throw error;
    }
    this.packets.unshift(...unmatched);
    throw new Error("MQTT WebSocket packet type " + String(type) + " was not received in time");
  }

  flushWaiters() {
    while (this.packets.length > 0 && this.waiters.length > 0) {
      const waiter = this.waiters.shift();
      clearTimeout(waiter.timer);
      waiter.resolve(this.packets.shift());
    }
    if (this.error !== undefined) {
      for (const waiter of this.waiters.splice(0)) {
        clearTimeout(waiter.timer);
        waiter.reject(this.error);
      }
    }
  }

  async closeGracefully(protocolLevel = 4) {
    const body = protocolLevel === 5 ? Buffer.from([0, 0]) : Buffer.alloc(0);
    this.send(MqttControlPacketType.Disconnect, 0, body);
    this.websocket.close();
    await once(this.websocket, "close").catch(() => undefined);
  }
}

async function connectMqtt(
  host,
  port,
  {
    clientId,
    cleanStart = true,
    protocolLevel = 4,
    expirySeconds,
    topicAliasMaximum,
    will,
    username = "guest",
    password = "guest",
  } = {},
) {
  const socket = createConnection({ host, port });
  await once(socket, "connect");
  const client = new MqttClient(socket);
  const connectBody = new MqttPacketWriter()
    .writeUtf8String(protocolLevel === 3 ? "MQIsdp" : "MQTT")
    .writeByte(protocolLevel)
    .writeByte(
      0xc0
      | (cleanStart ? 2 : 0)
      | (will === undefined ? 0 : 4 | ((will.qos ?? 0) << 3) | (will.retain ? 0x20 : 0)),
    )
    .writeUInt16(10);
  if (protocolLevel === 5) {
    const properties = new MqttPacketWriter();
    if (expirySeconds !== undefined) properties.writeByte(17).writeUInt32(expirySeconds);
    if (topicAliasMaximum !== undefined) properties.writeByte(34).writeUInt16(topicAliasMaximum);
    const encodedProperties = properties.toBuffer();
    connectBody.writeVariableByteInteger(encodedProperties.byteLength).writeRaw(encodedProperties);
  }
  connectBody
    .writeUtf8String(clientId);
  if (will !== undefined) {
    if (protocolLevel === 5) {
      const willProperties = new MqttPacketWriter();
      if (will.delaySeconds !== undefined) willProperties.writeByte(24).writeUInt32(will.delaySeconds);
      if (will.messageExpirySeconds !== undefined) {
        willProperties.writeByte(2).writeUInt32(will.messageExpirySeconds);
      }
      const encodedWillProperties = willProperties.toBuffer();
      connectBody.writeVariableByteInteger(encodedWillProperties.byteLength).writeRaw(encodedWillProperties);
    }
    connectBody.writeUtf8String(will.topic).writeBinaryData(will.payload ?? Buffer.alloc(0));
  }
  connectBody
    .writeUtf8String(username)
    .writeBinaryData(Buffer.from(password));
  client.send(MqttControlPacketType.Connect, 0, connectBody.toBuffer());
  return { client, connack: await client.waitForPacket(MqttControlPacketType.Connack) };
}

test("shares user connection limits between AMQP and MQTT connections", async () => {
  await withServer(async ({ host, mqttPort, amqpPort, server }) => {
    const adminAuth = Buffer.from("guest:guest").toString("base64");
    const limitResponse = await fetch(
      `http://127.0.0.1:${server.managementAddress().port}/api/user-limits/limited/max-connections`,
      {
        method: "PUT",
        headers: { authorization: `Basic ${adminAuth}`, "content-type": "application/json" },
        body: JSON.stringify({ value: 1 }),
      },
    );
    assert.equal(limitResponse.status, 204);

    const amqpConnection = await amqplib.connect({
      hostname: host,
      port: amqpPort,
      username: "limited",
      password: "limited-secret",
      heartbeat: 0,
    });
    amqpConnection.on("error", () => undefined);
    const rejectedMqtt = await connectMqtt(host, mqttPort, {
      clientId: "limited-rejected",
      protocolLevel: 5,
      username: "limited",
      password: "limited-secret",
    });
    assert.equal(rejectedMqtt.connack.body[1], 0x97);
    await amqpConnection.close();

    const acceptedMqtt = await connectMqtt(host, mqttPort, {
      clientId: "limited-accepted",
      protocolLevel: 5,
      username: "limited",
      password: "limited-secret",
    });
    assert.equal(acceptedMqtt.connack.body[1], 0);
    await acceptedMqtt.client.closeGracefully(5);
  }, {
    management: { port: 0 },
    users: { guest: "guest", limited: "limited-secret" },
  });
});

function subscriptionPacket(packetIdentifier, topicFilter, qos, protocolLevel = 4) {
  const body = new MqttPacketWriter().writeUInt16(packetIdentifier);
  if (protocolLevel === 5) body.writeVariableByteInteger(0);
  return new MqttPacketWriter()
    .writeRaw(body.toBuffer())
    .writeUtf8String(topicFilter)
    .writeByte(qos)
    .toBuffer();
}

function publicationPacket(topic, payload, qos, packetIdentifier, retain = false, protocolLevel = 4) {
  const body = new MqttPacketWriter().writeUtf8String(topic);
  if (qos > 0) body.writeUInt16(packetIdentifier);
  if (protocolLevel === 5) body.writeVariableByteInteger(0);
  body.writeRaw(payload);
  const flags = (qos << 1) | (retain ? 1 : 0);
  return { flags, body: body.toBuffer() };
}

function acknowledgePacket(packetIdentifier) {
  return new MqttPacketWriter().writeUInt16(packetIdentifier).toBuffer();
}

function topicAliasedPublicationPacket(topic, payload, packetIdentifier, topicAlias, retain = false) {
  const body = new MqttPacketWriter()
    .writeUtf8String(topic)
    .writeUInt16(packetIdentifier)
    .writeVariableByteInteger(3)
    .writeByte(35)
    .writeUInt16(topicAlias)
    .writeRaw(payload)
    .toBuffer();
  return { flags: 2 | (retain ? 1 : 0), body };
}

async function withServer(run, serverOptions = {}) {
  const server = createRabbitMqServer({
    port: 0,
    heartbeat: 0,
    mqtt: { port: 0 },
    onError: (error) => console.error(error),
    ...serverOptions,
  });
  await server.listen();
  try {
    await run({
      server,
      host: "127.0.0.1",
      mqttPort: server.mqttAddress()?.port,
      amqpPort: server.address().port,
    });
  } finally {
    await server.close();
  }
}

test("MQTT sessions publish through the topic exchange to MQTT and AMQP", async () => {
  await withServer(async ({ host, mqttPort, amqpPort }) => {
    const amqpConnection = await amqplib.connect({ hostname: host, port: amqpPort, heartbeat: 0 });
    const amqpChannel = await amqpConnection.createChannel();
    const queue = (await amqpChannel.assertQueue("", { exclusive: true })).queue;
    await amqpChannel.bindQueue(queue, "amq.topic", "weather.*");
    const amqpMessage = new Promise((resolve) => {
      amqpChannel.consume(queue, (message) => {
        if (message !== null) resolve(message);
      }, { noAck: true });
    });

    const { client, connack } = await connectMqtt(host, mqttPort, { clientId: "cross-protocol" });
    assert.equal(connack.body[0], 0);
    const subscribe = subscriptionPacket(1, "weather/+", 1);
    client.send(MqttControlPacketType.Subscribe, 2, subscribe);
    const suback = await client.waitForPacket(MqttControlPacketType.Suback);
    assert.equal(suback.body.at(-1), 1);

    const publication = publicationPacket("weather/paris", Buffer.from("sunny"), 1, 7);
    client.send(MqttControlPacketType.Publish, publication.flags, publication.body);
    const publishAck = await client.waitForPacket(MqttControlPacketType.Puback);
    assert.equal(publishAck.body.readUInt16BE(0), 7);
    const outgoing = decodeMqttPublish(await client.waitForPacket(MqttControlPacketType.Publish), 4);
    assert.equal(outgoing.topic, "weather/paris");
    assert.equal(outgoing.qos, 1);
    assert.deepEqual(outgoing.payload, Buffer.from("sunny"));
    client.send(MqttControlPacketType.Puback, 0, acknowledgePacket(outgoing.packetIdentifier));

    const receivedAmqp = await amqpMessage;
    assert.deepEqual(receivedAmqp.content, Buffer.from("sunny"));
    await client.closeGracefully();
    await amqpChannel.close();
    await amqpConnection.close();
  });
});

test("routes MQTT publish traces through the RabbitMQ firehose exchange", async () => {
  await withServer(async ({ server, host, mqttPort }) => {
    await server.broker.declareQueue("mqtt-firehose-events", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "mqtt-firehose-test", false);
    await server.broker.bindQueue(
      "mqtt-firehose-events",
      "amq.rabbitmq.trace",
      "publish.#",
      [],
      "mqtt-firehose-test",
    );
    server.broker.setTracingEnabled(true);

    const { client, connack } = await connectMqtt(host, mqttPort, { clientId: "firehose-publisher" });
    assert.equal(connack.body[0], 0);
    const publication = publicationPacket("firehose/topic", Buffer.from("mqtt trace"), 1, 1);
    client.send(MqttControlPacketType.Publish, publication.flags, publication.body);
    await client.waitForPacket(MqttControlPacketType.Puback);

    server.broker.setTracingEnabled(false);
    const trace = await server.broker.takeMessage("mqtt-firehose-events", "mqtt-firehose-test");
    assert.equal(trace.message?.routingKey, "publish.amq.topic");
    assert.equal(trace.message?.body.toString(), "mqtt trace");
    const traceHeaders = trace.message?.properties.headers ?? [];
    assert.equal(traceHeaders.find(([name]) => name === "vhost")?.[1].value, "/");
    assert.equal(traceHeaders.find(([name]) => name === "channel")?.[1].value, 0);
    assert.equal(traceHeaders.find(([name]) => name === "user")?.[1].value, "guest");
    const connectionHeader = traceHeaders.find(([name]) => name === "connection")?.[1].value;
    assert.equal(typeof connectionHeader, "string");
    assert.ok(connectionHeader.length > 0);
    await client.closeGracefully();
  });
});

test("MQTT session queues appear on subscription and separate QoS levels", async () => {
  await withServer(async ({ host, mqttPort, amqpPort, server }) => {
    const subscriber = await connectMqtt(host, mqttPort, {
      clientId: "queue-model-client",
      cleanStart: false,
      protocolLevel: 5,
      expirySeconds: 60,
    });
    const queuePrefix = "mqtt-subscription-queue-model-clientqos";
    assert.equal((await server.broker.listQueues()).some((queue) => queue.name.startsWith(queuePrefix)), false);

    subscriber.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(60, "queue-model/zero", 0, 5),
    );
    assert.equal((await subscriber.client.waitForPacket(MqttControlPacketType.Suback)).body.at(-1), 0);
    subscriber.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(61, "queue-model/one", 1, 5),
    );
    assert.equal((await subscriber.client.waitForPacket(MqttControlPacketType.Suback)).body.at(-1), 1);

    const qos0QueueName = queuePrefix + "0";
    const qos1QueueName = queuePrefix + "1";
    const queues = (await server.broker.listQueues()).filter((queue) => queue.name.startsWith(queuePrefix));
    assert.deepEqual(queues.map((queue) => queue.name).sort(), [qos0QueueName, qos1QueueName]);
    assert.equal(server.broker.getQueue(qos0QueueName, "mqtt-queue-model-inspector").consumers[0].noAck, true);
    assert.equal(server.broker.getQueue(qos1QueueName, "mqtt-queue-model-inspector").consumers[0].noAck, false);
    await subscriber.client.closeGracefully(5);

    const resumed = await connectMqtt(host, mqttPort, {
      clientId: "queue-model-client",
      cleanStart: false,
      protocolLevel: 5,
      expirySeconds: 60,
    });
    assert.equal(resumed.connack.body[0] & 1, 1);
    assert.equal(server.broker.getQueue(qos0QueueName, "mqtt-queue-model-inspector").consumers.length, 1);
    assert.equal(server.broker.getQueue(qos1QueueName, "mqtt-queue-model-inspector").consumers.length, 1);

    const managementPort = server.managementAddress()?.port;
    assert.ok(managementPort);
    const managementHeaders = {
      authorization: "Basic " + Buffer.from("guest:guest").toString("base64"),
    };
    const consumersResponse = await fetch("http://127.0.0.1:" + String(managementPort) + "/api/consumers", {
      headers: managementHeaders,
    });
    assert.equal(consumersResponse.status, 200);
    const consumers = await consumersResponse.json();
    assert.equal(consumers.length, 2);
    const qos0Consumer = consumers.find((consumer) => consumer.queue.name === qos0QueueName);
    const qos1Consumer = consumers.find((consumer) => consumer.queue.name === qos1QueueName);
    assert.ok(qos0Consumer);
    assert.ok(qos1Consumer);
    assert.equal(qos0Consumer.ack_required, false);
    assert.equal(qos1Consumer.ack_required, true);
    assert.equal(qos0Consumer.channel_details.user, "guest");
    assert.equal(qos0Consumer.channel_details.number, 0);
    assert.equal(qos0Consumer.channel_details.name, "");
    const queueDetailsResponse = await fetch(
      "http://127.0.0.1:" + String(managementPort) + "/api/queues/%2F/" + encodeURIComponent(qos1QueueName),
      { headers: managementHeaders },
    );
    assert.equal(queueDetailsResponse.status, 200);
    const queueDetails = await queueDetailsResponse.json();
    assert.equal(queueDetails.consumer_details.length, 1);
    assert.equal(queueDetails.consumer_details[0].channel_details.user, "guest");
    assert.equal(queueDetails.consumer_details[0].channel_details.number, 0);

    const amqpConnection = await amqplib.connect({ hostname: host, port: amqpPort, heartbeat: 0 });
    const amqpChannel = await amqpConnection.createChannel();
    amqpChannel.publish("amq.topic", "queue-model.zero", Buffer.from("at-most-once"));
    amqpChannel.publish("amq.topic", "queue-model.one", Buffer.from("at-least-once"));
    const qos0Delivery = decodeMqttPublish(await resumed.client.waitForPacket(MqttControlPacketType.Publish), 5);
    const qos1Delivery = decodeMqttPublish(await resumed.client.waitForPacket(MqttControlPacketType.Publish), 5);
    assert.equal(qos0Delivery.topic, "queue-model/zero");
    assert.equal(qos0Delivery.qos, 0);
    assert.deepEqual(qos0Delivery.payload, Buffer.from("at-most-once"));
    assert.equal(qos1Delivery.topic, "queue-model/one");
    assert.equal(qos1Delivery.qos, 1);
    assert.deepEqual(qos1Delivery.payload, Buffer.from("at-least-once"));
    resumed.client.send(MqttControlPacketType.Puback, 0, acknowledgePacket(qos1Delivery.packetIdentifier));
    await resumed.client.closeGracefully(5);
    await amqpChannel.close();
    await amqpConnection.close();
  }, { management: { host: "127.0.0.1", port: 0 } });
});

test("MQTT resubscription moves a filter to its new QoS queue", async () => {
  await withServer(async ({ host, mqttPort, amqpPort }) => {
    const subscriber = await connectMqtt(host, mqttPort, {
      clientId: "resubscribe-client",
      cleanStart: false,
      protocolLevel: 5,
      expirySeconds: 60,
    });
    subscriber.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(62, "resubscribe/+", 0, 5),
    );
    await subscriber.client.waitForPacket(MqttControlPacketType.Suback);
    subscriber.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(63, "resubscribe/+", 1, 5),
    );
    await subscriber.client.waitForPacket(MqttControlPacketType.Suback);

    const amqpConnection = await amqplib.connect({ hostname: host, port: amqpPort, heartbeat: 0 });
    const amqpChannel = await amqpConnection.createChannel();
    amqpChannel.publish("amq.topic", "resubscribe.device", Buffer.from("once"));
    const delivery = decodeMqttPublish(await subscriber.client.waitForPacket(MqttControlPacketType.Publish), 5);
    assert.equal(delivery.topic, "resubscribe/device");
    assert.equal(delivery.qos, 1);
    assert.deepEqual(delivery.payload, Buffer.from("once"));
    subscriber.client.send(MqttControlPacketType.Puback, 0, acknowledgePacket(delivery.packetIdentifier));
    await assert.rejects(subscriber.client.waitForPacket(MqttControlPacketType.Publish, 100), /not received/);
    await subscriber.client.closeGracefully(5);
    await amqpChannel.close();
    await amqpConnection.close();
  });
});

test("MQTT retained replay does not upgrade a QoS 0 publication", async () => {
  await withServer(async ({ host, mqttPort }) => {
    const { client } = await connectMqtt(host, mqttPort, { clientId: "retained-qos-zero" });
    const retained = publicationPacket("room/temp", Buffer.from("20"), 0, undefined, true);
    client.send(MqttControlPacketType.Publish, retained.flags, retained.body);
    client.send(MqttControlPacketType.Subscribe, 2, subscriptionPacket(1, "room/+", 1));
    await client.waitForPacket(MqttControlPacketType.Suback);
    const replay = decodeMqttPublish(await client.waitForPacket(MqttControlPacketType.Publish), 4);
    await client.closeGracefully();
    assert.equal(replay.retain, true);
    assert.equal(replay.qos, 0);
    assert.equal(replay.packetIdentifier, undefined);
  });
});

test("MQTT retained messages replay and persistent subscriptions resume", async () => {
  await withServer(async ({ host, mqttPort, amqpPort, server }) => {
    const publisher = await connectMqtt(host, mqttPort, { clientId: "retained-publisher" });
    const retained = publicationPacket("sensors/room/temp", Buffer.from("20"), 1, 3, true);
    publisher.client.send(MqttControlPacketType.Publish, retained.flags, retained.body);
    await publisher.client.waitForPacket(MqttControlPacketType.Puback);
    await publisher.client.closeGracefully();

    const retainedSubscriber = await connectMqtt(host, mqttPort, { clientId: "retained-subscriber" });
    retainedSubscriber.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(4, "sensors/+/temp", 1),
    );
    await retainedSubscriber.client.waitForPacket(MqttControlPacketType.Suback);
    const retainedDelivery = decodeMqttPublish(
      await retainedSubscriber.client.waitForPacket(MqttControlPacketType.Publish),
      4,
    );
    assert.equal(retainedDelivery.topic, "sensors/room/temp");
    assert.equal(retainedDelivery.retain, true);
    assert.deepEqual(retainedDelivery.payload, Buffer.from("20"));
    retainedSubscriber.client.send(MqttControlPacketType.Puback, 0, acknowledgePacket(retainedDelivery.packetIdentifier));
    await retainedSubscriber.client.closeGracefully();

    const persistent = await connectMqtt(host, mqttPort, { clientId: "persistent-subscriber", cleanStart: false });
    assert.equal(persistent.connack.body[0], 0);
    persistent.client.send(MqttControlPacketType.Subscribe, 2, subscriptionPacket(5, "offline/+", 1));
    await persistent.client.waitForPacket(MqttControlPacketType.Suback);
    const persistentQueueNames = (await server.broker.listQueues())
      .filter((queue) => queue.name.startsWith("mqtt-subscription-persistent-subscriberqos"))
      .map((queue) => queue.name);
    assert.deepEqual(persistentQueueNames, ["mqtt-subscription-persistent-subscriberqos1"]);
    await persistent.client.closeGracefully();

    const amqpConnection = await amqplib.connect({ hostname: host, port: amqpPort, heartbeat: 0 });
    const amqpChannel = await amqpConnection.createChannel();
    amqpChannel.publish("amq.topic", "offline.device-1", Buffer.from("waiting"));
    const resumed = await connectMqtt(host, mqttPort, { clientId: "persistent-subscriber", cleanStart: false });
    assert.equal(resumed.connack.body[0] & 1, 1);
    const offline = decodeMqttPublish(await resumed.client.waitForPacket(MqttControlPacketType.Publish), 4);
    assert.equal(offline.topic, "offline/device-1");
    assert.deepEqual(offline.payload, Buffer.from("waiting"));
    resumed.client.send(MqttControlPacketType.Puback, 0, acknowledgePacket(offline.packetIdentifier));
    await resumed.client.closeGracefully();
    await amqpChannel.close();
    await amqpConnection.close();
  });
});

test("MQTT 5 session properties and acknowledgements are accepted", async () => {
  await withServer(async ({ host, mqttPort }) => {
    const { client, connack } = await connectMqtt(host, mqttPort, {
      clientId: "mqtt-v5-client",
      protocolLevel: 5,
      expirySeconds: 60,
    });
    const reader = new MqttPacketReader(connack.body);
    assert.equal(reader.readByte(), 0);
    assert.equal(reader.readByte(), 0);
    const propertyLength = reader.readVariableByteInteger();
    const properties = new MqttPacketReader(reader.readBytes(propertyLength));
    const seen = new Map();
    while (properties.remainingBytes > 0) {
      const identifier = properties.readVariableByteInteger();
      if (identifier === 33 || identifier === 34 || identifier === 36 || identifier === 37
        || identifier === 39 || identifier === 40 || identifier === 41 || identifier === 42
        || identifier === 17) {
        const size = identifier === 33 || identifier === 34 ? 2 : identifier === 39 || identifier === 17 ? 4 : 1;
        const value = size === 2 ? properties.readUInt16() : size === 4 ? properties.readUInt32() : properties.readByte();
        seen.set(identifier, value);
      } else if (identifier === 18) {
        seen.set(identifier, properties.readUtf8String());
      } else {
        assert.fail("unexpected MQTT 5 CONNACK property " + String(identifier));
      }
    }
    assert.equal(seen.get(36), 1);
    assert.equal(seen.get(37), 1);
    assert.equal(seen.get(34), 16);
    assert.equal(seen.get(17), 60);

    client.send(MqttControlPacketType.Subscribe, 2, subscriptionPacket(10, "v5/+", 1, 5));
    await client.waitForPacket(MqttControlPacketType.Suback);
    const publication = publicationPacket("v5/ready", Buffer.from("ok"), 1, 11, false, 5);
    client.send(MqttControlPacketType.Publish, publication.flags, publication.body);
    const ack = await client.waitForPacket(MqttControlPacketType.Puback);
    assert.equal(ack.body.readUInt16BE(0), 11);
    await client.closeGracefully(5);
  });
});

test("MQTT 5 topic aliases work in both directions and enforce the configured maximum", async () => {
  const brokerErrors = [];
  await withServer(async ({ host, mqttPort, amqpPort }) => {
    const publisher = await connectMqtt(host, mqttPort, {
      clientId: "alias-publisher",
      protocolLevel: 5,
    });
    const first = topicAliasedPublicationPacket("aliases/status", Buffer.from("first"), 50, 2, true);
    publisher.client.send(MqttControlPacketType.Publish, first.flags, first.body);
    await publisher.client.waitForPacket(MqttControlPacketType.Puback);
    const second = topicAliasedPublicationPacket("", Buffer.from("second"), 51, 2, true);
    publisher.client.send(MqttControlPacketType.Publish, second.flags, second.body);
    await publisher.client.waitForPacket(MqttControlPacketType.Puback);
    await publisher.client.closeGracefully(5);

    const retainedSubscriber = await connectMqtt(host, mqttPort, {
      clientId: "alias-retained-subscriber",
      protocolLevel: 5,
      topicAliasMaximum: 2,
    });
    retainedSubscriber.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(52, "aliases/status", 1, 5),
    );
    await retainedSubscriber.client.waitForPacket(MqttControlPacketType.Suback);
    const retainedDelivery = decodeMqttPublish(
      await retainedSubscriber.client.waitForPacket(MqttControlPacketType.Publish),
      5,
    );
    assert.equal(retainedDelivery.topic, "aliases/status");
    assert.deepEqual(retainedDelivery.payload, Buffer.from("second"));
    retainedSubscriber.client.send(
      MqttControlPacketType.Puback,
      0,
      acknowledgePacket(retainedDelivery.packetIdentifier),
    );
    await retainedSubscriber.client.closeGracefully(5);

    const serverSubscriber = await connectMqtt(host, mqttPort, {
      clientId: "alias-server-subscriber",
      protocolLevel: 5,
      topicAliasMaximum: 2,
    });
    serverSubscriber.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(53, "server/alias", 1, 5),
    );
    await serverSubscriber.client.waitForPacket(MqttControlPacketType.Suback);
    const amqpConnection = await amqplib.connect({ hostname: host, port: amqpPort, heartbeat: 0 });
    const amqpChannel = await amqpConnection.createChannel();
    amqpChannel.publish("amq.topic", "server.alias", Buffer.from("one"));
    amqpChannel.publish("amq.topic", "server.alias", Buffer.from("two"));
    const outgoingFirst = decodeMqttPublish(
      await serverSubscriber.client.waitForPacket(MqttControlPacketType.Publish),
      5,
    );
    const outgoingSecond = decodeMqttPublish(
      await serverSubscriber.client.waitForPacket(MqttControlPacketType.Publish),
      5,
    );
    assert.equal(outgoingFirst.topic, "server/alias");
    assert.equal(outgoingFirst.properties.get(35)?.[0], 1);
    assert.equal(outgoingSecond.topic, "");
    assert.equal(outgoingSecond.properties.get(35)?.[0], 1);
    for (const delivery of [outgoingFirst, outgoingSecond]) {
      serverSubscriber.client.send(
        MqttControlPacketType.Puback,
        0,
        acknowledgePacket(delivery.packetIdentifier),
      );
    }
    await serverSubscriber.client.closeGracefully(5);
    await amqpChannel.close();
    await amqpConnection.close();

    const invalid = await connectMqtt(host, mqttPort, {
      clientId: "alias-invalid",
      protocolLevel: 5,
    });
    const overMaximum = topicAliasedPublicationPacket("aliases/invalid", Buffer.from("bad"), 54, 17);
    invalid.client.send(MqttControlPacketType.Publish, overMaximum.flags, overMaximum.body);
    const aliasError = await invalid.client.waitForPacket(MqttControlPacketType.Disconnect);
    assert.equal(aliasError.body[0], 0x94);

    const unknown = await connectMqtt(host, mqttPort, {
      clientId: "alias-unknown",
      protocolLevel: 5,
    });
    const unestablished = topicAliasedPublicationPacket("", Buffer.from("bad"), 55, 1);
    unknown.client.send(MqttControlPacketType.Publish, unestablished.flags, unestablished.body);
    const unknownError = await unknown.client.waitForPacket(MqttControlPacketType.Disconnect);
    assert.equal(unknownError.body[0], 0x82);
  }, {
    mqtt: { port: 0, topicAliasMaximum: 2 },
    onError: (error) => brokerErrors.push(error),
  });
  assert.deepEqual(brokerErrors, []);
});

test("MQTT switches to the authenticated packet limit after CONNECT", async () => {
  await withServer(async ({ host, mqttPort }) => {
    const { client, connack } = await connectMqtt(host, mqttPort, { clientId: "packet-limit-client" });
    assert.equal(connack.body[0], 0);

    const publication = publicationPacket("packet/size", Buffer.alloc(80, 0x61), 1, 21);
    assert.ok(encodeMqttPacket(
      MqttControlPacketType.Publish,
      publication.flags,
      publication.body,
    ).byteLength > 64);
    client.send(MqttControlPacketType.Publish, publication.flags, publication.body);
    assert.equal((await client.waitForPacket(MqttControlPacketType.Puback)).body.readUInt16BE(0), 21);
    await client.closeGracefully();
  }, {
    mqtt: { maxPacketSize: 128, maxUnauthenticatedPacketSize: 64 },
  });
});

test("MQTT closes connections whose CONNECT packet exceeds the unauthenticated limit", async () => {
  await withServer(async ({ host, mqttPort }) => {
    const socket = createConnection({ host, port: mqttPort });
    await once(socket, "connect");
    const client = new MqttClient(socket);
    const connectBody = new MqttPacketWriter()
      .writeUtf8String("MQTT")
      .writeByte(4)
      .writeByte(0xc2)
      .writeUInt16(10)
      .writeUtf8String("oversizedconnectpacket")
      .writeUtf8String("guest")
      .writeBinaryData(Buffer.from("guest"))
      .toBuffer();
    const packet = encodeMqttPacket(MqttControlPacketType.Connect, 0, connectBody, { maxPacketSize: 128 });
    assert.ok(packet.byteLength > 32);
    const closed = once(socket, "close");
    socket.write(packet);
    await assert.rejects(client.nextPacket(500), /MQTT packet was not received in time/);
    assert.equal(socket.destroyed, true);
    await closed;
  }, {
    mqtt: { maxPacketSize: 128, maxUnauthenticatedPacketSize: 32 },
  });
});

test("MQTT packet-size limits validate against the protocol bounds", () => {
  assert.throws(
    () => createRabbitMqServer({ mqtt: { maxUnauthenticatedPacketSize: 1 } }),
    /mqtt\.maxUnauthenticatedPacketSize/,
  );
  assert.throws(
    () => createRabbitMqServer({ mqtt: { maxPacketSize: 1 } }),
    /mqtt\.maxPacketSize/,
  );
});

test("MQTT 3.1 clients publish and resume persistent subscriptions", async () => {
  await withServer(async ({ host, mqttPort }) => {
    const subscriber = await connectMqtt(host, mqttPort, {
      clientId: "mqtt31subscriber",
      cleanStart: false,
      protocolLevel: 3,
    });
    assert.deepEqual(subscriber.connack.body, Buffer.from([0, 0]));
    subscriber.client.send(MqttControlPacketType.Subscribe, 2, subscriptionPacket(20, "legacy/+", 1));
    const suback = await subscriber.client.waitForPacket(MqttControlPacketType.Suback);
    assert.deepEqual(suback.body, Buffer.from([0, 20, 1]));
    await subscriber.client.closeGracefully(3);

    const publisher = await connectMqtt(host, mqttPort, {
      clientId: "mqtt31publisher",
      protocolLevel: 3,
    });
    const publication = publicationPacket("legacy/device", Buffer.from("online"), 1, 21);
    publisher.client.send(MqttControlPacketType.Publish, publication.flags, publication.body);
    await publisher.client.waitForPacket(MqttControlPacketType.Puback);
    await publisher.client.closeGracefully(3);

    const resumed = await connectMqtt(host, mqttPort, {
      clientId: "mqtt31subscriber",
      cleanStart: false,
      protocolLevel: 3,
    });
    assert.deepEqual(resumed.connack.body, Buffer.from([1, 0]));
    const delivery = decodeMqttPublish(await resumed.client.waitForPacket(MqttControlPacketType.Publish), 3);
    assert.equal(delivery.topic, "legacy/device");
    assert.deepEqual(delivery.payload, Buffer.from("online"));
    resumed.client.send(MqttControlPacketType.Puback, 0, acknowledgePacket(delivery.packetIdentifier));
    await resumed.client.closeGracefully(3);
  });
});

test("MQTT 3.1 rejects invalid client identifiers with the legacy CONNACK code", async () => {
  await withServer(async ({ host, mqttPort }) => {
    const invalid = await connectMqtt(host, mqttPort, {
      clientId: "mqtt31-invalid-client-id",
      protocolLevel: 3,
    });
    assert.deepEqual(invalid.connack.body, Buffer.from([0, 2]));
  });
});

test("durable MQTT sessions and retained messages survive a broker restart", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-mqtt-"));
  let server;
  try {
    server = createRabbitMqServer({
      port: 0,
      heartbeat: 0,
      dataDirectory,
      mqtt: { port: 0 },
      onError: (error) => console.error(error),
    });
    await server.listen();
    let mqttPort = server.mqttAddress().port;
    const persistent = await connectMqtt("127.0.0.1", mqttPort, {
      clientId: "restart-subscriber",
      cleanStart: false,
    });
    persistent.client.send(MqttControlPacketType.Subscribe, 2, subscriptionPacket(30, "restart/+", 1));
    await persistent.client.waitForPacket(MqttControlPacketType.Suback);
    await persistent.client.closeGracefully();

    const offlinePublisher = await connectMqtt("127.0.0.1", mqttPort, {
      clientId: "restart-offline-publisher",
    });
    const offlinePublication = publicationPacket("restart/mqtt-offline", Buffer.from("mqtt-queued"), 1, 33);
    offlinePublisher.client.send(MqttControlPacketType.Publish, offlinePublication.flags, offlinePublication.body);
    await offlinePublisher.client.waitForPacket(MqttControlPacketType.Puback);
    await offlinePublisher.client.closeGracefully();

    const publisher = await connectMqtt("127.0.0.1", mqttPort, { clientId: "restart-retained-publisher" });
    const retained = publicationPacket("restart/retained", Buffer.from("still-here"), 1, 31, true);
    publisher.client.send(MqttControlPacketType.Publish, retained.flags, retained.body);
    await publisher.client.waitForPacket(MqttControlPacketType.Puback);
    await publisher.client.closeGracefully();
    await server.close();

    server = createRabbitMqServer({
      port: 0,
      heartbeat: 0,
      dataDirectory,
      mqtt: { port: 0 },
      onError: (error) => console.error(error),
    });
    await server.listen();
    mqttPort = server.mqttAddress().port;
    const amqpConnection = await amqplib.connect({
      hostname: "127.0.0.1",
      port: server.address().port,
      heartbeat: 0,
      timeout: 2000,
    });
    const amqpChannel = await amqpConnection.createChannel();
    amqpChannel.publish("amq.topic", "restart.offline", Buffer.from("queued"));
    await new Promise((resolve) => setTimeout(resolve, 20));
    const resumed = await connectMqtt("127.0.0.1", mqttPort, {
      clientId: "restart-subscriber",
      cleanStart: false,
    });
    assert.equal(resumed.connack.body[0] & 1, 1);
    const queued = new Map();
    for (let index = 0; index < 3; index += 1) {
      const delivery = decodeMqttPublish(await resumed.client.waitForPacket(MqttControlPacketType.Publish), 4);
      queued.set(delivery.topic, delivery.payload);
      resumed.client.send(MqttControlPacketType.Puback, 0, acknowledgePacket(delivery.packetIdentifier));
    }
    assert.deepEqual(queued.get("restart/offline"), Buffer.from("queued"));
    assert.deepEqual(queued.get("restart/mqtt-offline"), Buffer.from("mqtt-queued"));
    assert.deepEqual(queued.get("restart/retained"), Buffer.from("still-here"));
    await resumed.client.closeGracefully();

    const retainedSubscriber = await connectMqtt("127.0.0.1", mqttPort, { clientId: "restart-retained-subscriber" });
    retainedSubscriber.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(32, "restart/retained", 1),
    );
    await retainedSubscriber.client.waitForPacket(MqttControlPacketType.Suback);
    const retainedDelivery = decodeMqttPublish(
      await retainedSubscriber.client.waitForPacket(MqttControlPacketType.Publish),
      4,
    );
    assert.equal(retainedDelivery.retain, true);
    assert.deepEqual(retainedDelivery.payload, Buffer.from("still-here"));
    retainedSubscriber.client.send(MqttControlPacketType.Puback, 0, acknowledgePacket(retainedDelivery.packetIdentifier));
    await retainedSubscriber.client.closeGracefully();
    await amqpChannel.close();
    await amqpConnection.close();
  } finally {
    await server?.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("MQTT over WebSocket uses binary MQTT packets on the RabbitMQ path", async () => {
  await withServer(async ({ mqttPort: _mqttPort, server }) => {
    const webSocketPort = server.mqttWebSocketAddress().port;
    const websocket = new WebSocket("ws://127.0.0.1:" + String(webSocketPort) + "/ws", "mqtt");
    await once(websocket, "open");
    assert.equal(websocket.protocol, "mqtt");
    const client = new MqttWebSocketClient(websocket);
    const connectBody = new MqttPacketWriter()
      .writeUtf8String("MQTT")
      .writeByte(4)
      .writeByte(0xc2)
      .writeUInt16(10)
      .writeUtf8String("websocket-client")
      .writeUtf8String("guest")
      .writeBinaryData(Buffer.from("guest"))
      .toBuffer();
    client.send(MqttControlPacketType.Connect, 0, connectBody);
    assert.equal((await client.waitForPacket(MqttControlPacketType.Connack)).body[1], 0);

    const pingRequest = encodeMqttPacket(MqttControlPacketType.Pingreq, 0, Buffer.alloc(0));
    websocket.send(pingRequest.subarray(0, 1), { binary: true });
    websocket.send(pingRequest.subarray(1), { binary: true });
    await client.waitForPacket(MqttControlPacketType.Pingresp);
    websocket.send(Buffer.concat([pingRequest, pingRequest]), { binary: true });
    await client.waitForPacket(MqttControlPacketType.Pingresp);
    await client.waitForPacket(MqttControlPacketType.Pingresp);

    client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(1, "websocket/test", 1),
    );
    await client.waitForPacket(MqttControlPacketType.Suback);
    const publication = publicationPacket("websocket/test", Buffer.from("through WebSocket"), 1, 2);
    client.send(MqttControlPacketType.Publish, publication.flags, publication.body);
    await client.waitForPacket(MqttControlPacketType.Puback);
    const delivered = decodeMqttPublish(await client.waitForPacket(MqttControlPacketType.Publish), 4);
    assert.equal(delivered.topic, "websocket/test");
    assert.deepEqual(delivered.payload, Buffer.from("through WebSocket"));
    client.send(MqttControlPacketType.Puback, 0, acknowledgePacket(delivered.packetIdentifier));
    await client.closeGracefully();

    const textWebSocket = new WebSocket("ws://127.0.0.1:" + String(webSocketPort) + "/ws", "mqtt");
    await once(textWebSocket, "open");
    textWebSocket.send("MQTT must use binary messages");
    const [closeCode] = await once(textWebSocket, "close");
    assert.equal(closeCode, 1003);
  }, {
    mqtt: { port: false, webSocket: { port: 0 } },
  });
});

test("MQTT connections and protocol versions appear in management", async () => {
  const certificate = readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url));
  const privateKey = readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url));
  await withServer(async ({ host, mqttPort, server }) => {
    const connectedClients = [];
    let webSocketClient;
    let secureWebSocketClient;
    try {
      for (const [protocolLevel, clientId] of [
        [3, "mqttmanagementv3"],
        [4, "mqtt-management-v4"],
        [5, "mqtt-management-v5"],
      ]) {
        const { client, connack } = await connectMqtt(host, mqttPort, { clientId, protocolLevel });
        assert.equal(connack.body[1], 0);
        connectedClients.push({ client, protocolLevel });
      }

      const webSocketPort = server.mqttWebSocketAddress().port;
      const websocket = new WebSocket("ws://127.0.0.1:" + String(webSocketPort) + "/ws", "mqtt");
      await once(websocket, "open");
      webSocketClient = new MqttWebSocketClient(websocket);
      const connectBody = new MqttPacketWriter()
        .writeUtf8String("MQTT")
        .writeByte(4)
        .writeByte(0xc2)
        .writeUInt16(10)
        .writeUtf8String("mqtt-management-websocket")
        .writeUtf8String("guest")
        .writeBinaryData(Buffer.from("guest"))
        .toBuffer();
      webSocketClient.send(MqttControlPacketType.Connect, 0, connectBody);
      assert.equal((await webSocketClient.waitForPacket(MqttControlPacketType.Connack)).body[1], 0);

      const secureWebSocketPort = server.mqttWebSocketTlsAddress().port;
      const secureWebsocket = new WebSocket(
        "wss://127.0.0.1:" + String(secureWebSocketPort) + "/ws",
        "mqtt",
        { rejectUnauthorized: false },
      );
      await once(secureWebsocket, "open");
      secureWebSocketClient = new MqttWebSocketClient(secureWebsocket);
      const secureConnectBody = new MqttPacketWriter()
        .writeUtf8String("MQTT")
        .writeByte(5)
        .writeByte(0xc2)
        .writeUInt16(10)
        .writeVariableByteInteger(0)
        .writeUtf8String("mqtt-management-secure-websocket")
        .writeUtf8String("guest")
        .writeBinaryData(Buffer.from("guest"))
        .toBuffer();
      secureWebSocketClient.send(MqttControlPacketType.Connect, 0, secureConnectBody);
      assert.equal((await secureWebSocketClient.waitForPacket(MqttControlPacketType.Connack)).body[1], 0);

      const managementAddress = server.managementAddress();
      const authorization = "Basic " + Buffer.from("guest:guest").toString("base64");
      const managementGet = async (path) => fetch(
        "http://127.0.0.1:" + String(managementAddress.port) + path,
        { headers: { authorization } },
      );
      const managementDelete = async (path, reason) => fetch(
        "http://127.0.0.1:" + String(managementAddress.port) + path,
        {
          method: "DELETE",
          headers: {
            authorization,
            ...(reason === undefined ? {} : { "x-reason": reason }),
          },
        },
      );
      const connectionsResponse = await managementGet("/api/connections");
      assert.equal(connectionsResponse.status, 200);
      const connections = await connectionsResponse.json();
      assert.equal(connections.length, 5);
      assert.deepEqual(
        connections.map((connection) => connection.protocol).sort(),
        ["MQTT 3.1", "MQTT 3.1.1", "MQTT 3.1.1", "MQTT 5.0", "MQTT 5.0"],
      );
      const tcpConnection = connections.find((connection) => connection.client_properties.client_id === "mqtt-management-v5");
      assert.ok(tcpConnection);
      assert.equal(tcpConnection.peer_host, "127.0.0.1");
      assert.equal(tcpConnection.peer_port, connectedClients[2].client.socket.localPort);
      assert.equal(tcpConnection.host, "127.0.0.1");
      assert.equal(tcpConnection.port, mqttPort);
      assert.equal(tcpConnection.channels, 0);
      assert.equal(tcpConnection.frame_max, 0);
      assert.equal(tcpConnection.ssl, false);
      assert.equal(tcpConnection.auth_mechanism, "none");
      const webSocketConnection = connections.find(
        (connection) => connection.client_properties.client_id === "mqtt-management-websocket",
      );
      assert.ok(webSocketConnection);
      assert.equal(webSocketConnection.port, webSocketPort);
      const secureWebSocketConnection = connections.find(
        (connection) => connection.client_properties.client_id === "mqtt-management-secure-websocket",
      );
      assert.ok(secureWebSocketConnection);
      assert.equal(secureWebSocketConnection.port, secureWebSocketPort);
      assert.equal(secureWebSocketConnection.ssl, true);

      const overviewResponse = await managementGet("/api/overview");
      const overview = await overviewResponse.json();
      assert.equal(overview.object_totals.connections, 5);
      assert.equal(overview.object_totals.channels, 0);

      const reason = "scheduled certificate rotation";
      const disconnectPromise = secureWebSocketClient.waitForPacket(MqttControlPacketType.Disconnect);
      const secureWebsocketClosed = once(secureWebSocketClient.websocket, "close");
      const deleteResponse = await managementDelete(
        "/api/connections/" + encodeURIComponent(secureWebSocketConnection.name),
        reason,
      );
      assert.equal(deleteResponse.status, 204);
      const disconnect = await disconnectPromise;
      assert.equal(disconnect.body[0], 0x8b);
      assert.ok(disconnect.body.includes(Buffer.from(reason)));
      await secureWebsocketClosed;

      await Promise.all(connectedClients.map(({ client, protocolLevel }) => client.closeGracefully(protocolLevel)));
      if (webSocketClient.websocket.readyState !== WebSocket.CLOSED) await webSocketClient.closeGracefully();
      if (secureWebSocketClient.websocket.readyState !== WebSocket.CLOSED) await secureWebSocketClient.closeGracefully();
      let remainingConnections = [];
      for (let attempt = 0; attempt < 50; attempt += 1) {
        const response = await managementGet("/api/connections");
        remainingConnections = await response.json();
        if (remainingConnections.length === 0) break;
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      assert.equal(remainingConnections.length, 0);
    } finally {
      await Promise.all(connectedClients.map(({ client, protocolLevel }) => (
        client.socket.destroyed ? Promise.resolve() : client.closeGracefully(protocolLevel).catch(() => undefined)
      )));
      if (webSocketClient !== undefined && webSocketClient.websocket.readyState !== WebSocket.CLOSED) {
        await webSocketClient.closeGracefully().catch(() => undefined);
      }
      if (secureWebSocketClient !== undefined && secureWebSocketClient.websocket.readyState !== WebSocket.CLOSED) {
        await secureWebSocketClient.closeGracefully().catch(() => undefined);
      }
    }
  }, {
    mqtt: {
      port: 0,
      webSocket: {
        port: 0,
        tls: { port: 0, options: { cert: certificate, key: privateKey } },
      },
    },
    management: { host: "127.0.0.1", port: 0 },
  });
});

test("MQTT over WebSocket accepts RabbitMQ's MQTT 3.1 subprotocol", async () => {
  await withServer(async ({ server }) => {
    const websocket = new WebSocket(
      "ws://127.0.0.1:" + String(server.mqttWebSocketAddress().port) + "/ws",
      "mqttv3.1",
    );
    await once(websocket, "open");
    assert.equal(websocket.protocol, "mqttv3.1");
    const client = new MqttWebSocketClient(websocket);
    const connectBody = new MqttPacketWriter()
      .writeUtf8String("MQIsdp")
      .writeByte(3)
      .writeByte(0xc2)
      .writeUInt16(10)
      .writeUtf8String("websocketv31")
      .writeUtf8String("guest")
      .writeBinaryData(Buffer.from("guest"))
      .toBuffer();
    client.send(MqttControlPacketType.Connect, 0, connectBody);
    assert.equal((await client.waitForPacket(MqttControlPacketType.Connack)).body[1], 0);

    const pingRequest = encodeMqttPacket(MqttControlPacketType.Pingreq, 0, Buffer.alloc(0));
    websocket.send(Buffer.concat(Array.from({ length: 150 }, () => pingRequest)), { binary: true });
    for (let index = 0; index < 150; index += 1) {
      await client.waitForPacket(MqttControlPacketType.Pingresp);
    }
    await client.closeGracefully(3);
  }, {
    mqtt: { port: false, maxPacketSize: 64, webSocket: { port: 0 } },
  });
});

test("MQTT WebSocket handshake checks the endpoint and subprotocol", async () => {
  await withServer(async ({ server }) => {
    const root = "ws://127.0.0.1:" + String(server.mqttWebSocketAddress().port);
    const missingProtocol = new WebSocket(root + "/ws");
    await assert.rejects(once(missingProtocol, "open"), /Unexpected server response: 400/);

    const wrongPath = new WebSocket(root + "/other", "mqtt");
    await assert.rejects(once(wrongPath, "open"), /Unexpected server response: 404/);
  }, {
    mqtt: { port: false, webSocket: { port: 0 } },
  });
});

test("MQTT over secure WebSocket accepts the configured TLS listener", async () => {
  const certificateDirectory = new URL("./fixtures/", import.meta.url);
  const certificate = readFileSync(new URL("tls-server-cert.pem", certificateDirectory));
  const privateKey = readFileSync(new URL("tls-server-key.pem", certificateDirectory));
  await withServer(async ({ server }) => {
    assert.equal(server.mqttWebSocketAddress(), null);
    const webSocketPort = server.mqttWebSocketTlsAddress().port;
    const websocket = new WebSocket(
      "wss://127.0.0.1:" + String(webSocketPort) + "/ws",
      "mqtt",
      { rejectUnauthorized: false },
    );
    await once(websocket, "open");
    const client = new MqttWebSocketClient(websocket);
    const connectBody = new MqttPacketWriter()
      .writeUtf8String("MQTT")
      .writeByte(4)
      .writeByte(0xc2)
      .writeUInt16(10)
      .writeUtf8String("secure-websocket-client")
      .writeUtf8String("guest")
      .writeBinaryData(Buffer.from("guest"))
      .toBuffer();
    client.send(MqttControlPacketType.Connect, 0, connectBody);
    assert.equal((await client.waitForPacket(MqttControlPacketType.Connack)).body[1], 0);
    await client.closeGracefully();
  }, {
    mqtt: {
      port: false,
      webSocket: {
        port: false,
        tls: { port: 0, options: { cert: certificate, key: privateKey } },
      },
    },
  });
});

test("MQTT 5 delayed Wills publish after the interval and are not retained", async () => {
  await withServer(async ({ host, mqttPort }) => {
    const subscriber = await connectMqtt(host, mqttPort, {
      clientId: "delayed-will-subscriber",
      cleanStart: false,
      protocolLevel: 5,
      expirySeconds: 60,
    });
    subscriber.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(50, "will/delayed", 1, 5),
    );
    await subscriber.client.waitForPacket(MqttControlPacketType.Suback);

    const publisher = await connectMqtt(host, mqttPort, {
      clientId: "delayed-will-publisher",
      protocolLevel: 5,
      expirySeconds: 60,
      will: {
        topic: "will/delayed",
        payload: Buffer.from("publisher offline"),
        qos: 1,
        retain: true,
        delaySeconds: 1,
      },
    });
    await publisher.client.closeAbruptly();

    const delivered = decodeMqttPublish(
      await subscriber.client.waitForPacket(MqttControlPacketType.Publish, 3000),
      5,
    );
    assert.equal(delivered.topic, "will/delayed");
    assert.deepEqual(delivered.payload, Buffer.from("publisher offline"));
    subscriber.client.send(MqttControlPacketType.Puback, 0, acknowledgePacket(delivered.packetIdentifier));

    const lateSubscriber = await connectMqtt(host, mqttPort, {
      clientId: "delayed-will-retained-check",
      protocolLevel: 5,
    });
    lateSubscriber.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(51, "will/delayed", 1, 5),
    );
    await lateSubscriber.client.waitForPacket(MqttControlPacketType.Suback);
    await assert.rejects(lateSubscriber.client.waitForPacket(MqttControlPacketType.Publish, 100), /not received/);

    await lateSubscriber.client.closeGracefully(5);
    await subscriber.client.closeGracefully(5);
  });
});

test("MQTT 5 reconnect cancels a delayed Will and clean start publishes it", async () => {
  await withServer(async ({ host, mqttPort, server }) => {
    const subscriber = await connectMqtt(host, mqttPort, {
      clientId: "will-takeover-subscriber",
      cleanStart: false,
      protocolLevel: 5,
      expirySeconds: 60,
    });
    subscriber.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(52, "will/takeover", 1, 5),
    );
    await subscriber.client.waitForPacket(MqttControlPacketType.Suback);

    const cancelledPublisher = await connectMqtt(host, mqttPort, {
      clientId: "will-cancelled-publisher",
      protocolLevel: 5,
      expirySeconds: 60,
      will: {
        topic: "will/takeover",
        payload: Buffer.from("cancelled"),
        qos: 1,
        delaySeconds: 1,
      },
    });
    await cancelledPublisher.client.closeAbruptly();
    const willQueueName = "mqtt-will-will-cancelled-publisher";
    for (let attempt = 0; attempt < 100 && !server.broker.hasQueue(willQueueName); attempt += 1) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    assert.equal(server.broker.hasQueue(willQueueName), true);
    const resumed = await connectMqtt(host, mqttPort, {
      clientId: "will-cancelled-publisher",
      cleanStart: false,
      protocolLevel: 5,
      expirySeconds: 60,
    });
    assert.equal(resumed.connack.body[0] & 1, 0);
    assert.equal(server.broker.hasQueue(willQueueName), false);
    await new Promise((resolve) => setTimeout(resolve, 1100));
    await assert.rejects(subscriber.client.waitForPacket(MqttControlPacketType.Publish, 100), /not received/);
    await resumed.client.closeGracefully(5);

    const immediatePublisher = await connectMqtt(host, mqttPort, {
      clientId: "will-immediate-publisher",
      protocolLevel: 5,
      expirySeconds: 60,
      will: {
        topic: "will/takeover",
        payload: Buffer.from("session ended"),
        qos: 1,
        delaySeconds: 5,
      },
    });
    await immediatePublisher.client.closeAbruptly();
    const restarted = await connectMqtt(host, mqttPort, {
      clientId: "will-immediate-publisher",
      cleanStart: true,
      protocolLevel: 5,
      expirySeconds: 60,
    });
    const delivered = decodeMqttPublish(
      await subscriber.client.waitForPacket(MqttControlPacketType.Publish, 1000),
      5,
    );
    assert.deepEqual(delivered.payload, Buffer.from("session ended"));
    subscriber.client.send(MqttControlPacketType.Puback, 0, acknowledgePacket(delivered.packetIdentifier));
    await restarted.client.closeGracefully(5);
    await subscriber.client.closeGracefully(5);
  });
});

test("MQTT 5 Will Delay ends with the persistent session and its message expiry starts at publication", async () => {
  await withServer(async ({ host, mqttPort }) => {
    const subscriber = await connectMqtt(host, mqttPort, {
      clientId: "will-expiry-subscriber",
      cleanStart: false,
      protocolLevel: 5,
      expirySeconds: 60,
    });
    subscriber.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(53, "will/expiry", 1, 5),
    );
    await subscriber.client.waitForPacket(MqttControlPacketType.Suback);

    const publisher = await connectMqtt(host, mqttPort, {
      clientId: "will-expiry-publisher",
      protocolLevel: 5,
      expirySeconds: 1,
      will: {
        topic: "will/expiry",
        payload: Buffer.from("session ended"),
        qos: 1,
        delaySeconds: 10,
        messageExpirySeconds: 30,
      },
    });
    await publisher.client.closeAbruptly();
    const packet = await subscriber.client.waitForPacket(MqttControlPacketType.Publish, 3000);
    const delivered = decodeMqttPublish(packet, 5);
    assert.equal(delivered.topic, "will/expiry");
    assert.deepEqual(delivered.payload, Buffer.from("session ended"));
    assert.equal(delivered.properties.get(2)?.[0], 30);
    subscriber.client.send(MqttControlPacketType.Puback, 0, acknowledgePacket(delivered.packetIdentifier));
    await subscriber.client.closeGracefully(5);
  });
});

test("MQTT 5 delayed Will timers survive broker restart", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-mqtt-will-"));
  let server;
  try {
    server = createRabbitMqServer({
      port: 0,
      heartbeat: 0,
      dataDirectory,
      mqtt: { port: 0 },
      onError: (error) => console.error(error),
    });
    await server.listen();
    let mqttPort = server.mqttAddress().port;
    const subscriber = await connectMqtt("127.0.0.1", mqttPort, {
      clientId: "will-restart-subscriber",
      cleanStart: false,
      protocolLevel: 5,
      expirySeconds: 60,
    });
    subscriber.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(54, "will/restart", 1, 5),
    );
    await subscriber.client.waitForPacket(MqttControlPacketType.Suback);
    await subscriber.client.closeGracefully(5);

    const publisher = await connectMqtt("127.0.0.1", mqttPort, {
      clientId: "will-restart-publisher",
      protocolLevel: 5,
      expirySeconds: 60,
      will: {
        topic: "will/restart",
        payload: Buffer.from("persisted will"),
        qos: 1,
        delaySeconds: 2,
      },
    });
    await publisher.client.closeAbruptly();
    const willStored = async () => (
      (await server.broker.listQueues()).some((queue) => queue.name.startsWith("mqtt-will-"))
    );
    const deadline = Date.now() + 1_500;
    while (!await willStored() && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    assert.equal(await willStored(), true);
    await server.close();

    await new Promise((resolve) => setTimeout(resolve, 300));
    server = createRabbitMqServer({
      port: 0,
      heartbeat: 0,
      dataDirectory,
      mqtt: { port: 0 },
      onError: (error) => console.error(error),
    });
    await server.listen();
    mqttPort = server.mqttAddress().port;
    const resumed = await connectMqtt("127.0.0.1", mqttPort, {
      clientId: "will-restart-subscriber",
      cleanStart: false,
      protocolLevel: 5,
      expirySeconds: 60,
    });
    assert.equal(resumed.connack.body[0] & 1, 1);
    const delivered = decodeMqttPublish(
      await resumed.client.waitForPacket(MqttControlPacketType.Publish, 3000),
      5,
    );
    assert.deepEqual(delivered.payload, Buffer.from("persisted will"));
    resumed.client.send(MqttControlPacketType.Puback, 0, acknowledgePacket(delivered.packetIdentifier));
    await resumed.client.closeGracefully(5);
  } finally {
    await server?.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("MQTT 5 session expiry continues through broker downtime", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-typescript-mqtt-expiry-"));
  let server;
  try {
    server = createRabbitMqServer({
      port: 0,
      heartbeat: 0,
      dataDirectory,
      mqtt: { port: 0 },
      onError: (error) => console.error(error),
    });
    await server.listen();
    const expiring = await connectMqtt("127.0.0.1", server.mqttAddress().port, {
      clientId: "expiring-subscriber",
      cleanStart: false,
      protocolLevel: 5,
      expirySeconds: 1,
    });
    expiring.client.send(
      MqttControlPacketType.Subscribe,
      2,
      subscriptionPacket(40, "expires/+", 1, 5),
    );
    await expiring.client.waitForPacket(MqttControlPacketType.Suback);
    await expiring.client.closeGracefully(5);
    assert.equal((await server.broker.listQueues()).some((queue) => (
      queue.name === "mqtt-subscription-expiring-subscriberqos1"
    )), true);
    await server.close();

    await new Promise((resolve) => setTimeout(resolve, 1100));
    server = createRabbitMqServer({
      port: 0,
      heartbeat: 0,
      dataDirectory,
      mqtt: { port: 0 },
      onError: (error) => console.error(error),
    });
    await server.listen();
    await new Promise((resolve) => setTimeout(resolve, 50));
    assert.equal((await server.broker.listQueues()).some((queue) => (
      queue.name.startsWith("mqtt-subscription-expiring-subscriberqos")
    )), false);
  } finally {
    await server?.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});
