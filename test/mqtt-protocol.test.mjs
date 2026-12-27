import assert from "node:assert/strict";
import test from "node:test";
import {
  MqttControlPacketType,
  MqttPacketDecoder,
  MqttPacketReader,
  MqttPacketWriter,
  MqttProtocolError,
  decodeMqttAcknowledgement,
  decodeMqttConnect,
  decodeMqttPublish,
  decodeMqttSubscribe,
  decodeMqttPacket,
  decodeMqttVariableByteInteger,
  encodeMqttAcknowledgement,
  encodeMqttConnack,
  encodeMqttPacket,
  encodeMqttPublish,
  encodeMqttVariableByteInteger,
  matchesMqttTopicFilter,
  mqttFilterToRoutingKey,
  mqttTopicToRoutingKey,
  routingKeyToMqttTopic,
} from "../dist/protocol/mqtt/index.js";

test("MQTT variable byte integers encode and decode protocol boundaries", () => {
  for (const value of [0, 1, 127, 128, 16_383, 16_384, 2_097_151, 2_097_152, 268_435_455]) {
    const encoded = encodeMqttVariableByteInteger(value);
    assert.deepEqual(decodeMqttVariableByteInteger(encoded), {
      value,
      bytesRead: encoded.byteLength,
    });
  }
  assert.equal(decodeMqttVariableByteInteger(Buffer.from([0x80])), undefined);
  assert.throws(
    () => decodeMqttVariableByteInteger(Buffer.from([0x80, 0x00])),
    MqttProtocolError,
  );
  assert.throws(() => encodeMqttVariableByteInteger(268_435_456), RangeError);
  assert.throws(
    () => decodeMqttVariableByteInteger(Buffer.from([0xff, 0xff, 0xff, 0x80])),
    MqttProtocolError,
  );
});

test("MQTT packet decoder handles fragmentation and coalesced packets", () => {
  const first = encodeMqttPacket(MqttControlPacketType.Publish, 0, Buffer.from("one"));
  const second = encodeMqttPacket(MqttControlPacketType.Pingreq, 0, Buffer.alloc(0));
  const decoder = new MqttPacketDecoder();
  assert.deepEqual(decoder.push(first.subarray(0, 2)), []);
  assert.deepEqual(decoder.push(Buffer.concat([first.subarray(2), second])), [
    { type: MqttControlPacketType.Publish, flags: 0, body: Buffer.from("one") },
    { type: MqttControlPacketType.Pingreq, flags: 0, body: Buffer.alloc(0) },
  ]);
  decoder.finish();
  assert.throws(() => decoder.push(second), MqttProtocolError);
});

test("MQTT packet decoder can change packet limits between coalesced packets", () => {
  const first = encodeMqttPacket(MqttControlPacketType.Pingreq, 0, Buffer.alloc(0));
  const second = encodeMqttPacket(
    MqttControlPacketType.Publish,
    0,
    Buffer.alloc(32),
    { maxPacketSize: 64 },
  );
  const decoder = new MqttPacketDecoder({ maxPacketSize: first.byteLength });
  assert.equal(decoder.pushNext(Buffer.concat([first, second]))?.type, MqttControlPacketType.Pingreq);
  decoder.setMaxPacketSize(64);
  const decoded = decoder.pushNext();
  assert.equal(decoded?.type, MqttControlPacketType.Publish);
  assert.deepEqual(decoded?.body, Buffer.alloc(32));
  decoder.finish();
});

test("MQTT packet codec enforces fixed-header flags and packet limits", () => {
  assert.deepEqual(encodeMqttPacket(MqttControlPacketType.Pingreq, 0, Buffer.alloc(0)), Buffer.from([0xc0, 0]));
  assert.throws(() => encodeMqttPacket(MqttControlPacketType.Subscribe, 0, Buffer.alloc(0)), MqttProtocolError);
  assert.throws(() => encodeMqttPacket(MqttControlPacketType.Publish, 0x06, Buffer.alloc(0)), MqttProtocolError);
  assert.throws(() => decodeMqttPacket(Buffer.from([0x00, 0x00])), MqttProtocolError);
  assert.throws(() => new MqttPacketDecoder({ maxPacketSize: 2 }).push(Buffer.from([0xc0, 0x01, 0])), MqttProtocolError);
  assert.throws(() => decodeMqttPacket(Buffer.from([0xc0, 0x80])), MqttProtocolError);
});

test("MQTT packet decoder reports truncated streams", () => {
  const decoder = new MqttPacketDecoder();
  decoder.push(Buffer.from([0xc0]));
  assert.throws(() => decoder.finish(), MqttProtocolError);
  assert.throws(() => decoder.push(Buffer.from([0])), MqttProtocolError);
});

test("MQTT packet reader and writer preserve binary and UTF-8 fields", () => {
  const body = new MqttPacketWriter()
    .writeUtf8String("\ufeffsensor/温度")
    .writeBinaryData(Buffer.from([0, 0xff, 0x41]))
    .writeUInt32(4_000_000_000)
    .writeVariableByteInteger(268_435_455)
    .toBuffer();
  const reader = new MqttPacketReader(body);
  assert.equal(reader.readUtf8String(), "\ufeffsensor/温度");
  assert.deepEqual(reader.readBinaryData(), Buffer.from([0, 0xff, 0x41]));
  assert.equal(reader.readUInt32(), 4_000_000_000);
  assert.equal(reader.readVariableByteInteger(), 268_435_455);
  reader.assertEnd();
});

test("MQTT UTF-8 fields reject malformed and prohibited code points", () => {
  const malformed = Buffer.from([0, 2, 0xc0, 0xaf]);
  assert.throws(() => new MqttPacketReader(malformed).readUtf8String(), MqttProtocolError);
  assert.throws(() => new MqttPacketWriter().writeUtf8String("bad\u0000value"), TypeError);
  assert.throws(() => new MqttPacketWriter().writeUtf8String("bad\uffffvalue"), TypeError);
});

test("MQTT topics map to AMQP topic routing keys", () => {
  assert.equal(mqttTopicToRoutingKey("sensors/room-1/temperature"), "sensors.room-1.temperature");
  assert.equal(mqttFilterToRoutingKey("sensors/+/temperature"), "sensors.*.temperature");
  assert.equal(mqttFilterToRoutingKey("sensors/#"), "sensors.#");
  assert.equal(routingKeyToMqttTopic("sensors.room-1.temperature"), "sensors/room-1/temperature");
  assert.throws(() => mqttTopicToRoutingKey("sensors/+/temperature"), MqttProtocolError);
  assert.throws(() => mqttFilterToRoutingKey("sensors/#/temperature"), MqttProtocolError);
  assert.throws(() => mqttFilterToRoutingKey("sensors/tem+perature"), MqttProtocolError);
});

test("MQTT topic filter matching handles empty levels and system topics", () => {
  assert.equal(matchesMqttTopicFilter("sensors/+/temperature", "sensors//temperature"), true);
  assert.equal(matchesMqttTopicFilter("sensors/#", "sensors"), true);
  assert.equal(matchesMqttTopicFilter("#", "$SYS/broker/uptime"), false);
  assert.equal(matchesMqttTopicFilter("$SYS/#", "$SYS/broker/uptime"), true);
  assert.equal(matchesMqttTopicFilter("sensors/+", "sensors/room/temperature"), false);
});

test("MQTT CONNECT decoding validates flags and reads version 3.1.1 fields", () => {
  const body = new MqttPacketWriter()
    .writeUtf8String("MQTT")
    .writeByte(4)
    .writeByte(0xee)
    .writeUInt16(30)
    .writeUtf8String("device-1")
    .writeUtf8String("status/offline")
    .writeBinaryData(Buffer.from("gone"))
    .writeUtf8String("sensor")
    .writeBinaryData(Buffer.from("secret"))
    .toBuffer();
  const decoded = decodeMqttConnect({ type: MqttControlPacketType.Connect, flags: 0, body });
  assert.equal(decoded.protocolLevel, 4);
  assert.equal(decoded.clientId, "device-1");
  assert.equal(decoded.cleanStart, true);
  assert.equal(decoded.keepAlive, 30);
  assert.equal(decoded.username, "sensor");
  assert.deepEqual(decoded.password, Buffer.from("secret"));
  assert.deepEqual(decoded.will, {
    topic: "status/offline",
    payload: Buffer.from("gone"),
    qos: 1,
    retain: true,
    properties: new Map(),
  });

  const version31 = decodeMqttConnect({
    type: MqttControlPacketType.Connect,
    flags: 0,
    body: new MqttPacketWriter()
      .writeUtf8String("MQIsdp")
      .writeByte(3)
      .writeByte(0x02)
      .writeUInt16(30)
      .writeUtf8String("device-31")
      .toBuffer(),
  });
  assert.equal(version31.protocolLevel, 3);
  assert.equal(version31.clientId, "device-31");
});

test("MQTT 5 CONNECT and PUBLISH decoding reads properties", () => {
  const connectBody = new MqttPacketWriter()
    .writeUtf8String("MQTT")
    .writeByte(5)
    .writeByte(0x02)
    .writeUInt16(45)
    .writeVariableByteInteger(5)
    .writeByte(17)
    .writeUInt32(120)
    .writeUtf8String("client-5")
    .toBuffer();
  const connect = decodeMqttConnect({ type: MqttControlPacketType.Connect, flags: 0, body: connectBody });
  assert.equal(connect.protocolLevel, 5);
  assert.equal(connect.properties.get(17)?.[0], 120);

  const publishBody = new MqttPacketWriter()
    .writeUtf8String("sensors/temp")
    .writeUInt16(22)
    .writeVariableByteInteger(2)
    .writeByte(11)
    .writeByte(7)
    .writeRaw(Buffer.from("21.5"))
    .toBuffer();
  const publish = decodeMqttPublish({ type: MqttControlPacketType.Publish, flags: 0x03, body: publishBody }, 5);
  assert.equal(publish.topic, "sensors/temp");
  assert.equal(publish.qos, 1);
  assert.equal(publish.retain, true);
  assert.equal(publish.packetIdentifier, 22);
  assert.equal(publish.properties.get(11)?.[0], 7);
  assert.deepEqual(publish.payload, Buffer.from("21.5"));
});

test("MQTT subscription and acknowledgement codecs validate packet identifiers", () => {
  const subscribeBody = new MqttPacketWriter()
    .writeUInt16(5)
    .writeVariableByteInteger(0)
    .writeUtf8String("sensors/+/temperature")
    .writeByte(0x0d)
    .toBuffer();
  const subscribe = decodeMqttSubscribe({ type: MqttControlPacketType.Subscribe, flags: 2, body: subscribeBody }, 5);
  assert.equal(subscribe.packetIdentifier, 5);
  assert.deepEqual(subscribe.subscriptions, [{
    topicFilter: "sensors/+/temperature",
    qos: 1,
    noLocal: true,
    retainAsPublished: true,
    retainHandling: 0,
  }]);

  const ack = encodeMqttAcknowledgement(MqttControlPacketType.Puback, 5, 5, 0x10, [[38, ["source", "sensor"]]]);
  assert.deepEqual(decodeMqttAcknowledgement(decodeMqttPacket(ack), 5), {
    type: MqttControlPacketType.Puback,
    packetIdentifier: 5,
    reasonCode: 0x10,
    properties: new Map([[38, [["source", "sensor"]]]]),
  });
  assert.deepEqual(encodeMqttConnack(4, false, 0), Buffer.from([0x20, 2, 0, 0]));
  assert.deepEqual(
    decodeMqttAcknowledgement(decodeMqttPacket(encodeMqttAcknowledgement(MqttControlPacketType.Pubrel, 4, 77)), 4)
      .packetIdentifier,
    77,
  );
  assert.throws(() => encodeMqttAcknowledgement(MqttControlPacketType.Puback, 4, 0), MqttProtocolError);
});

test("MQTT packet codecs reject malformed CONNECT and duplicate properties", () => {
  const invalidConnect = new MqttPacketWriter()
    .writeUtf8String("MQTT")
    .writeByte(4)
    .writeByte(0x01)
    .writeUInt16(0)
    .writeUtf8String("id")
    .toBuffer();
  assert.throws(
    () => decodeMqttConnect({ type: MqttControlPacketType.Connect, flags: 0, body: invalidConnect }),
    MqttProtocolError,
  );
  const duplicateProperties = new MqttPacketWriter()
    .writeUtf8String("MQTT")
    .writeByte(5)
    .writeByte(0x02)
    .writeUInt16(0)
    .writeVariableByteInteger(9)
    .writeByte(17)
    .writeUInt32(1)
    .writeByte(17)
    .writeUInt32(2)
    .writeUtf8String("id")
    .toBuffer();
  assert.throws(
    () => decodeMqttConnect({ type: MqttControlPacketType.Connect, flags: 0, body: duplicateProperties }),
    MqttProtocolError,
  );
  const mismatchedProtocol = new MqttPacketWriter()
    .writeUtf8String("MQIsdp")
    .writeByte(4)
    .writeByte(0x02)
    .writeUInt16(0)
    .writeUtf8String("id")
    .toBuffer();
  assert.throws(
    () => decodeMqttConnect({ type: MqttControlPacketType.Connect, flags: 0, body: mismatchedProtocol }),
    MqttProtocolError,
  );
});

test("MQTT PUBLISH encoder and decoder round trip all supported QoS levels", () => {
  for (const qos of [0, 1, 2]) {
    const packet = encodeMqttPublish(5, "events/ready", Buffer.from("yes"), qos, qos === 0 ? undefined : 11, true);
    const decoded = decodeMqttPublish(decodeMqttPacket(packet), 5);
    assert.equal(decoded.qos, qos);
    assert.equal(decoded.retain, true);
    assert.equal(decoded.packetIdentifier, qos === 0 ? undefined : 11);
    assert.deepEqual(decoded.payload, Buffer.from("yes"));
  }
});

test("a decoder owns fragmented input and preserves unread packets across pushes", () => {
  const decoder = new MqttPacketDecoder();
  const body = Buffer.alloc(80_000, 42);
  const packet = encodeMqttPacket(MqttControlPacketType.Publish, 0, body);
  const ping = Buffer.from([0xc0, 0]);
  const chunk = Buffer.concat([ping, packet, ping, ping.subarray(0, 1)]);
  assert.equal(decoder.pushNext(chunk).type, MqttControlPacketType.Pingreq);
  chunk.fill(0);
  const first = decoder.pushNext();
  assert.equal(decoder.pushNext().type, MqttControlPacketType.Pingreq);
  assert.equal(decoder.pushNext(), undefined);
  assert.equal(decoder.pushNext(ping.subarray(1)).type, MqttControlPacketType.Pingreq);
  const scratch = Buffer.alloc(257);
  for (let offset = 0; offset < packet.length; offset += scratch.length) {
    const n = packet.copy(scratch, 0, offset);
    const result = decoder.pushNext(scratch.subarray(0, n));
    scratch.fill(0);
    if (offset + n === packet.length) assert.deepEqual(result.body, body);
    else assert.equal(result, undefined);
  }
  decoder.finish();
  assert.deepEqual(first.body, body);
});
