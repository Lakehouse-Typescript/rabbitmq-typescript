import assert from "node:assert/strict";
import test from "node:test";
import { BrokerState } from "../dist/broker/state.js";
import { RabbitMqMqttRetainedStore } from "../dist/broker/mqtt-retained-store.js";

function message(topic, body) {
  return {
    id: crypto.randomUUID(),
    body: Buffer.from(body),
    properties: {},
    exchange: "amq.topic",
    routingKey: topic.replaceAll("/", "."),
    redelivered: false,
    deliveryAttempted: false,
  };
}

test("retained MQTT messages replace, match, and clear through durable broker queues", async () => {
  const broker = new BrokerState(() => undefined);
  const retained = new RabbitMqMqttRetainedStore(broker);

  await retained.set("sensors/a/temp", message("sensors/a/temp", "19"), 0, false);
  await retained.set("sensors/b/temp", message("sensors/b/temp", "21"), 1, true);
  assert.deepEqual(
    (await retained.matching(["sensors/+/temp"])).map(({ topic, message: stored, qos, retainAsPublished }) => ({
      topic,
      body: stored.body.toString("utf8"),
      qos,
      retainAsPublished,
    })),
    [
      { topic: "sensors/a/temp", body: "19", qos: 0, retainAsPublished: false },
      { topic: "sensors/b/temp", body: "21", qos: 1, retainAsPublished: true },
    ],
  );

  await retained.set("sensors/a/temp", message("sensors/a/temp", "20"), 1, false);
  const matching = await retained.matching(["sensors/a/#"]);
  assert.equal(matching.length, 1);
  assert.equal(matching[0].message.body.toString("utf8"), "20");
  assert.equal(matching[0].qos, 1);

  await retained.set("sensors/a/temp", message("sensors/a/temp", ""), 1, false);
  assert.deepEqual(await retained.matching(["sensors/a/#"]), []);
});
