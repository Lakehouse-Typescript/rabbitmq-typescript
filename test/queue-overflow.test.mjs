import assert from "node:assert/strict";
import test from "node:test";
import { BrokerState } from "../dist/broker/state.js";
import { applyJournalEvent, createEmptySnapshot } from "../dist/broker/persistence.js";

async function limitedQueue(count, bytes, beforeApply = () => {}) {
  const broker = new BrokerState();
  let saved = createEmptySnapshot();
  await broker.attachJournal({
    async append(event) {
      saved = applyJournalEvent(saved, event);
      await beforeApply();
    },
    sync: async () => undefined,
    needsCheckpoint: () => false,
    checkpoint: async () => undefined,
  });
  const queue = await broker.declareQueue("recent", {
    durable: true, autoDelete: false, exclusive: false,
    arguments: [
      ["x-max-length", { type: "long", value: BigInt(count) }],
      ["x-max-length-bytes", { type: "long", value: BigInt(bytes) }],
    ],
  }, "owner", false);
  const publish = (id, size, persistent = true) => broker.publish("", queue.name, {
    id, body: Buffer.alloc(size), properties: { deliveryMode: persistent ? 2 : 1 },
    exchange: "", routingKey: queue.name, redelivered: false, deliveryAttempted: false,
  });
  return { broker, queue, publish, persisted: () => saved.queues[0].messages.map(({ id }) => id) };
}

test("length and byte limits evict the same FIFO prefix from memory and the journal", async () => {
  for (const [count, bytes] of [[0, 10], [4, 0], [3, 10], [2, 100], [100, 12]]) {
    const { queue, publish, persisted } = await limitedQueue(count, bytes);
    const expected = [];
    const sizes = [1, 2, 3, 8, 0, 2, 8, 101, 1, 0, 3, 7, 11, 6, 6];
    for (const [i, size] of sizes.entries()) {
      const id = String(i);
      const persistent = i % 3 !== 1;
      await publish(id, size, persistent);
      expected.push({ id, size, persistent });
      const total = () => expected.reduce((sum, item) => sum + item.size, 0);
      while (expected.length > count || total() > bytes) expected.shift();
      assert.equal(queue.readyBytes, BigInt(total()));
      assert.deepEqual(queue.messages.map(({ id }) => id), expected.map(({ id }) => id));
      const durable = expected.filter((item) => item.persistent).map(({ id }) => id);
      assert.deepEqual(persisted(), durable);
      assert.deepEqual(Array.from(queue.persistentMessages, ({ id }) => id), durable);
    }
  }
});

test("an overflow commit preserves deliveries claimed while the journal append was pending", async () => {
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  let pause = false;
  const { broker, queue, publish } = await limitedQueue(3, 100, async () => {
    if (pause) {
      started.resolve();
      await release.promise;
    }
  });
  for (const [i, id] of ["a", "b", "c"].entries()) await publish(id, i + 1);
  pause = true;
  const pending = publish("d", 4);
  await started.promise;
  try {
    assert.equal((await broker.takeMessage("recent", "owner")).message.id, "a");
    assert.equal((await broker.takeMessage("recent", "owner")).message.id, "b");
  } finally {
    release.resolve();
    await pending;
  }
  assert.deepEqual(queue.messages.map(({ id }) => id), ["c", "d"]);
  assert.equal(queue.readyBytes, 7n);
});
