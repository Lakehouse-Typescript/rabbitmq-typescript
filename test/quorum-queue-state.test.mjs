import assert from "node:assert/strict";
import test from "node:test";
import { BrokerState } from "../dist/broker/state.js";
import { decodeStoredMessage, encodeStoredMessage } from "../dist/broker/persistence.js";
import {
  encodeQuorumQueueCommand,
  QuorumQueueStateMachine,
} from "../dist/broker/quorum-queue.js";

test("applies quorum queue transitions identically on every replica", () => {
  const replicas = [new QuorumQueueStateMachine(), new QuorumQueueStateMachine()];
  const apply = (command) => {
    const encoded = encodeQuorumQueueCommand(command);
    const results = replicas.map((replica) => replica.apply(encoded));
    assert.deepEqual(results[1], results[0]);
    assert.equal(replicas[1].readyCount, replicas[0].readyCount);
    assert.equal(replicas[1].unacknowledgedCount, replicas[0].unacknowledgedCount);
    return results[0];
  };

  apply({ version: 1, type: "publish", message: makeMessage("first", "one") });
  apply({ version: 1, type: "publish", message: makeMessage("second", "two") });
  const firstDelivery = apply({ version: 1, type: "claim", consumerId: "consumer-a" });
  const secondDelivery = apply({ version: 1, type: "claim", consumerId: "consumer-b" });
  assert.equal(firstDelivery.message.id, "first");
  assert.equal(secondDelivery.message.id, "second");

  apply({
    version: 1,
    type: "settle",
    consumerId: "consumer-a",
    deliveryIds: [firstDelivery.deliveryId],
    requeue: false,
    deliveryFailed: false,
  });
  apply({
    version: 1,
    type: "settle",
    consumerId: "consumer-b",
    deliveryIds: [secondDelivery.deliveryId],
    requeue: true,
    deliveryFailed: false,
  });
  const redelivery = apply({ version: 1, type: "claim", consumerId: "consumer-c" });
  assert.equal(redelivery.message.id, "second");
  assert.equal(redelivery.message.redelivered, true);
  assert.equal(redelivery.message.deliveryAttempted, true);
  apply({
    version: 1,
    type: "settle",
    consumerId: "consumer-c",
    deliveryIds: [redelivery.deliveryId],
    requeue: false,
    deliveryFailed: false,
  });
  assert.equal(replicas[0].readyCount, 0);
  assert.equal(replicas[0].unacknowledgedCount, 0);
});

test("preserves AMQP 1.0 message bytes through durable and quorum encodings", () => {
  const amqp10Message = Buffer.from("0053750341", "hex");
  const stored = encodeStoredMessage({
    id: "amqp10-message",
    body: Buffer.from("payload"),
    properties: { contentType: "application/octet-stream", deliveryMode: 2 },
    amqp10Message,
    exchange: "amq.direct",
    routingKey: "orders",
    redelivered: false,
    deliveryAttempted: false,
  });
  assert.deepEqual(decodeStoredMessage(stored).amqp10Message, amqp10Message);

  const replica = new QuorumQueueStateMachine();
  replica.apply(encodeQuorumQueueCommand({ version: 1, type: "publish", message: stored }));
  const delivery = replica.apply(encodeQuorumQueueCommand({ version: 1, type: "claim", consumerId: "amqp10-reader" }));
  assert.deepEqual(decodeStoredMessage(delivery.message).amqp10Message, amqp10Message);
});

test("replicates modified quorum message annotations before redelivery", () => {
  const replicas = [new QuorumQueueStateMachine(), new QuorumQueueStateMachine()];
  const apply = (value) => {
    const encoded = encodeQuorumQueueCommand(value);
    const results = replicas.map((replica) => replica.apply(encoded));
    assert.deepEqual(results[1], results[0]);
    return results[0];
  };
  apply({ version: 1, type: "publish", message: makeMessage("modified-message", "payload") });
  const delivery = apply({ version: 1, type: "claim", consumerId: "consumer-a" });
  const stored = decodeStoredMessage(delivery.message);
  const updated = encodeStoredMessage({
    ...stored,
    properties: {
      ...stored.properties,
      headers: [["x-retry-note", { type: "longstr", value: "attempt-two" }]],
    },
  });

  apply({
    version: 1,
    type: "settle",
    consumerId: "consumer-a",
    deliveryIds: [delivery.deliveryId],
    requeue: true,
    deliveryFailed: false,
    messageUpdates: [{ deliveryId: delivery.deliveryId, message: updated }],
  });
  const redelivery = apply({ version: 1, type: "claim", consumerId: "consumer-b" });
  const retryNote = decodeStoredMessage(redelivery.message).properties.headers?.find(([key]) => key === "x-retry-note")?.[1];
  assert.equal(retryNote?.type, "longstr");
  assert.equal(Buffer.from(retryNote.value).toString("utf8"), "attempt-two");
  assert.deepEqual(replicas[1].snapshot(), replicas[0].snapshot());
});

test("claims deferred quorum messages by token before ordinary queue backlog", () => {
  const replicas = [new QuorumQueueStateMachine(), new QuorumQueueStateMachine()];
  const apply = (value) => {
    const encoded = encodeQuorumQueueCommand(value);
    const results = replicas.map((replica) => replica.apply(encoded));
    assert.deepEqual(results[1], results[0]);
    return results[0];
  };
  apply({ version: 1, type: "publish", message: makeMessage("deferred-oldest", "one") });
  apply({ version: 1, type: "publish", message: makeMessage("deferred-next", "two") });
  for (const id of ["deferred-oldest", "deferred-next"]) {
    const delivery = apply({ version: 1, type: "claim", consumerId: "initial-consumer" });
    assert.equal(delivery.message.id, id);
    const updated = encodeStoredMessage({
      ...decodeStoredMessage(delivery.message),
      quorumReadyAt: 5000n,
      quorumDeferralToken: "order-42",
    });
    apply({
      version: 1,
      type: "settle",
      consumerId: "initial-consumer",
      deliveryIds: [delivery.deliveryId],
      requeue: true,
      deliveryFailed: false,
      deferredToken: "order-42",
      messageUpdates: [{ deliveryId: delivery.deliveryId, message: updated }],
      nowMs: "1000",
    });
  }
  apply({ version: 1, type: "publish", message: makeMessage("backlog", "three") });
  assert.deepEqual(apply({
    version: 1,
    type: "defer.claim",
    consumerId: "claiming-consumer",
    tokens: ["order-42"],
  }), { claimedCount: 2 });

  const oldest = apply({ version: 1, type: "claim", consumerId: "claiming-consumer", nowMs: "2000" });
  const next = apply({ version: 1, type: "claim", consumerId: "claiming-consumer", nowMs: "2000" });
  assert.equal(oldest.message.id, "deferred-oldest");
  assert.equal(oldest.deferred, true);
  assert.equal(next.message.id, "deferred-next");
  assert.equal(next.deferred, true);
  assert.equal(apply({ version: 1, type: "claim", consumerId: "other-consumer", nowMs: "2000" }).message.id, "backlog");
  assert.deepEqual(replicas[1].snapshot(), replicas[0].snapshot());
});

test("releases uncollected deferred claims when a consumer leaves", () => {
  const state = new QuorumQueueStateMachine();
  const first = deferMessage(state, "deferred-for-release", "shared-token", 5000n);
  assert.equal(first.id, "deferred-for-release");
  assert.deepEqual(state.apply(command({
    version: 1,
    type: "defer.claim",
    consumerId: "departing-consumer",
    tokens: ["shared-token"],
  })), { claimedCount: 1 });
  assert.deepEqual(state.apply(command({ version: 1, type: "defer.release", consumerId: "departing-consumer" })), { releasedCount: 1 });
  const claimed = state.apply(command({
    version: 1,
    type: "defer.claim",
    consumerId: "replacement-consumer",
    tokens: ["shared-token"],
  }));
  assert.equal(claimed.claimedCount, 1);
  assert.equal(state.apply(command({ version: 1, type: "claim", consumerId: "replacement-consumer", nowMs: "2000" })).message.id, "deferred-for-release");
});

test("releases deferred claims after the owning quorum node restarts", () => {
  const state = new QuorumQueueStateMachine();
  deferMessage(state, "deferred-for-restart", "restart-token", 5000n);
  assert.deepEqual(state.apply(command({
    version: 1,
    type: "defer.claim",
    consumerId: "node-a:consumer",
    nodeId: "node-a",
    tokens: ["restart-token"],
  })), { claimedCount: 1 });
  state.apply(command({ version: 1, type: "consumer.resetNode", nodeId: "node-a" }));
  assert.equal(state.apply(command({
    version: 1,
    type: "defer.claim",
    consumerId: "node-b:consumer",
    nodeId: "node-b",
    tokens: ["restart-token"],
  })).claimedCount, 1);
  assert.equal(state.apply(command({
    version: 1,
    type: "claim",
    consumerId: "node-b:consumer",
    nodeId: "node-b",
    nowMs: "2000",
  })).message.id, "deferred-for-restart");
});

test("makes an uncollected deferred message available to every consumer at its deadline", () => {
  const state = new QuorumQueueStateMachine();
  deferMessage(state, "deferred-deadline", "deadline-token", 5000n);
  state.apply(command({
    version: 1,
    type: "defer.claim",
    consumerId: "waiting-consumer",
    tokens: ["deadline-token"],
  }));
  state.apply(command({ version: 1, type: "promote", nowMs: "5000" }));
  const available = state.apply(command({ version: 1, type: "claim", consumerId: "other-consumer", nowMs: "5000" }));
  assert.equal(available.message.id, "deferred-deadline");
  assert.equal(available.deferred, undefined);
});

test("recovers a consumer's unacknowledged messages in delivery order", () => {
  const state = new QuorumQueueStateMachine();
  state.apply(command({ version: 1, type: "publish", message: makeMessage("first", "one") }));
  state.apply(command({ version: 1, type: "publish", message: makeMessage("second", "two") }));
  state.apply(command({ version: 1, type: "publish", message: makeMessage("third", "three") }));
  const first = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-a" }));
  const second = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-a" }));
  state.apply(command({ version: 1, type: "claim", consumerId: "consumer-b" }));

  assert.deepEqual(
    state.apply(command({ version: 1, type: "recover", consumerId: "consumer-a" })),
    { recoveredCount: 2, readyCount: 2, unacknowledgedCount: 1 },
  );
  assert.equal(first.message.id, "first");
  assert.equal(second.message.id, "second");
  const redeliveredFirst = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-c" }));
  const redeliveredSecond = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-c" }));
  assert.equal(redeliveredFirst.message.id, "first");
  assert.equal(redeliveredFirst.message.redelivered, true);
  assert.equal(storedHeaderCount(redeliveredFirst.message, "x-acquired-count"), 2n);
  assert.equal(storedHeaderCount(redeliveredFirst.message, "x-delivery-count"), undefined);
  assert.equal(redeliveredSecond.message.id, "second");
  assert.equal(redeliveredSecond.message.redelivered, true);
});

test("purges ready messages and keeps unacknowledged deliveries", () => {
  const state = new QuorumQueueStateMachine();
  state.apply(command({ version: 1, type: "publish", message: makeMessage("in-flight", "one") }));
  state.apply(command({ version: 1, type: "publish", message: makeMessage("ready", "two") }));
  const delivery = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-a" }));

  assert.deepEqual(state.apply(command({ version: 1, type: "purge" })), { purgedCount: 1 });
  assert.equal(state.readyCount, 0);
  assert.equal(state.unacknowledgedCount, 1);
  state.apply(command({
    version: 1,
    type: "settle",
    consumerId: "consumer-a",
    deliveryIds: [delivery.deliveryId],
    requeue: false,
    deliveryFailed: false,
  }));
  assert.equal(state.unacknowledgedCount, 0);
});

test("deletes quorum state with an empty check and fences later queue commands", () => {
  const state = new QuorumQueueStateMachine();
  state.apply(command({ version: 1, type: "publish", message: makeMessage("ready", "one") }));
  assert.deepEqual(
    state.apply(command({ version: 1, type: "delete", ifEmpty: true })),
    { ok: false, message: "Queue contains messages", messageCount: 1 },
  );
  assert.equal(state.readyCount, 1);

  assert.deepEqual(
    state.apply(command({ version: 1, type: "delete", ifEmpty: false })),
    { ok: true, messageCount: 1 },
  );
  assert.deepEqual(
    state.apply(command({ version: 1, type: "publish", message: makeMessage("late", "two") })),
    { ok: false, message: "Quorum queue has been deleted" },
  );
  assert.equal(state.readyCount, 1);
});

test("inspects ready and in-flight messages with their replicated queue order", () => {
  const state = new QuorumQueueStateMachine();
  state.apply(command({ version: 1, type: "publish", message: makeMessage("low", "one", 1) }));
  state.apply(command({ version: 1, type: "publish", message: makeMessage("high", "two", 5) }));
  const delivery = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-a" }));

  const snapshot = state.snapshot();
  assert.equal(delivery.message.id, "high");
  assert.deepEqual(snapshot.readyMessages.map(({ id }) => id), ["low"]);
  assert.deepEqual(snapshot.messages.map(({ id }) => id), ["low", "high"]);
  assert.equal(snapshot.readyCount, 1);
  assert.equal(snapshot.unacknowledgedCount, 1);

  const inspected = state.apply(command({ version: 1, type: "inspect" }));
  assert.equal(inspected.readyCount, 1);
  assert.equal(inspected.unacknowledgedCount, 1);
  assert.deepEqual(inspected.readyMessages.map(({ id }) => id), ["low"]);
  assert.doesNotThrow(() => JSON.stringify(inspected));
});

test("retains quorum dead letters until a confirmed transfer and restores queue progress", () => {
  const state = new QuorumQueueStateMachine();
  state.apply(command({ version: 1, type: "publish", message: makeMessage("dead-letter-source", "first") }));
  state.apply(command({ version: 1, type: "publish", message: makeMessage("next", "second") }));
  const delivery = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-a" }));

  const pendingMessage = makeMessage("dead-letter-copy", "first");
  assert.deepEqual(state.apply(command({
    version: 1,
    type: "dead-letter.begin",
    messageId: "dead-letter-source",
    message: pendingMessage,
  })), { started: true, alreadyPending: false });
  assert.deepEqual(state.apply(command({
    version: 1,
    type: "dead-letter.begin",
    messageId: "dead-letter-source",
    message: pendingMessage,
  })), { started: true, alreadyPending: true });

  const pendingSnapshot = state.snapshot();
  assert.equal(delivery.message.id, "dead-letter-source");
  assert.deepEqual(pendingSnapshot.readyMessages.map(({ id }) => id), ["next"]);
  assert.equal(pendingSnapshot.messages.length, 2);
  assert.equal(pendingSnapshot.pendingDeadLetters.length, 1);
  assert.equal(pendingSnapshot.pendingDeadLetters[0].sourceMessageId, "dead-letter-source");
  assert.equal(pendingSnapshot.unacknowledgedCount, 0);
  assert.equal(state.apply(command({ version: 1, type: "claim", consumerId: "consumer-b" })).message.id, "next");

  assert.deepEqual(state.apply(command({
    version: 1,
    type: "dead-letter.confirm",
    messageId: "dead-letter-source",
  })), { confirmed: true, readyCount: 0 });
  assert.deepEqual(state.apply(command({
    version: 1,
    type: "dead-letter.confirm",
    messageId: "dead-letter-source",
  })), { confirmed: false });
  assert.deepEqual(state.snapshot().pendingDeadLetters, []);
  assert.deepEqual(state.snapshot().messages.map(({ id }) => id), ["next"]);
});

test("preserves strict priority and original position when a delivery is requeued", () => {
  const state = new QuorumQueueStateMachine();
  state.apply(command({ version: 1, type: "publish", message: makeMessage("low-first", "one", 1) }));
  state.apply(command({ version: 1, type: "publish", message: makeMessage("high-first", "two", 5) }));
  state.apply(command({ version: 1, type: "publish", message: makeMessage("high-second", "three", 5) }));
  state.apply(command({ version: 1, type: "publish", message: makeMessage("low-second", "four", 1) }));

  const first = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-a" }));
  const second = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-a" }));
  assert.equal(first.message.id, "high-first");
  assert.equal(second.message.id, "high-second");

  state.apply(command({
    version: 1,
    type: "settle",
    consumerId: "consumer-a",
    deliveryIds: [first.deliveryId],
    requeue: true,
    deliveryFailed: false,
  }));
  state.apply(command({ version: 1, type: "publish", message: makeMessage("new-highest", "five", 31) }));
  const redelivery = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-b" }));
  assert.equal(redelivery.message.id, "high-first");
  assert.equal(redelivery.message.redelivered, true);
  const newHighest = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-c" }));
  assert.equal(newHighest.message.id, "new-highest");

  assert.deepEqual(state.apply(command({ version: 1, type: "discard", messageIds: ["low-first"] })), {
    discardedCount: 1,
    readyCount: 1,
  });
});

test("assigns unmarked quorum messages priority four and clamps at thirty-one", () => {
  const state = new QuorumQueueStateMachine();
  state.apply(command({ version: 1, type: "publish", message: makeMessage("priority-three", "three", 3) }));
  state.apply(command({ version: 1, type: "publish", message: makeMessage("priority-default", "default") }));
  state.apply(command({ version: 1, type: "publish", message: makeMessage("priority-high", "high", 255) }));

  assert.equal(state.apply(command({ version: 1, type: "claim", consumerId: "consumer-a" })).message.id, "priority-high");
  assert.equal(state.apply(command({ version: 1, type: "claim", consumerId: "consumer-a" })).message.id, "priority-default");
  assert.equal(state.apply(command({ version: 1, type: "claim", consumerId: "consumer-a" })).message.id, "priority-three");
});

test("counts failed deliveries separately from acquisitions and enforces the delivery limit", () => {
  const state = new QuorumQueueStateMachine(1n);
  state.apply(command({ version: 1, type: "publish", message: makeMessage("poison", "payload") }));

  const first = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-a" }));
  assert.equal(storedHeaderCount(first.message, "x-acquired-count"), 1n);
  assert.equal(storedHeaderCount(first.message, "x-delivery-count"), undefined);
  const nackResult = state.apply(command({
    version: 1,
    type: "settle",
    consumerId: "consumer-a",
    deliveryIds: [first.deliveryId],
    requeue: true,
    deliveryFailed: false,
  }));
  assert.equal(storedHeaderCount(nackResult.returnedMessages[0].message, "x-delivery-count"), undefined);

  const second = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-b" }));
  assert.equal(storedHeaderCount(second.message, "x-acquired-count"), 2n);
  const firstRejectResult = state.apply(command({
    version: 1,
    type: "settle",
    consumerId: "consumer-b",
    deliveryIds: [second.deliveryId],
    requeue: true,
    deliveryFailed: true,
  }));
  assert.equal(storedHeaderCount(firstRejectResult.returnedMessages[0].message, "x-delivery-count"), 1n);

  const third = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-c" }));
  assert.equal(storedHeaderCount(third.message, "x-acquired-count"), 3n);
  assert.equal(storedHeaderCount(third.message, "x-delivery-count"), 1n);
  const finalRejectResult = state.apply(command({
    version: 1,
    type: "settle",
    consumerId: "consumer-c",
    deliveryIds: [third.deliveryId],
    requeue: true,
    deliveryFailed: true,
  }));
  assert.deepEqual(finalRejectResult.discardedMessageIds, ["poison"]);
  assert.equal(storedHeaderCount(finalRejectResult.discardedMessages[0].message, "x-delivery-count"), 2n);
  assert.equal(state.readyCount, 0);
});

test("uses a default delivery limit of twenty and supports unlimited delivery failures", () => {
  const limited = new QuorumQueueStateMachine();
  limited.apply(command({ version: 1, type: "publish", message: makeMessage("limited", "payload") }));
  for (let failure = 1; failure <= 20; failure += 1) {
    const delivery = limited.apply(command({ version: 1, type: "claim", consumerId: "consumer-" + failure }));
    const result = limited.apply(command({
      version: 1,
      type: "settle",
      consumerId: "consumer-" + failure,
      deliveryIds: [delivery.deliveryId],
      requeue: true,
      deliveryFailed: true,
    }));
    assert.equal(result.returnedMessages.length, 1);
    assert.equal(storedHeaderCount(result.returnedMessages[0].message, "x-delivery-count"), BigInt(failure));
  }
  const finalDelivery = limited.apply(command({ version: 1, type: "claim", consumerId: "consumer-21" }));
  const finalResult = limited.apply(command({
    version: 1,
    type: "settle",
    consumerId: "consumer-21",
    deliveryIds: [finalDelivery.deliveryId],
    requeue: true,
    deliveryFailed: true,
  }));
  assert.deepEqual(finalResult.discardedMessageIds, ["limited"]);

  const unlimited = new QuorumQueueStateMachine(-1n);
  unlimited.apply(command({ version: 1, type: "publish", message: makeMessage("unlimited", "payload") }));
  for (let failure = 1; failure <= 25; failure += 1) {
    const delivery = unlimited.apply(command({ version: 1, type: "claim", consumerId: "consumer-" + failure }));
    const result = unlimited.apply(command({
      version: 1,
      type: "settle",
      consumerId: "consumer-" + failure,
      deliveryIds: [delivery.deliveryId],
      requeue: true,
      deliveryFailed: true,
    }));
    assert.equal(result.returnedMessages.length, 1);
  }
  assert.equal(unlimited.readyCount, 1);
});

test("replicates quorum delayed retries with linear backoff and capped deadlines", () => {
  const retryOptions = { type: "failed", minMs: 50n, maxMs: 125n };
  const replicas = [
    new QuorumQueueStateMachine(-1n, retryOptions),
    new QuorumQueueStateMachine(-1n, retryOptions),
  ];
  const apply = (value) => {
    const encoded = command(value);
    const results = replicas.map((replica) => replica.apply(encoded));
    assert.deepEqual(results[1], results[0]);
    assert.deepEqual(replicas[1].snapshot(), replicas[0].snapshot());
    return results[0];
  };

  apply({ version: 1, type: "publish", message: makeMessage("delayed", "retry") });
  const first = apply({
    version: 1,
    type: "claim",
    consumerId: "consumer-a",
    nowMs: "1000",
  });
  const firstReturn = apply({
    version: 1,
    type: "settle",
    consumerId: "consumer-a",
    deliveryIds: [first.deliveryId],
    requeue: true,
    deliveryFailed: true,
    nowMs: "1000",
  });
  assert.equal(firstReturn.returnedMessages[0].message.quorumReadyAt, "1050");
  assert.equal(replicas[0].readyCount, 1);
  assert.equal(replicas[0].snapshot().readyCount, 1);
  assert.equal(replicas[0].delayedCount, 1);
  assert.deepEqual(replicas[0].snapshot().readyMessages, []);
  assert.equal(replicas[0].snapshot().delayedMessages[0].id, "delayed");
  assert.equal(apply({ version: 1, type: "promote", nowMs: "1049" }).promotedCount, 0);
  assert.equal(apply({
    version: 1,
    type: "claim",
    consumerId: "consumer-b",
    nowMs: "1049",
  }), null);

  const second = apply({
    version: 1,
    type: "claim",
    consumerId: "consumer-b",
    nowMs: "1050",
  });
  assert.equal(second.message.id, "delayed");
  assert.equal(second.message.quorumReadyAt, undefined);
  const secondReturn = apply({
    version: 1,
    type: "settle",
    consumerId: "consumer-b",
    deliveryIds: [second.deliveryId],
    requeue: true,
    deliveryFailed: true,
    nowMs: "2000",
  });
  assert.equal(secondReturn.returnedMessages[0].message.quorumReadyAt, "2100");

  const third = apply({
    version: 1,
    type: "claim",
    consumerId: "consumer-c",
    nowMs: "2100",
  });
  const thirdReturn = apply({
    version: 1,
    type: "settle",
    consumerId: "consumer-c",
    deliveryIds: [third.deliveryId],
    requeue: true,
    deliveryFailed: true,
    nowMs: "3000",
  });
  assert.equal(thirdReturn.returnedMessages[0].message.quorumReadyAt, "3125");
  assert.equal(replicas[0].snapshot().nextDelayedAt, "3125");
});

test("replicates messages delayed to their requested delivery time", () => {
  const replicas = [new QuorumQueueStateMachine(), new QuorumQueueStateMachine()];
  const apply = (value) => {
    const encoded = command(value);
    const results = replicas.map((replica) => replica.apply(encoded));
    assert.deepEqual(results[1], results[0]);
    assert.deepEqual(replicas[1].snapshot(), replicas[0].snapshot());
    return results[0];
  };

  apply({
    version: 1,
    type: "publish",
    message: { ...makeMessage("scheduled", "payload"), quorumReadyAt: "1050" },
  });
  assert.equal(replicas[0].readyCount, 1);
  assert.equal(replicas[0].delayedCount, 1);
  assert.equal(replicas[0].snapshot().nextDelayedAt, "1050");
  assert.equal(apply({ version: 1, type: "claim", consumerId: "consumer-a", nowMs: "1049" }), null);

  const delivery = apply({ version: 1, type: "claim", consumerId: "consumer-a", nowMs: "1050" });
  assert.equal(delivery.message.id, "scheduled");
  assert.equal(delivery.message.quorumReadyAt, undefined);
  assert.equal(replicas[0].delayedCount, 0);
});

test("applies delayed retry types to failed and returned deliveries", () => {
  const failedOnly = new QuorumQueueStateMachine(-1n, { type: "failed", minMs: 10n, maxMs: 10n });
  failedOnly.apply(command({ version: 1, type: "publish", message: makeMessage("failed-only", "payload") }));
  const returned = failedOnly.apply(command({ version: 1, type: "claim", consumerId: "consumer-a" }));
  const returnedResult = failedOnly.apply(command({
    version: 1,
    type: "settle",
    consumerId: "consumer-a",
    deliveryIds: [returned.deliveryId],
    requeue: true,
    deliveryFailed: false,
    nowMs: "100",
  }));
  assert.equal(returnedResult.returnedMessages[0].message.quorumReadyAt, undefined);
  assert.equal(failedOnly.delayedCount, 0);

  const failed = failedOnly.apply(command({ version: 1, type: "claim", consumerId: "consumer-b" }));
  const failedResult = failedOnly.apply(command({
    version: 1,
    type: "settle",
    consumerId: "consumer-b",
    deliveryIds: [failed.deliveryId],
    requeue: true,
    deliveryFailed: true,
    nowMs: "200",
  }));
  assert.equal(failedResult.returnedMessages[0].message.quorumReadyAt, "210");

  const maximumBelowMinimum = new QuorumQueueStateMachine(-1n, { type: "all", minMs: 20n, maxMs: 10n });
  maximumBelowMinimum.apply(command({ version: 1, type: "publish", message: makeMessage("capped-retry", "payload") }));
  const cappedDelivery = maximumBelowMinimum.apply(command({ version: 1, type: "claim", consumerId: "consumer-capped" }));
  const cappedReturn = maximumBelowMinimum.apply(command({
    version: 1,
    type: "settle",
    consumerId: "consumer-capped",
    deliveryIds: [cappedDelivery.deliveryId],
    requeue: true,
    deliveryFailed: true,
    nowMs: "100",
  }));
  assert.equal(cappedReturn.returnedMessages[0].message.quorumReadyAt, "110");

  const returnedOnly = new QuorumQueueStateMachine(-1n, { type: "returned", minMs: 30n, maxMs: 60n });
  returnedOnly.apply(command({ version: 1, type: "publish", message: makeMessage("returned-only", "payload") }));
  const first = returnedOnly.apply(command({ version: 1, type: "claim", consumerId: "consumer-c" }));
  const failedResultWithoutDelay = returnedOnly.apply(command({
    version: 1,
    type: "settle",
    consumerId: "consumer-c",
    deliveryIds: [first.deliveryId],
    requeue: true,
    deliveryFailed: true,
    nowMs: "300",
  }));
  assert.equal(failedResultWithoutDelay.returnedMessages[0].message.quorumReadyAt, undefined);
  const second = returnedOnly.apply(command({ version: 1, type: "claim", consumerId: "consumer-d" }));
  const returnedResultWithDelay = returnedOnly.apply(command({
    version: 1,
    type: "settle",
    consumerId: "consumer-d",
    deliveryIds: [second.deliveryId],
    requeue: true,
    deliveryFailed: false,
    nowMs: "400",
  }));
  assert.equal(returnedResultWithDelay.returnedMessages[0].message.quorumReadyAt, "430");
});

test("restores and purges messages parked for a quorum retry", () => {
  const delayedMessage = {
    ...makeMessage("parked", "payload"),
    quorumReturned: true,
    quorumReadyAt: "1500",
  };
  const state = new QuorumQueueStateMachine(-1n, { type: "all", minMs: 10n, maxMs: 20n });
  state.apply(command({ version: 1, type: "publish", message: delayedMessage }));
  assert.equal(state.delayedCount, 1);
  assert.equal(state.apply(command({ version: 1, type: "claim", consumerId: "consumer-a", nowMs: "1499" })), null);
  assert.equal(state.apply(command({ version: 1, type: "delete", ifEmpty: true })).ok, false);
  assert.deepEqual(state.apply(command({ version: 1, type: "purge" })), { purgedCount: 1 });
  assert.equal(state.delayedCount, 0);
  assert.equal(state.readyCount, 0);
});

test("requires durable non-exclusive queues and a one-member group in single-node mode", async () => {
  const broker = new BrokerState();
  const validArguments = [["x-queue-type", { type: "longstr", value: "quorum" }]];
  const invalidQueues = [
    { durable: false, exclusive: false, autoDelete: false, arguments: validArguments },
    { durable: true, exclusive: true, autoDelete: false, arguments: validArguments },
    { durable: true, exclusive: false, autoDelete: true, arguments: validArguments },
    {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ...validArguments,
        ["x-quorum-initial-group-size", { type: "long", value: 2n }],
      ],
    },
    {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ...validArguments,
        ["x-quorum-initial-group-size", { type: "long", value: 0n }],
      ],
    },
    {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ...validArguments,
        ["x-delivery-limit", { type: "long", value: -2n }],
      ],
    },
  ];
  for (const [index, options] of invalidQueues.entries()) {
    await assert.rejects(
      broker.declareQueue("invalid-quorum-" + String(index), options, "connection", false),
      (error) => error.replyCode === 406,
    );
  }
});

test("validates delayed retry types and millisecond arguments on quorum queues", async () => {
  const broker = new BrokerState();
  const quorum = ["x-queue-type", { type: "longstr", value: "quorum" }];
  const declare = (name, argumentsTable) => broker.declareQueue(name, {
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: [quorum, ...argumentsTable],
  }, "connection", false);

  for (const [index, argumentsTable] of [
    [["x-delayed-retry-type", { type: "longstr", value: "eventual" }]],
    [["x-delayed-retry-type", { type: "longstr", value: "all" }]],
    [["x-delayed-retry-type", { type: "longstr", value: "failed" }], ["x-delayed-retry-min", { type: "long", value: 0n }]],
    [["x-delayed-retry-type", { type: "longstr", value: "returned" }], ["x-delayed-retry-min", { type: "long", value: -1n }]],
    [["x-delayed-retry-type", { type: "longstr", value: "all" }], ["x-delayed-retry-min", { type: "longstr", value: "100" }]],
    [["x-delayed-retry-type", { type: "bool", value: true }], ["x-delayed-retry-min", { type: "long", value: 20n }]],
    [["x-delayed-retry-min", { type: "long", value: 20n }]],
  ].entries()) {
    const queue = await declare("disabled-delayed-retry-" + String(index), argumentsTable);
    assert.equal(queue.delayedRetry, undefined);
  }

  for (const [index, maxArgument] of [
    undefined,
    ["x-delayed-retry-max", { type: "long", value: 0n }],
    ["x-delayed-retry-max", { type: "long", value: -1n }],
    ["x-delayed-retry-max", { type: "longstr", value: "100" }],
  ].entries()) {
    const queue = await declare("default-delayed-retry-max-" + String(index), [
      ["x-delayed-retry-type", { type: "longstr", value: "all" }],
      ["x-delayed-retry-min", { type: "long", value: 15n }],
      ...(maxArgument === undefined ? [] : [maxArgument]),
    ]);
    assert.deepEqual(queue.delayedRetry, { type: "all", minMs: 15n, maxMs: 15n });
  }

  const maxBelowMin = await declare("delayed-retry-max-below-min", [
    ["x-delayed-retry-type", { type: "longstr", value: "returned" }],
    ["x-delayed-retry-min", { type: "long", value: 20n }],
    ["x-delayed-retry-max", { type: "long", value: 10n }],
  ]);
  assert.deepEqual(maxBelowMin.delayedRetry, { type: "returned", minMs: 20n, maxMs: 10n });
});

test("rejects malformed commands and settlements owned by another consumer", () => {
  const state = new QuorumQueueStateMachine();
  assert.throws(() => state.apply(Buffer.from("not-json")), /not valid JSON/);
  assert.throws(
    () => state.apply(command({ version: 2, type: "purge" })),
    /unsupported version or shape/,
  );
  assert.throws(
    () => state.apply(command({ version: 1, type: "publish", message: { id: "broken" } })),
    /publish command is invalid/,
  );
  state.apply(command({ version: 1, type: "publish", message: makeMessage("first", "one") }));
  const delivery = state.apply(command({ version: 1, type: "claim", consumerId: "consumer-a" }));
  assert.throws(() => state.apply(command({
    version: 1,
    type: "settle",
    consumerId: "consumer-b",
    deliveryIds: [delivery.deliveryId],
    requeue: false,
    deliveryFailed: false,
  })), /owning consumer/);
  assert.equal(state.unacknowledgedCount, 1);
});

test("replicates quorum single-active priority handoff and gates every claim while draining", () => {
  const replicas = [new QuorumQueueStateMachine(), new QuorumQueueStateMachine()];
  const apply = (value) => {
    const encoded = command(value);
    const results = replicas.map((replica) => replica.apply(encoded));
    assert.deepEqual(results[1], results[0]);
    assert.deepEqual(replicas[1].snapshot(), replicas[0].snapshot());
    return results[0];
  };

  apply({
    version: 1,
    type: "consumer.register",
    consumerId: "node-a:low",
    nodeId: "node-a",
    priority: "0",
  });
  apply({ version: 1, type: "publish", message: makeMessage("first", "first") });
  apply({ version: 1, type: "publish", message: makeMessage("second", "second") });
  const first = apply({ version: 1, type: "claim", consumerId: "node-a:low" });
  assert.equal(first.message.id, "first");

  apply({
    version: 1,
    type: "consumer.register",
    consumerId: "node-b:high",
    nodeId: "node-b",
    priority: "10",
  });
  assert.equal(replicas[0].snapshot().activeConsumerId, "node-a:low");
  assert.equal(apply({ version: 1, type: "claim", consumerId: "node-a:low" }), null);
  assert.equal(apply({ version: 1, type: "claim", consumerId: "node-b:high" }), null);

  apply({
    version: 1,
    type: "settle",
    consumerId: "node-a:low",
    deliveryIds: [first.deliveryId],
    requeue: false,
    deliveryFailed: false,
  });
  assert.equal(replicas[0].snapshot().activeConsumerId, "node-b:high");
  const second = apply({ version: 1, type: "claim", consumerId: "node-b:high" });
  assert.equal(second.message.id, "second");
  assert.equal(apply({ version: 1, type: "claim", consumerId: "node-a:low" }), null);

  apply({ version: 1, type: "consumer.unregister", consumerId: "node-b:high" });
  assert.equal(replicas[0].snapshot().activeConsumerId, "node-a:low");
  apply({
    version: 1,
    type: "settle",
    consumerId: "node-b:high",
    deliveryIds: [second.deliveryId],
    requeue: false,
    deliveryFailed: false,
  });
});

test("recovers a restarted quorum consumer node and elects its successor", () => {
  const state = new QuorumQueueStateMachine();
  state.apply(command({
    version: 1,
    type: "consumer.register",
    consumerId: "node-a:low",
    nodeId: "node-a",
    priority: "0",
  }));
  state.apply(command({
    version: 1,
    type: "consumer.register",
    consumerId: "node-b:high",
    nodeId: "node-b",
    priority: "10",
  }));
  state.apply(command({ version: 1, type: "publish", message: makeMessage("in-flight", "payload") }));
  const delivery = state.apply(command({ version: 1, type: "claim", consumerId: "node-b:high" }));
  state.apply(command({ version: 1, type: "consumer.unregister", consumerId: "node-b:high" }));

  const reset = state.apply(command({ version: 1, type: "consumer.resetNode", nodeId: "node-b" }));
  assert.equal(reset.recoveredCount, 1);
  assert.equal(state.snapshot().activeConsumerId, "node-a:low");
  const redelivery = state.apply(command({ version: 1, type: "claim", consumerId: "node-a:low" }));
  assert.equal(redelivery.message.id, "in-flight");
  assert.equal(redelivery.message.redelivered, true);
  assert.notEqual(redelivery.deliveryId, delivery.deliveryId);
});

test("recovers clustered non-SAC quorum deliveries owned by a restarted node", () => {
  const state = new QuorumQueueStateMachine();
  state.apply(command({ version: 1, type: "publish", message: makeMessage("non-sac-in-flight", "payload") }));
  const delivery = state.apply(command({
    version: 1,
    type: "claim",
    consumerId: "node-a:consumer",
    nodeId: "node-a",
  }));
  assert.equal(delivery.message.id, "non-sac-in-flight");

  const reset = state.apply(command({ version: 1, type: "consumer.resetNode", nodeId: "node-a" }));
  assert.equal(reset.recoveredCount, 1);
  const redelivery = state.apply(command({ version: 1, type: "claim", consumerId: "node-b:consumer", nodeId: "node-b" }));
  assert.equal(redelivery.message.id, "non-sac-in-flight");
  assert.equal(redelivery.message.redelivered, true);
  assert.notEqual(redelivery.deliveryId, delivery.deliveryId);
});

function command(value) {
  return encodeQuorumQueueCommand(value);
}

test("applies length limits to published messages on every replica", () => {
  const publish = (state, id, limit, text = "x") => (
    state.apply(command({ version: 1, type: "publish", message: makeMessage(id, text), limit }))
  );
  const readyIds = (state) => state.snapshot().readyMessages.map(({ id }) => id);

  const dropping = new QuorumQueueStateMachine();
  const dropHead = { count: "2", overflow: "drop-head", returnDropped: true };
  assert.equal(publish(dropping, "first", dropHead).dropped, undefined);
  publish(dropping, "second", dropHead);
  assert.deepEqual(publish(dropping, "third", dropHead).dropped.map(({ id }) => id), ["first"]);
  assert.deepEqual(readyIds(dropping), ["second", "third"]);
  // A message that a consumer holds does not count, and is never dropped.
  dropping.apply(command({ version: 1, type: "claim", consumerId: "consumer" }));
  publish(dropping, "fourth", dropHead);
  assert.deepEqual(readyIds(dropping), ["third", "fourth"]);
  assert.equal(dropping.unacknowledgedCount, 1);
  assert.equal(publish(dropping, "fifth", { count: "2", overflow: "drop-head" }).dropped, undefined);
  assert.deepEqual(readyIds(dropping), ["fourth", "fifth"]);

  const rejecting = new QuorumQueueStateMachine();
  const reject = { count: "1", overflow: "reject-publish" };
  assert.equal(publish(rejecting, "first", reject).rejected, undefined);
  assert.equal(publish(rejecting, "second", reject).rejected, true);
  assert.deepEqual(readyIds(rejecting), ["first"]);

  const sized = new QuorumQueueStateMachine();
  const bytes = { bytes: "10", overflow: "drop-head", returnDropped: true };
  publish(sized, "first", bytes, "1234");
  publish(sized, "second", bytes, "123456");
  assert.deepEqual(publish(sized, "third", bytes, "12345").dropped.map(({ id }) => id), ["first", "second"]);
  const claimed = sized.apply(command({ version: 1, type: "claim", consumerId: "consumer" }));
  publish(sized, "fourth", bytes, "1234567890");
  assert.deepEqual(readyIds(sized), ["fourth"]);
  sized.apply(command({
    version: 1,
    type: "settle",
    consumerId: "consumer",
    deliveryIds: [claimed.deliveryId],
    requeue: true,
    deliveryFailed: false,
  }));
  assert.deepEqual(publish(sized, "fifth", bytes, "12345").dropped.map(({ id }) => id), ["third", "fourth"]);

  assert.throws(() => publish(sized, "sixth", { count: "-1", overflow: "drop-head" }), /invalid/);
  assert.throws(() => publish(sized, "sixth", { count: "1", overflow: "drop-tail" }), /invalid/);
});

test("claims several quorum messages with one command", () => {
  const state = new QuorumQueueStateMachine();
  const claim = (count) => state.apply(command({ version: 1, type: "claim", consumerId: "consumer", count }));
  assert.deepEqual(claim(5), []);
  for (let index = 0; index < 7; index += 1) {
    state.apply(command({ version: 1, type: "publish", message: makeMessage("message-" + index, "x") }));
  }
  assert.deepEqual(claim(3).map(({ message }) => message.id), ["message-0", "message-1", "message-2"]);
  assert.deepEqual(claim(10).map(({ message }) => message.id), ["message-3", "message-4", "message-5", "message-6"]);
  assert.equal(state.unacknowledgedCount, 7);
  assert.throws(() => claim(0), /invalid/i);
});

test("describes quorum queue changes so that a copy matches the snapshot", () => {
  // A fixed sequence of pseudo-random numbers keeps a failure repeatable.
  let seed = 20_261_224;
  const random = (limit) => {
    seed = (Math.imul(seed, 1_103_515_245) + 12_345) >>> 0;
    return (seed >>> 8) % limit;
  };
  const state = new QuorumQueueStateMachine();
  const deliveries = [];
  let copy = [];
  let tracked = 0;
  state.takeChanges();
  for (let step = 0; step < 4_000; step += 1) {
    const choice = random(10);
    if (choice < 5) {
      const limit = random(3) === 0 ? { count: "20", bytes: "90", overflow: "drop-head" } : undefined;
      state.apply(command({
        version: 1,
        type: "publish",
        message: makeMessage("message-" + step, "x".repeat(random(9)), random(3) * 4),
        ...(limit === undefined ? {} : { limit }),
      }));
    } else if (choice < 8) {
      const claimed = state.apply(command({
        version: 1,
        type: "claim",
        consumerId: "consumer",
        count: 1 + random(3),
      }));
      deliveries.push(...claimed.map(({ deliveryId }) => deliveryId));
    } else if (deliveries.length > 0) {
      state.apply(command({
        version: 1,
        type: "settle",
        consumerId: "consumer",
        deliveryIds: deliveries.splice(random(deliveries.length), 1 + random(2)),
        requeue: random(3) === 0,
        deliveryFailed: false,
      }));
    }
    const changes = state.takeChanges();
    const ready = state.snapshot().readyMessages;
    if (changes === undefined) {
      copy = ready.map(({ id }) => id);
      continue;
    }
    tracked += changes.length;
    for (const change of changes) {
      if (change.type === "ready") copy.splice(change.index, 0, change.message.id);
      else if (change.type !== "removed") assert.equal(copy.shift(), change.message.id);
    }
    assert.deepEqual(copy, ready.map(({ id }) => id), "step " + step);
  }
  assert.ok(tracked > 2_000);
});

function makeMessage(id, text, priority) {
  return encodeStoredMessage({
    id,
    body: Buffer.from(text),
    properties: { deliveryMode: 2, ...(priority === undefined ? {} : { priority }) },
    exchange: "",
    routingKey: id,
    redelivered: false,
    deliveryAttempted: false,
  });
}

function deferMessage(state, id, token, readyAt) {
  state.apply(command({ version: 1, type: "publish", message: makeMessage(id, id) }));
  const delivery = state.apply(command({ version: 1, type: "claim", consumerId: "initial-consumer" }));
  const updated = encodeStoredMessage({
    ...decodeStoredMessage(delivery.message),
    quorumReadyAt: readyAt,
    quorumDeferralToken: token,
  });
  state.apply(command({
    version: 1,
    type: "settle",
    consumerId: "initial-consumer",
    deliveryIds: [delivery.deliveryId],
    requeue: true,
    deliveryFailed: false,
    deferredToken: token,
    messageUpdates: [{ deliveryId: delivery.deliveryId, message: updated }],
    nowMs: "1000",
  }));
  return { id };
}

function storedHeaderCount(message, name) {
  const value = decodeStoredMessage(message).properties.headers?.find(([key]) => key === name)?.[1];
  return value?.type === "long" ? value.value : undefined;
}
