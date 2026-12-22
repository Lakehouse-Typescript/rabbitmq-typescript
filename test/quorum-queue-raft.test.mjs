import assert from "node:assert/strict";
import { createServer } from "node:net";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { once } from "node:events";
import test from "node:test";
import { encodeStoredMessage } from "../dist/broker/persistence.js";
import { QuorumQueueStateMachine, encodeQuorumQueueCommand } from "../dist/broker/quorum-queue.js";
import { RabbitMqRaftNode } from "../dist/broker/raft-cluster.js";

const certificate = readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url));
const privateKey = readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url));
const tls = { key: privateKey, cert: certificate, ca: certificate };
const secret = "rabbitmq-typescript-quorum-test-secret";

test("replays applied queue state when a Raft member restarts", { timeout: 15_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-quorum-raft-replay-"));
  const [port] = await allocatePorts(1);
  const member = { id: "restart-node", host: "127.0.0.1", port };
  let node = makeNode(member, [member], dataDirectory);
  let state = new QuorumQueueStateMachine();
  try {
    await node.start();
    let group = await createRestartReplica(node, state);
    await waitForLeader([group]);
    await proposeRestartGroup(group, {
      version: 1,
      type: "publish",
      message: makeMessage("in-flight", "survives restart"),
    });
    const delivery = await proposeRestartGroup(group, {
      version: 1,
      type: "claim",
      consumerId: "old-consumer",
    });
    assert.equal(delivery.message.id, "in-flight");
    await node.close();

    node = makeNode(member, [member], dataDirectory);
    state = new QuorumQueueStateMachine();
    await node.start();
    group = await createRestartReplica(node, state);
    await waitForLeader([group]);
    assert.equal(state.readyCount, 0);
    assert.equal(state.unacknowledgedCount, 1);
    const recovered = await proposeRestartGroup(group, {
      version: 1,
      type: "recover",
      consumerId: "old-consumer",
    });
    assert.equal(recovered.recoveredCount, 1);
    const redelivery = await proposeRestartGroup(group, {
      version: 1,
      type: "claim",
      consumerId: "new-consumer",
    });
    assert.equal(redelivery.message.id, "in-flight");
    assert.equal(redelivery.message.redelivered, true);
  } finally {
    await node.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

async function createRestartReplica(node, state) {
  return node.createGroup({
    groupId: "restart-test-queue",
    members: [node.nodeId],
    tickIntervalMs: 20,
    onApply: (command) => state.apply(command),
  });
}

async function proposeRestartGroup(group, command) {
  const result = await group.propose(encodeQuorumQueueCommand(command));
  assert.ok(result.index > 0);
  return result.value;
}

test("replicates quorum queue commands through failover and persisted replay", { timeout: 60_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-quorum-raft-"));
  const ports = await allocatePorts(3);
  const members = ["node-a", "node-b", "node-c"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: ports[index],
  }));
  const nodes = new Map();
  const stateMachines = new Map();
  const groups = new Map();
  const createReplica = async (member) => {
    const state = new QuorumQueueStateMachine(-1n, { type: "failed", minMs: 50n, maxMs: 50n });
    const group = await nodes.get(member.id).createGroup({
      groupId: "quorum-vhost-queue",
      members: members.map(({ id }) => id),
      tickIntervalMs: 100,
      onApply: (command) => state.apply(command),
    });
    stateMachines.set(member.id, state);
    groups.set(member.id, group);
    return group;
  };
  try {
    for (const member of members) {
      nodes.set(member.id, makeNode(member, members, join(dataDirectory, member.id)));
    }
    await Promise.all([...nodes.values()].map((node) => node.start()));
    for (const member of members) {
      await createReplica(member);
    }

    const originalLeaderId = await waitForLeader([...groups.values()]);
    const firstFollowerId = members.find(({ id }) => id !== originalLeaderId).id;
    await propose(firstFollowerId, {
      version: 1,
      type: "publish",
      message: makeMessage("first", "one"),
    });
    assert.equal(stateMachines.get(firstFollowerId).readyCount, 1);
    await propose(firstFollowerId, {
      version: 1,
      type: "publish",
      message: makeMessage("second", "two"),
    });
    const inspectedQueue = await propose(firstFollowerId, { version: 1, type: "inspect" });
    assert.deepEqual(inspectedQueue.readyMessages.map(({ id }) => id), ["first", "second"]);
    assert.equal(inspectedQueue.readyCount, 2);
    const firstClaim = await propose(firstFollowerId, {
      version: 1,
      type: "claim",
      consumerId: "consumer-a",
    });
    const inspectedAfterClaim = await propose(firstFollowerId, { version: 1, type: "inspect" });
    assert.deepEqual(inspectedAfterClaim.readyMessages.map(({ id }) => id), ["second"]);
    assert.deepEqual(inspectedAfterClaim.messages.map(({ id }) => id), ["first", "second"]);
    assert.equal(inspectedAfterClaim.unacknowledgedCount, 1);
    assert.equal(firstClaim.message.id, "first");
    await propose(firstFollowerId, {
      version: 1,
      type: "settle",
      consumerId: "consumer-a",
      deliveryIds: [firstClaim.deliveryId],
      requeue: false,
      deliveryFailed: false,
    });
    const secondClaim = await propose(firstFollowerId, {
      version: 1,
      type: "claim",
      consumerId: "consumer-a",
    });
    assert.equal(secondClaim.message.id, "second");
    assert.equal(stateMachines.get(firstFollowerId).unacknowledgedCount, 1);
    await waitForCondition(
      () => [...stateMachines.values()].every((state) => state.unacknowledgedCount === 1),
      "the unacknowledged quorum message did not reach every replica",
    );

    await nodes.get(originalLeaderId).close();
    nodes.delete(originalLeaderId);
    groups.delete(originalLeaderId);
    stateMachines.delete(originalLeaderId);
    const activeGroups = [...groups.values()];
    const newLeaderId = await waitForLeader(activeGroups);
    const recoveryFollowerId = activeGroups.find((group) => group.nodeId !== newLeaderId).nodeId;
    const recovered = await propose(recoveryFollowerId, {
      version: 1,
      type: "recover",
      consumerId: "consumer-a",
    });
    assert.deepEqual(recovered, { recoveredCount: 1, readyCount: 1, unacknowledgedCount: 0 });
    const redelivery = await propose(recoveryFollowerId, {
      version: 1,
      type: "claim",
      consumerId: "consumer-b",
    });
    assert.equal(redelivery.message.id, "second");
    assert.equal(redelivery.message.redelivered, true);
    await propose(recoveryFollowerId, {
      version: 1,
      type: "settle",
      consumerId: "consumer-b",
      deliveryIds: [redelivery.deliveryId],
      requeue: false,
      deliveryFailed: false,
    });

    await propose(recoveryFollowerId, {
      version: 1,
      type: "publish",
      message: makeMessage("delayed", "replicated retry"),
    });
    const delayedDelivery = await propose(recoveryFollowerId, {
      version: 1,
      type: "claim",
      consumerId: "consumer-c",
      nowMs: "1000",
    });
    const delayedReturn = await propose(recoveryFollowerId, {
      version: 1,
      type: "settle",
      consumerId: "consumer-c",
      deliveryIds: [delayedDelivery.deliveryId],
      requeue: true,
      deliveryFailed: true,
      nowMs: "1000",
    });
    assert.equal(delayedReturn.returnedMessages[0].message.quorumReadyAt, "1050");
    await waitForCondition(
      () => [...stateMachines.values()].every((state) => state.delayedCount === 1),
      "the delayed quorum retry did not reach every replica",
    );
    assert.equal(await propose(recoveryFollowerId, {
      version: 1,
      type: "claim",
      consumerId: "consumer-d",
      nowMs: "1049",
    }), null);
    const delayedRedelivery = await propose(recoveryFollowerId, {
      version: 1,
      type: "claim",
      consumerId: "consumer-d",
      nowMs: "1050",
    });
    assert.equal(delayedRedelivery.message.id, "delayed");
    await propose(recoveryFollowerId, {
      version: 1,
      type: "settle",
      consumerId: "consumer-d",
      deliveryIds: [delayedRedelivery.deliveryId],
      requeue: false,
      deliveryFailed: false,
    });

    const recoveredMember = members.find(({ id }) => id === originalLeaderId);
    nodes.set(originalLeaderId, makeNode(
      recoveredMember,
      members,
      join(dataDirectory, recoveredMember.id),
    ));
    await nodes.get(originalLeaderId).start();
    await createReplica(recoveredMember);
    await waitForCondition(
      () => stateMachines.get(originalLeaderId).readyCount === 0
        && stateMachines.get(originalLeaderId).unacknowledgedCount === 0,
      "the restarted replica did not replay the committed quorum queue log",
    );
  } finally {
    await Promise.all([...nodes.values()].map((node) => node.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }

  async function propose(memberId, command) {
    const result = await groups.get(memberId).propose(encodeQuorumQueueCommand(command));
    assert.ok(result.index > 0);
    return result.value;
  }
});

function makeNode(member, members, dataDirectory) {
  return new RabbitMqRaftNode({
    nodeId: member.id,
    members,
    dataDirectory,
    secret,
    tls,
    onError: () => undefined,
  });
}

function makeMessage(id, text) {
  return encodeStoredMessage({
    id,
    body: Buffer.from(text),
    properties: { deliveryMode: 2 },
    exchange: "",
    routingKey: id,
    redelivered: false,
    deliveryAttempted: false,
  });
}

async function allocatePorts(count) {
  const servers = [];
  const ports = [];
  try {
    for (let index = 0; index < count; index += 1) {
      const server = createServer();
      server.listen(0, "127.0.0.1");
      await once(server, "listening");
      ports.push(server.address().port);
      servers.push(server);
    }
  } finally {
    await Promise.all(servers.map((server) => new Promise((resolve, reject) => {
      server.close((error) => error === undefined ? resolve() : reject(error));
    })));
  }
  return ports;
}

async function waitForLeader(groups, timeoutMs = 10_000) {
  let leaderId;
  await waitForCondition(async () => {
    for (const group of groups) {
      const status = await group.status();
      if (status?.role === "leader") {
        leaderId = group.nodeId;
        return true;
      }
    }
    return false;
  }, "Raft group did not elect a leader", timeoutMs);
  return leaderId;
}

async function waitForCondition(predicate, message, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await predicate()) {
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  assert.fail(message);
}
