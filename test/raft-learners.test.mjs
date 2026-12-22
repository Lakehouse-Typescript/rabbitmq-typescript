import assert from "node:assert/strict";
import test from "node:test";
import { InMemoryStorage, InMemoryTransport, RaftNode } from "@distributed-cordis/raft-logic";

test("replicates learner membership without granting a vote", async () => {
  const transport = new InMemoryTransport();
  const leader = createNode("1", ["1"], transport);
  const learner = createNode("2", ["1"], transport);
  try {
    await Promise.all([leader.start(), learner.start()]);
    await leader.waitForLeader(5_000);

    const result = await leader.addLearnerNode("2", { timeout: 5_000 });

    assert.deepEqual(result.members.sort(), ["1", "2"]);
    assert.deepEqual(leader.peers, ["1"]);
    assert.deepEqual(leader.learners, ["2"]);
    assert.deepEqual(learner.peers, ["1"]);
    assert.deepEqual(learner.learners, ["2"]);

    await leader.removeLearnerNode("2", { timeout: 5_000 });

    assert.deepEqual(leader.peers, ["1"]);
    assert.deepEqual(leader.learners, []);
    assert.deepEqual(learner.peers, ["1"]);
    assert.deepEqual(learner.learners, []);
  } finally {
    await Promise.all([leader.stop(), learner.stop()]);
  }
});

test("promotes a caught-up learner into the voter set", async () => {
  const transport = new InMemoryTransport();
  const leader = createNode("1", ["1"], transport);
  const learner = createNode("2", ["1"], transport);
  try {
    await Promise.all([leader.start(), learner.start()]);
    await leader.waitForLeader(5_000);
    await leader.addLearnerNode("2", { timeout: 5_000 });

    const result = await leader.addNode("2", { timeout: 5_000 });

    assert.deepEqual(result.members.sort(), ["1", "2"]);
    assert.deepEqual(leader.peers.sort(), ["1", "2"]);
    assert.deepEqual(leader.learners, []);
    assert.deepEqual(learner.peers.sort(), ["1", "2"]);
    assert.deepEqual(learner.learners, []);
  } finally {
    await Promise.all([leader.stop(), learner.stop()]);
  }
});

function createNode(id, peers, transport) {
  return new RaftNode({
    id,
    peers,
    electionTick: 5,
    heartbeatTick: 1,
    transport,
    storage: new InMemoryStorage(),
    apply: () => undefined,
    tickIntervalMs: 10,
  });
}
