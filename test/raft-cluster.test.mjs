import assert from "node:assert/strict";
import { createConnection, createServer } from "node:net";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { once } from "node:events";
import test from "node:test";
import {
  createRabbitMqRaftRequestId,
  RABBITMQ_RAFT_REPEATED_COMMAND,
  RabbitMqRaftNode,
} from "../dist/broker/raft-cluster.js";

const certificate = readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url));
const privateKey = readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url));
const tls = { key: privateKey, cert: certificate, ca: certificate };
const secret = "rabbitmq-typescript-cluster-test-secret";

test("persists and replays commands after a Raft member address change", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-raft-single-"));
  const [initialPort, restartedPort] = await allocatePorts(2);
  let member = { id: "solo", host: "127.0.0.1", port: initialPort };
  const applied = [];
  let node = makeNode(member, [member], dataDirectory);
  try {
    await node.start();
    let group = await node.createGroup({
      groupId: "single-node",
      onApply: (command) => {
        applied.push(command.toString("utf8"));
        return { text: command.toString("utf8"), bytes: command.byteLength };
      },
    });
    await waitForLeader([group]);
    const result = await group.propose("persisted command");
    assert.ok(result.index > 0);
    assert.deepEqual(result.value, { text: "persisted command", bytes: 17 });
    assert.deepEqual(applied, ["persisted command"]);
    await node.close();

    applied.length = 0;
    member = { ...member, port: restartedPort };
    node = makeNode(member, [member], dataDirectory);
    await node.start();
    group = await node.createGroup({
      groupId: "single-node",
      onApply: (command) => {
        applied.push(command.toString("utf8"));
        return { text: command.toString("utf8"), bytes: command.byteLength };
      },
    });
    await waitForCondition(() => applied.includes("persisted command"), "persisted command was not replayed");
    assert.deepEqual(applied, ["persisted command"]);
  } finally {
    await node.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("applies a command that is proposed again under its request ID only once", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-raft-request-"));
  const [port] = await allocatePorts(1);
  const member = { id: "solo", host: "127.0.0.1", port };
  const applied = [];
  const groupOptions = {
    groupId: "single-node",
    onApply: (command) => {
      applied.push(command.toString("utf8"));
      return applied.length;
    },
  };
  let node = makeNode(member, [member], dataDirectory);
  try {
    await node.start();
    let group = await node.createGroup(groupOptions);
    await waitForLeader([group]);
    const requestId = createRabbitMqRaftRequestId();
    assert.equal((await group.propose("once", { requestId })).value, 1);
    assert.deepEqual((await group.propose("once", { requestId })).value, RABBITMQ_RAFT_REPEATED_COMMAND);
    assert.equal((await group.propose("once", { requestId: createRabbitMqRaftRequestId() })).value, 2);
    await node.close();

    applied.length = 0;
    node = makeNode(member, [member], dataDirectory);
    await node.start();
    group = await node.createGroup(groupOptions);
    await waitForLeader([group]);
    // The member still knows the request after it has replayed its log.
    assert.deepEqual((await group.propose("once", { requestId })).value, RABBITMQ_RAFT_REPEATED_COMMAND);
    assert.deepEqual(applied, ["once", "once"]);
  } finally {
    await node.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("adds a Raft group member and recovers it after restart", { timeout: 30_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-raft-membership-"));
  const ports = await allocatePorts(2);
  const members = ["node-a", "node-b"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: ports[index],
  }));
  let nodes = new Map();
  let groups = new Map();
  let applied = new Map(members.map((member) => [member.id, []]));

  const makeGroupOptions = (member, currentMembers, allowJoiningNode = false) => ({
    groupId: "membership-change",
    members: currentMembers,
    ...(allowJoiningNode ? { allowJoiningNode: true } : {}),
    onApply: (command) => {
      applied.get(member.id).push(command.toString("utf8"));
    },
  });
  const startNodes = async () => {
    nodes = new Map(members.map((member) => [
      member.id,
      makeNode(member, members, join(dataDirectory, member.id)),
    ]));
    await Promise.all([...nodes.values()].map((node) => node.start()));
  };

  try {
    await startNodes();
    groups = new Map([
      ["node-a", await nodes.get("node-a").createGroup(makeGroupOptions(members[0], ["node-a"]))],
      ["node-b", await nodes.get("node-b").createGroup(makeGroupOptions(members[1], ["node-a"], true))],
    ]);
    await waitForLeader([groups.get("node-a")]);
    await groups.get("node-b").addMember("node-b", { membership: "promotable" });
    await waitForCondition(
      () => groups.get("node-a").memberIds.includes("node-b")
        && groups.get("node-b").memberIds.includes("node-b")
        && groups.get("node-a").learnerIds.includes("node-b")
        && groups.get("node-b").learnerIds.includes("node-b"),
      "the new promotable Raft group member did not apply its membership change",
    );
    await waitForCondition(
      () => !groups.get("node-a").learnerIds.includes("node-b")
        && !groups.get("node-b").learnerIds.includes("node-b"),
      "the caught-up promotable member did not become a voter",
      10_000,
    );
    await groups.get("node-a").propose("before restart");
    await waitForCondition(
      () => [...applied.values()].every((commands) => commands.includes("before restart")),
      "the new Raft group member did not receive an application command",
    );

    await Promise.all([...nodes.values()].map((node) => node.close()));
    applied = new Map(members.map((member) => [member.id, []]));
    await startNodes();
    const [recoveredNodeA, recoveredNodeB] = await Promise.all([
      nodes.get("node-a").createGroup(makeGroupOptions(members[0], ["node-a", "node-b"])),
      nodes.get("node-b").createGroup(makeGroupOptions(members[1], ["node-a", "node-b"])),
    ]);
    groups = new Map([
      ["node-a", recoveredNodeA],
      ["node-b", recoveredNodeB],
    ]);
    await waitForCondition(
      () => groups.get("node-a").memberIds.includes("node-b")
        && groups.get("node-b").memberIds.includes("node-b"),
      "the Raft group did not recover its committed membership after restart",
    );
    await waitForCondition(
      () => [...applied.values()].every((commands) => commands.includes("before restart")),
      "the Raft group did not replay its application command after restart",
    );
    assert.deepEqual(applied.get("node-a"), ["before restart"]);
    assert.deepEqual(applied.get("node-b"), ["before restart"]);
  } finally {
    await Promise.all([...nodes.values()].map((node) => node.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("removes a nonleader Raft group member", { timeout: 30_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-raft-membership-remove-"));
  const ports = await allocatePorts(2);
  const members = ["node-a", "node-b"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: ports[index],
  }));
  const nodes = new Map(members.map((member) => [
    member.id,
    makeNode(member, members, join(dataDirectory, member.id)),
  ]));
  const applied = new Map(members.map((member) => [member.id, []]));
  let groups = new Map();

  try {
    await Promise.all([...nodes.values()].map((node) => node.start()));
    groups = new Map([
      ["node-a", await nodes.get("node-a").createGroup({
        groupId: "membership-remove",
        members: ["node-a"],
        onApply: (command) => applied.get("node-a").push(command.toString("utf8")),
      })],
      ["node-b", await nodes.get("node-b").createGroup({
        groupId: "membership-remove",
        members: ["node-a"],
        allowJoiningNode: true,
        onApply: (command) => applied.get("node-b").push(command.toString("utf8")),
      })],
    ]);
    await waitForLeader([groups.get("node-a")]);
    await groups.get("node-a").addMember("node-b");
    await waitForCondition(
      () => groups.get("node-a").memberIds.includes("node-b")
        && groups.get("node-b").memberIds.includes("node-b"),
      "the member did not join before it could be removed",
    );
    await groups.get("node-a").removeMember("node-b");
    await waitForCondition(
      () => !groups.get("node-a").memberIds.includes("node-b")
        && !groups.get("node-b").memberIds.includes("node-b"),
      "the removed Raft group member did not apply its membership change",
    );
    await groups.get("node-a").propose("after removal");
    await waitForCondition(
      () => applied.get("node-a").includes("after removal"),
      "the remaining Raft group member did not continue applying commands",
    );
    assert.equal(applied.get("node-b").includes("after removal"), false);
  } finally {
    await Promise.all([...nodes.values()].map((node) => node.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("closes a raw TCP connection that has not completed TLS", { timeout: 5000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-raft-pending-tls-"));
  const [port] = await allocatePorts(1);
  const member = { id: "solo", host: "127.0.0.1", port };
  const node = makeNode(member, [member], dataDirectory);
  let socket;
  try {
    await node.start();
    socket = createConnection({ host: member.host, port: member.port });
    await once(socket, "connect");
    const socketClosed = once(socket, "close");
    const closeCompleted = await Promise.race([
      node.close().then(() => true),
      new Promise((resolve) => setTimeout(() => resolve(false), 1000)),
    ]);
    assert.equal(closeCompleted, true, "node close should destroy connections stalled during the TLS handshake");
    await socketClosed;
  } finally {
    socket?.destroy();
    await node.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("hosts independent queue groups over TLS and recovers them after leader loss", { timeout: 60_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-raft-cluster-"));
  const ports = await allocatePorts(3);
  const members = ["node-a", "node-b", "node-c"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: ports[index],
  }));
  const applied = new Map(members.map((member) => [member.id, new Map([
    ["queue-a", []],
    ["queue-b", []],
  ])]));
  const nodes = new Map();
  const groupsA = new Map();
  const groupsB = new Map();
  const makeGroupOptions = (member, groupId) => ({
    groupId,
    tickIntervalMs: 100,
    onApply: (command) => {
      const text = command.toString("utf8");
      applied.get(member.id).get(groupId).push(text);
      return { text, bytes: command.byteLength };
    },
  });
  try {
    for (const member of members) {
      nodes.set(member.id, makeNode(member, members, join(dataDirectory, member.id)));
    }
    await Promise.all([...nodes.values()].map((node) => node.start()));
    for (const member of members) {
      groupsA.set(member.id, await nodes.get(member.id).createGroup(makeGroupOptions(member, "queue-a")));
      groupsB.set(member.id, await nodes.get(member.id).createGroup(makeGroupOptions(member, "queue-b")));
    }

    const originalLeaderId = await waitForLeader([...groupsA.values()]);
    const followerA = members.find((member) => member.id !== originalLeaderId).id;
    const firstResult = await groupsA.get(followerA).propose("queue-a first command");
    assert.ok(firstResult.index > 0);
    assert.deepEqual(firstResult.value, { text: "queue-a first command", bytes: 21 });
    await waitForCondition(
      () => [...applied.values()].every((queues) => queues.get("queue-a").includes("queue-a first command")),
      "the first queue group did not replicate its command",
    );

    const leaderB = await waitForLeader([...groupsB.values()]);
    const followerB = members.find((member) => member.id !== leaderB).id;
    const secondGroupResult = await groupsB.get(followerB).propose(
      "queue-b independent command",
      { timeoutMs: 5000 },
    );
    assert.deepEqual(secondGroupResult.value, { text: "queue-b independent command", bytes: 27 });
    await waitForCondition(
      () => [...applied.values()].every((queues) => queues.get("queue-b").includes("queue-b independent command")),
      "the second queue group did not replicate independently",
    );
    await nodes.get(originalLeaderId).close();
    nodes.delete(originalLeaderId);
    groupsA.delete(originalLeaderId);
    groupsB.delete(originalLeaderId);
    const availableA = [...groupsA.values()];
    const newLeaderId = await waitForLeader(availableA);
    const secondResult = await groupsA.get(newLeaderId).propose("queue-a after leader loss");
    assert.ok(secondResult.index > firstResult.index);
    await waitForCondition(
      () => [...applied].filter(([id]) => id !== originalLeaderId)
        .every(([, queues]) => queues.get("queue-a").includes("queue-a after leader loss")),
      "the replacement leader did not replicate a queue command",
    );

    const recoveredMember = members.find((member) => member.id === originalLeaderId);
    assert.ok(recoveredMember);
    const recoveredNode = makeNode(recoveredMember, members, join(dataDirectory, recoveredMember.id));
    nodes.set(recoveredMember.id, recoveredNode);
    await recoveredNode.start();
    groupsA.set(recoveredMember.id, await recoveredNode.createGroup(makeGroupOptions(recoveredMember, "queue-a")));
    groupsB.set(recoveredMember.id, await recoveredNode.createGroup(makeGroupOptions(recoveredMember, "queue-b")));
    await waitForCondition(
      () => applied.get(originalLeaderId).get("queue-a").includes("queue-a first command")
        && applied.get(originalLeaderId).get("queue-a").includes("queue-a after leader loss")
        && applied.get(originalLeaderId).get("queue-b").includes("queue-b independent command"),
      "the restarted node did not recover committed commands for both groups",
    );
  } finally {
    await Promise.all([...nodes.values()].map((node) => node.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("replicates a Raft group only across its configured member subset", { timeout: 30_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-raft-subset-"));
  const ports = await allocatePorts(3);
  const members = ["node-a", "node-b", "node-c"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: ports[index],
  }));
  const groupMembers = ["node-a", "node-b"];
  const applied = new Map(members.map((member) => [member.id, []]));
  const nodes = new Map(members.map((member) => [
    member.id,
    makeNode(member, members, join(dataDirectory, member.id)),
  ]));
  const groups = new Map();
  try {
    await Promise.all([...nodes.values()].map((node) => node.start()));
    for (const memberId of groupMembers) {
      groups.set(memberId, await nodes.get(memberId).createGroup({
        groupId: "two-member-group",
        members: groupMembers,
        tickIntervalMs: 100,
        onApply: (command) => applied.get(memberId).push(command.toString("utf8")),
      }));
    }
    assert.equal(nodes.get("node-c").getGroup("two-member-group"), undefined);

    const leaderId = await waitForLeader([...groups.values()]);
    const followerId = groupMembers.find((memberId) => memberId !== leaderId);
    const result = await groups.get(followerId).propose("subset command");
    assert.ok(result.index > 0);
    await waitForCondition(
      () => groupMembers.every((memberId) => applied.get(memberId).includes("subset command")),
      "the command did not replicate to every group member",
    );
    assert.deepEqual(applied.get("node-c"), []);
  } finally {
    await Promise.all([...nodes.values()].map((node) => node.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("validates group member subsets", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-raft-group-members-"));
  const [port] = await allocatePorts(1);
  const member = { id: "solo", host: "127.0.0.1", port };
  const node = makeNode(member, [member], dataDirectory);
  const options = (groupId, members) => ({ groupId, members, onApply: () => undefined });
  try {
    await node.start();
    await assert.rejects(node.createGroup(options("empty", [])), /at least one member/);
    await assert.rejects(node.createGroup(options("unknown", ["other"])), /belong to the configured cluster/);
    await assert.rejects(node.createGroup(options("duplicate", ["solo", "solo"])), /must be unique/);
  } finally {
    await node.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("rejects invalid group membership before starting the Raft listener", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-raft-invalid-members-"));
  const [port] = await allocatePorts(1);
  const member = { id: "solo", host: "127.0.0.1", port };
  const node = makeNode(member, [member], dataDirectory);
  const probe = createServer();
  try {
    await assert.rejects(
      node.createGroup({
        groupId: "invalid-members",
        members: ["unknown"],
        onApply: () => undefined,
      }),
      /belong to the configured cluster/,
    );
    probe.listen(port, "127.0.0.1");
    await once(probe, "listening");
  } finally {
    if (probe.listening) {
      await new Promise((resolve, reject) => probe.close((error) => (
        error === undefined ? resolve() : reject(error)
      )));
    }
    await node.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("persists group membership and rejects changes on restart", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-raft-persisted-members-"));
  const ports = await allocatePorts(3);
  const members = ["node-a", "node-b", "node-c"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: ports[index],
  }));
  const nodeDataDirectory = join(dataDirectory, "node-a");
  const groupOptions = (groupMembers) => ({
    groupId: "persistent-members",
    members: groupMembers,
    onApply: () => undefined,
  });
  let node = makeNode(members[0], members, nodeDataDirectory);
  try {
    await node.createGroup(groupOptions(["node-a", "node-b"]));
    await node.close();

    node = makeNode(members[0], members, nodeDataDirectory);
    await assert.rejects(
      node.createGroup(groupOptions(["node-a", "node-c"])),
      /does not match its configured membership/,
    );
  } finally {
    await node.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("validates TLS and static-member configuration", () => {
  assert.throws(() => makeNode(
    { id: "present", host: "127.0.0.1", port: 1 },
    [{ id: "present", host: "127.0.0.1", port: 1 }],
    "/tmp/rabbitmq-raft-invalid",
    "missing",
  ), /include the local node/);

  assert.throws(() => makeNode(
    { id: "solo", host: "127.0.0.1", port: 1 },
    [{ id: "solo", host: "127.0.0.1", port: 1 }],
    "/tmp/rabbitmq-raft-invalid",
    "solo",
    "short",
  ), /at least 32 bytes/);
});

function makeNode(member, members, dataDirectory, nodeId = member.id, authSecret = secret) {
  return new RabbitMqRaftNode({
    nodeId,
    members,
    dataDirectory,
    secret: authSecret,
    tls,
    onError: () => undefined,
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

async function waitForLeader(groups, timeoutMs = 8000) {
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
