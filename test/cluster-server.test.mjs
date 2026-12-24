import assert from "node:assert/strict";
import { readFileSync, mkdtempSync, readdirSync, rmSync } from "node:fs";
import { createConnection, createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { once } from "node:events";
import { connect as createTlsConnection } from "node:tls";
import test from "node:test";
import amqplib from "amqplib";
import {
  RabbitMqStreamFrameDecoder,
  RabbitMqStreamReader,
  RabbitMqStreamWriter,
  createRabbitMqServer,
  encodeRabbitMqStreamFrame,
} from "../dist/index.js";

const certificate = readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url));
const privateKey = readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url));
const tls = { key: privateKey, cert: certificate, ca: certificate };
const secret = "rabbitmq-typescript-cluster-server-test-secret";

function createStreamFrameReader(socket) {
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

function sendStreamFrame(socket, key, payload = Buffer.alloc(0), version = 1) {
  socket.write(encodeRabbitMqStreamFrame({ key, version, payload }, { maxFrameSize: 0 }));
}

function streamRequestPayload(correlationId, build = () => undefined) {
  const writer = new RabbitMqStreamWriter().writeUint32(correlationId);
  build(writer);
  return writer.toBuffer();
}

async function connectAndOpenStream(server, secure = false) {
  const address = secure ? server.streamTlsAddress() : server.streamAddress();
  assert.ok(address && typeof address !== "string");
  const socket = secure
    ? createTlsConnection({ host: "127.0.0.1", port: address.port, rejectUnauthorized: false })
    : createConnection(address.port, "127.0.0.1");
  await once(socket, secure ? "secureConnect" : "connect");
  const readFrame = createStreamFrameReader(socket);

  sendStreamFrame(socket, 0x0011, streamRequestPayload(1, (writer) => writer.writeArray([], () => undefined)));
  assert.equal((await readFrame()).key, 0x8011);
  sendStreamFrame(socket, 0x0012, streamRequestPayload(2));
  assert.equal((await readFrame()).key, 0x8012);
  sendStreamFrame(socket, 0x0013, streamRequestPayload(3, (writer) => writer
    .writeString("PLAIN")
    .writeBytes(Buffer.from("\0guest\0guest"))));
  assert.equal((await readFrame()).key, 0x8013);
  let frame = await readFrame();
  assert.equal(frame.key, 0x0014);
  let reader = new RabbitMqStreamReader(frame.payload);
  const frameMax = reader.readUint32();
  const heartbeat = reader.readUint32();
  reader.expectEnd();
  sendStreamFrame(socket, 0x8014, new RabbitMqStreamWriter().writeUint32(frameMax).writeUint32(heartbeat).toBuffer());
  sendStreamFrame(socket, 0x0015, streamRequestPayload(4, (writer) => writer.writeString("/")));
  frame = await readFrame();
  assert.equal(frame.key, 0x8015);
  reader = new RabbitMqStreamReader(frame.payload);
  assert.equal(reader.readUint32(), 4);
  assert.equal(reader.readUint16(), 1);
  reader.readArray((values) => values.readString());
  reader.expectEnd();
  return { socket, readFrame };
}

test("starts and closes peer listeners with the RabbitMQ server lifecycle", { timeout: 10_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-server-cluster-"));
  const peerPorts = await allocatePorts(2);
  const members = ["node-a", "node-b"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: peerPorts[index],
  }));
  const servers = members.map((member) => createRabbitMqServer({
    host: "127.0.0.1",
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    cluster: {
      nodeId: member.id,
      members,
      secret,
      tls,
    },
  }));
  try {
    const addresses = await Promise.all(servers.map((server) => server.listen()));
    assert.equal(addresses.length, members.length);
    assert.ok(addresses.every((address) => typeof address !== "string" && address.port > 0));
  } finally {
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
  for (const port of peerPorts) {
    await assertPortAvailable(port);
  }
});

test("replicates cluster-name updates and quorum health checks across Management API nodes", { timeout: 60_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-cluster-name-management-"));
  const peerPorts = await allocatePorts(2);
  const errors = [];
  const members = ["node-a", "node-b"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: peerPorts[index],
    tags: { az: index === 0 ? "north" : "south" },
  }));
  const servers = members.map((member) => createRabbitMqServer({
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    management: { host: "127.0.0.1", port: 0 },
    virtualHosts: ["/", "tenant"],
    users: { guest: "guest", manager: "management-secret", viewer: "viewer-secret" },
    userTags: { manager: ["management"] },
    permissions: { viewer: { "/": { configure: ".*", write: ".*", read: ".*" } } },
    quorumMemberPlacementTag: "az",
    cluster: { nodeId: member.id, members, secret, tls },
    onError: (error) => errors.push(error.message),
  }));
  const requestNode = async (server, path, { method = "GET", jsonBody, username = "guest", password = "guest" } = {}) => {
    const address = server.managementAddress();
    assert.ok(address && typeof address === "object");
    const response = await fetch(`http://127.0.0.1:${address.port}${path}`, {
      method,
      headers: {
        authorization: `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}`,
        ...(jsonBody === undefined ? {} : { "content-type": "application/json" }),
      },
      ...(jsonBody === undefined ? {} : { body: JSON.stringify(jsonBody) }),
    });
    const text = await response.text();
    return { response, body: text.length === 0 ? undefined : JSON.parse(text) };
  };
  try {
    await Promise.all(servers.map((server) => server.listen()));
    await waitForAsyncCondition(async () => {
      const clusterNodes = await requestNode(servers[0], "/api/nodes");
      return clusterNodes.response.status === 200
        && clusterNodes.body.length === members.length
        && clusterNodes.body.every((node) => node.running);
    }, 15_000);
    const denied = await requestNode(servers[1], "/api/cluster-name", {
      method: "PUT",
      jsonBody: { name: "restricted" },
      username: "manager",
      password: "management-secret",
    });
    assert.equal(denied.response.status, 403);

    const updated = await requestNode(servers[0], "/api/cluster-name", {
      method: "PUT",
      jsonBody: { name: "orders cluster" },
    });
    assert.equal(updated.response.status, 204);

    let peerName;
    for (let attempt = 0; attempt < 80; attempt += 1) {
      peerName = await requestNode(servers[1], "/api/cluster-name");
      if (peerName.body?.name === "orders cluster") break;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    assert.deepEqual(peerName.body, { name: "orders cluster" }, JSON.stringify({
      body: peerName.body,
      errors,
    }));
    const overview = await requestNode(servers[1], "/api/overview");
    assert.equal(overview.body.cluster_name, "orders cluster");
    const nodes = await requestNode(servers[0], "/api/nodes");
    assert.deepEqual(nodes.body, [
      { name: "node-a", type: "disc", running: true, being_drained: false },
      { name: "node-b", type: "disc", running: true, being_drained: false },
    ]);
    const clusterSize = await requestNode(servers[0], "/api/health/checks/reached-target-cluster-size");
    assert.equal(clusterSize.response.status, 200);
    assert.deepEqual(clusterSize.body, { status: "ok" });
    const peerNode = await requestNode(servers[0], "/api/nodes/node-b");
    assert.deepEqual(peerNode.body, nodes.body[1]);
    const peerTelemetry = await requestNode(servers[0], "/api/nodes/node-b?memory=true&binary=true");
    assert.ok(peerTelemetry.body.memory.rss > 0);
    assert.ok(Number.isSafeInteger(peerTelemetry.body.binary.external));

    await servers[0].broker.declareQueue(
      "management-quorum-status",
      {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: [["x-queue-type", { type: "longstr", value: "quorum" }]],
      },
      "management-quorum-status-test",
      false,
    );
    const quorumStatusPath = "/api/queues/quorum/%2F/management-quorum-status/status";
    let quorumStatus;
    await waitForAsyncCondition(async () => {
      quorumStatus = await requestNode(servers[0], quorumStatusPath);
      return quorumStatus.response.status === 200
        && quorumStatus.body.length === 2
        && quorumStatus.body.every((row) => row.Membership === "voter"
          && (row["Raft State"] === "leader" || row["Raft State"] === "follower"));
    }, 15_000);
    assert.deepEqual(quorumStatus.body.map((row) => row["Node Name"]), ["node-a", "node-b"]);
    assert.deepEqual(quorumStatus.body.map((row) => row.AZ), ["north", "south"]);
    assert.ok(quorumStatus.body.every((row) => ["leader", "follower", "candidate"].includes(row["Raft State"])));
    assert.ok(quorumStatus.body.every((row) => Number.isSafeInteger(row["Last Log Index"])));

    await servers[0].getBroker("tenant").declareQueue(
      "management-quorum-hidden",
      {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: [
          ["x-queue-type", { type: "longstr", value: "quorum" }],
          ["x-quorum-initial-group-size", { type: "long", value: 2n }],
        ],
      },
      "management-quorum-hidden-test",
      false,
    );
    const hiddenQuorumStatusPath = "/api/queues/quorum/tenant/management-quorum-hidden/status";
    let hiddenQuorumStatus;
    await waitForAsyncCondition(async () => {
      hiddenQuorumStatus = await requestNode(servers[0], hiddenQuorumStatusPath);
      return hiddenQuorumStatus.response.status === 200
        && hiddenQuorumStatus.body.length === 2
        && hiddenQuorumStatus.body.every((row) => row["Raft State"] === "leader" || row["Raft State"] === "follower");
    }, 15_000);
    const quorumCritical = await requestNode(servers[0], "/api/health/checks/node-is-quorum-critical");
    assert.equal(quorumCritical.response.status, 503);
    assert.deepEqual(quorumCritical.body.queues, [
      {
        readable_name: "/management-quorum-status",
        name: "management-quorum-status",
        virtual_host: "/",
        type: "rabbit_quorum_queue",
      },
      {
        readable_name: "tenant/management-quorum-hidden",
        name: "management-quorum-hidden",
        virtual_host: "tenant",
        type: "rabbit_quorum_queue",
      },
    ]);
    const viewerQuorumCritical = await requestNode(servers[0], "/api/health/checks/node-is-quorum-critical", {
      username: "viewer",
      password: "viewer-secret",
    });
    assert.equal(viewerQuorumCritical.response.status, 503);
    assert.deepEqual(viewerQuorumCritical.body.queues, [{
      readable_name: "/management-quorum-status",
      name: "management-quorum-status",
      virtual_host: "/",
      type: "rabbit_quorum_queue",
    }]);
    const quorumStatusOptions = await requestNode(servers[0], quorumStatusPath, { method: "OPTIONS" });
    assert.equal(quorumStatusOptions.response.status, 204);
    assert.equal(quorumStatusOptions.response.headers.get("allow"), "GET, OPTIONS");

    await servers[1].close();
    const peerOffline = await requestNode(servers[0], "/api/nodes");
    assert.deepEqual(peerOffline.body, [
      { name: "node-a", type: "disc", running: true, being_drained: false },
      { name: "node-b", type: "disc", running: false, being_drained: false },
    ]);
    const clusterSizeNotReached = await requestNode(servers[0], "/api/health/checks/reached-target-cluster-size");
    assert.equal(clusterSizeNotReached.response.status, 503);
    assert.deepEqual(clusterSizeNotReached.body, {
      status: "failed",
      reason: "target cluster size not reached: 1 of 2 nodes are online",
      online: 1,
      target: 2,
    });
    const offlineTelemetry = await requestNode(servers[0], "/api/nodes/node-b?memory=true&binary=true");
    assert.equal(offlineTelemetry.body.memory, "not_available");
    assert.equal(offlineTelemetry.body.binary, "not_available");
    const offlineQuorumStatus = await requestNode(servers[0], quorumStatusPath);
    assert.equal(offlineQuorumStatus.response.status, 200, JSON.stringify({
      body: offlineQuorumStatus.body,
      errors,
    }));
    assert.equal(offlineQuorumStatus.body[1]["Raft State"], "nodedown");
    assert.equal(offlineQuorumStatus.body[1]["Machine Version"], "");
    assert.equal(offlineQuorumStatus.body[1].AZ, "south");
    const offlineQuorumCritical = await requestNode(servers[0], "/api/health/checks/node-is-quorum-critical");
    assert.equal(offlineQuorumCritical.response.status, 503, JSON.stringify({
      body: offlineQuorumCritical.body,
      errors,
    }));
    assert.deepEqual(offlineQuorumCritical.body.queues.map((queue) => queue.name).sort(), [
      "management-quorum-hidden",
      "management-quorum-status",
    ]);
  } finally {
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("grows promotable quorum replicas and asynchronously shrinks replicas through Management API", { timeout: 90_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-quorum-replica-routes-"));
  const peerPorts = await allocatePorts(2);
  const errors = [];
  const members = ["node-a", "node-b"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: peerPorts[index],
  }));
  const servers = members.map((member) => createRabbitMqServer({
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    management: { host: "127.0.0.1", port: 0 },
    cluster: { nodeId: member.id, members, secret, tls },
    onError: (error) => errors.push(error.message),
  }));
  const requestNode = async (
    server,
    path,
    { method = "GET", jsonBody, username = "guest", password = "guest" } = {},
  ) => {
    const address = server.managementAddress();
    assert.ok(address && typeof address === "object");
    const response = await fetch(`http://127.0.0.1:${address.port}${path}`, {
      method,
      headers: {
        authorization: `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}`,
        ...(jsonBody === undefined ? {} : { "content-type": "application/json" }),
      },
      ...(jsonBody === undefined ? {} : { body: JSON.stringify(jsonBody) }),
    });
    return { response, text: await response.text() };
  };
  let stage = "starting cluster";
  try {
    await Promise.all(servers.map(async (server, index) => {
      try {
        await server.listen();
      } catch (error) {
        throw new Error(members[index].id + " failed to listen", { cause: error });
      }
    }));
    stage = "declaring queue";
    const queue = await servers[0].broker.declareQueue("replica-route-grow", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-quorum-initial-group-size", { type: "long", value: 1n }],
      ],
    }, "replica-route-test", false);
    assert.equal(queue.quorumMemberIds?.length, 1);
    const targetIndex = members.findIndex(({ id }) => !queue.quorumMemberIds?.includes(id));
    assert.notEqual(targetIndex, -1);
    const targetNode = members[targetIndex].id;
    const route = `/api/queues/quorum/replicas/on/${encodeURIComponent(targetNode)}`;
    stage = "checking route permissions";
    const optionsResponse = await requestNode(servers[0], `${route}/grow`, { method: "OPTIONS" });
    assert.equal(optionsResponse.response.status, 204);
    assert.equal(optionsResponse.response.headers.get("allow"), "POST, OPTIONS");
    const invalid = await requestNode(servers[0], `${route}/grow`, {
      method: "POST",
      jsonBody: { vhost_pattern: "[", queue_pattern: ".*", strategy: "all" },
    });
    assert.equal(invalid.response.status, 400);

    stage = "growing replica";
    const grew = await requestNode(servers[0], `${route}/grow`, {
      method: "POST",
      jsonBody: {
        vhost_pattern: "^/$",
        queue_pattern: "^replica-route-grow$",
        strategy: "even",
      },
    });
    assert.equal(grew.response.status, 204, JSON.stringify({ body: grew.text, errors }));
    assert.equal((await servers[0].broker.listQueues())
      .find((record) => record.name === queue.name)?.quorumMemberIds?.length, 1);
    const grewAll = await requestNode(servers[0], `${route}/grow`, {
      method: "POST",
      jsonBody: {
        vhost_pattern: "^/$",
        queue_pattern: "^replica-route-grow$",
        strategy: "all",
      },
    });
    assert.equal(grewAll.response.status, 204, JSON.stringify({ body: grewAll.text, errors }));
    stage = "replica metadata convergence";
    await waitForAsyncCondition(async () => {
      const queues = await Promise.all(servers.map((server) => server.broker.listQueues()));
      return queues.every((records) => records.find((record) => record.name === queue.name)?.quorumMemberIds?.length === 2);
    }, 25_000);
    stage = "learner promotion";
    await waitForAsyncCondition(async () => {
      const groups = servers.map((server) => {
        const group = server.clusterNode?.getGroup(queue.quorumGroupId);
        return group === undefined ? undefined : { members: group.memberIds, learners: group.learnerIds };
      });
      return groups.every((group) => group !== undefined && group.learners.length === 0 && group.members.includes(targetNode));
    }, 25_000);

    stage = "shrinking replica";
    const shrunk = await requestNode(servers[0], `${route}/shrink`, { method: "DELETE" });
    assert.equal(shrunk.response.status, 202, shrunk.text);
    await waitForAsyncCondition(async () => {
      const queues = await Promise.all(servers.map((server) => server.broker.listQueues()));
      return queues.every((records) => {
        const memberIds = records.find((record) => record.name === queue.name)?.quorumMemberIds ?? [];
        return memberIds.length === 1 && !memberIds.includes(targetNode);
      });
    }, 25_000);
    assert.deepEqual(errors, []);
  } catch (error) {
    throw new Error("Replica route stage failed: " + stage, { cause: error });
  } finally {
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("reports cluster-wide alarms separately from local node alarms", { timeout: 60_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-cluster-alarms-"));
  const peerPorts = await allocatePorts(2);
  const members = ["node-a", "node-b"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: peerPorts[index],
  }));
  const servers = members.map((member, index) => createRabbitMqServer({
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    management: { host: "127.0.0.1", port: 0 },
    memoryHighWatermarkBytes: index === 0 ? Number.MAX_SAFE_INTEGER : 0,
    resourceAlarmCheckIntervalMs: 25,
    cluster: { nodeId: member.id, members, secret, tls },
  }));
  const requestNode = async (server, path, username = "guest") => {
    const address = server.managementAddress();
    assert.ok(address && typeof address === "object");
    const response = await fetch(`http://127.0.0.1:${address.port}${path}`, {
    ...(username === null
        ? {}
        : { headers: { authorization: `Basic ${Buffer.from(`${username}:guest`).toString("base64")}` } }),
    });
    const text = await response.text();
    let body;
    try {
      body = text.length === 0 ? undefined : JSON.parse(text);
    } catch {
      body = text;
    }
    return { response, body };
  };
  try {
    await Promise.all(servers.map((server) => server.listen()));
    await waitForAsyncCondition(async () => {
      const nodes = await requestNode(servers[0], "/api/nodes");
      return nodes.response.status === 200 && nodes.body.length === members.length && nodes.body.every((node) => node.running);
    }, 15_000);

    for (const route of ["alarms", "local-alarms"]) {
      const anonymous = await requestNode(servers[0], `/api/health/checks/${route}`, null);
      assert.equal(anonymous.response.status, 401);
    }
    const clusterAlarms = await requestNode(servers[0], "/api/health/checks/alarms");
    assert.equal(clusterAlarms.response.status, 503);
    assert.deepEqual(clusterAlarms.body, {
      status: "failed",
      reason: "There are alarms in effect in the cluster",
      alarms: [{ resource: "memory", node: "node-b" }],
    });
    const localHealthy = await requestNode(servers[0], "/api/health/checks/local-alarms");
    assert.equal(localHealthy.response.status, 200);
    assert.deepEqual(localHealthy.body, { status: "ok" });
    const localAlarms = await requestNode(servers[1], "/api/health/checks/local-alarms");
    assert.equal(localAlarms.response.status, 503);
    assert.deepEqual(localAlarms.body, {
      status: "failed",
      reason: "There are alarms in effect on the node",
      alarms: [{ resource: "memory", node: "node-b" }],
    });
    const clusteringProtocol = await requestNode(
      servers[0],
      "/api/health/checks/protocol-listener/distribution%2Fssl",
    );
    assert.equal(clusteringProtocol.response.status, 200);
    assert.ok(clusteringProtocol.body.protocols.includes("clustering/ssl"));
    const clusteringPort = await requestNode(servers[0], `/api/health/checks/port-listener/${members[0].port}`);
    assert.deepEqual(clusteringPort.body, { status: "ok", port: members[0].port });
  } finally {
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("checks quorum queues without elected leaders across vhost and pattern routes", { timeout: 90_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-quorum-leader-health-"));
  const peerPorts = await allocatePorts(2);
  const members = ["node-a", "node-b"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: peerPorts[index],
  }));
  const servers = members.map((member) => createRabbitMqServer({
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    management: { host: "127.0.0.1", port: 0 },
    cluster: { nodeId: member.id, members, secret, tls },
  }));
  const requestNode = async (server, path, requestOptions = {}) => {
    const address = server.managementAddress();
    assert.ok(address && typeof address === "object");
    const username = Object.hasOwn(requestOptions, "username") ? requestOptions.username : "guest";
    const password = requestOptions.password ?? "guest";
    const method = requestOptions.method ?? "GET";
    const response = await fetch(`http://127.0.0.1:${address.port}${path}`, {
      method,
      ...(username === undefined
        ? {}
        : { headers: { authorization: `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}` } }),
    });
    const text = await response.text();
    let body;
    try {
      body = text.length === 0 ? undefined : JSON.parse(text);
    } catch {
      body = text;
    }
    return { response, body };
  };
  try {
    await Promise.all(servers.map((server) => server.listen()));
    await waitForAsyncCondition(async () => {
      const nodes = await requestNode(servers[0], "/api/nodes");
      return nodes.response.status === 200
        && nodes.body.length === members.length
        && nodes.body.every((node) => node.running);
    }, 20_000);
    await servers[0].broker.declareQueue("leaderless-health-check", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-quorum-initial-group-size", { type: "long", value: 2n }],
      ],
    }, "leaderless-health-check-test", false);

    const statusPath = "/api/queues/quorum/%2F/leaderless-health-check/status";
    let status;
    await waitForAsyncCondition(async () => {
      status = await requestNode(servers[0], statusPath);
      return status.response.status === 200
        && status.body.length === 2
        && status.body.every((row) => row["Raft State"] === "leader" || row["Raft State"] === "follower");
    }, 20_000);
    const leaderIndex = members.findIndex((member) => member.id === status.body.find((row) => (
      row["Raft State"] === "leader"
    ))?.["Node Name"]);
    assert.notEqual(leaderIndex, -1);
    await servers[leaderIndex].close();
    const survivor = servers[1 - leaderIndex];
    assert.ok(survivor);

    await waitForAsyncCondition(async () => {
      status = await requestNode(survivor, statusPath);
      return status.response.status === 200
        && status.body.every((row) => row["Raft State"] !== "leader");
    }, 20_000);

    const queueRecord = {
      readable_name: "/leaderless-health-check",
      name: "leaderless-health-check",
      virtual_host: "/",
      type: "rabbit_quorum_queue",
    };
    const base = "/api/health/checks/quorum-queues-without-elected-leaders";
    const namedPattern = encodeURIComponent("^leaderless-health-check$");
    const routes = [
      `${base}/all-vhosts/`,
      `${base}/vhost/%2F/`,
      `${base}/all-vhosts/pattern/${namedPattern}`,
      `${base}/vhost/%2F/pattern/${namedPattern}`,
    ];
    for (const path of routes) {
      const result = await requestNode(survivor, path);
      assert.equal(result.response.status, 503, JSON.stringify({ path, body: result.body }));
      assert.deepEqual(result.body, {
        status: "failed",
        reason: "Detected quorum queues without an elected leader",
        queues: [queueRecord],
      });
    }

    const nonMatchingPattern = await requestNode(survivor, `${base}/all-vhosts/pattern/${encodeURIComponent("^other$")}`);
    assert.equal(nonMatchingPattern.response.status, 200);
    assert.deepEqual(nonMatchingPattern.body, { status: "ok" });
    const invalidPattern = await requestNode(survivor, `${base}/all-vhosts/pattern/${encodeURIComponent("[")}`);
    assert.equal(invalidPattern.response.status, 400);
    assert.deepEqual(invalidPattern.body, {
      error: "bad_request",
      reason: "Queue name pattern is not a valid regular expression",
    });
    const unknownVhost = await requestNode(survivor, `${base}/vhost/unknown/`);
    assert.equal(unknownVhost.response.status, 404);
    const anonymous = await requestNode(survivor, `${base}/all-vhosts/`, { username: undefined });
    assert.equal(anonymous.response.status, 401);
    const options = await requestNode(survivor, `${base}/all-vhosts/`, { username: undefined, method: "OPTIONS" });
    assert.equal(options.response.status, 204);
    assert.equal(options.response.headers.get("allow"), "GET, OPTIONS");
  } finally {
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("checks quorum shutdown safety with three online replicas", { timeout: 90_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-quorum-health-three-members-"));
  const peerPorts = await allocatePorts(3);
  const members = ["node-a", "node-b", "node-c"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: peerPorts[index],
  }));
  const servers = members.map((member) => createRabbitMqServer({
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    management: { host: "127.0.0.1", port: 0 },
    cluster: { nodeId: member.id, members, secret, tls },
  }));
  const requestNode = async (server, path) => {
    const address = server.managementAddress();
    assert.ok(address && typeof address === "object");
    const response = await fetch(`http://127.0.0.1:${address.port}${path}`, {
      headers: { authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}` },
    });
    const text = await response.text();
    return { response, body: text.length === 0 ? undefined : JSON.parse(text) };
  };
  try {
    await Promise.all(servers.map((server) => server.listen()));
    await waitForAsyncCondition(async () => {
      const nodes = await requestNode(servers[0], "/api/nodes");
      return nodes.response.status === 200
        && nodes.body.length === members.length
        && nodes.body.every((node) => node.running);
    }, 20_000);

    await servers[0].broker.declareQueue("quorum-safe-shutdown", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-quorum-initial-group-size", { type: "long", value: 3n }],
      ],
    }, "quorum-safe-shutdown-test", false);

    const statusPath = "/api/queues/quorum/%2F/quorum-safe-shutdown/status";
    let quorumStatus;
    await waitForAsyncCondition(async () => {
      quorumStatus = await requestNode(servers[0], statusPath);
      return quorumStatus.response.status === 200
        && quorumStatus.body.length === 3
        && quorumStatus.body.every((row) => row.Membership === "voter"
          && (row["Raft State"] === "leader" || row["Raft State"] === "follower"));
    }, 20_000);

    const safeShutdown = await requestNode(servers[0], "/api/health/checks/node-is-quorum-critical");
    assert.equal(safeShutdown.response.status, 200);
    assert.deepEqual(safeShutdown.body, { status: "ok" });

    await servers[1].close();
    await waitForAsyncCondition(async () => {
      const nodes = await requestNode(servers[0], "/api/nodes");
      return nodes.response.status === 200 && nodes.body[1]?.running === false;
    }, 20_000);
    const criticalShutdown = await requestNode(servers[0], "/api/health/checks/node-is-quorum-critical");
    assert.equal(criticalShutdown.response.status, 503);
    assert.deepEqual(criticalShutdown.body.queues, [{
      readable_name: "/quorum-safe-shutdown",
      name: "quorum-safe-shutdown",
      virtual_host: "/",
      type: "rabbit_quorum_queue",
    }]);
  } finally {
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("replicates management users, permissions, and policies across cluster nodes", { timeout: 60_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-cluster-auth-management-"));
  const peerPorts = await allocatePorts(2);
  const members = ["node-a", "node-b"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: peerPorts[index],
  }));
  const servers = members.map((member) => createRabbitMqServer({
    host: "127.0.0.1",
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    management: { host: "127.0.0.1", port: 0 },
    cluster: {
      nodeId: member.id,
      members,
      secret,
      tls,
    },
  }));
  const requestNode = async (server, path, { method = "GET", jsonBody, username = "guest", password = "guest" } = {}) => {
    const address = server.managementAddress();
    assert.ok(address && typeof address === "object");
    const response = await fetch(`http://127.0.0.1:${address.port}${path}`, {
      method,
      headers: {
        authorization: `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}`,
        ...(jsonBody === undefined ? {} : { "content-type": "application/json" }),
      },
      ...(jsonBody === undefined ? {} : { body: JSON.stringify(jsonBody) }),
    });
    const text = await response.text();
    return { response, body: text.length === 0 ? undefined : JSON.parse(text) };
  };
  try {
    await Promise.all(servers.map((server) => server.listen()));
    const created = await requestNode(servers[0], "/api/users/clustered-user", {
      method: "PUT",
      jsonBody: { password: "clustered-secret", tags: ["management"] },
    });
    assert.equal(created.response.status, 201);

    let replicatedUser;
    for (let attempt = 0; attempt < 80; attempt += 1) {
      replicatedUser = await requestNode(servers[1], "/api/users/clustered-user");
      if (replicatedUser.response.status === 200) break;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    assert.equal(replicatedUser.response.status, 200);
    const authenticatedOnPeer = await requestNode(servers[1], "/api/whoami", {
      username: "clustered-user",
      password: "clustered-secret",
    });
    assert.deepEqual(authenticatedOnPeer.body, { name: "clustered-user", tags: ["management"] });

    const permission = await requestNode(servers[0], "/api/permissions/%2F/clustered-user", {
      method: "PUT",
      jsonBody: { configure: ".*", write: ".*", read: ".*" },
    });
    assert.equal(permission.response.status, 201);
    let replicatedPermission;
    for (let attempt = 0; attempt < 80; attempt += 1) {
      replicatedPermission = await requestNode(servers[1], "/api/permissions/%2F/clustered-user");
      if (replicatedPermission.response.status === 200) break;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    assert.equal(replicatedPermission.response.status, 200);
    assert.equal(replicatedPermission.body.configure, ".*");

    const topicPermission = await requestNode(servers[0], "/api/topic-permissions/%2F/clustered-user", {
      method: "PUT",
      jsonBody: { exchange: "amq.topic", write: "^cluster\\.", read: "^cluster\\." },
    });
    assert.equal(topicPermission.response.status, 201);
    let replicatedTopicPermission;
    for (let attempt = 0; attempt < 80; attempt += 1) {
      replicatedTopicPermission = await requestNode(servers[1], "/api/topic-permissions/%2F/clustered-user");
      if (replicatedTopicPermission.response.status === 200) break;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    assert.equal(replicatedTopicPermission.response.status, 200);
    assert.deepEqual(replicatedTopicPermission.body, [{
      user: "clustered-user",
      vhost: "/",
      exchange: "amq.topic",
      write: "^cluster\\.",
      read: "^cluster\\.",
    }]);

    const existingClusterQueueOptions = {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-quorum-initial-group-size", { type: "long", value: 1n }],
        ["x-max-length", { type: "long", value: 20n }],
      ],
    };
    const existingClusterQueue = await servers[0].broker.declareQueue(
      "cluster-runtime.live",
      existingClusterQueueOptions,
      "cluster-runtime-policy-test",
      false,
    );
    const liveLimitPolicy = await requestNode(servers[0], "/api/operator-policies/%2F/cluster-live-limit", {
      method: "PUT",
      jsonBody: {
        pattern: "^cluster-runtime\\.",
        definition: { "max-length": 10 },
        priority: 5,
        "apply-to": "quorum_queues",
      },
    });
    assert.equal(liveLimitPolicy.response.status, 201);
    const peerClusterQueue = await servers[1].broker.declareQueue(
      "cluster-runtime.live",
      existingClusterQueueOptions,
      "cluster-runtime-peer-test",
      false,
    );
    await waitForCondition(() => peerClusterQueue.maxLength === 10n);
    assert.equal(existingClusterQueue.maxLength, 10n);
    assert.equal(peerClusterQueue.maxLength, 10n);
    const removedLiveLimitPolicy = await requestNode(servers[0], "/api/operator-policies/%2F/cluster-live-limit", {
      method: "DELETE",
    });
    assert.equal(removedLiveLimitPolicy.response.status, 204);
    await waitForCondition(() => peerClusterQueue.maxLength === 20n);
    assert.equal(existingClusterQueue.maxLength, 20n);
    assert.equal(peerClusterQueue.maxLength, 20n);

    const createdPolicy = await requestNode(servers[0], "/api/operator-policies/%2F/cluster-placement", {
      method: "PUT",
      jsonBody: {
        pattern: "^cluster-policy\\.",
        definition: { "member-placement-tag": "zone", "target-group-size": 2 },
        priority: 5,
        "apply-to": "quorum_queues",
      },
    });
    assert.equal(createdPolicy.response.status, 201);
    let replicatedPolicy;
    for (let attempt = 0; attempt < 80; attempt += 1) {
      replicatedPolicy = await requestNode(servers[1], "/api/operator-policies/%2F/cluster-placement");
      if (replicatedPolicy.response.status === 200) break;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    assert.equal(replicatedPolicy.response.status, 200);
    assert.deepEqual(replicatedPolicy.body.definition, { "member-placement-tag": "zone", "target-group-size": 2 });
    const policyPlacedQueue = await servers[1].broker.declareQueue("cluster-policy.queue", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-quorum-initial-group-size", { type: "long", value: 1n }],
      ],
    }, "policy-placement-client", false);
    const placementTag = policyPlacedQueue.options.arguments.find(([key]) => key === "x-member-placement-tag")?.[1].value;
    assert.equal(Buffer.isBuffer(placementTag) ? placementTag.toString("utf8") : placementTag, "zone");
    assert.equal(policyPlacedQueue.quorumMemberIds?.length, 2);

    const configuredLimit = await requestNode(servers[0], "/api/user-limits/clustered-user/max-connections", {
      method: "PUT",
      jsonBody: { value: 1 },
    });
    assert.equal(configuredLimit.response.status, 204);
    let replicatedLimits;
    for (let attempt = 0; attempt < 80; attempt += 1) {
      replicatedLimits = await requestNode(servers[1], "/api/user-limits/clustered-user");
      if (replicatedLimits.response.status === 200 && replicatedLimits.body.length === 1) break;
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    assert.deepEqual(replicatedLimits.body, [{
      user: "clustered-user",
      value: { "max-connections": 1 },
    }]);

    const clusteredConnection = await amqplib.connect({
      hostname: "127.0.0.1",
      port: servers[0].address().port,
      username: "clustered-user",
      password: "clustered-secret",
      heartbeat: 0,
    });
    clusteredConnection.on("error", () => undefined);
    await assert.rejects(amqplib.connect({
      hostname: "127.0.0.1",
      port: servers[1].address().port,
      username: "clustered-user",
      password: "clustered-secret",
      heartbeat: 0,
    }));
    await clusteredConnection.close();

    let connectionAfterRelease;
    for (let attempt = 0; attempt < 40; attempt += 1) {
      try {
        connectionAfterRelease = await amqplib.connect({
          hostname: "127.0.0.1",
          port: servers[1].address().port,
          username: "clustered-user",
          password: "clustered-secret",
          heartbeat: 0,
        });
        break;
      } catch {
        await new Promise((resolve) => setTimeout(resolve, 25));
      }
    }
    assert.ok(connectionAfterRelease);
    connectionAfterRelease.on("error", () => undefined);
    assert.equal((await requestNode(servers[0], "/api/user-limits/clustered-user/max-connections", {
      method: "PUT",
      jsonBody: { value: -1 },
    })).response.status, 204);
    assert.equal((await requestNode(servers[0], "/api/user-limits/clustered-user/max-channels", {
      method: "PUT",
      jsonBody: { value: 1 },
    })).response.status, 204);
    const activeChannel = await connectionAfterRelease.createChannel();
    activeChannel.on("error", () => undefined);
    const channelLimitConnection = await amqplib.connect({
      hostname: "127.0.0.1",
      port: servers[0].address().port,
      username: "clustered-user",
      password: "clustered-secret",
      heartbeat: 0,
    });
    channelLimitConnection.on("error", () => undefined);
    await assert.rejects(channelLimitConnection.createChannel());
    await channelLimitConnection.close().catch(() => undefined);
    await activeChannel.close();
    const channelAfterRelease = await connectionAfterRelease.createChannel();
    channelAfterRelease.on("error", () => undefined);
    await channelAfterRelease.close();
    await connectionAfterRelease.close();
  } finally {
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("replicates virtual host creation, deletion, and recreation across cluster nodes", { timeout: 60_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-cluster-vhost-lifecycle-"));
  const peerPorts = await allocatePorts(2);
  const errors = [];
  const members = ["node-a", "node-b"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: peerPorts[index],
  }));
  const servers = members.map((member) => createRabbitMqServer({
    host: "127.0.0.1",
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    management: { host: "127.0.0.1", port: 0 },
    cluster: { nodeId: member.id, members, secret, tls },
    onError: (error) => errors.push(error),
  }));
  const requestNode = async (server, path, method = "GET", jsonBody) => {
    const address = server.managementAddress();
    assert.ok(address && typeof address === "object");
    const response = await fetch(`http://127.0.0.1:${address.port}${path}`, {
      method,
      headers: {
        authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}`,
        ...(jsonBody === undefined ? {} : { "content-type": "application/json" }),
      },
      ...(jsonBody === undefined ? {} : { body: JSON.stringify(jsonBody) }),
    });
    return { response, body: await response.text() };
  };
  const raftDatabaseCount = (memberId) => readdirSync(join(dataDirectory, memberId, "raft"))
    .filter((file) => file.endsWith(".sqlite")).length;
  try {
    await Promise.all(servers.map((server) => server.listen()));
    const create = await requestNode(servers[0], "/api/vhosts/cluster-tenant", "PUT", {
      description: "Cluster tenant",
      default_queue_type: "classic",
    });
    assert.equal(create.response.status, 201, [create.body, ...errors.map((error) => error.message)].join("\n"));
    await waitForCondition(() => {
      try {
        return servers[1].getBroker("cluster-tenant").defaultQueueType === "classic";
      } catch {
        return false;
      }
    }, 10_000);
    await waitForAsyncCondition(async () => {
      const peerVirtualHosts = await requestNode(servers[1], "/api/vhosts");
      return JSON.parse(peerVirtualHosts.body).some((virtualHost) => virtualHost.name === "cluster-tenant");
    }, 10_000);

    const enableTracing = await requestNode(servers[0], "/api/vhosts/cluster-tenant", "PUT", {
      tracing: true,
    });
    assert.equal(enableTracing.response.status, 204);
    const primaryTracing = await requestNode(servers[0], "/api/vhosts/cluster-tenant");
    const peerTracing = await requestNode(servers[1], "/api/vhosts/cluster-tenant");
    assert.equal(JSON.parse(primaryTracing.body).tracing, true);
    assert.equal(JSON.parse(peerTracing.body).tracing, false);

    await servers[1].getBroker("cluster-tenant").declareQueue("retired-cluster-queue", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "cluster-vhost-test", false);

    const remove = await requestNode(servers[0], "/api/vhosts/cluster-tenant", "DELETE");
    assert.equal(remove.response.status, 204);
    await waitForCondition(() => {
      try {
        servers[1].getBroker("cluster-tenant");
        return false;
      } catch {
        return true;
      }
    }, 10_000);
    assert.deepEqual(members.map(({ id }) => raftDatabaseCount(id)), [4, 4]);

    const recreate = await requestNode(servers[0], "/api/vhosts/cluster-tenant", "PUT", {
      description: "Cluster tenant",
    });
    assert.equal(recreate.response.status, 201);
    await waitForCondition(() => {
      try {
        return servers[1].getBroker("cluster-tenant").defaultQueueType === "classic";
      } catch {
        return false;
      }
    }, 10_000);
    await waitForAsyncCondition(async () => {
      const peerVirtualHosts = await requestNode(servers[1], "/api/vhosts");
      return JSON.parse(peerVirtualHosts.body).some((virtualHost) => virtualHost.name === "cluster-tenant");
    }, 10_000);
    await waitForCondition(() => members.every(({ id }) => raftDatabaseCount(id) === 5), 10_000);
    assert.deepEqual(members.map(({ id }) => raftDatabaseCount(id)), [5, 5]);
    assert.equal((await servers[1].getBroker("cluster-tenant").listQueues()).length, 0);
    assert.equal(JSON.parse((await requestNode(servers[0], "/api/vhosts/cluster-tenant")).body).tracing, false);
    assert.equal(JSON.parse((await requestNode(servers[1], "/api/vhosts/cluster-tenant")).body).tracing, false);
  } finally {
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("counts open cluster sessions when a user limit is enabled", { timeout: 60_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-cluster-user-limit-transition-"));
  const peerPorts = await allocatePorts(2);
  const members = ["node-a", "node-b"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: peerPorts[index],
  }));
  const servers = members.map((member) => createRabbitMqServer({
    host: "127.0.0.1",
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    management: { host: "127.0.0.1", port: 0 },
    cluster: { nodeId: member.id, members, secret, tls },
  }));
  const connections = [];
  const channels = [];
  const requestNode = async (server, path, { method = "GET", jsonBody } = {}) => {
    const address = server.managementAddress();
    assert.ok(address && typeof address === "object");
    const response = await fetch(`http://127.0.0.1:${address.port}${path}`, {
      method,
      headers: {
        authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}`,
        ...(jsonBody === undefined ? {} : { "content-type": "application/json" }),
      },
      ...(jsonBody === undefined ? {} : { body: JSON.stringify(jsonBody) }),
    });
    return { response, body: await response.text() };
  };
  const connect = async (server, username) => {
    const connection = await amqplib.connect({
      hostname: "127.0.0.1",
      port: server.address().port,
      username,
      password: "secret",
      heartbeat: 0,
    });
    connection.on("error", () => undefined);
    connections.push(connection);
    return connection;
  };
  try {
    await Promise.all(servers.map((server) => server.listen()));
    for (const username of ["live-connection-user", "live-channel-user"]) {
      const created = await requestNode(servers[0], `/api/users/${username}`, {
        method: "PUT",
        jsonBody: { password: "secret", tags: [] },
      });
      assert.equal(created.response.status, 201);
    }

    const existingConnection = await connect(servers[1], "live-connection-user");
    const updatedUser = await requestNode(servers[0], "/api/users/live-connection-user", {
      method: "PUT",
      jsonBody: { password: "secret", tags: [], limits: { "max-connections": 1 } },
    });
    assert.equal(updatedUser.response.status, 204);
    await assert.rejects(connect(servers[0], "live-connection-user"));
    await existingConnection.close();
    const connectionAfterRelease = await connect(servers[0], "live-connection-user");
    await connectionAfterRelease.close();

    const channelConnection = await connect(servers[1], "live-channel-user");
    const existingChannel = await channelConnection.createChannel();
    existingChannel.on("error", () => undefined);
    channels.push(existingChannel);
    const updatedChannelLimit = await requestNode(
      servers[0],
      "/api/user-limits/live-channel-user/max-channels",
      { method: "PUT", jsonBody: { value: 1 } },
    );
    assert.equal(updatedChannelLimit.response.status, 204);
    const rejectedChannelConnection = await connect(servers[0], "live-channel-user");
    await assert.rejects(rejectedChannelConnection.createChannel());
    await rejectedChannelConnection.close().catch(() => undefined);
    await existingChannel.close();
    const channelAfterReleaseConnection = await connect(servers[0], "live-channel-user");
    const channelAfterRelease = await channelAfterReleaseConnection.createChannel();
    channelAfterRelease.on("error", () => undefined);
    channels.push(channelAfterRelease);
    await channelAfterRelease.close();
  } finally {
    await Promise.all(channels.map((channel) => channel.close().catch(() => undefined)));
    await Promise.all(connections.map((connection) => connection.close().catch(() => undefined)));
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("applies virtual-host connection limits to existing connections across nodes", { timeout: 60_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-cluster-vhost-limit-transition-"));
  const peerPorts = await allocatePorts(2);
  const members = ["node-a", "node-b"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: peerPorts[index],
  }));
  const servers = members.map((member) => createRabbitMqServer({
    host: "127.0.0.1",
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    management: { host: "127.0.0.1", port: 0 },
    cluster: { nodeId: member.id, members, secret, tls },
  }));
  const connections = [];
  const connect = async (server) => {
    const connection = await amqplib.connect({
      hostname: "127.0.0.1",
      port: server.address().port,
      username: "guest",
      password: "guest",
      heartbeat: 0,
    });
    connection.on("error", () => undefined);
    connections.push(connection);
    return connection;
  };
  try {
    await Promise.all(servers.map((server) => server.listen()));
    const existingConnections = await Promise.all([connect(servers[0]), connect(servers[1])]);
    const managementAddress = servers[0].managementAddress();
    assert.ok(managementAddress && typeof managementAddress === "object");
    const limit = await fetch(`http://127.0.0.1:${managementAddress.port}/api/parameters/vhost-limits/%2F/limits`, {
      method: "PUT",
      headers: {
        authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}`,
        "content-type": "application/json",
      },
      body: JSON.stringify({ value: { "max-connections": 2 } }),
    });
    assert.equal(limit.status, 201);
    await assert.rejects(connect(servers[1]));

    await existingConnections[0].close();
    const connectionAfterRelease = await connect(servers[0]);
    await connectionAfterRelease.close();
  } finally {
    await Promise.all(connections.map((connection) => connection.close().catch(() => undefined)));
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("aggregates active Stream management records from clustered nodes", { timeout: 30_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-cluster-stream-management-"));
  const peerPorts = await allocatePorts(2);
  const members = ["node-a", "node-b"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: peerPorts[index],
  }));
  const servers = members.map((member) => createRabbitMqServer({
    port: 0,
    stream: { port: 0, heartbeat: 0 },
    management: { host: "127.0.0.1", port: 0 },
    dataDirectory: join(dataDirectory, member.id),
    cluster: { nodeId: member.id, members, secret, tls },
    onError: (error) => assert.fail(error.message),
  }));
  let streamSocket;
  const additionalStreamSockets = [];
  try {
    await Promise.all(servers.map((server) => server.listen()));
    const connection = await connectAndOpenStream(servers[1]);
    streamSocket = connection.socket;
    for (let index = 0; index < 32; index += 1) {
      additionalStreamSockets.push((await connectAndOpenStream(servers[1])).socket);
    }
    sendStreamFrame(streamSocket, 0x000d, streamRequestPayload(5, (writer) => writer
      .writeString("cluster-management-stream")
      .writeArray([], () => undefined)));
    let frame = await connection.readFrame();
    assert.equal(frame.key, 0x800d);
    sendStreamFrame(streamSocket, 0x0001, streamRequestPayload(6, (writer) => writer
      .writeUint8(4)
      .writeString("cluster-publisher")
      .writeString("cluster-management-stream")));
    frame = await connection.readFrame();
    assert.equal(frame.key, 0x8001);

    const managementAddress = servers[0].managementAddress();
    assert.ok(managementAddress && typeof managementAddress === "object");
    const response = await fetch(`http://127.0.0.1:${managementAddress.port}/api/stream/connections`, {
      headers: { authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}` },
    });
    assert.equal(response.status, 200);
    const connections = await response.json();
    assert.equal(connections.length, 33);
    assert.ok(connections.every((entry) => entry.node === "node-b"));
    assert.equal(connections.reduce((count, entry) => count + entry.publishers, 0), 1);

    const publisherResponse = await fetch(
      `http://127.0.0.1:${managementAddress.port}/api/stream/publishers/%2F/cluster-management-stream`,
      { headers: { authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}` } },
    );
    assert.equal(publisherResponse.status, 200);
    const publishers = await publisherResponse.json();
    assert.equal(publishers.length, 1);
    assert.equal(publishers[0].publisher_id, 4);
    assert.equal(publishers[0].connection_details.node, "node-b");
    const publisherConnectionName = publishers[0].connection_details.name;
    assert.equal(connections.find((entry) => entry.name === publisherConnectionName)?.publishers, 1);

    const closeResponse = await fetch(
      `http://127.0.0.1:${managementAddress.port}/api/stream/connections/%2F/${encodeURIComponent(publisherConnectionName)}`,
      {
        method: "DELETE",
        headers: { authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}` },
      },
    );
    assert.equal(closeResponse.status, 204);
    if (!streamSocket.destroyed) await new Promise((resolve) => streamSocket.once("close", resolve));
    assert.equal(streamSocket.destroyed, true);

    const remainingResponse = await fetch(`http://127.0.0.1:${managementAddress.port}/api/stream/connections`, {
      headers: { authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}` },
    });
    assert.equal(remainingResponse.status, 200);
    const remainingConnections = await remainingResponse.json();
    assert.equal(remainingConnections.length, 32);
    assert.equal(remainingConnections.some((entry) => entry.name === publisherConnectionName), false);
  } finally {
    streamSocket?.destroy();
    for (const socket of additionalStreamSockets) socket.destroy();
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("requires durable storage when cluster mode is configured", () => {
  const member = { id: "solo", host: "127.0.0.1", port: 1 };
  assert.throws(() => createRabbitMqServer({
    cluster: {
      nodeId: member.id,
      members: [member],
      secret,
      tls,
    },
  }), /dataDirectory is required when cluster is configured/);
});

test("replicates durable exchange and stream bindings across broker nodes", { timeout: 60_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-server-cluster-topology-"));
  const peerPorts = await allocatePorts(2);
  const streamPorts = await allocatePorts(2);
  const streamTlsPorts = await allocatePorts(2);
  const members = ["node-a", "node-b"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: peerPorts[index],
    streamPort: streamPorts[index],
    ...(index === 0 ? { streamHost: "stream-node-a" } : {}),
    streamTlsHost: "localhost",
    streamTlsPort: streamTlsPorts[index],
  }));
  const servers = members.map((member) => createRabbitMqServer({
    port: 0,
    stream: {
      port: member.streamPort,
      heartbeat: 0,
      tls: { port: member.streamTlsPort, options: { key: privateKey, cert: certificate } },
    },
    dataDirectory: join(dataDirectory, member.id),
    cluster: { nodeId: member.id, members, secret, tls },
  }));
  let streamSocket;
  try {
    await Promise.all(servers.map((server) => server.listen()));
    await servers[0].broker.declareExchange("clustered-super-stream", {
      type: "direct",
      durable: true,
      autoDelete: false,
      internal: false,
      arguments: [["x-super-stream", { type: "bool", value: true }]],
    }, false);
    await servers[0].broker.declareQueue("clustered-super-stream-0", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "stream" }],
        ["x-initial-cluster-size", { type: "long", value: 2n }],
      ],
    }, "clustered-super-stream-test", false);
    await servers[0].broker.bindQueue(
      "clustered-super-stream-0",
      "clustered-super-stream",
      "partition-key",
      [["x-stream-partition-order", { type: "long", value: 0n }]],
      "clustered-super-stream-test",
    );

    assert.deepEqual(await servers[1].broker.streamPartitionsForExchange("clustered-super-stream"), [
      "clustered-super-stream-0",
    ]);
    assert.deepEqual(await servers[1].broker.routeStreamPartitions("clustered-super-stream", "partition-key"), [
      "clustered-super-stream-0",
    ]);
    const streamConnection = await connectAndOpenStream(servers[1]);
    streamSocket = streamConnection.socket;
    sendStreamFrame(streamSocket, 0x000f, streamRequestPayload(5, (writer) => writer.writeArray(
      ["clustered-super-stream-0"],
      (values, stream) => values.writeString(stream),
    )));
    const metadataFrame = await streamConnection.readFrame();
    assert.equal(metadataFrame.key, 0x800f);
    const metadataReader = new RabbitMqStreamReader(metadataFrame.payload);
    assert.equal(metadataReader.readUint32(), 5);
    const tcpEndpointOrder = members.map((member) => ({
      id: member.id,
      host: member.streamHost ?? member.host,
      port: member.streamPort,
    })).sort((left, right) => left.host === right.host
      ? left.port - right.port
      : left.host < right.host ? -1 : 1);
    assert.deepEqual(metadataReader.readArray((values) => ({
      reference: values.readUint16(),
      host: values.readString(),
      port: values.readUint32(),
    })), tcpEndpointOrder.map((member, reference) => ({ reference, host: member.host, port: member.port })));
    const queue = servers[1].broker.getQueue("clustered-super-stream-0", "stream-metadata-test");
    const tcpNodeReference = new Map(tcpEndpointOrder.map((member, reference) => [member.id, reference]));
    assert.deepEqual(metadataReader.readArray((values) => ({
      name: values.readString(),
      code: values.readUint16(),
      leader: values.readUint16(),
      replicas: values.readArray((replicas) => replicas.readUint16()),
    })), [{
      name: "clustered-super-stream-0",
      code: 1,
      leader: tcpNodeReference.get(queue.streamLeaderId),
      replicas: queue.streamMemberIds
        .filter((memberId) => memberId !== queue.streamLeaderId)
        .map((memberId) => tcpNodeReference.get(memberId)),
    }]);
    metadataReader.expectEnd();
    streamSocket.destroy();
    streamSocket = undefined;

    const secureStreamConnection = await connectAndOpenStream(servers[1], true);
    streamSocket = secureStreamConnection.socket;
    sendStreamFrame(streamSocket, 0x000f, streamRequestPayload(6, (writer) => writer.writeArray(
      ["clustered-super-stream-0"],
      (values, stream) => values.writeString(stream),
    )));
    const secureMetadataFrame = await secureStreamConnection.readFrame();
    assert.equal(secureMetadataFrame.key, 0x800f);
    const secureMetadataReader = new RabbitMqStreamReader(secureMetadataFrame.payload);
    assert.equal(secureMetadataReader.readUint32(), 6);
    const tlsEndpointOrder = members.map((member) => ({
      id: member.id,
      host: member.streamTlsHost ?? member.streamHost ?? member.host,
      port: member.streamTlsPort,
    })).sort((left, right) => left.host === right.host
      ? left.port - right.port
      : left.host < right.host ? -1 : 1);
    const tlsNodeReference = new Map(tlsEndpointOrder.map((member, reference) => [member.id, reference]));
    assert.deepEqual(secureMetadataReader.readArray((values) => ({
      reference: values.readUint16(),
      host: values.readString(),
      port: values.readUint32(),
    })), tlsEndpointOrder.map((member, reference) => ({ reference, host: member.host, port: member.port })));
    assert.deepEqual(secureMetadataReader.readArray((values) => ({
      name: values.readString(),
      code: values.readUint16(),
      leader: values.readUint16(),
      replicas: values.readArray((replicas) => replicas.readUint16()),
    })), [{
      name: "clustered-super-stream-0",
      code: 1,
      leader: tlsNodeReference.get(queue.streamLeaderId),
      replicas: queue.streamMemberIds
        .filter((memberId) => memberId !== queue.streamLeaderId)
        .map((memberId) => tlsNodeReference.get(memberId)),
    }]);
    secureMetadataReader.expectEnd();

    await servers[1].broker.unbindQueue(
      "clustered-super-stream-0",
      "clustered-super-stream",
      "partition-key",
      [["x-stream-partition-order", { type: "long", value: 0n }]],
      "clustered-super-stream-test",
    );
    assert.deepEqual(await servers[0].broker.routeStreamPartitions("clustered-super-stream", "partition-key"), []);
    await servers[0].broker.bindQueue(
      "clustered-super-stream-0",
      "clustered-super-stream",
      "partition-key",
      [["x-stream-partition-order", { type: "long", value: 0n }]],
      "clustered-super-stream-test",
    );
    assert.deepEqual(await servers[1].broker.routeStreamPartitions("clustered-super-stream", "partition-key"), [
      "clustered-super-stream-0",
    ]);

    await servers[0].broker.declareExchange("clustered-super-stream-wrapper", {
      type: "direct",
      durable: true,
      autoDelete: false,
      internal: false,
      arguments: [],
    }, false);
    await servers[0].broker.bindExchange(
      "clustered-super-stream",
      "clustered-super-stream-wrapper",
      "partition-key",
      [],
    );
    assert.deepEqual(await servers[1].broker.routeStreamPartitions(
      "clustered-super-stream-wrapper",
      "partition-key",
    ), ["clustered-super-stream-0"]);
    await servers[1].broker.unbindExchange(
      "clustered-super-stream",
      "clustered-super-stream-wrapper",
      "partition-key",
      [],
    );
    assert.deepEqual(await servers[0].broker.routeStreamPartitions(
      "clustered-super-stream-wrapper",
      "partition-key",
    ), []);

    await servers[1].broker.deleteQueue("clustered-super-stream-0", "clustered-super-stream-test", false, false);
    assert.deepEqual(await servers[0].broker.streamPartitionsForExchange("clustered-super-stream"), []);
    await servers[0].broker.deleteExchange("clustered-super-stream", false);
    await assert.rejects(
      servers[1].broker.streamPartitionsForExchange("clustered-super-stream"),
      /does not exist/,
    );
    assert.equal(servers[1].broker.hasExchange("clustered-super-stream"), false);
    await servers[0].broker.deleteExchange("clustered-super-stream-wrapper", false);
  } finally {
    streamSocket?.destroy();
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("replicates clustered quorum queue declarations and recovers them from Raft state", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-server-cluster-quorum-"));
  const [peerPort] = await allocatePorts(1);
  const member = { id: "solo", host: "127.0.0.1", port: peerPort };
  const createServerInstance = () => createRabbitMqServer({
      port: 0,
      dataDirectory,
      cluster: {
        nodeId: member.id,
        members: [member],
        secret,
        tls,
      },
    });
  let server = createServerInstance();
  try {
    await server.listen();
    const queue = await server.broker.declareQueue(
      "replicated-quorum",
      {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: [["x-queue-type", { type: "longstr", value: "quorum" }]],
      },
      "test-connection",
      false,
    );
    assert.equal(queue.quorumGroupId?.startsWith("rabbitmq-queue-"), true);
    assert.deepEqual(queue.quorumMemberIds, ["solo"]);
    await server.close();
    server = createServerInstance();
    await server.listen();
    const recovered = server.broker.getQueue("replicated-quorum", "test-connection");
    assert.equal(recovered.queueType, "quorum");
    assert.equal(recovered.quorumGroupId, queue.quorumGroupId);
    assert.deepEqual(recovered.quorumMemberIds, ["solo"]);
  } finally {
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("replicates clustered stream appends and recovers retained offsets", { timeout: 60_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-server-cluster-stream-"));
  const [peerPort] = await allocatePorts(1);
  const member = { id: "solo", host: "127.0.0.1", port: peerPort };
  const createServerInstance = () => createRabbitMqServer({
    port: 0,
    dataDirectory,
    cluster: {
      nodeId: member.id,
      members: [member],
      secret,
      tls,
    },
  });
  let server = createServerInstance();
  try {
    await server.listen();
    const queue = await server.broker.declareQueue(
      "replicated-stream",
      {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: [
          ["x-queue-type", { type: "longstr", value: "stream" }],
          ["x-stream-initial-offset", { type: "long", value: 12n }],
        ],
      },
      "test-connection",
      false,
    );
    assert.equal(queue.streamGroupId?.startsWith("rabbitmq-queue-"), true);
    assert.deepEqual(queue.streamMemberIds, ["solo"]);
    const publishResult = await server.broker.publish("", "replicated-stream", {
      id: "replicated-stream-message",
      body: Buffer.from("replicated stream message"),
      properties: {},
      exchange: "",
      routingKey: "replicated-stream",
      redelivered: false,
      deliveryAttempted: false,
    }, { reference: "cluster-producer", stream: "replicated-stream", publishingId: 28n });
    assert.equal(publishResult.deduplicated, false);
    assert.equal(queue.streamStateMachine?.firstOffset, 12n);
    assert.equal(queue.streamStateMachine?.nextOffset, 13n);
    assert.equal(await server.broker.queryStreamPublisherSequence("cluster-producer", "replicated-stream"), 28n);
    const duplicateResult = await server.broker.publish("", "replicated-stream", {
      id: "replicated-stream-duplicate",
      body: Buffer.from("replicated duplicate"),
      properties: {},
      exchange: "",
      routingKey: "replicated-stream",
      redelivered: false,
      deliveryAttempted: false,
    }, { reference: "cluster-producer", stream: "replicated-stream", publishingId: 28n });
    assert.equal(duplicateResult.deduplicated, true);
    assert.equal(queue.streamStateMachine?.nextOffset, 13n);

    await server.close();
    server = createServerInstance();
    await server.listen();
    const recovered = server.broker.getQueue("replicated-stream", "test-connection");
    assert.equal(recovered.queueType, "stream");
    assert.equal(recovered.streamGroupId, queue.streamGroupId);
    assert.equal(recovered.streamStateMachine?.firstOffset, 12n);
    assert.equal(recovered.streamStateMachine?.nextOffset, 13n);
    assert.equal(recovered.streamStateMachine?.readAtOrAfter(12n)?.message.id, "replicated-stream-message");
    assert.equal(await server.broker.queryStreamPublisherSequence("cluster-producer", "replicated-stream"), 28n);
    const recoveredDuplicate = await server.broker.publish("", "replicated-stream", {
      id: "recovered-stream-duplicate",
      body: Buffer.from("recovered duplicate"),
      properties: {},
      exchange: "",
      routingKey: "replicated-stream",
      redelivered: false,
      deliveryAttempted: false,
    }, { reference: "cluster-producer", stream: "replicated-stream", publishingId: 28n });
    assert.equal(recoveredDuplicate.deduplicated, true);
    assert.equal(recovered.streamStateMachine?.nextOffset, 13n);
  } finally {
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("applies client-local and balanced locators to quorum and stream leaders", { timeout: 120_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-server-cluster-leader-locator-"));
  const ports = await allocatePorts(3);
  const members = ["node-a", "node-b", "node-c"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: ports[index],
  }));
  const servers = members.map((member) => createRabbitMqServer({
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    queueLeaderLocator: member.id === "node-a" ? "balanced" : "client-local",
    virtualHosts: ["/", "tenant"],
    cluster: {
      nodeId: member.id,
      members,
      secret,
      tls,
    },
  }));
  const declareQueue = (server, name, queueType, locator, virtualHost = "/", groupSize = 3n) => server.getBroker(virtualHost).declareQueue(name, {
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: [
      ["x-queue-type", { type: "longstr", value: queueType }],
      [queueType === "stream" ? "x-initial-cluster-size" : "x-quorum-initial-group-size", {
        type: "long",
        value: groupSize,
      }],
      ...(locator === undefined ? [] : [["x-queue-leader-locator", { type: "longstr", value: locator }]]),
    ],
  }, "locator-test", false);

  try {
    await Promise.all(servers.map((server) => server.listen()));

    const tenantQueue = await declareQueue(servers[1], "locator-tenant-client-local", "quorum", undefined, "tenant", 1n);
    assert.equal(tenantQueue.quorumLeaderId, "node-b");
    await waitForRaftLeader(servers[1], tenantQueue.quorumGroupId, "node-b");

    const localQueue = await declareQueue(servers[0], "locator-client-local", "quorum", "client-local");
    assert.equal(localQueue.quorumLeaderId, "node-a");
    await waitForRaftLeader(servers[0], localQueue.quorumGroupId, "node-a");

    const balancedQueue = await declareQueue(servers[0], "locator-balanced-quorum", "quorum", undefined);
    assert.equal(balancedQueue.quorumLeaderId, "node-c");
    await waitForRaftLeader(servers[0], balancedQueue.quorumGroupId, "node-c");

    const balancedStream = await declareQueue(servers[0], "locator-balanced-stream", "stream", undefined);
    assert.equal(balancedStream.streamLeaderId, "node-a");
    await waitForRaftLeader(servers[0], balancedStream.streamGroupId, "node-a");
  } finally {
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("spreads quorum members across node tag groups with a queue override", { timeout: 120_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-server-cluster-member-placement-"));
  const ports = await allocatePorts(3);
  const members = [
    { id: "node-a", host: "127.0.0.1", port: ports[0], tags: { zone: "north", rack: "red", data: "disk-a" } },
    { id: "node-b", host: "127.0.0.1", port: ports[1], tags: { zone: "north", rack: "blue" } },
    { id: "node-c", host: "127.0.0.1", port: ports[2], tags: { zone: "south", rack: "blue" } },
  ];
  const servers = members.map((member) => createRabbitMqServer({
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    quorumMemberPlacementTag: "zone",
    cluster: { nodeId: member.id, members, secret, tls },
  }));
  const declareQueue = (name, placementTag) => servers[0].broker.declareQueue(name, {
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: [
      ["x-queue-type", { type: "longstr", value: "quorum" }],
      ["x-quorum-initial-group-size", { type: "long", value: 2n }],
      ...(placementTag === undefined
        ? []
        : [["x-member-placement-tag", { type: "longstr", value: placementTag }]]),
    ],
  }, "member-placement-test", false);

  try {
    await Promise.all(servers.map((server) => server.listen()));

    const zonePlaced = await declareQueue("member-placement-zone-default", undefined);
    assert.equal(zonePlaced.quorumMemberIds.length, 2);
    assert.equal(new Set(zonePlaced.quorumMemberIds.map((id) => members.find((member) => member.id === id).tags.zone)).size, 2);
    const northMember = zonePlaced.quorumMemberIds.find((id) => id !== "node-c");

    const zonePlacedAgain = await declareQueue("member-placement-zone-default-again", undefined);
    assert.equal(new Set(zonePlacedAgain.quorumMemberIds.map((id) => members.find((member) => member.id === id).tags.zone)).size, 2);
    assert.notEqual(zonePlacedAgain.quorumMemberIds.find((id) => id !== "node-c"), northMember);

    const rackOverride = await declareQueue("member-placement-rack-override", "rack");
    assert.equal(rackOverride.quorumMemberIds.length, 2);
    assert.equal(new Set(rackOverride.quorumMemberIds.map((id) => members.find((member) => member.id === id).tags.rack)).size, 2);

    const untaggedGroup = await declareQueue("member-placement-untagged-group", "data");
    assert.equal(untaggedGroup.quorumMemberIds.includes("node-a"), true);
    assert.equal(untaggedGroup.quorumMemberIds.some((id) => id === "node-b" || id === "node-c"), true);

    const missingTag = await declareQueue("member-placement-missing-tag", "region");
    assert.equal(missingTag.quorumMemberIds.includes("node-a"), true);
  } finally {
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("validates cluster member tag maps", () => {
  assert.throws(() => createRabbitMqServer({
    dataDirectory: "/unused/rabbitmq-cluster-member-tags",
    cluster: {
      nodeId: "node-a",
      members: [{
        id: "node-a",
        host: "127.0.0.1",
        port: 56_789,
        tags: { zone: 1 },
      }],
      secret,
      tls,
    },
  }), /cluster\.members\[\]\.tags must be a string-valued object/);
});

test("stops dispatching after an empty clustered quorum claim", { timeout: 30_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-server-cluster-empty-claim-"));
  const [peerPort] = await allocatePorts(1);
  const member = { id: "solo", host: "127.0.0.1", port: peerPort };
  const server = createRabbitMqServer({
    port: 0,
    dataDirectory,
    cluster: {
      nodeId: member.id,
      members: [member],
      secret,
      tls,
    },
  });
  try {
    await server.listen();
    const queue = await server.broker.declareQueue("empty-claim-quorum", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-quorum-initial-group-size", { type: "long", value: 1n }],
      ],
    }, "empty-claim-declarer", false);
    const consumer = {
      tag: "empty-claim-consumer",
      deliveryOwnerId: "empty-claim-owner",
      noAck: false,
      exclusive: false,
      priority: 0n,
      canReceive: () => true,
      isConnected: () => true,
      beginDelivery: () => undefined,
      deliver: async () => undefined,
      endDelivery: () => undefined,
      cancel: () => undefined,
    };
    await server.broker.addConsumer(queue.name, "empty-claim-connection", consumer);
    await server.broker.dispatchQueueAndWaitForIdle(queue.name);

    const group = server.clusterNode?.getGroup(queue.quorumGroupId);
    assert.ok(group);
    const settledStatus = await group.status();
    assert.ok(settledStatus);
    await new Promise((resolve) => setTimeout(resolve, 100));
    const laterStatus = await group.status();
    assert.equal(laterStatus?.lastLogIndex, settledStatus.lastLogIndex);
  } finally {
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("redispatches work that arrives while a clustered queue pump is active", { timeout: 30_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-server-cluster-pending-dispatch-"));
  const [peerPort] = await allocatePorts(1);
  const member = { id: "solo", host: "127.0.0.1", port: peerPort };
  const server = createRabbitMqServer({
    port: 0,
    dataDirectory,
    cluster: {
      nodeId: member.id,
      members: [member],
      secret,
      tls,
    },
  });
  let secondDelivery;
  let allowDelivery = true;
  const received = [];
  const consumer = {
    tag: "pending-dispatch-consumer",
    deliveryOwnerId: "pending-dispatch-owner",
    noAck: false,
    exclusive: false,
    priority: 0n,
    canReceive: () => allowDelivery,
    isConnected: () => true,
    beginDelivery: () => undefined,
    deliver: async (_queueName, message) => {
      received.push(message);
      if (received.length === 1) {
        await server.broker.publish("", "pending-dispatch-quorum", {
          id: "pending-dispatch-second",
          body: Buffer.from("second delivery"),
          properties: {},
          exchange: "",
          routingKey: "pending-dispatch-quorum",
          redelivered: false,
          deliveryAttempted: false,
        });
      } else if (received.length === 2) {
        secondDelivery = message;
      }
    },
    endDelivery: () => {
      if (received.length === 1) {
        allowDelivery = false;
        queueMicrotask(() => {
          allowDelivery = true;
        });
      }
    },
    cancel: () => undefined,
  };
  try {
    await server.listen();
    const queue = await server.broker.declareQueue("pending-dispatch-quorum", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-quorum-initial-group-size", { type: "long", value: 1n }],
      ],
    }, "pending-dispatch-declarer", false);
    await server.broker.addConsumer(queue.name, "pending-dispatch-connection", consumer);
    await server.broker.publish("", queue.name, {
      id: "pending-dispatch-first",
      body: Buffer.from("first delivery"),
      properties: {},
      exchange: "",
      routingKey: queue.name,
      redelivered: false,
      deliveryAttempted: false,
    });
    await waitForCondition(() => received.length === 1, 5_000);
    await waitForCondition(() => secondDelivery !== undefined, 5_000);
    assert.equal(received[0]?.id, "pending-dispatch-first");
    assert.equal(secondDelivery?.id, "pending-dispatch-second");
    await server.broker.acknowledge([
      { queueName: queue.name, message: received[0] },
      { queueName: queue.name, message: secondDelivery },
    ]);
  } finally {
    await server.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("keeps a quorum queue failover leader when a replica restarts", { timeout: 60_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-server-cluster-leader-recovery-"));
  const ports = await allocatePorts(3);
  const members = ["node-a", "node-b", "node-c"].map((id, index) => ({
    id,
    host: "127.0.0.1",
    port: ports[index],
  }));
  const createServerInstance = (member) => createRabbitMqServer({
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    cluster: {
      nodeId: member.id,
      members,
      secret,
      tls,
    },
  });
  const servers = members.map(createServerInstance);
  try {
    await Promise.all(servers.map((server) => server.listen()));
    const queue = await servers[0].broker.declareQueue("locator-failover-recovery", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-quorum-initial-group-size", { type: "long", value: 3n }],
      ],
    }, "locator-recovery-test", false);
    await waitForRaftLeader(servers[0], queue.quorumGroupId, "node-a");

    await servers[0].close();
    let failoverLeaderId;
    await waitForAsyncCondition(async () => {
      failoverLeaderId = await readRaftLeaderId(servers[1], queue.quorumGroupId);
      return failoverLeaderId !== undefined && failoverLeaderId !== "node-a";
    }, 15_000);

    servers[0] = createServerInstance(members[0]);
    await servers[0].listen();
    await waitForRaftLeader(servers[1], queue.quorumGroupId, failoverLeaderId);
    assert.equal(servers[0].broker.getQueue(queue.name, "observer").quorumGroupId, queue.quorumGroupId);
  } finally {
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("replicates quorum queue publishes, claims, settlements, and delayed retries across broker nodes", { timeout: 240_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-server-cluster-queue-"));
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
  try {
    await Promise.all(servers.map((server) => server.listen()));
    const queue = await servers[0].broker.declareQueue(
      "cross-node-quorum",
      {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: [
          ["x-queue-type", { type: "longstr", value: "quorum" }],
          ["x-quorum-initial-group-size", { type: "long", value: 2n }],
        ],
      },
      "declarer",
      false,
    );
    assert.equal(queue.quorumMemberIds?.length, 2);
    assert.ok(queue.quorumMemberIds?.includes(members[0].id));
    const nonMemberIndex = members.findIndex(({ id }) => !queue.quorumMemberIds?.includes(id));
    assert.notEqual(nonMemberIndex, -1);
    const nonMemberBroker = servers[nonMemberIndex].broker;
    const message = {
      id: "cluster-message",
      body: Buffer.from("replicated payload"),
      properties: { deliveryMode: 1 },
      exchange: "",
      routingKey: queue.name,
      redelivered: false,
      deliveryAttempted: false,
    };
    await nonMemberBroker.publish("", queue.name, message);
    await assert.rejects(
      nonMemberBroker.deleteQueue(queue.name, "deleter", false, true),
      (error) => error.replyCode === 406,
    );
    const taken = await nonMemberBroker.takeMessage(queue.name, "reader");
    assert.equal(taken.message?.id, message.id);
    assert.equal(taken.message?.body.toString(), message.body.toString());
    assert.equal(taken.messageCount, 0);
    await servers[0].broker.acknowledge([{ queueName: queue.name, message: taken.message }]);
    const finalStats = await nonMemberBroker.queueStats(queue.name, "observer");
    assert.equal(finalStats.messageCount, 0);

    const delayedQueue = await servers[0].broker.declareQueue("cross-node-delayed-retry", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-quorum-initial-group-size", { type: "long", value: 3n }],
        ["x-delivery-limit", { type: "long", value: -1n }],
        ["x-delayed-retry-type", { type: "longstr", value: "failed" }],
        ["x-delayed-retry-min", { type: "long", value: 60_000n }],
      ],
    }, "declarer", false);
    await nonMemberBroker.publish("", delayedQueue.name, {
      ...message,
      id: "cross-node-delayed-message",
      body: Buffer.from("delayed across replicas"),
      routingKey: delayedQueue.name,
    });
    const firstAttempt = await nonMemberBroker.takeMessage(delayedQueue.name, "delayed-reader");
    assert.equal(firstAttempt.message?.body.toString(), "delayed across replicas");
    await nonMemberBroker.requeue(delayedQueue.name, [firstAttempt.message], true);
    const parked = await nonMemberBroker.takeMessage(delayedQueue.name, "delayed-reader");
    assert.equal(parked.message, undefined);
    assert.equal(parked.messageCount, 1);
    await waitForCondition(() => servers.every((server) => (
      server.broker.getQueue(delayedQueue.name, "observer").delayedMessages.some((item) => (
        item.id === "cross-node-delayed-message" && item.quorumReadyAt !== undefined
      ))
    )), 5000);
    for (const server of servers) {
      const replicated = server.broker.getQueue(delayedQueue.name, "observer").delayedMessages;
      assert.equal(replicated[0]?.id, "cross-node-delayed-message");
      assert.ok(replicated[0]?.quorumReadyAt !== undefined);
    }
    assert.equal(await servers[2].broker.deleteQueue(delayedQueue.name, "deleter", true, false), 1);

    let resolveDelivery;
    const deliveryReceived = new Promise((resolve) => {
      resolveDelivery = resolve;
    });
    const consumer = {
      tag: "cross-node-consumer",
      deliveryOwnerId: "cross-node-consumer-owner",
      noAck: false,
      exclusive: false,
      priority: 0n,
      canReceive: () => true,
      isConnected: () => true,
      beginDelivery: () => undefined,
      deliver: async (_queueName, deliveredMessage) => resolveDelivery(deliveredMessage),
      endDelivery: () => undefined,
      cancel: () => undefined,
    };
    await nonMemberBroker.addConsumer(queue.name, "consumer-connection", consumer);
    const activeStats = await servers[0].broker.queueStats(queue.name, "observer");
    assert.equal(activeStats.consumerCount, 1);
    await assert.rejects(
      servers[0].broker.deleteQueue(queue.name, "deleter", true, false),
      (error) => error.replyCode === 406,
    );
    await nonMemberBroker.dispatchQueue(queue.name);
    await servers[0].broker.publish("", queue.name, {
      ...message,
      id: "cluster-consumer-message",
      body: Buffer.from("consumer delivery"),
    });
    const delivered = await Promise.race([
      deliveryReceived,
      new Promise((_, reject) => setTimeout(() => reject(new Error("Cluster consumer did not receive a message")), 5000)),
    ]);
    assert.equal(delivered.id, "cluster-consumer-message");
    await servers[1].broker.acknowledge([{ queueName: queue.name, message: delivered }]);
    await nonMemberBroker.removeConsumer(queue.name, consumer);
    const unusedStats = await servers[0].broker.queueStats(queue.name, "observer");
    assert.equal(unusedStats.consumerCount, 0);

    const sacQueue = await servers[0].broker.declareQueue("cross-node-sac-quorum", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-quorum-initial-group-size", { type: "long", value: 2n }],
        ["x-single-active-consumer", { type: "bool", value: true }],
      ],
    }, "sac-declarer", false);
    const lowDeliveries = [];
    const highDeliveries = [];
    const makeConsumer = (tag, deliveryOwnerId, priority, received) => ({
      tag,
      deliveryOwnerId,
      noAck: false,
      exclusive: false,
      priority,
      canReceive: () => true,
      isConnected: () => true,
      beginDelivery: () => undefined,
      deliver: async (_queueName, deliveredMessage) => received.push(deliveredMessage),
      endDelivery: () => undefined,
      cancel: () => undefined,
    });
    const lowConsumer = makeConsumer("cluster-low", "cluster-low-owner", 0n, lowDeliveries);
    const highConsumer = makeConsumer("cluster-high", "cluster-high-owner", 10n, highDeliveries);
    await servers[0].broker.addConsumer(sacQueue.name, "low-connection", lowConsumer);
    await servers[0].broker.publish("", sacQueue.name, {
      ...message,
      id: "cluster-sac-low-delivery",
      body: Buffer.from("low consumer delivery"),
      routingKey: sacQueue.name,
    });
    await waitForCondition(() => lowDeliveries.length === 1, 5000);

    await servers[1].broker.addConsumer(sacQueue.name, "high-connection", highConsumer);
    await servers[2].broker.publish("", sacQueue.name, {
      ...message,
      id: "cluster-sac-high-delivery",
      body: Buffer.from("high consumer delivery"),
      routingKey: sacQueue.name,
    });
    await new Promise((resolve) => setTimeout(resolve, 150));
    assert.equal(lowDeliveries.length, 1);
    assert.equal(highDeliveries.length, 0);
    await servers[2].broker.acknowledge([{ queueName: sacQueue.name, message: lowDeliveries[0] }]);
    await waitForCondition(() => highDeliveries.length === 1, 5000);
    assert.equal(highDeliveries[0].id, "cluster-sac-high-delivery");
    await servers[2].broker.acknowledge([{ queueName: sacQueue.name, message: highDeliveries[0] }]);
    await servers[1].broker.removeConsumer(sacQueue.name, highConsumer);
    await servers[0].broker.removeConsumer(sacQueue.name, lowConsumer);
    const restartLowDeliveries = [];
    const restartHighDeliveries = [];
    const restartLowConsumer = makeConsumer("restart-low", "restart-low-owner", 0n, restartLowDeliveries);
    const restartHighConsumer = makeConsumer("restart-high", "restart-high-owner", 10n, restartHighDeliveries);
    const basicGetRestartDeliveries = [];
    const basicGetRestartConsumer = makeConsumer(
      "basic-get-restart",
      "basic-get-restart-owner",
      0n,
      basicGetRestartDeliveries,
    );
    await servers[2].broker.publish("", queue.name, {
      ...message,
      id: "cluster-basic-get-restart-delivery",
      body: Buffer.from("basic get restart recovery"),
      routingKey: queue.name,
    });
    const basicGetRestartMessage = await servers[0].broker.takeMessage(queue.name, "basic-get-restart-owner");
    assert.equal(basicGetRestartMessage.message?.id, "cluster-basic-get-restart-delivery");
    await servers[1].broker.addConsumer(queue.name, "basic-get-restart-connection", basicGetRestartConsumer);
    await servers[0].broker.addConsumer(sacQueue.name, "restart-low-connection", restartLowConsumer);
    await servers[0].broker.publish("", sacQueue.name, {
      ...message,
      id: "cluster-sac-restart-delivery",
      body: Buffer.from("restart recovery delivery"),
      routingKey: sacQueue.name,
    });
    await waitForCondition(() => restartLowDeliveries.length === 1, 20_000);
    await servers[1].broker.addConsumer(sacQueue.name, "restart-high-connection", restartHighConsumer);
    await servers[0].broker.removeConsumer(sacQueue.name, restartLowConsumer);
    await servers[0].close();
    servers[0] = createRabbitMqServer({
      port: 0,
      dataDirectory: join(dataDirectory, members[0].id),
      cluster: {
        nodeId: members[0].id,
        members,
        secret,
        tls,
      },
    });
    await servers[0].listen();
    await waitForCondition(() => restartHighDeliveries.length === 1 && basicGetRestartDeliveries.length === 1, 30_000);
    assert.equal(restartHighDeliveries[0].id, "cluster-sac-restart-delivery");
    assert.equal(restartHighDeliveries[0].redelivered, true);
    assert.equal(basicGetRestartDeliveries[0].id, "cluster-basic-get-restart-delivery");
    assert.equal(basicGetRestartDeliveries[0].redelivered, true);
    await servers[2].broker.acknowledge([{ queueName: sacQueue.name, message: restartHighDeliveries[0] }]);
    await servers[2].broker.acknowledge([{ queueName: queue.name, message: basicGetRestartDeliveries[0] }]);
    await servers[1].broker.removeConsumer(sacQueue.name, restartHighConsumer);
    await servers[1].broker.removeConsumer(queue.name, basicGetRestartConsumer);
    assert.equal(await servers[0].broker.deleteQueue(sacQueue.name, "deleter", true, true), 0);
    assert.equal(await servers[0].broker.deleteQueue(queue.name, "deleter", true, true), 0);
    await waitForCondition(() => servers.every((server) => !server.broker.hasQueue(queue.name)), 5000);
    await waitForCondition(() => members.every(({ id }) =>
      readdirSync(join(dataDirectory, id, "raft")).filter((file) => file.endsWith(".sqlite")).length === 4), 5000);
    const remainingRaftFiles = members.map(({ id }) => [id, readdirSync(join(dataDirectory, id, "raft"))]);
    assert.equal(remainingRaftFiles.every(([, files]) => files.filter((file) => file.endsWith(".sqlite")).length === 4), true,
      JSON.stringify(remainingRaftFiles));

    const replacement = await servers[2].broker.declareQueue(
      queue.name,
      {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: [
          ["x-queue-type", { type: "longstr", value: "quorum" }],
          ["x-quorum-initial-group-size", { type: "long", value: 2n }],
        ],
      },
      "redeclaring",
      false,
    );
    assert.notEqual(replacement.quorumGroupId, queue.quorumGroupId);
    await servers[2].broker.publish("", replacement.name, {
      ...message,
      id: "replacement-generation-message",
      body: Buffer.from("fresh generation"),
    });
    const replacementMessage = await servers[0].broker.takeMessage(replacement.name, "replacement-reader");
    assert.equal(replacementMessage.message?.id, "replacement-generation-message");
    await servers[1].broker.acknowledge([{ queueName: replacement.name, message: replacementMessage.message }]);
    assert.equal(await servers[1].broker.deleteQueue(replacement.name, "deleter", true, true), 0);
  } finally {
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("serves limited quorum queues and streams to AMQP clients of any cluster node", { timeout: 90_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-server-cluster-clients-"));
  const ports = await allocatePorts(3);
  const members = ["node-a", "node-b", "node-c"].map((id, index) => ({ id, host: "127.0.0.1", port: ports[index] }));
  const servers = members.map((member) => createRabbitMqServer({
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    cluster: { nodeId: member.id, members, secret, tls },
    onError: () => undefined,
  }));
  const connections = [];
  try {
    await Promise.all(servers.map((server) => server.listen()));
    for (const server of servers) {
      connections.push(await amqplib.connect("amqp://guest:guest@127.0.0.1:" + server.address().port));
    }
    const [first, second, third] = await Promise.all(connections.map((connection) => connection.createConfirmChannel()));
    const consumeAll = async (channel, queue, count, options) => {
      const bodies = [];
      const { consumerTag } = await channel.consume(queue, (message) => {
        bodies.push(message.content.toString());
        channel.ack(message);
      }, options);
      await waitForCondition(() => bodies.length >= count, 20_000);
      await channel.cancel(consumerTag);
      return bodies;
    };

    // Two nodes publish to the full queue at once: the limit holds, and nothing disappears.
    await first.assertQueue("dropped", { durable: true, arguments: { "x-queue-type": "quorum" } });
    await first.assertQueue("limited", {
      durable: true,
      arguments: {
        "x-queue-type": "quorum",
        "x-max-length": 5,
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": "dropped",
      },
    });
    for (let index = 0; index < 30; index += 1) {
      first.sendToQueue("limited", Buffer.from("a" + index), { persistent: true });
      second.sendToQueue("limited", Buffer.from("b" + index), { persistent: true });
    }
    await Promise.all([first.waitForConfirms(), second.waitForConfirms()]);
    assert.equal((await third.checkQueue("limited")).messageCount, 5);
    const bodies = [
      ...await consumeAll(third, "limited", 5),
      ...await consumeAll(second, "dropped", 55),
    ];
    assert.equal(bodies.length, 60);
    assert.equal(new Set(bodies).size, 60);

    await first.assertQueue("rejecting", {
      durable: true,
      arguments: { "x-queue-type": "quorum", "x-max-length": 2, "x-overflow": "reject-publish" },
    });
    const confirmed = await Promise.all(Array.from({ length: 6 }, (_, index) => new Promise((resolve) => {
      second.sendToQueue("rejecting", Buffer.from(String(index)), { persistent: true }, (error) => resolve(error === null));
    })));
    assert.deepEqual(confirmed, [true, true, false, false, false, false]);

    // Consumers on every node read a replicated stream from its start.
    await first.assertQueue("events", { durable: true, arguments: { "x-queue-type": "stream" } });
    const expected = Array.from({ length: 20 }, (_, index) => "event " + index);
    for (const body of expected) first.sendToQueue("events", Buffer.from(body), { persistent: true });
    await first.waitForConfirms();
    for (const channel of [second, third]) {
      await channel.prefetch(10);
      assert.deepEqual(
        await consumeAll(channel, "events", expected.length, { arguments: { "x-stream-offset": "first" } }),
        expected,
      );
    }
  } finally {
    await Promise.allSettled(connections.map((connection) => connection.close()));
    await Promise.allSettled(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("lets a cluster node wait for a majority of the members", { timeout: 60_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-server-cluster-wait-"));
  const ports = await allocatePorts(3);
  const members = ["node-a", "node-b", "node-c"].map((id, index) => ({ id, host: "127.0.0.1", port: ports[index] }));
  const makeServer = (member, startTimeoutMs) => createRabbitMqServer({
    port: 0,
    dataDirectory: join(dataDirectory, member.id),
    cluster: { nodeId: member.id, members, secret, tls, ...(startTimeoutMs === undefined ? {} : { startTimeoutMs }) },
    onError: () => undefined,
  });
  let servers = [];
  try {
    const impatient = makeServer(members[0], 500);
    servers = [impatient];
    await assert.rejects(impatient.listen(), /majority of the cluster members is not available/);
    await impatient.close();

    servers = members.slice(0, 2).map((member) => makeServer(member));
    let listening = false;
    const waiting = servers[0].listen().then(() => { listening = true; });
    await new Promise((resolve) => setTimeout(resolve, 1_000));
    assert.equal(listening, false);
    await Promise.all([waiting, servers[1].listen()]);
  } finally {
    await Promise.allSettled(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("replicates pending quorum dead letters until a clustered target accepts them", { timeout: 120_000 }, async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-server-cluster-dead-letter-"));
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
  try {
    await Promise.all(servers.map((server) => server.listen()));
    const source = await servers[0].broker.declareQueue("cluster-dlx-source", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-dead-letter-exchange", { type: "longstr", value: "cluster-dlx" }],
        ["x-dead-letter-routing-key", { type: "longstr", value: "dead" }],
        ["x-dead-letter-strategy", { type: "longstr", value: "at-least-once" }],
        ["x-overflow", { type: "longstr", value: "reject-publish" }],
      ],
    }, "declarer", false);
    assert.equal(source.quorumMemberIds?.length, 3);
    await servers[2].broker.publish("", source.name, {
      id: "cluster-dead-letter-source-message",
      body: Buffer.from("replicated dead letter"),
      properties: { deliveryMode: 2 },
      exchange: "",
      routingKey: source.name,
      redelivered: false,
      deliveryAttempted: false,
    });
    const delivery = await servers[1].broker.takeMessage(source.name, "reader");
    assert.ok(delivery.message);
    await servers[1].broker.deadLetter([{ queueName: source.name, message: delivery.message }], "rejected");
    await waitForCondition(() => servers.every((server) => (
      server.broker.getQueue(source.name, "observer").pendingDeadLetters.length === 1
    )), 5000);

    await servers[0].broker.declareExchange("cluster-dlx", {
      type: "direct",
      durable: true,
      autoDelete: false,
      internal: false,
      arguments: [],
    }, false);
    await waitForCondition(() => servers.every((server) => server.broker.hasExchange("cluster-dlx")), 5000);
    const target = await servers[0].broker.declareQueue("cluster-dlx-target", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-queue-type", { type: "longstr", value: "quorum" }]],
    }, "declarer", false);
    await servers[0].broker.bindQueue(target.name, "cluster-dlx", "dead", [], "binder");
    await waitForCondition(() => servers.every((server) => (
      server.broker.getExchange("cluster-dlx").queueBindings.some((binding) => (
        binding.queueName === target.name && binding.routingKey === "dead"
      ))
    )), 5000);

    await waitForCondition(() => servers.every((server) => (
      server.broker.getQueue(source.name, "observer").pendingDeadLetters.length === 0
    )), 15_000);
    assert.deepEqual(servers.map((server) => (
      server.broker.getQueue(target.name, "observer").persistentMessages.length
    )), [1, 1, 1]);
    const targetMessage = await servers[2].broker.takeMessage(target.name, "reader");
    assert.equal(targetMessage.message?.body.toString(), "replicated dead letter");
    await servers[0].broker.acknowledge([{ queueName: target.name, message: targetMessage.message }]);
  } finally {
    await Promise.all(servers.map((server) => server.close()));
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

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

async function waitForCondition(predicate, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() >= deadline) {
      throw new Error("Condition was not reached within " + timeoutMs + " ms");
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

async function waitForRaftLeader(server, groupId, expectedLeaderId) {
  await waitForAsyncCondition(async () => {
    return await readRaftLeaderId(server, groupId) === expectedLeaderId;
  }, 15_000);
}

async function readRaftLeaderId(server, groupId) {
  const node = server.clusterNode;
  const group = node?.getGroup(groupId);
  const status = await group?.status();
  const leaderRaftId = status?.lead
    ?? (status?.role === "leader" ? node.raftIdForMember(node.nodeId) : undefined);
  return leaderRaftId == null ? undefined : node.memberForRaftId(leaderRaftId);
}

async function waitForAsyncCondition(predicate, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  while (!(await predicate())) {
    if (Date.now() >= deadline) {
      throw new Error("Condition was not reached within " + timeoutMs + " ms");
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

async function assertPortAvailable(port) {
  const server = createServer();
  server.listen(port, "127.0.0.1");
  await once(server, "listening");
  await new Promise((resolve, reject) => {
    server.close((error) => error === undefined ? resolve() : reject(error));
  });
}
