import assert from "node:assert/strict";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { get as httpsGet } from "node:https";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import amqp from "amqplib";
import { createRabbitMqServer } from "../dist/index.js";

const certificate = readFileSync(new URL("./fixtures/tls-server-cert.pem", import.meta.url));
const privateKey = readFileSync(new URL("./fixtures/tls-server-key.pem", import.meta.url));

async function withManagement(run, options = {}) {
  const server = createRabbitMqServer({
    port: 0,
    management: { host: "127.0.0.1", port: 0 },
    ...options,
  });
  await server.listen();
  try {
    await run(server);
  } finally {
    await server.close();
  }
}

function managementUrl(server, path) {
  const address = server.managementAddress();
  assert.ok(address && typeof address === "object");
  return `http://127.0.0.1:${address.port}${path}`;
}

async function request(server, path, { username, password, method = "GET", jsonBody, headers: extraHeaders } = {}) {
  const headers = { ...extraHeaders };
  if (username !== undefined) {
    headers.authorization = `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}`;
  }
  if (jsonBody !== undefined) headers["content-type"] = "application/json";
  const response = await fetch(managementUrl(server, path), {
    method,
    headers,
    ...(jsonBody === undefined ? {} : { body: JSON.stringify(jsonBody) }),
  });
  const text = await response.text();
  let body;
  try {
    body = text.length === 0 ? undefined : JSON.parse(text);
  } catch {
    body = text;
  }
  return { response, body };
}

function requestHttps(port, path, username = "guest", password = "guest") {
  return new Promise((resolve, reject) => {
    const request = httpsGet({
      host: "127.0.0.1",
      port,
      path,
      rejectUnauthorized: false,
      headers: { authorization: `Basic ${Buffer.from(`${username}:${password}`).toString("base64")}` },
    }, async (response) => {
      const chunks = [];
      for await (const chunk of response) chunks.push(chunk);
      resolve({ statusCode: response.statusCode, body: JSON.parse(Buffer.concat(chunks).toString("utf8")) });
    });
    request.once("error", reject);
  });
}

test("keeps management listeners opt-in and validates listener combinations", async () => {
  const server = createRabbitMqServer();
  assert.equal(server.managementAddress(), null);
  assert.equal(server.managementTlsAddress(), null);
  await server.close();

  assert.throws(() => createRabbitMqServer({ management: { port: false } }), /HTTP or HTTPS listener/);
  assert.throws(
    () => createRabbitMqServer({ management: { tls: { port: 0 } } }),
    /management\.tls\.options or tls\.options is required/,
  );
  assert.throws(() => createRabbitMqServer({ userTags: { operator: ["management", 1] } }), /string arrays/);
});

test("returns not found for Stream management routes without a Stream listener", async () => {
  await withManagement(async (server) => {
    const response = await request(server, "/api/stream/connections", {
      username: "guest",
      password: "guest",
    });
    assert.equal(response.response.status, 404);
    assert.equal(response.body.error, "not_found");
  });
});

test("restricts quorum replica routes and validates grow patterns", async () => {
  await withManagement(async (server) => {
    const path = "/api/queues/quorum/replicas/on/rabbit%40localhost/grow";
    const options = await request(server, path, {
      username: "guest",
      password: "guest",
      method: "OPTIONS",
    });
    assert.equal(options.response.status, 204);
    assert.equal(options.response.headers.get("allow"), "POST, OPTIONS");

    const denied = await request(server, path, {
      username: "manager",
      password: "management-secret",
      method: "POST",
      jsonBody: { vhost_pattern: ".*", queue_pattern: ".*", strategy: "all" },
    });
    assert.equal(denied.response.status, 403);

    const invalid = await request(server, path, {
      username: "guest",
      password: "guest",
      method: "POST",
      jsonBody: { vhost_pattern: "[", queue_pattern: ".*", strategy: "all" },
    });
    assert.equal(invalid.response.status, 400);
    assert.equal(invalid.body.error, "bad_request");
  }, {
    users: { guest: "guest", manager: "management-secret" },
    userTags: { manager: ["management"] },
  });
});

test("serves authenticated management reads and unauthenticated readiness checks", async () => {
  await withManagement(async (server) => {
    const version = await request(server, "/api/version");
    assert.equal(version.response.status, 200);
    assert.equal(version.body, "4.4.2");

    const amqpAddress = server.address();
    const ready = await request(server, "/api/health/checks/ready-to-serve-clients");
    assert.equal(ready.response.status, 200);
    assert.deepEqual(ready.body, { status: "ok" });
    const inService = await request(server, "/api/health/checks/is-in-service");
    assert.equal(inService.response.status, 200);
    assert.deepEqual(inService.body, { status: "ok" });
    const readyOptions = await request(server, "/api/health/checks/ready-to-serve-clients", { method: "OPTIONS" });
    assert.equal(readyOptions.response.status, 204);
    assert.equal(readyOptions.response.headers.get("allow"), "GET, OPTIONS");

    for (const unit of ["days", "weeks", "months", "years"]) {
      const certificateWindow = await request(server, `/api/health/checks/certificate-expiration/1/${unit}`, {
        username: "guest",
        password: "guest",
      });
      assert.equal(certificateWindow.response.status, 200);
      assert.deepEqual(certificateWindow.body, { status: "ok" });
    }

    const metadataInitializedAnonymous = await request(server, "/api/health/checks/metadata-store/initialized");
    assert.equal(metadataInitializedAnonymous.response.status, 401);
    const metadataInitialized = await request(server, "/api/health/checks/metadata-store/initialized", {
      username: "guest",
      password: "guest",
    });
    assert.equal(metadataInitialized.response.status, 200);
    assert.deepEqual(metadataInitialized.body, { status: "ok" });
    const metadataWithData = await request(server, "/api/health/checks/metadata-store/initialized/with-data", {
      username: "guest",
      password: "guest",
    });
    assert.equal(metadataWithData.response.status, 200);
    assert.deepEqual(metadataWithData.body, { status: "ok" });
    const metadataOptions = await request(server, "/api/health/checks/metadata-store/initialized", {
      method: "OPTIONS",
    });
    assert.equal(metadataOptions.response.status, 204);
    assert.equal(metadataOptions.response.headers.get("allow"), "GET, OPTIONS");

    const virtualHostsAnonymous = await request(server, "/api/health/checks/virtual-hosts");
    assert.equal(virtualHostsAnonymous.response.status, 401);
    const virtualHostsHealth = await request(server, "/api/health/checks/virtual-hosts", {
      username: "guest",
      password: "guest",
    });
    assert.equal(virtualHostsHealth.response.status, 200);
    assert.deepEqual(virtualHostsHealth.body, { status: "ok" });
    const virtualHostsOptions = await request(server, "/api/health/checks/virtual-hosts", { method: "OPTIONS" });
    assert.equal(virtualHostsOptions.response.status, 204);
    assert.equal(virtualHostsOptions.response.headers.get("allow"), "GET, OPTIONS");

    const clusterSize = await request(server, "/api/health/checks/reached-target-cluster-size");
    assert.equal(clusterSize.response.status, 200);
    assert.deepEqual(clusterSize.body, { status: "ok" });
    const clusterSizeOptions = await request(server, "/api/health/checks/reached-target-cluster-size", {
      method: "OPTIONS",
    });
    assert.equal(clusterSizeOptions.response.status, 204);
    assert.equal(clusterSizeOptions.response.headers.get("allow"), "GET, OPTIONS");

    const quorumCriticalAnonymous = await request(server, "/api/health/checks/node-is-quorum-critical");
    assert.equal(quorumCriticalAnonymous.response.status, 401);
    const quorumCritical = await request(server, "/api/health/checks/node-is-quorum-critical", {
      username: "guest",
      password: "guest",
    });
    assert.equal(quorumCritical.response.status, 200);
    assert.deepEqual(quorumCritical.body, { status: "ok", reason: "single node cluster" });
    const quorumCriticalOptions = await request(server, "/api/health/checks/node-is-quorum-critical", { method: "OPTIONS" });
    assert.equal(quorumCriticalOptions.response.status, 204);
    assert.equal(quorumCriticalOptions.response.headers.get("allow"), "GET, OPTIONS");

    const leaderlessAnonymous = await request(
      server,
      "/api/health/checks/quorum-queues-without-elected-leaders/all-vhosts/",
    );
    assert.equal(leaderlessAnonymous.response.status, 401);
    const leaderless = await request(
      server,
      "/api/health/checks/quorum-queues-without-elected-leaders/all-vhosts/",
      { username: "guest", password: "guest" },
    );
    assert.equal(leaderless.response.status, 200);
    assert.deepEqual(leaderless.body, { status: "ok" });
    const leaderlessOptions = await request(
      server,
      "/api/health/checks/quorum-queues-without-elected-leaders/all-vhosts/",
      { method: "OPTIONS" },
    );
    assert.equal(leaderlessOptions.response.status, 204);
    assert.equal(leaderlessOptions.response.headers.get("allow"), "GET, OPTIONS");

    const anonymousPortCheck = await request(server, `/api/health/checks/port-listener/${amqpAddress.port}`);
    assert.equal(anonymousPortCheck.response.status, 401);
    const listenerCheck = await request(server, `/api/health/checks/port-listener/${amqpAddress.port}`, {
      username: "guest",
      password: "guest",
    });
    assert.equal(listenerCheck.response.status, 200);
    assert.deepEqual(listenerCheck.body, { status: "ok", port: amqpAddress.port });
    const unavailablePort = await request(server, "/api/health/checks/port-listener/1", {
      username: "guest",
      password: "guest",
    });
    assert.equal(unavailablePort.response.status, 503);
    assert.deepEqual(unavailablePort.body, {
      status: "failed",
      reason: "No active listener",
      missing: 1,
      ports: [amqpAddress.port, server.managementAddress().port],
    });
    const invalidPort = await request(server, "/api/health/checks/port-listener/not-a-port", {
      username: "guest",
      password: "guest",
    });
    assert.equal(invalidPort.response.status, 400);
    assert.deepEqual(invalidPort.body, { error: "bad_request", reason: "Invalid port" });
    const anonymousProtocolCheck = await request(server, "/api/health/checks/protocol-listener/amqp");
    assert.equal(anonymousProtocolCheck.response.status, 401);
    const protocolCheck = await request(server, "/api/health/checks/protocol-listener/amqp", {
      username: "guest",
      password: "guest",
    });
    assert.equal(protocolCheck.response.status, 200);
    assert.deepEqual(protocolCheck.body, { status: "ok", protocols: ["amqp", "http"] });
    const protocolAliases = await request(server, "/api/health/checks/protocol-listener/amqp091,management", {
      username: "guest",
      password: "guest",
    });
    assert.equal(protocolAliases.response.status, 200);
    const unavailableProtocol = await request(server, "/api/health/checks/protocol-listener/amqp,amqps", {
      username: "guest",
      password: "guest",
    });
    assert.equal(unavailableProtocol.response.status, 503);
    assert.deepEqual(unavailableProtocol.body, {
      status: "failed",
      reason: "No active listener",
      missing: ["amqp/ssl"],
      protocols: ["amqp", "http"],
    });

    const anonymous = await request(server, "/api/whoami");
    assert.equal(anonymous.response.status, 401);
    assert.match(anonymous.response.headers.get("www-authenticate"), /Basic/);

    const invalid = await request(server, "/api/whoami", { username: "guest", password: "incorrect" });
    assert.equal(invalid.response.status, 401);

    const whoami = await request(server, "/api/whoami", { username: "guest", password: "guest" });
    assert.equal(whoami.response.status, 200);
    assert.deepEqual(whoami.body, { name: "guest", tags: ["administrator"] });
  });
});

test("reports authenticated local and cluster resource alarms", async () => {
  await withManagement(async (server) => {
    const expectedAlarm = { resource: "memory", node: "rabbit@localhost" };
    for (const path of ["alarms", "local-alarms"]) {
      const anonymous = await request(server, `/api/health/checks/${path}`);
      assert.equal(anonymous.response.status, 401);
      const authorized = await request(server, `/api/health/checks/${path}`, {
        username: "guest",
        password: "guest",
      });
      assert.equal(authorized.response.status, 503);
      assert.deepEqual(authorized.body, {
        status: "failed",
        reason: path === "alarms"
          ? "There are alarms in effect in the cluster"
          : "There are alarms in effect on the node",
        alarms: [expectedAlarm],
      });
    }
    const options = await request(server, "/api/health/checks/alarms", { method: "OPTIONS" });
    assert.equal(options.response.status, 204);
    assert.equal(options.response.headers.get("allow"), "GET, OPTIONS");
  }, { memoryHighWatermarkBytes: 0 });
});

test("normalizes AMQP TLS protocol aliases in listener health checks", async () => {
  await withManagement(async (server) => {
    const amqps = await request(server, "/api/health/checks/protocol-listener/amqps", {
      username: "guest",
      password: "guest",
    });
    assert.equal(amqps.response.status, 200);
    assert.ok(amqps.body.protocols.includes("amqp/ssl"));
    const tlsAlias = await request(server, "/api/health/checks/protocol-listener/amqp1.0,amqps", {
      username: "guest",
      password: "guest",
    });
    assert.equal(tlsAlias.response.status, 200);
    assert.deepEqual(tlsAlias.body.status, "ok");
  }, {
    tls: { options: { key: privateKey, cert: certificate } },
  });
});

test("reports when the initialized metadata store has no virtual hosts", async () => {
  await withManagement(async (server) => {
    const initialized = await request(server, "/api/health/checks/metadata-store/initialized", {
      username: "guest",
      password: "guest",
    });
    assert.equal(initialized.response.status, 200);
    const withData = await request(server, "/api/health/checks/metadata-store/initialized/with-data", {
      username: "guest",
      password: "guest",
    });
    assert.equal(withData.response.status, 503);
    assert.deepEqual(withData.body, {
      status: "failed",
      reason: "Metadata store has not yet been initialized: it reports to have no virtual hosts",
    });
  }, { virtualHosts: [] });
});

test("reports only unavailable virtual hosts visible to the authenticated user", async () => {
  await withManagement(async (server) => {
    const tenantBroker = server.brokers.get("tenant");
    assert.ok(tenantBroker);
    server.brokers.delete("tenant");
    try {
      const administrator = await request(server, "/api/health/checks/virtual-hosts", {
        username: "guest",
        password: "guest",
      });
      assert.equal(administrator.response.status, 503);
      assert.deepEqual(administrator.body, {
        status: "failed",
        reason: "Some virtual hosts are down",
        "virtual-hosts": ["tenant"],
      });
      const viewer = await request(server, "/api/health/checks/virtual-hosts", {
        username: "viewer",
        password: "viewer-secret",
      });
      assert.equal(viewer.response.status, 200);
      assert.deepEqual(viewer.body, { status: "ok" });
    } finally {
      server.brokers.set("tenant", tenantBroker);
    }
  }, {
    virtualHosts: ["/", "tenant"],
    users: { guest: "guest", viewer: "viewer-secret" },
    userTags: { viewer: ["management"] },
    permissions: { viewer: { "/": { configure: "", write: "", read: "" } } },
  });
});

test("checks active TLS listener certificate and CA expiration windows", async () => {
  await withManagement(async (server) => {
    const anonymous = await request(server, "/api/health/checks/certificate-expiration/100/years");
    assert.equal(anonymous.response.status, 401);
    const options = await request(server, "/api/health/checks/certificate-expiration/100/years", {
      method: "OPTIONS",
    });
    assert.equal(options.response.status, 204);
    assert.equal(options.response.headers.get("allow"), "GET, OPTIONS");

    const safe = await request(server, "/api/health/checks/certificate-expiration/1/years", {
      username: "guest",
      password: "guest",
    });
    assert.equal(safe.response.status, 200);
    assert.deepEqual(safe.body, { status: "ok" });

    const expiring = await request(server, "/api/health/checks/certificate-expiration/100/years", {
      username: "guest",
      password: "guest",
    });
    assert.equal(expiring.response.status, 503);
    assert.equal(expiring.body.status, "failed");
    assert.equal(expiring.body.reason, "Certificates expiring");
    assert.deepEqual(expiring.body.expired, [{
      node: "rabbit@localhost",
      protocol: "amqp/ssl",
      interface: "127.0.0.1",
      port: server.tlsAddress().port,
      certfile_expires_on: ["2036-12-16 22:42:53"],
      cacertfile_expires_on: ["2036-12-16 22:42:53"],
    }]);

    const invalidUnit = await request(server, "/api/health/checks/certificate-expiration/1/decades", {
      username: "guest",
      password: "guest",
    });
    assert.equal(invalidUnit.response.status, 400);
    assert.equal(invalidUnit.body.reason, "Time unit not recognised. Supported units: days, weeks, months, years.");
    const invalidValue = await request(server, "/api/health/checks/certificate-expiration/one/days", {
      username: "guest",
      password: "guest",
    });
    assert.equal(invalidValue.response.status, 400);
    assert.equal(invalidValue.body.reason, "Invalid expiration value.");
  }, {
    tls: { port: 0, options: { key: privateKey, cert: certificate, ca: certificate } },
  });
});

test("serves quorum queue status with RabbitMQ response and error shapes", async () => {
  await withManagement(async (server) => {
    const auth = { username: "guest", password: "guest" };
    const queuePath = "/api/queues/%2F/management-quorum-status-classic";
    const created = await request(server, queuePath, {
      ...auth,
      method: "PUT",
      jsonBody: { durable: true },
    });
    assert.equal(created.response.status, 201);
    const classic = await request(server, "/api/queues/quorum/%2F/management-quorum-status-classic/status", auth);
    assert.equal(classic.response.status, 503);
    assert.deepEqual(classic.body, { status: "failed", reason: "classic_queue_not_supported" });

    await server.broker.declareQueue("management-quorum-status-local", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-queue-type", { type: "longstr", value: "quorum" }]],
    }, "management-quorum-status-test", false);
    const localQuorum = await request(server, "/api/queues/quorum/%2F/management-quorum-status-local/status", auth);
    assert.equal(localQuorum.response.status, 200);
    assert.deepEqual(localQuorum.body, [{
      "Node Name": "rabbit@localhost",
      "Raft State": "noproc",
      Membership: "",
      "Last Log Index": "",
      "Last Written": "",
      "Last Applied": "",
      "Commit Index": "",
      "Snapshot Index": "",
      Term: "",
      "Machine Version": 9,
    }]);

    const missing = await request(server, "/api/queues/quorum/%2F/missing-quorum/status", auth);
    assert.equal(missing.response.status, 404);
    assert.deepEqual(missing.body, { error: "not_found", reason: "Queue not found" });

    const options = await request(server, "/api/queues/quorum/%2F/management-quorum-status-classic/status", {
      ...auth,
      method: "OPTIONS",
    });
    assert.equal(options.response.status, 204);
    assert.equal(options.response.headers.get("allow"), "GET, OPTIONS");
  });
});

test("reads and updates the cluster name through the Management API", async () => {
  await withManagement(async (server) => {
    const initial = await request(server, "/api/cluster-name", {
      username: "guest",
      password: "guest",
    });
    assert.deepEqual(initial.body, { name: "rabbit@localhost" });
    const initialOverview = await request(server, "/api/overview", {
      username: "guest",
      password: "guest",
    });
    assert.equal(initialOverview.body.cluster_name, "rabbit@localhost");

    const missingName = await request(server, "/api/cluster-name", {
      username: "guest",
      password: "guest",
      method: "PUT",
      jsonBody: {},
    });
    assert.equal(missingName.response.status, 400);

    const invalidGlobalName = await request(server, "/api/global-parameters/cluster_name", {
      username: "guest",
      password: "guest",
      method: "PUT",
      jsonBody: { value: { name: "invalid" } },
    });
    assert.equal(invalidGlobalName.response.status, 400);

    const invalidDefinition = await request(server, "/api/definitions", {
      username: "guest",
      password: "guest",
      method: "POST",
      jsonBody: { global_parameters: [{ name: "cluster_name", value: 42 }] },
    });
    assert.equal(invalidDefinition.response.status, 400);

    const updated = await request(server, "/api/cluster-name", {
      username: "guest",
      password: "guest",
      method: "PUT",
      jsonBody: { name: "orders production" },
    });
    assert.equal(updated.response.status, 204);

    const clusterName = await request(server, "/api/cluster-name", {
      username: "guest",
      password: "guest",
    });
    assert.deepEqual(clusterName.body, { name: "orders production" });
    const globalParameter = await request(server, "/api/global-parameters/cluster_name", {
      username: "guest",
      password: "guest",
    });
    assert.deepEqual(globalParameter.body, { name: "cluster_name", value: "orders production" });

    const overview = await request(server, "/api/overview", {
      username: "guest",
      password: "guest",
    });
    assert.equal(overview.body.cluster_name, "orders production");
    const definitions = await request(server, "/api/definitions", {
      username: "guest",
      password: "guest",
    });
    assert.equal(definitions.body.original_cluster_name, "orders production");
    assert.equal(definitions.body.explanation, "Definitions of cluster 'orders production'");

    const clearClusterName = await request(server, "/api/global-parameters/cluster_name", {
      username: "guest",
      password: "guest",
      method: "DELETE",
    });
    assert.equal(clearClusterName.response.status, 204);
    const defaultAfterClear = await request(server, "/api/cluster-name", {
      username: "guest",
      password: "guest",
    });
    assert.deepEqual(defaultAfterClear.body, { name: "rabbit@localhost" });
  });
});

test("lists node identity and status through the Management API", async () => {
  await withManagement(async (server) => {
    const nodes = await request(server, "/api/nodes", { username: "guest", password: "guest" });
    assert.equal(nodes.response.status, 200);
    assert.deepEqual(nodes.body, [{
      name: "rabbit@localhost",
      type: "disc",
      running: true,
      being_drained: false,
    }]);

    const node = await request(server, "/api/nodes/rabbit%40localhost", {
      username: "monitor",
      password: "monitor-secret",
    });
    assert.equal(node.response.status, 200);
    assert.deepEqual(node.body, nodes.body[0]);

    const telemetry = await request(server, "/api/nodes/rabbit%40localhost?memory=true&binary=true", {
      username: "monitor",
      password: "monitor-secret",
    });
    assert.equal(telemetry.response.status, 200);
    assert.equal(telemetry.body.memory.total, telemetry.body.memory.rss);
    assert.ok(Number.isSafeInteger(telemetry.body.memory.heapTotal));
    assert.ok(Number.isSafeInteger(telemetry.body.memory.heapUsed));
    assert.ok(Number.isSafeInteger(telemetry.body.binary.external));

    const memory = await request(server, "/api/nodes/rabbit%40localhost/memory", {
      username: "guest",
      password: "guest",
    });
    assert.equal(memory.response.status, 200);
    assert.ok(memory.body.memory.rss > 0);

    const relativeMemory = await request(server, "/api/nodes/rabbit%40localhost/memory/relative", {
      username: "guest",
      password: "guest",
    });
    assert.equal(relativeMemory.response.status, 200);
    assert.equal(relativeMemory.body.memory.total, 100);
    assert.equal(relativeMemory.body.memory.rss, 100);

    const missing = await request(server, "/api/nodes/rabbit%40missing", {
      username: "guest",
      password: "guest",
    });
    assert.equal(missing.response.status, 404);

    const managementOnly = await request(server, "/api/nodes", {
      username: "operator",
      password: "operator-secret",
    });
    assert.equal(managementOnly.response.status, 403);
  }, {
    users: { guest: "guest", monitor: "monitor-secret", operator: "operator-secret" },
    userTags: { monitor: ["monitoring"], operator: ["management"] },
  });
});

test("manages policies and applies queue and exchange declaration precedence", async () => {
  await withManagement(async (server) => {
    const managerDenied = await request(server, "/api/policies", {
      username: "manager",
      password: "management-secret",
    });
    assert.equal(managerDenied.response.status, 403);

    const invalidPattern = await request(server, "/api/policies/%2F/orders-placement", {
      username: "policy-maker",
      password: "policy-secret",
      method: "PUT",
      jsonBody: {
        pattern: "[",
        definition: { "member-placement-tag": "az" },
        priority: 10,
        "apply-to": "quorum_queues",
      },
    });
    assert.equal(invalidPattern.response.status, 400);

    const created = await request(server, "/api/policies/%2F/orders-placement", {
      username: "policy-maker",
      password: "policy-secret",
      method: "PUT",
      jsonBody: {
        pattern: "^orders\\.",
        definition: {
          "member-placement-tag": "az",
          "queue-leader-locator": "balanced",
          "max-length": 100,
        },
        priority: 10,
        "apply-to": "quorum_queues",
      },
    });
    assert.equal(created.response.status, 201);
    assert.equal(created.response.headers.get("location"), "/api/policies/%2F/orders-placement");
    const policyList = await request(server, "/api/policies", {
      username: "policy-maker",
      password: "policy-secret",
    });
    assert.deepEqual(policyList.body, [{
      name: "orders-placement",
      vhost: "/",
      pattern: "^orders\\.",
      definition: {
        "member-placement-tag": "az",
        "queue-leader-locator": "balanced",
        "max-length": 100,
      },
      priority: 10,
      "apply-to": "quorum_queues",
    }]);
    const lowerPriority = await request(server, "/api/policies/%2F/lower-priority", {
      username: "policy-maker",
      password: "policy-secret",
      method: "PUT",
      jsonBody: {
        pattern: "^orders\\.",
        definition: { "member-placement-tag": "lower" },
        priority: 1,
        "apply-to": "quorum_queues",
      },
    });
    assert.equal(lowerPriority.response.status, 201);

    const exchangePolicy = await request(server, "/api/policies/%2F/exchange-fallback", {
      username: "policy-maker",
      password: "policy-secret",
      method: "PUT",
      jsonBody: {
        pattern: "^policy-source$",
        definition: { "alternate-exchange": "policy-target" },
        priority: 2,
        "apply-to": "exchanges",
      },
    });
    assert.equal(exchangePolicy.response.status, 201);
    const exchangeOptions = {
      durable: true,
      autoDelete: false,
      internal: false,
      arguments: [],
    };
    await server.broker.declareExchange("policy-target", { ...exchangeOptions, type: "fanout" }, false);
    const policyExchange = await server.broker.declareExchange(
      "policy-source",
      { ...exchangeOptions, type: "direct" },
      false,
    );
    assert.equal(policyExchange.options.arguments[0]?.[0], "alternate-exchange");
    assert.equal(policyExchange.options.arguments[0]?.[1].value, "policy-target");

    const operatorPolicy = await request(server, "/api/operator-policies/%2F/strict-queues", {
      username: "policy-maker",
      password: "policy-secret",
      method: "PUT",
      jsonBody: {
        pattern: "^strict\\.",
        definition: { "member-placement-tag": "region", "max-length": 10 },
        priority: 10,
        "apply-to": "quorum_queues",
      },
    });
    assert.equal(operatorPolicy.response.status, 201);

    const clientPlacement = await server.broker.declareQueue("orders.client", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-member-placement-tag", { type: "longstr", value: "client" }],
        ["x-queue-leader-locator", { type: "longstr", value: "client-local" }],
        ["x-max-length", { type: "long", value: 20n }],
      ],
    }, "policy-placement-test", false);
    assert.deepEqual(Object.fromEntries(clientPlacement.options.arguments.map(([key, value]) => [
      key,
      value.type === "long" ? Number(value.value) : value.value,
    ])), {
      "x-queue-type": "quorum",
      "x-member-placement-tag": "az",
      "x-queue-leader-locator": "client-local",
      "x-max-length": 20,
    });

    const policyDefaulted = await server.broker.declareQueue("orders.defaulted", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-queue-type", { type: "longstr", value: "quorum" }]],
    }, "policy-default-test", false);
    assert.deepEqual(Object.fromEntries(policyDefaulted.options.arguments.map(([key, value]) => [
      key,
      value.type === "long" || value.type === "signedInt" ? Number(value.value) : value.value,
    ])), {
      "x-queue-type": "quorum",
      "x-member-placement-tag": "az",
      "x-queue-leader-locator": "balanced",
      "x-max-length": 100,
    });

    const operatorLimited = await server.broker.declareQueue("strict.client", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-member-placement-tag", { type: "longstr", value: "client" }],
        ["x-max-length", { type: "long", value: 25n }],
      ],
    }, "operator-policy-placement-test", false);
    assert.deepEqual(Object.fromEntries(operatorLimited.options.arguments.map(([key, value]) => [
      key,
      value.type === "long" ? Number(value.value) : value.value,
    ])), {
      "x-queue-type": "quorum",
      "x-member-placement-tag": "region",
      "x-max-length": 10,
    });

    const unsupportedOperatorKey = await request(server, "/api/operator-policies/%2F/not-supported", {
      username: "policy-maker",
      password: "policy-secret",
      method: "PUT",
      jsonBody: {
        pattern: "^strict\\.",
        definition: { "queue-leader-locator": "balanced" },
        priority: 10,
        "apply-to": "quorum_queues",
      },
    });
    assert.equal(unsupportedOperatorKey.response.status, 400);

    const fetched = await request(server, "/api/policies/%2F/orders-placement", {
      username: "policy-maker",
      password: "policy-secret",
    });
    assert.equal(fetched.body.name, "orders-placement");
    const deleted = await request(server, "/api/policies/%2F/orders-placement", {
      username: "policy-maker",
      password: "policy-secret",
      method: "DELETE",
    });
    assert.equal(deleted.response.status, 204);
  }, {
    users: { "policy-maker": "policy-secret", manager: "management-secret" },
    userTags: { "policy-maker": ["policymaker"], manager: ["management"] },
  });
});

test("reapplies policy changes to existing queues and exchanges", async () => {
  await withManagement(async (server) => {
    const queue = await server.broker.declareQueue("live.strict", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        ["x-queue-type", { type: "longstr", value: "quorum" }],
        ["x-max-length", { type: "long", value: 20n }],
      ],
    }, "live-policy-test", false);
    const targetOptions = {
      durable: true,
      autoDelete: false,
      internal: false,
      arguments: [],
    };
    await server.broker.declareExchange("live-target", { ...targetOptions, type: "fanout" }, false);
    const source = await server.broker.declareExchange("live-source", { ...targetOptions, type: "direct" }, false);
    const ttlQueue = await server.broker.declareQueue("live.ttl", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "live-policy-ttl-test", false);
    await server.broker.publish("", "live.ttl", {
      id: "queued-before-ttl-policy",
      body: Buffer.from("waiting"),
      properties: {},
      exchange: "",
      routingKey: "live.ttl",
      redelivered: false,
      deliveryAttempted: false,
    });
    const existingTtlMessage = ttlQueue.messages[0];
    assert.ok(existingTtlMessage);
    assert.equal(existingTtlMessage.expiresAt, undefined);

    const operatorPolicy = await request(server, "/api/operator-policies/%2F/live-strict", {
      username: "policy-maker",
      password: "policy-secret",
      method: "PUT",
      jsonBody: {
        pattern: "^live\\.",
        definition: { "max-length": 10 },
        priority: 10,
        "apply-to": "quorum_queues",
      },
    });
    assert.equal(operatorPolicy.response.status, 201);
    assert.equal(queue.maxLength, 10n);
    assert.equal(queue.options.arguments.find(([name]) => name === "x-max-length")?.[1].value, 10);

    const exchangePolicy = await request(server, "/api/policies/%2F/live-fallback", {
      username: "policy-maker",
      password: "policy-secret",
      method: "PUT",
      jsonBody: {
        pattern: "^live-source$",
        definition: { "alternate-exchange": "live-target" },
        priority: 5,
        "apply-to": "exchanges",
      },
    });
    assert.equal(exchangePolicy.response.status, 201);
    assert.equal(source.options.arguments.find(([name]) => name === "alternate-exchange")?.[1].value, "live-target");

    const ttlPolicy = await request(server, "/api/policies/%2F/live-message-ttl", {
      username: "policy-maker",
      password: "policy-secret",
      method: "PUT",
      jsonBody: {
        pattern: "^live\\.ttl$",
        definition: { "message-ttl": 60_000 },
        priority: 5,
        "apply-to": "queues",
      },
    });
    assert.equal(ttlPolicy.response.status, 201);
    const updatedTtlMessage = ttlQueue.messages[0];
    assert.ok(updatedTtlMessage);
    assert.equal(updatedTtlMessage.queueTtlExpiresAt, updatedTtlMessage.enqueuedAt + 60_000n);
    assert.equal(updatedTtlMessage.expiresAt, updatedTtlMessage.enqueuedAt + 60_000n);

    const removeOperatorPolicy = await request(server, "/api/operator-policies/%2F/live-strict", {
      username: "policy-maker",
      password: "policy-secret",
      method: "DELETE",
    });
    assert.equal(removeOperatorPolicy.response.status, 204);
    assert.equal(queue.maxLength, 20n);
    assert.equal(queue.options.arguments.find(([name]) => name === "x-max-length")?.[1].value, 20n);

    const removeExchangePolicy = await request(server, "/api/policies/%2F/live-fallback", {
      username: "policy-maker",
      password: "policy-secret",
      method: "DELETE",
    });
    assert.equal(removeExchangePolicy.response.status, 204);
    assert.deepEqual(source.options.arguments, []);

    const removeTtlPolicy = await request(server, "/api/policies/%2F/live-message-ttl", {
      username: "policy-maker",
      password: "policy-secret",
      method: "DELETE",
    });
    assert.equal(removeTtlPolicy.response.status, 204);
    assert.equal(ttlQueue.messages[0]?.queueTtlExpiresAt, undefined);
    assert.equal(ttlQueue.messages[0]?.expiresAt, undefined);

    const expireExistingMessages = await request(server, "/api/policies/%2F/live-message-ttl", {
      username: "policy-maker",
      password: "policy-secret",
      method: "PUT",
      jsonBody: {
        pattern: "^live\\.ttl$",
        definition: { "message-ttl": 0 },
        priority: 5,
        "apply-to": "queues",
      },
    });
    assert.equal(expireExistingMessages.response.status, 201);
    await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(ttlQueue.messages.length, 0);
  }, {
    users: { "policy-maker": "policy-secret" },
    userTags: { "policy-maker": ["policymaker"] },
  });
});

test("persists policies across broker restarts", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-policy-store-"));
  const options = {
    dataDirectory,
    users: { "policy-maker": "policy-secret" },
    userTags: { "policy-maker": ["policymaker"] },
  };
  try {
    await withManagement(async (server) => {
      const created = await request(server, "/api/policies/%2F/durable-policy", {
        username: "policy-maker",
        password: "policy-secret",
        method: "PUT",
        jsonBody: {
          pattern: "^durable\\.",
          definition: { "member-placement-tag": "zone" },
          priority: 4,
          "apply-to": "quorum_queues",
        },
      });
      assert.equal(created.response.status, 201);
    }, options);

    await withManagement(async (server) => {
      const restored = await request(server, "/api/policies/%2F/durable-policy", {
        username: "policy-maker",
        password: "policy-secret",
      });
      assert.deepEqual(restored.body, {
        name: "durable-policy",
        vhost: "/",
        pattern: "^durable\\.",
        definition: { "member-placement-tag": "zone" },
        priority: 4,
        "apply-to": "quorum_queues",
      });
    }, options);
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("persists live policy updates and queued-message TTLs across broker restarts", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-live-policy-store-"));
  const options = {
    dataDirectory,
    users: { "policy-maker": "policy-secret" },
    userTags: { "policy-maker": ["policymaker"] },
  };
  const queueOptions = {
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: [],
  };
  const exchangeOptions = {
    durable: true,
    autoDelete: false,
    internal: false,
    arguments: [],
  };
  const streamOptions = {
    durable: true,
    exclusive: false,
    autoDelete: false,
    arguments: [
      ["x-queue-type", { type: "longstr", value: "stream" }],
      ["x-stream-max-segment-size-bytes", { type: "long", value: 4_096n }],
    ],
  };
  try {
    await withManagement(async (server) => {
      const queue = await server.broker.declareQueue("durable.live-ttl", queueOptions, "durable-policy-test", false);
      const stream = await server.broker.declareQueue(
        "durable.live-stream",
        streamOptions,
        "durable-stream-policy-test",
        false,
      );
      for (const id of ["durable-stream-before-policy-0", "durable-stream-before-policy-1"]) {
        await server.broker.publish("", "durable.live-stream", {
          id,
          body: Buffer.alloc(3_000, id.endsWith("0") ? 0x30 : 0x31),
          properties: { deliveryMode: 2 },
          exchange: "",
          routingKey: "durable.live-stream",
          redelivered: false,
          deliveryAttempted: false,
        });
      }
      await server.broker.declareExchange(
        "durable.policy-target",
        { ...exchangeOptions, type: "fanout" },
        false,
      );
      await server.broker.declareExchange(
        "durable.policy-source",
        { ...exchangeOptions, type: "direct" },
        false,
      );
      await server.broker.publish("", "durable.live-ttl", {
        id: "durable-message-before-policy",
        body: Buffer.from("retained"),
        properties: { deliveryMode: 2 },
        exchange: "",
        routingKey: "durable.live-ttl",
        redelivered: false,
        deliveryAttempted: false,
      });
      const created = await request(server, "/api/policies/%2F/durable-live-ttl", {
        username: "policy-maker",
        password: "policy-secret",
        method: "PUT",
        jsonBody: {
          pattern: "^durable\\.live-ttl$",
          definition: { "message-ttl": 60_000 },
          priority: 5,
          "apply-to": "queues",
        },
      });
      assert.equal(created.response.status, 201);
      const exchangePolicy = await request(server, "/api/policies/%2F/durable-live-fallback", {
        username: "policy-maker",
        password: "policy-secret",
        method: "PUT",
        jsonBody: {
          pattern: "^durable\\.policy-source$",
          definition: { "alternate-exchange": "durable.policy-target" },
          priority: 5,
          "apply-to": "exchanges",
        },
      });
      assert.equal(exchangePolicy.response.status, 201);
      assert.equal(
        server.broker.exchanges.get("durable.policy-source")?.options.arguments[0]?.[1].value,
        "durable.policy-target",
      );
      const streamPolicy = await request(server, "/api/policies/%2F/durable-stream-segment", {
        username: "policy-maker",
        password: "policy-secret",
        method: "PUT",
        jsonBody: {
          pattern: "^durable\\.live-stream$",
          definition: { "max-length-bytes": 1, "stream-max-segment-size-bytes": 8_192 },
          priority: 5,
          "apply-to": "streams",
        },
      });
      assert.equal(streamPolicy.response.status, 201);
      assert.equal(stream.stream?.maxSegmentSizeBytes, 4_096n);
      assert.equal(stream.stream?.maxLengthBytes, 1n);
      assert.equal(stream.options.arguments.find(([name]) => name === "x-stream-max-segment-size-bytes")?.[1].value, 8_192);
      await server.broker.publish("", "durable.live-stream", {
        id: "durable-stream-after-policy",
        body: Buffer.alloc(3_000, 0x32),
        properties: { deliveryMode: 2 },
        exchange: "",
        routingKey: "durable.live-stream",
        redelivered: false,
        deliveryAttempted: false,
      });
      assert.equal(stream.streamStateMachine?.firstOffset, 2n);
      const message = queue.messages[0];
      assert.ok(message);
      assert.equal(message.expiresAt, message.enqueuedAt + 60_000n);
    }, options);

    await withManagement(async (server) => {
      const queue = await server.broker.declareQueue("durable.live-ttl", queueOptions, "durable-policy-restore-test", false);
      const stream = await server.broker.declareQueue(
        "durable.live-stream",
        streamOptions,
        "durable-stream-policy-restore-test",
        false,
      );
      const source = await server.broker.declareExchange(
        "durable.policy-source",
        { ...exchangeOptions, type: "direct" },
        false,
      );
      assert.equal(queue.messages.length, 1);
      assert.equal(queue.options.arguments.find(([name]) => name === "x-message-ttl")?.[1].value, 60_000);
      assert.equal(source.options.arguments[0]?.[1].value, "durable.policy-target");
      assert.equal(stream.stream?.maxSegmentSizeBytes, 4_096n);
      assert.equal(stream.options.arguments.find(([name]) => name === "x-stream-max-segment-size-bytes")?.[1].value, 8_192);
      assert.equal(stream.stream?.maxLengthBytes, 1n);
      assert.equal(stream.streamStateMachine?.firstOffset, 2n);
      const message = queue.messages[0];
      assert.ok(message);
      assert.equal(message.expiresAt, message.enqueuedAt + 60_000n);
      const removeExchangePolicy = await request(server, "/api/policies/%2F/durable-live-fallback", {
        username: "policy-maker",
        password: "policy-secret",
        method: "DELETE",
      });
      assert.equal(removeExchangePolicy.response.status, 204);
      assert.deepEqual(source.options.arguments, []);
      const removeStreamPolicy = await request(server, "/api/policies/%2F/durable-stream-segment", {
        username: "policy-maker",
        password: "policy-secret",
        method: "DELETE",
      });
      assert.equal(removeStreamPolicy.response.status, 204);
      assert.equal(stream.stream?.maxSegmentSizeBytes, 4_096n);
      assert.equal(stream.stream?.maxLengthBytes, undefined);
      assert.equal(stream.options.arguments.find(([name]) => name === "x-stream-max-segment-size-bytes")?.[1].value, 4_096n);
    }, options);
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("lists virtual hosts, queues, exchanges, and bindings with RabbitMQ-shaped JSON", async () => {
  await withManagement(async (server) => {
    await server.broker.declareQueue("orders", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-max-priority", { type: "byte", value: 5 }]],
    }, "management-test", false);
    await server.broker.declareQueue("orders/priority", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "management-test", false);
    await server.broker.declareExchange("orders-exchange", {
      type: "direct",
      durable: true,
      autoDelete: false,
      internal: false,
      arguments: [],
    }, false);
    await server.broker.bindQueue("orders", "orders-exchange", "orders.created", [], "management-test");

    const vhosts = await request(server, "/api/vhosts", { username: "guest", password: "guest" });
    assert.deepEqual(vhosts.body.map((vhost) => vhost.name), ["/"]);
    const virtualHost = await request(server, "/api/vhosts/%2F", { username: "guest", password: "guest" });
    assert.equal(virtualHost.response.status, 200);
    assert.equal(virtualHost.body.name, "/");
    assert.equal(virtualHost.body.state, "running");
    assert.equal(virtualHost.body.messages, 0);
    assert.equal(virtualHost.body.queues, 2);
    assert.equal(virtualHost.body.exchanges, (await server.broker.listExchanges()).length);

    const queues = await request(server, "/api/queues/%2F", { username: "guest", password: "guest" });
    assert.equal(queues.response.status, 200);
    assert.equal(queues.body.some((queue) => queue.name === "orders" && queue.type === "classic"), true);
    const globalQueues = await request(server, "/api/queues", { username: "guest", password: "guest" });
    const globalOrder = globalQueues.body.find((queue) => queue.name === "orders");
    assert.equal("state" in globalOrder, false);
    const detailedQueues = await request(server, "/api/queues/detailed", { username: "guest", password: "guest" });
    assert.equal(detailedQueues.body.find((queue) => queue.name === "orders").state, "running");

    const queue = await request(server, "/api/queues/%2F/orders", { username: "guest", password: "guest" });
    assert.equal(queue.body.name, "orders");
    assert.equal(queue.body.arguments["x-max-priority"], 5);
    const slashQueue = await request(server, "/api/queues/%2F/orders%2Fpriority", {
      username: "guest",
      password: "guest",
    });
    assert.equal(slashQueue.body.name, "orders/priority");
    const invalidPagination = await request(server, "/api/queues/%2F?page_size=501", {
      username: "guest",
      password: "guest",
    });
    assert.equal(invalidPagination.response.status, 400);

    const exchanges = await request(server, "/api/exchanges/%2F", { username: "guest", password: "guest" });
    assert.equal(exchanges.body.some((exchange) => exchange.name === "orders-exchange"), true);

    const bindings = await request(server, "/api/bindings/%2F", { username: "guest", password: "guest" });
    assert.equal(bindings.body.some((binding) => (
      binding.source === "orders-exchange"
      && binding.destination === "orders"
      && binding.routing_key === "orders.created"
      && binding.properties_key === "orders.created"
    )), true);

    const overview = await request(server, "/api/overview", { username: "guest", password: "guest" });
    assert.equal(overview.body.rabbitmq_version, "4.4.2");
    assert.ok(overview.body.object_totals.queues >= 2);
    assert.equal(overview.body.object_totals.connections, 0);
    assert.equal(overview.body.node, "rabbit@localhost");
    assert.equal(overview.body.queue_totals.messages, 0);
    assert.equal(overview.body.listeners.some((listener) => listener.protocol === "http"), false);

    await server.broker.publish("", "orders", {
      id: "vhost-overview-message",
      body: Buffer.from("queued"),
      properties: {},
      exchange: "",
      routingKey: "orders",
      redelivered: false,
      deliveryAttempted: false,
    });
    const updatedVirtualHost = await request(server, "/api/vhosts/%2F", { username: "guest", password: "guest" });
    assert.equal(updatedVirtualHost.body.messages, 1);
    assert.equal(updatedVirtualHost.body.messages_ready, 1);
    assert.equal(updatedVirtualHost.body.messages_unacknowledged, 0);

    const missing = await request(server, "/api/queues/%2F/missing", { username: "guest", password: "guest" });
    assert.equal(missing.response.status, 404);
    const missingVirtualHost = await request(server, "/api/vhosts/missing", { username: "guest", password: "guest" });
    assert.equal(missingVirtualHost.response.status, 404);
  });
});

test("exports RabbitMQ definitions with administrator-only access", async () => {
  await withManagement(async (server) => {
    await server.broker.declareQueue("definition-queue", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-definition-test", { type: "longstr", value: "present" }]],
    }, "definition-test", false);
    await server.broker.declareExchange("definition-exchange", {
      type: "topic",
      durable: true,
      autoDelete: false,
      internal: false,
      arguments: [],
    }, false);
    await server.broker.bindQueue("definition-queue", "definition-exchange", "orders.*", [], "definition-test");

    const denied = await request(server, "/api/definitions", {
      username: "manager",
      password: "management-secret",
    });
    assert.equal(denied.response.status, 403);

    const exported = await request(server, "/api/definitions", { username: "guest", password: "guest" });
    assert.equal(exported.response.status, 200);
    assert.equal(exported.body.rabbitmq_definition_format, "cluster");
    assert.equal(exported.body.rabbit_version, "4.4.2");
    assert.equal(exported.body.users.find((user) => user.name === "guest").password_hash.length > 0, true);
    assert.equal(exported.body.vhosts.some((vhost) => vhost.name === "/"), true);
    assert.equal(exported.body.exchanges.some((exchange) => exchange.name === "definition-exchange"), true);
    assert.deepEqual(
      exported.body.queues.find((queue) => queue.name === "definition-queue"),
      {
        name: "definition-queue",
        vhost: "/",
        durable: true,
        auto_delete: false,
        arguments: { "x-definition-test": "present", "x-queue-type": "classic" },
      },
    );
    assert.equal(exported.body.bindings.some((binding) => (
      binding.source === "definition-exchange"
      && binding.destination === "definition-queue"
      && binding.destination_type === "queue"
      && binding.routing_key === "orders.*"
    )), true);
    assert.equal(exported.body.exchanges.some((exchange) => exchange.name === ""), false);

    const legacyExport = await request(server, "/api/all-configuration", {
      username: "guest",
      password: "guest",
    });
    assert.equal(legacyExport.response.status, 200);
    assert.deepEqual(legacyExport.body, exported.body);

    const vhostExport = await request(server, "/api/definitions/%2F", {
      username: "guest",
      password: "guest",
    });
    assert.equal(vhostExport.response.status, 200);
    assert.equal(vhostExport.body.rabbitmq_definition_format, "single_virtual_host");
    assert.equal(vhostExport.body.original_vhost_name, "/");
    assert.equal("users" in vhostExport.body, false);
    assert.equal(vhostExport.body.queues.some((queue) => queue.name === "definition-queue"), true);
    assert.equal("vhost" in vhostExport.body.queues.find((queue) => queue.name === "definition-queue"), false);
    assert.equal("vhost" in vhostExport.body.bindings.find((binding) => binding.source === "definition-exchange"), false);

    const head = await request(server, "/api/definitions", { username: "guest", password: "guest", method: "HEAD" });
    assert.equal(head.response.status, 200);
    assert.equal(head.body, undefined);
    const download = await request(server, "/api/definitions?download=definitions.json", {
      username: "guest",
      password: "guest",
    });
    assert.equal(download.response.headers.get("content-disposition"), "attachment; filename=definitions.json");
    const options = await request(server, "/api/definitions", {
      username: "guest",
      password: "guest",
      method: "OPTIONS",
    });
    assert.equal(options.response.status, 204);
    assert.match(options.response.headers.get("allow"), /POST/);
  }, {
    users: { guest: "guest", manager: "management-secret" },
    userTags: { manager: ["management"] },
  });
});

test("imports RabbitMQ definitions and accepts multipart uploads", async () => {
  await withManagement(async (server) => {
    const hashed = await request(server, "/api/auth/hash_password", {
      username: "guest",
      password: "guest",
      method: "POST",
      jsonBody: { password: "tenant-secret" },
    });
    assert.equal(hashed.response.status, 200);

    const definitions = {
      rabbitmq_version: "4.4.2",
      users: [{
        name: "tenant-user",
        password_hash: hashed.body.ok,
        hashing_algorithm: "rabbit_password_hashing_sha256",
        tags: [],
        limits: {},
      }],
      vhosts: [{
        name: "tenant",
        metadata: { description: "Tenant vhost", tags: ["blue"], default_queue_type: "classic" },
        limits: { "max-queues": 2 },
      }],
      permissions: [{ user: "tenant-user", vhost: "tenant", configure: ".*", write: ".*", read: ".*" }],
      topic_permissions: [{ user: "tenant-user", vhost: "tenant", exchange: "tenant-events", write: ".*", read: ".*" }],
      policies: [{
        name: "tenant-ttl",
        vhost: "tenant",
        pattern: "^tenant-",
        definition: { "message-ttl": 1_000 },
        priority: 0,
        "apply-to": "queues",
      }],
      exchanges: [{
        name: "tenant-events",
        vhost: "tenant",
        type: "topic",
        durable: true,
        auto_delete: false,
        internal: false,
        arguments: {},
      }],
      queues: [{
        name: "tenant-orders",
        vhost: "tenant",
        durable: true,
        auto_delete: false,
        arguments: {},
      }],
      bindings: [{
        source: "tenant-events",
        vhost: "tenant",
        destination: "tenant-orders",
        destination_type: "queue",
        routing_key: "orders.created",
        arguments: {},
      }],
      parameters: [{
        component: "example",
        vhost: "tenant",
        name: "configuration",
        value: { mode: "active", partitions: [1, 2] },
      }],
      global_parameters: [{ name: "cluster-description", value: { zone: "test" } }],
    };
    const imported = await request(server, "/api/definitions", {
      username: "guest",
      password: "guest",
      method: "POST",
      jsonBody: definitions,
    });
    assert.equal(imported.response.status, 204);
    assert.ok(server.getBroker("tenant"));
    assert.equal((await server.getBroker("tenant").listQueues()).some((queue) => queue.name === "tenant-orders"), true);
    const whoami = await request(server, "/api/whoami", { username: "tenant-user", password: "tenant-secret" });
    assert.equal(whoami.response.status, 200);
    const reexported = await request(server, "/api/definitions", { username: "guest", password: "guest" });
    assert.equal(reexported.body.permissions.some((permission) => (
      permission.user === "tenant-user" && permission.vhost === "tenant" && permission.read === ".*"
    )), true);
    assert.equal(reexported.body.topic_permissions.some((permission) => (
      permission.user === "tenant-user" && permission.exchange === "tenant-events"
    )), true);
    assert.equal(reexported.body.policies.some((policy) => policy.name === "tenant-ttl" && policy.priority === 0), true);
    assert.deepEqual(reexported.body.vhosts.find((vhost) => vhost.name === "tenant").limits, { "max-queues": 2 });
    assert.deepEqual(
      reexported.body.parameters.find((parameter) => parameter.component === "example"),
      {
        component: "example",
        vhost: "tenant",
        name: "configuration",
        value: { mode: "active", partitions: [1, 2] },
      },
    );
    assert.deepEqual(reexported.body.global_parameters, [{ name: "cluster-description", value: { zone: "test" } }]);

    const scoped = await request(server, "/api/definitions/tenant", {
      username: "guest",
      password: "guest",
    });
    assert.equal(scoped.body.queues.some((queue) => queue.name === "tenant-orders"), true);
    assert.equal(scoped.body.policies.some((policy) => policy.name === "tenant-ttl"), true);
    assert.deepEqual(scoped.body.limits, { "max-queues": 2 });
    assert.equal(scoped.body.parameters.some((parameter) => (
      parameter.component === "example"
      && parameter.name === "configuration"
      && parameter.value.mode === "active"
    )), true);
    assert.equal(scoped.body.parameters.some((parameter) => (
      parameter.component === "vhost-limits" && parameter.name === "limits"
    )), true);
    assert.deepEqual(scoped.body.parameters.find((parameter) => parameter.component === "example"), {
      component: "example",
      name: "configuration",
      value: { mode: "active", partitions: [1, 2] },
    });
    assert.equal("vhost" in scoped.body.policies.find((policy) => policy.name === "tenant-ttl"), false);

    const scopedImport = await request(server, "/api/definitions/tenant", {
      username: "guest",
      password: "guest",
      method: "POST",
      jsonBody: {
        policies: [{
          name: "scoped-policy",
          pattern: "^new-",
          definition: { "message-ttl": 2_000 },
          priority: 0,
          "apply-to": "queues",
        }],
        queues: [{ name: "new-scoped-orders", durable: true, auto_delete: false, arguments: {} }],
        bindings: [{
          source: "tenant-events",
          destination: "new-scoped-orders",
          destination_type: "queue",
          routing_key: "orders.scoped",
          arguments: {},
        }],
      },
    });
    assert.equal(scopedImport.response.status, 204);
    const scopedQueue = (await server.getBroker("tenant").listQueues())
      .find((queue) => queue.name === "new-scoped-orders");
    assert.equal(scopedQueue.options.arguments.some(([name, value]) => (
      name === "x-message-ttl" && value.type === "signedInt" && value.value === 2_000
    )), true);

    const conflictingDefinitions = JSON.parse(JSON.stringify(definitions));
    conflictingDefinitions.exchanges[0].type = "fanout";
    conflictingDefinitions.queues[0].arguments = { "x-definition-conflict": "ignored" };
    const repeated = await request(server, "/api/definitions", {
      username: "guest",
      password: "guest",
      method: "POST",
      jsonBody: conflictingDefinitions,
    });
    assert.equal(repeated.response.status, 204);
    const importedExchange = (await server.getBroker("tenant").listExchanges())
      .find((exchange) => exchange.name === "tenant-events");
    assert.equal(importedExchange.options.type, "topic");
    const importedQueue = (await server.getBroker("tenant").listQueues())
      .find((queue) => queue.name === "tenant-orders");
    assert.equal(importedQueue.options.arguments.some(([name]) => name === "x-definition-conflict"), false);

    const multipart = new FormData();
    multipart.set("file", new Blob([JSON.stringify({})], { type: "application/json" }), "definitions.json");
    const response = await fetch(managementUrl(server, "/api/definitions"), {
      method: "POST",
      headers: { authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}` },
      body: multipart,
    });
    assert.equal(response.status, 204);

    const missingVhost = await request(server, "/api/definitions", {
      username: "guest",
      password: "guest",
      method: "POST",
      jsonBody: { queues: [{ name: "orphaned", durable: true, auto_delete: false, arguments: {} }] },
    });
    assert.equal(missingVhost.response.status, 400);
    assert.equal((await server.broker.listQueues()).some((queue) => queue.name === "orphaned"), false);
    const acceptedParameters = await request(server, "/api/definitions", {
      username: "guest",
      password: "guest",
      method: "POST",
      jsonBody: {
        parameters: [{ component: "example", vhost: "/", name: "configuration", value: { enabled: true } }],
        global_parameters: [{ name: "cluster-label", value: "local" }],
      },
    });
    assert.equal(acceptedParameters.response.status, 204);
    const parameter = await request(server, "/api/parameters/example/%2F/configuration", {
      username: "guest",
      password: "guest",
    });
    assert.deepEqual(parameter.body.value, { enabled: true });
  }, {
    users: { guest: "guest" },
  });
});

test("manages runtime parameters and applies virtual-host queue limits", async () => {
  await withManagement(async (server) => {
    const parameterPath = "/api/parameters/example/%2F/configuration";
    const createParameter = await request(server, parameterPath, {
      username: "guest",
      password: "guest",
      method: "PUT",
      jsonBody: { value: { enabled: true, targets: ["alpha", "beta"] } },
    });
    assert.equal(createParameter.response.status, 201);
    const parameter = await request(server, parameterPath, { username: "guest", password: "guest" });
    assert.deepEqual(parameter.body, {
      component: "example",
      vhost: "/",
      name: "configuration",
      value: { enabled: true, targets: ["alpha", "beta"] },
    });
    const componentParameters = await request(server, "/api/parameters/example", {
      username: "guest",
      password: "guest",
    });
    assert.equal(componentParameters.body.length, 1);

    const globalParameter = await request(server, "/api/global-parameters/cluster-label", {
      username: "guest",
      password: "guest",
      method: "PUT",
      jsonBody: { value: "local" },
    });
    assert.equal(globalParameter.response.status, 201);
    const globalRead = await request(server, "/api/global-parameters", { username: "guest", password: "guest" });
    assert.deepEqual(globalRead.body, [{ name: "cluster-label", value: "local" }]);

    const queueLimit = await request(server, "/api/vhost-limits/%2F/max-queues", {
      username: "guest",
      password: "guest",
      method: "PUT",
      jsonBody: { value: 1 },
    });
    assert.equal(queueLimit.response.status, 204);
    const listedLimits = await request(server, "/api/vhost-limits", { username: "guest", password: "guest" });
    assert.deepEqual(listedLimits.body, [{ vhost: "/", value: { "max-queues": 1 } }]);

    await server.broker.declareQueue("limit-first", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "vhost-limit-test", false);
    await assert.rejects(server.broker.declareQueue("limit-second", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "vhost-limit-test", false), (error) => error.replyCode === 406 && /queue limit in vhost/.test(error.message));
    const redeclare = await server.broker.declareQueue("limit-first", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "vhost-limit-test", false);
    assert.equal(redeclare.name, "limit-first");

    const deleteLimit = await request(server, "/api/vhost-limits/%2F/max-queues", {
      username: "guest",
      password: "guest",
      method: "DELETE",
    });
    assert.equal(deleteLimit.response.status, 204);
    const secondQueue = await server.broker.declareQueue("limit-second", {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [],
    }, "vhost-limit-test", false);
    assert.equal(secondQueue.name, "limit-second");

    const deleteParameter = await request(server, parameterPath, {
      username: "guest",
      password: "guest",
      method: "DELETE",
    });
    assert.equal(deleteParameter.response.status, 204);
    const missingParameter = await request(server, parameterPath, { username: "guest", password: "guest" });
    assert.equal(missingParameter.response.status, 404);
  });
});

test("persists runtime parameters and virtual-host limits", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-runtime-parameters-"));
  const options = { dataDirectory };
  try {
    await withManagement(async (server) => {
      const parameter = await request(server, "/api/parameters/example/%2F/persistent", {
        username: "guest",
        password: "guest",
        method: "PUT",
        jsonBody: { value: { revision: 3 } },
      });
      assert.equal(parameter.response.status, 201);
      const limit = await request(server, "/api/vhost-limits/%2F/max-queues", {
        username: "guest",
        password: "guest",
        method: "PUT",
        jsonBody: { value: 0 },
      });
      assert.equal(limit.response.status, 204);
      const clusterName = await request(server, "/api/cluster-name", {
        username: "guest",
        password: "guest",
        method: "PUT",
        jsonBody: { name: "persistent orders cluster" },
      });
      assert.equal(clusterName.response.status, 204);
    }, options);
    await withManagement(async (server) => {
      const parameter = await request(server, "/api/parameters/example/%2F/persistent", {
        username: "guest",
        password: "guest",
      });
      assert.deepEqual(parameter.body.value, { revision: 3 });
      const limits = await request(server, "/api/vhost-limits/%2F", { username: "guest", password: "guest" });
      assert.deepEqual(limits.body, [{ vhost: "/", value: { "max-queues": 0 } }]);
      const clusterName = await request(server, "/api/cluster-name", {
        username: "guest",
        password: "guest",
      });
      assert.deepEqual(clusterName.body, { name: "persistent orders cluster" });
      await assert.rejects(server.broker.declareQueue("blocked-after-restart", {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: [],
      }, "runtime-parameter-persistence", false), (error) => error.replyCode === 406);
    }, options);
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("creates, persists, and deletes virtual hosts through the Management API", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-management-vhosts-"));
  const options = { dataDirectory };
  try {
    await withManagement(async (server) => {
      const rootQueue = await server.broker.declareQueue("root-before-vhost-delete", {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: [],
      }, "management-vhost-root-test", false);
      await server.broker.publish("", rootQueue.name, {
        id: "root-message-before-vhost-delete",
        body: Buffer.from("root data"),
        properties: { deliveryMode: 2 },
        exchange: "",
        routingKey: rootQueue.name,
        redelivered: false,
        deliveryAttempted: false,
      });
      const create = await request(server, "/api/vhosts/tenant-a", {
        username: "guest",
        password: "guest",
        method: "PUT",
        jsonBody: {
          description: "Tenant A",
          tags: "production,blue",
          default_queue_type: "quorum",
          protected_from_deletion: true,
          tracing: true,
        },
      });
      assert.equal(create.response.status, 201);
      assert.equal(create.response.headers.get("location"), "/api/vhosts/tenant-a");
      const details = await request(server, "/api/vhosts/tenant-a", { username: "guest", password: "guest" });
      assert.equal(details.body.description, "Tenant A");
      assert.equal(details.body.tags, "production,blue");
      assert.equal(details.body.default_queue_type, "quorum");
      assert.equal(details.body.protected_from_deletion, true);
      assert.equal(details.body.tracing, true);
      assert.equal(server.getBroker("tenant-a").defaultQueueType, "quorum");
      const tracing = await request(server, "/api/vhosts/tenant-a", {
        username: "guest",
        password: "guest",
        method: "PUT",
        jsonBody: { tracing: true },
      });
      assert.equal(tracing.response.status, 204);
      assert.equal((await request(server, "/api/vhosts/tenant-a", {
        username: "guest",
        password: "guest",
      })).body.tracing, true);
      assert.equal((await request(server, "/api/vhosts/%2F", {
        username: "guest",
        password: "guest",
      })).body.tracing, false);
      const user = await request(server, "/api/users/tenant-user", {
        username: "guest",
        password: "guest",
        method: "PUT",
        jsonBody: { password: "tenant-secret", tags: ["management"] },
      });
      assert.equal(user.response.status, 201);
      const permission = await request(server, "/api/permissions/tenant-a/tenant-user", {
        username: "guest",
        password: "guest",
        method: "PUT",
        jsonBody: { configure: ".*", write: ".*", read: ".*" },
      });
      assert.equal(permission.response.status, 201);
      const protectedDelete = await request(server, "/api/vhosts/tenant-a", {
        username: "guest",
        password: "guest",
        method: "DELETE",
      });
      assert.equal(protectedDelete.response.status, 400);

      const update = await request(server, "/api/vhosts/tenant-a", {
        username: "guest",
        password: "guest",
        method: "PUT",
        jsonBody: { protected_from_deletion: false, default_queue_type: "classic" },
      });
      assert.equal(update.response.status, 204);
      assert.equal((await request(server, "/api/vhosts/tenant-a", {
        username: "guest",
        password: "guest",
      })).body.tracing, true);
      const broker = server.getBroker("tenant-a");
      assert.equal(broker.defaultQueueType, "classic");
      const policy = await request(server, "/api/policies/tenant-a/tenant-queue-limit", {
        username: "guest",
        password: "guest",
        method: "PUT",
        jsonBody: {
          pattern: "^durable-tenant-queue$",
          definition: { "max-length": 3 },
          priority: 5,
          "apply-to": "queues",
        },
      });
      assert.equal(policy.response.status, 201);
      const tenantQueue = await broker.declareQueue("durable-tenant-queue", {
        durable: true,
        exclusive: false,
        autoDelete: false,
        arguments: [],
      }, "management-vhost-persistence", false);
      assert.equal(
        tenantQueue.options.arguments.find(([name]) => name === "x-max-length")?.[1].value,
        3,
      );
      await broker.publish("", "durable-tenant-queue", {
        id: "durable-tenant-message",
        body: Buffer.from("tenant data"),
        properties: { deliveryMode: 2 },
        exchange: "",
        routingKey: "durable-tenant-queue",
        redelivered: false,
        deliveryAttempted: false,
      });
    }, options);

    await withManagement(async (server) => {
      const details = await request(server, "/api/vhosts/tenant-a", { username: "guest", password: "guest" });
      assert.equal(details.response.status, 200);
      assert.equal(details.body.description, "Tenant A");
      assert.equal(details.body.tracing, false);
      assert.equal(details.body.queues, 1);
      assert.equal(details.body.messages, 1);
      const broker = server.getBroker("tenant-a");
      assert.equal((await broker.listQueues()).some((queue) => queue.name === "durable-tenant-queue"), true);
      const address = server.address();
      const rootConnection = await amqp.connect({
        hostname: "127.0.0.1",
        port: address.port,
        username: "guest",
        password: "guest",
        vhost: "/",
      });
      rootConnection.on("error", () => undefined);
      const rootConnectionClosed = new Promise((resolve) => rootConnection.once("close", resolve));
      const tenantConnection = await amqp.connect({
        hostname: "127.0.0.1",
        port: address.port,
        username: "tenant-user",
        password: "tenant-secret",
        vhost: "tenant-a",
      });
      tenantConnection.on("error", () => undefined);
      const tenantConnectionClosed = new Promise((resolve) => tenantConnection.once("close", resolve));

      const remove = await request(server, "/api/vhosts/tenant-a", {
        username: "guest",
        password: "guest",
        method: "DELETE",
      });
      assert.equal(remove.response.status, 204);
      let tenantConnectionCloseTimer;
      await Promise.race([
        tenantConnectionClosed,
        new Promise((_, reject) => {
          tenantConnectionCloseTimer = setTimeout(
            () => reject(new Error("Virtual host deletion left its connection open")),
            5_000,
          );
        }),
      ]);
      clearTimeout(tenantConnectionCloseTimer);
      assert.equal((await request(server, "/api/vhosts/tenant-a", {
        username: "guest",
        password: "guest",
      })).response.status, 404);
      const virtualHosts = await request(server, "/api/vhosts", { username: "guest", password: "guest" });
      assert.deepEqual(virtualHosts.body.map((virtualHost) => virtualHost.name), ["/"]);
      const userPermissions = await request(server, "/api/users/tenant-user/permissions", {
        username: "guest",
        password: "guest",
      });
      assert.equal(userPermissions.body.some((permission) => permission.vhost === "tenant-a"), false);
      const removeDefault = await request(server, "/api/vhosts/%2F", {
        username: "guest",
        password: "guest",
        method: "DELETE",
      });
      assert.equal(removeDefault.response.status, 204);
      assert.equal((await request(server, "/api/vhosts/%2F", { username: "guest", password: "guest" })).response.status, 404);
      let rootConnectionCloseTimer;
      await Promise.race([
        rootConnectionClosed,
        new Promise((_, reject) => {
          rootConnectionCloseTimer = setTimeout(
            () => reject(new Error("Default virtual host deletion left its connection open")),
            5_000,
          );
        }),
      ]);
      clearTimeout(rootConnectionCloseTimer);
    }, options);

    await withManagement(async (server) => {
      const createdAgain = await request(server, "/api/vhosts/tenant-a", {
        username: "guest",
        password: "guest",
        method: "PUT",
      });
      assert.equal(createdAgain.response.status, 201);
      assert.equal((await server.getBroker("tenant-a").listQueues()).length, 0);
      const policies = await request(server, "/api/policies/tenant-a", { username: "guest", password: "guest" });
      assert.deepEqual(policies.body, []);
      const recreateDefault = await request(server, "/api/vhosts/%2F", {
        username: "guest",
        password: "guest",
        method: "PUT",
        jsonBody: { description: "Default virtual host" },
      });
      assert.equal(recreateDefault.response.status, 201);
      assert.equal((await server.getBroker("/").listQueues()).length, 0);
    }, { ...options, virtualHosts: ["/", "tenant-a"] });

    await withManagement(async (server) => {
      assert.equal((await server.getBroker("/").listQueues()).length, 0);
      assert.equal((await server.getBroker("tenant-a").listQueues()).length, 0);
    }, options);
  } finally {
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("routes RabbitMQ firehose publish and delivery events through the trace exchange", async () => {
  await withManagement(async (server) => {
    const address = server.address();
    const connection = await amqp.connect({ hostname: "127.0.0.1", port: address.port });
    try {
      const channel = await connection.createChannel();
      const work = await channel.assertQueue("firehose-work");
      const trace = await channel.assertQueue("firehose-events");
      await channel.bindQueue(trace.queue, "amq.rabbitmq.trace", "publish.#");
      await channel.bindQueue(trace.queue, "amq.rabbitmq.trace", "deliver.#");

      const workDelivery = new Promise((resolve) => {
        void channel.consume(work.queue, (message) => {
          if (message === null) return;
          channel.ack(message);
          resolve(message);
        });
      });
      const traceEventsPromise = new Promise((resolve, reject) => {
        const events = [];
        const timer = setTimeout(() => reject(new Error("Firehose did not report both message events")), 5_000);
        void channel.consume(trace.queue, (message) => {
          if (message === null) return;
          events.push(message);
          if (events.length === 2) {
            clearTimeout(timer);
            resolve(events);
          }
        }, { noAck: true });
      });

      const enable = await request(server, "/api/vhosts/%2F", {
        username: "guest",
        password: "guest",
        method: "PUT",
        jsonBody: { tracing: true },
      });
      assert.equal(enable.response.status, 204);
      assert.equal((await request(server, "/api/vhosts/%2F", {
        username: "guest",
        password: "guest",
      })).body.tracing, true);

      channel.publish("", work.queue, Buffer.from("firehose payload"), {
        correlationId: "firehose-correlation",
        headers: { client_marker: "retained" },
      });
      const [workMessage, traceEvents] = await Promise.all([workDelivery, traceEventsPromise]);
      await new Promise((resolve) => setTimeout(resolve, 50));
      assert.equal(workMessage.content.toString(), "firehose payload");
      assert.equal(traceEvents.length, 2);
      const publishEvent = traceEvents.find((message) => message.fields.routingKey.startsWith("publish."));
      const deliveryEvent = traceEvents.find((message) => message.fields.routingKey === "deliver.firehose-work");
      assert.ok(publishEvent);
      assert.ok(deliveryEvent);
      assert.equal(publishEvent.content.toString(), "firehose payload");
      assert.equal(deliveryEvent.content.toString(), "firehose payload");
      assert.equal(publishEvent.properties.headers.exchange_name, "");
      assert.deepEqual(publishEvent.properties.headers.routing_keys, ["firehose-work"]);
      assert.deepEqual(publishEvent.properties.headers.routed_queues, ["firehose-work"]);
      assert.equal(publishEvent.properties.headers.properties.correlation_id, "firehose-correlation");
      assert.equal(publishEvent.properties.headers.properties.headers.client_marker, "retained");
      assert.equal(publishEvent.properties.headers.vhost, "/");
      assert.equal(publishEvent.properties.headers.user, "guest");
      assert.equal(publishEvent.properties.headers.channel, 1);
      assert.ok(publishEvent.properties.headers.connection.length > 0);
      assert.equal(deliveryEvent.properties.headers.redelivered, 0);
      assert.equal(deliveryEvent.properties.headers.user, "guest");

      const disable = await request(server, "/api/vhosts/%2F", {
        username: "guest",
        password: "guest",
        method: "PUT",
        jsonBody: { tracing: false },
      });
      assert.equal(disable.response.status, 204);
      assert.equal((await request(server, "/api/vhosts/%2F", {
        username: "guest",
        password: "guest",
      })).body.tracing, false);
    } finally {
      await connection.close();
    }
  });
});

test("lists AMQP consumers with queue and channel details", async () => {
  await withManagement(async (server) => {
    const address = server.address();
    const connection = await amqp.connect({ hostname: "127.0.0.1", port: address.port });
    try {
      const channel = await connection.createChannel();
      const { queue } = await channel.assertQueue("management-consumer-list");
      await channel.prefetch(7);
      await channel.consume(queue, () => undefined, {
        consumerTag: "management-consumer-list-tag",
        arguments: { "x-priority": 3 },
      });

      const allConsumers = await request(server, "/api/consumers", { username: "guest", password: "guest" });
      assert.equal(allConsumers.response.status, 200);
      assert.equal(allConsumers.body.length, 1);
      assert.deepEqual(allConsumers.body[0].queue, { name: queue, vhost: "/" });
      assert.equal(allConsumers.body[0].consumer_tag, "management-consumer-list-tag");
      assert.equal(allConsumers.body[0].ack_required, true);
      assert.equal(allConsumers.body[0].active, true);
      assert.equal(allConsumers.body[0].activity_status, "up");
      assert.equal(allConsumers.body[0].prefetch_count, 7);
      assert.equal(allConsumers.body[0].arguments["x-priority"], 3);
      assert.equal(allConsumers.body[0].channel_details.user, "guest");
      assert.equal(allConsumers.body[0].channel_details.number, channel.ch);

      const virtualHostConsumers = await request(server, "/api/consumers/%2F", {
        username: "guest",
        password: "guest",
      });
      assert.equal(virtualHostConsumers.body.length, 1);
      const queueDetails = await request(server, "/api/queues/%2F/management-consumer-list", {
        username: "guest",
        password: "guest",
      });
      assert.equal(queueDetails.body.consumer_details.length, 1);
      assert.equal(queueDetails.body.consumer_details[0].consumer_tag, "management-consumer-list-tag");

      const firstPage = await request(server, "/api/consumers?page=1&page_size=1", {
        username: "guest",
        password: "guest",
      });
      assert.equal(firstPage.body.length, 1);
    } finally {
      await connection.close();
    }
  });
});

test("scopes consumer details to the authenticated management user", async () => {
  await withManagement(async (server) => {
    const address = server.address();
    const guestConnection = await amqp.connect({ hostname: "127.0.0.1", port: address.port });
    let guestConnectionClosed = false;
    guestConnection.once("close", () => { guestConnectionClosed = true; });
    const operatorConnection = await amqp.connect({
      hostname: "127.0.0.1",
      port: address.port,
      username: "operator",
      password: "operator-secret",
    });
    try {
      const guestChannel = await guestConnection.createChannel();
      const operatorChannel = await operatorConnection.createChannel();
      const { queue } = await guestChannel.assertQueue("management-consumer-visibility");
      await guestChannel.consume(queue, () => undefined, { consumerTag: "guest-consumer" });
      await operatorChannel.consume(queue, () => undefined, { consumerTag: "operator-consumer" });

      const operatorConsumers = await request(server, "/api/consumers", {
        username: "operator",
        password: "operator-secret",
      });
      assert.deepEqual(operatorConsumers.body.map((consumer) => consumer.consumer_tag), ["operator-consumer"]);
      const operatorConnections = await request(server, "/api/connections", {
        username: "operator",
        password: "operator-secret",
      });
      assert.deepEqual(operatorConnections.body.map((connection) => connection.user), ["operator"]);
      const operatorChannels = await request(server, "/api/channels", {
        username: "operator",
        password: "operator-secret",
      });
      assert.equal(operatorChannels.body.length, 1);
      assert.equal(operatorChannels.body[0].user, "operator");
      const operatorQueueDetails = await request(server, "/api/queues/%2F/management-consumer-visibility", {
        username: "operator",
        password: "operator-secret",
      });
      assert.deepEqual(
        operatorQueueDetails.body.consumer_details.map((consumer) => consumer.consumer_tag),
        ["operator-consumer"],
      );

      const monitoringConsumers = await request(server, "/api/consumers", {
        username: "monitor",
        password: "monitor-secret",
      });
      assert.deepEqual(
        monitoringConsumers.body.map((consumer) => consumer.consumer_tag).sort(),
        ["guest-consumer", "operator-consumer"],
      );
      const monitoringConnections = await request(server, "/api/connections", {
        username: "monitor",
        password: "monitor-secret",
      });
      assert.deepEqual(monitoringConnections.body.map((connection) => connection.user).sort(), ["guest", "operator"]);

      const operatorClosePromise = new Promise((resolve) => operatorConnection.once("close", resolve));
      operatorConnection.on("error", () => undefined);
      const otherUserClose = await request(server, "/api/connections/username/guest", {
        username: "operator",
        password: "operator-secret",
        method: "DELETE",
      });
      assert.equal(otherUserClose.response.status, 204);
      assert.equal(guestConnectionClosed, false);
      const ownUserClose = await request(server, "/api/connections/username/operator", {
        username: "operator",
        password: "operator-secret",
        method: "DELETE",
      });
      assert.equal(ownUserClose.response.status, 204);
      await operatorClosePromise;
    } finally {
      await Promise.all([
        guestConnection.close().catch(() => undefined),
        operatorConnection.close().catch(() => undefined),
      ]);
    }
  }, {
    users: { guest: "guest", operator: "operator-secret", monitor: "monitor-secret" },
    userTags: { operator: ["management"], monitor: ["monitoring"] },
    permissions: {
      guest: { "/": { configure: ".*", write: ".*", read: ".*" } },
      operator: { "/": { configure: ".*", write: ".*", read: ".*" } },
      monitor: { "/": { configure: ".*", write: ".*", read: ".*" } },
    },
  });
});

test("declares, binds, purges, and deletes topology through the HTTP API", async () => {
  await withManagement(async (server) => {
    const auth = { username: "guest", password: "guest" };
    const queuePath = "/api/queues/%2F/http-orders";
    const exchangePath = "/api/exchanges/%2F/http-orders";
    const queueDeclaration = await request(server, queuePath, {
      ...auth,
      method: "PUT",
      jsonBody: {
        durable: true,
        arguments: {
          "x-management-note": "owned by the HTTP API",
          "x-nested": { priority: 3, enabled: true },
          "x-list": ["first", 2],
        },
      },
    });
    assert.equal(queueDeclaration.response.status, 201);
    const repeatedQueueDeclaration = await request(server, queuePath, {
      ...auth,
      method: "PUT",
      jsonBody: {
        durable: true,
        arguments: {
          "x-management-note": "owned by the HTTP API",
          "x-nested": { priority: 3, enabled: true },
          "x-list": ["first", 2],
        },
      },
    });
    assert.equal(repeatedQueueDeclaration.response.status, 204);
    const queue = await request(server, queuePath, auth);
    assert.equal(queue.body.durable, true);
    assert.deepEqual(queue.body.arguments, {
      "x-management-note": "owned by the HTTP API",
      "x-nested": { priority: 3, enabled: true },
      "x-list": ["first", 2],
      "x-queue-type": "classic",
    });

    const exchangeDeclaration = await request(server, exchangePath, {
      ...auth,
      method: "PUT",
      jsonBody: { type: "topic", durable: true },
    });
    assert.equal(exchangeDeclaration.response.status, 201);
    const repeatedExchangeDeclaration = await request(server, exchangePath, {
      ...auth,
      method: "PUT",
      jsonBody: { type: "topic", durable: true },
    });
    assert.equal(repeatedExchangeDeclaration.response.status, 204);

    const bindingPath = "/api/bindings/%2F/e/http-orders/q/http-orders";
    const bindingCreation = await request(server, bindingPath, {
      ...auth,
      method: "POST",
      jsonBody: { routing_key: "orders.#", arguments: { "x-binding-label": "management" } },
    });
    assert.equal(bindingCreation.response.status, 201);
    const bindingLocation = bindingCreation.response.headers.get("location");
    assert.ok(bindingLocation);
    const bindingList = await request(server, bindingPath, auth);
    assert.equal(bindingList.body.length, 1);
    assert.match(bindingList.body[0].properties_key, /^orders\.%23~/);
    assert.deepEqual(bindingList.body[0].arguments, { "x-binding-label": "management" });
    const bindingDetails = await request(server, bindingLocation, auth);
    assert.equal(bindingDetails.response.status, 200);
    assert.equal(bindingDetails.body.routing_key, "orders.#");

    const exchangeBindingPath = "/api/bindings/%2F/e/http-orders/e/http-orders-target";
    const targetExchange = await request(server, "/api/exchanges/%2F/http-orders-target", {
      ...auth,
      method: "PUT",
      jsonBody: { type: "fanout", durable: true },
    });
    assert.equal(targetExchange.response.status, 201);
    const exchangeBinding = await request(server, exchangeBindingPath, {
      ...auth,
      method: "POST",
      jsonBody: { routing_key: "orders.#" },
    });
    assert.equal(exchangeBinding.response.status, 201);
    const exchangeBindingLocation = exchangeBinding.response.headers.get("location");
    assert.ok(exchangeBindingLocation);
    const exchangeBindingList = await request(server, exchangeBindingPath, auth);
    assert.equal(exchangeBindingList.body.length, 1);
    const exchangeBindingDetails = await request(server, exchangeBindingLocation, auth);
    assert.equal(exchangeBindingDetails.body.destination_type, "exchange");

    const conditionalExchangeDelete = await request(server, exchangePath + "?if-unused=true", {
      ...auth,
      method: "DELETE",
    });
    assert.equal(conditionalExchangeDelete.response.status, 400);
    const bindingDelete = await request(server, bindingLocation, { ...auth, method: "DELETE" });
    assert.equal(bindingDelete.response.status, 204);
    const exchangeBindingDelete = await request(server, exchangeBindingLocation, { ...auth, method: "DELETE" });
    assert.equal(exchangeBindingDelete.response.status, 204);

    const connection = await amqp.connect({ hostname: "127.0.0.1", port: server.address().port });
    try {
      const channel = await connection.createChannel();
      channel.sendToQueue("http-orders", Buffer.from("purge me"));
      await new Promise((resolve) => setTimeout(resolve, 20));
      const conditionalQueueDelete = await request(server, queuePath + "?if-empty=true", {
        ...auth,
        method: "DELETE",
      });
      assert.equal(conditionalQueueDelete.response.status, 400);
      const purge = await request(server, queuePath + "/contents", { ...auth, method: "DELETE" });
      assert.equal(purge.response.status, 204);
      const afterPurge = await request(server, queuePath, auth);
      assert.equal(afterPurge.body.messages_ready, 0);
    } finally {
      await connection.close();
    }

    const exchangeDelete = await request(server, exchangePath, { ...auth, method: "DELETE" });
    assert.equal(exchangeDelete.response.status, 204);
    const targetExchangeDelete = await request(server, "/api/exchanges/%2F/http-orders-target", {
      ...auth,
      method: "DELETE",
    });
    assert.equal(targetExchangeDelete.response.status, 204);
    const queueDelete = await request(server, queuePath, { ...auth, method: "DELETE" });
    assert.equal(queueDelete.response.status, 204);
  });
});

test("rejects unknown fields in management request bodies before applying changes", async () => {
  await withManagement(async (server) => {
    const auth = { username: "guest", password: "guest" };
    const queuePath = "/api/queues/%2F/strict-request-queue";
    const exchangePath = "/api/exchanges/%2F/strict-request-exchange";
    const bindingPath = "/api/bindings/%2F/e/strict-request-exchange/q/strict-request-queue";

    const invalidQueue = await request(server, queuePath, {
      ...auth,
      method: "PUT",
      jsonBody: { durable: true, unexpected: true },
    });
    assert.equal(invalidQueue.response.status, 400);
    assert.equal(invalidQueue.body.error, "bad_request");
    assert.equal((await request(server, queuePath, auth)).response.status, 404);

    const invalidExchange = await request(server, exchangePath, {
      ...auth,
      method: "PUT",
      jsonBody: { type: "direct", unexpected: true },
    });
    assert.equal(invalidExchange.response.status, 400);
    assert.equal((await request(server, exchangePath, auth)).response.status, 404);

    const queue = await request(server, queuePath, {
      ...auth,
      method: "PUT",
      jsonBody: { durable: true, node: "rabbit@localhost" },
    });
    assert.equal(queue.response.status, 201);
    const exchange = await request(server, exchangePath, {
      ...auth,
      method: "PUT",
      jsonBody: { type: "direct", durable: true },
    });
    assert.equal(exchange.response.status, 201);

    const invalidBinding = await request(server, bindingPath, {
      ...auth,
      method: "POST",
      jsonBody: { routing_key: "events", unexpected: true },
    });
    assert.equal(invalidBinding.response.status, 400);
    assert.deepEqual((await request(server, bindingPath, auth)).body, []);
    const binding = await request(server, bindingPath, {
      ...auth,
      method: "POST",
      jsonBody: { routing_key: "events" },
    });
    assert.equal(binding.response.status, 201);

    const publishPath = exchangePath + "/publish";
    const invalidPublish = await request(server, publishPath, {
      ...auth,
      method: "PUT",
      jsonBody: {
        properties: {},
        routing_key: "events",
        payload: "unchanged",
        payload_encoding: "string",
        unexpected: true,
      },
    });
    assert.equal(invalidPublish.response.status, 400);
    const invalidProperty = await request(server, publishPath, {
      ...auth,
      method: "PUT",
      jsonBody: {
        properties: { message_id: "message-1", unexpected: true },
        routing_key: "events",
        payload: "unchanged",
        payload_encoding: "string",
      },
    });
    assert.equal(invalidProperty.response.status, 400);
    const invalidAmqp10Publish = await request(server, publishPath, {
      ...auth,
      method: "PUT",
      jsonBody: {
        protocol: "amqp",
        properties: {},
        routing_key: "events",
        payload: "unchanged",
        payload_encoding: "string",
        unexpected: true,
      },
    });
    assert.equal(invalidAmqp10Publish.response.status, 400);

    const published = await request(server, publishPath, {
      ...auth,
      method: "PUT",
      jsonBody: {
        properties: { headers: { source: "management" } },
        routing_key: "events",
        payload: "preserved",
        payload_encoding: "string",
      },
    });
    assert.deepEqual(published.body, { routed: true });
    const getPath = queuePath + "/get";
    const invalidGet = await request(server, getPath, {
      ...auth,
      method: "POST",
      jsonBody: { count: 1, ackmode: "ack_requeue_false", encoding: "auto", unexpected: true },
    });
    assert.equal(invalidGet.response.status, 400);
    const fetched = await request(server, getPath, {
      ...auth,
      method: "POST",
      jsonBody: { count: 1, ackmode: "ack_requeue_false", encoding: "auto" },
    });
    assert.equal(fetched.response.status, 200);
    assert.equal(fetched.body[0].payload, "preserved");
    assert.deepEqual(fetched.body[0].properties.headers, { source: "management" });
  });
});

test("publishes and retrieves messages through the Management HTTP API", async () => {
  await withManagement(async (server) => {
    const auth = { username: "guest", password: "guest" };
    const queuePath = "/api/queues/%2F/management-message-queue";
    const exchangePath = "/api/exchanges/%2F/management-message-exchange";
    const getPath = queuePath + "/get";
    const queue = await request(server, queuePath, { ...auth, method: "PUT", jsonBody: { durable: true } });
    assert.equal(queue.response.status, 201);
    const exchange = await request(server, exchangePath, {
      ...auth,
      method: "PUT",
      jsonBody: { type: "direct", durable: true },
    });
    assert.equal(exchange.response.status, 201);
    const binding = await request(server, "/api/bindings/%2F/e/management-message-exchange/q/management-message-queue", {
      ...auth,
      method: "POST",
      jsonBody: { routing_key: "events.created" },
    });
    assert.equal(binding.response.status, 201);

    const published = await request(server, exchangePath + "/publish", {
      ...auth,
      method: "PUT",
      jsonBody: {
        properties: {
          content_type: "text/plain",
          delivery_mode: 2,
          priority: 4,
          headers: { source: "http", optional: null },
          message_id: "management-message-1",
          timestamp: 1_700_000_000,
        },
        routing_key: "events.created",
        payload: "Grüße",
        payload_encoding: "string",
      },
    });
    assert.equal(published.response.status, 200);
    assert.deepEqual(published.body, { routed: true });

    const ackRequeue = await request(server, getPath, {
      ...auth,
      method: "POST",
      jsonBody: { count: 1, ackmode: "ack_requeue_true", encoding: "auto" },
    });
    assert.equal(ackRequeue.response.status, 200);
    assert.equal(ackRequeue.body[0].payload, "Grüße");
    assert.equal(ackRequeue.body[0].payload_encoding, "string");
    assert.equal(ackRequeue.body[0].payload_bytes, Buffer.byteLength("Grüße"));
    assert.equal(ackRequeue.body[0].redelivered, false);
    assert.equal(ackRequeue.body[0].message_count, 0);
    assert.deepEqual(ackRequeue.body[0].properties, {
      content_type: "text/plain",
      headers: { source: "http", optional: null },
      delivery_mode: 2,
      priority: 4,
      message_id: "management-message-1",
      timestamp: 1_700_000_000,
    });

    const rejectRequeue = await request(server, getPath, {
      ...auth,
      method: "POST",
      jsonBody: { count: 1, ackmode: "reject_requeue_true", encoding: "auto", truncate: 4 },
    });
    assert.equal(rejectRequeue.body[0].payload, "Grü");
    assert.equal(rejectRequeue.body[0].redelivered, true);
    assert.equal(rejectRequeue.body[0].payload_bytes, Buffer.byteLength("Grüße"));

    const reject = await request(server, getPath, {
      ...auth,
      method: "POST",
      jsonBody: { count: 1, ackmode: "reject_requeue_false", encoding: "base64" },
    });
    assert.equal(reject.body[0].redelivered, true);
    const empty = await request(server, getPath, {
      ...auth,
      method: "POST",
      jsonBody: { count: 1, ackmode: "ack_requeue_false", encoding: "auto" },
    });
    assert.deepEqual(empty.body, []);

    const binaryPublish = await request(server, exchangePath + "/publish", {
      ...auth,
      method: "PUT",
      jsonBody: {
        properties: {},
        routing_key: "events.created",
        payload: "AP8=",
        payload_encoding: "base64",
      },
    });
    assert.deepEqual(binaryPublish.body, { routed: true });
    const binaryGet = await request(server, getPath, {
      ...auth,
      method: "POST",
      jsonBody: { count: 1, ackmode: "ack_requeue_false", encoding: "auto" },
    });
    assert.equal(binaryGet.body[0].payload, "AP8=");
    assert.equal(binaryGet.body[0].payload_encoding, "base64");
    assert.equal(binaryGet.body[0].payload_bytes, 2);

    const defaultExchangePublish = await request(server, "/api/exchanges/%2F//publish", {
      ...auth,
      method: "PUT",
      jsonBody: {
        properties: {},
        routing_key: "management-message-queue",
        payload: "default exchange",
        payload_encoding: "string",
      },
    });
    assert.deepEqual(defaultExchangePublish.body, { routed: true });
    const defaultExchangeGet = await request(server, getPath, {
      ...auth,
      method: "POST",
      jsonBody: { count: 1, ackmode: "ack_requeue_false", encoding: "auto" },
    });
    assert.equal(defaultExchangeGet.body[0].exchange, "");
    assert.equal(defaultExchangeGet.body[0].routing_key, "management-message-queue");
    assert.equal(defaultExchangeGet.body[0].payload, "default exchange");

    const unrouted = await request(server, exchangePath + "/publish", {
      ...auth,
      method: "PUT",
      jsonBody: {
        properties: {},
        routing_key: "events.missing",
        payload: "unused",
        payload_encoding: "string",
      },
    });
    assert.deepEqual(unrouted.body, { routed: false });

    const invalidBase64 = await request(server, exchangePath + "/publish", {
      ...auth,
      method: "PUT",
      jsonBody: { properties: {}, routing_key: "events.created", payload: "not base64!", payload_encoding: "base64" },
    });
    assert.equal(invalidBase64.response.status, 400);
    const invalidCount = await request(server, getPath, {
      ...auth,
      method: "POST",
      jsonBody: { count: 1_001, ackmode: "ack_requeue_false", encoding: "auto" },
    });
    assert.equal(invalidCount.response.status, 400);
    const invalidAckMode = await request(server, getPath, {
      ...auth,
      method: "POST",
      jsonBody: { count: 1, ackmode: "invalid", encoding: "auto" },
    });
    assert.equal(invalidAckMode.response.status, 400);
  });
});

test("applies resource and topic permissions to management message operations", async () => {
  await withManagement(async (server) => {
    const guest = { username: "guest", password: "guest" };
    const limited = { username: "limited", password: "secret" };
    await request(server, "/api/queues/%2F/allowed-queue", {
      ...guest,
      method: "PUT",
      jsonBody: { durable: true },
    });
    await request(server, "/api/queues/%2F/blocked-queue", {
      ...guest,
      method: "PUT",
      jsonBody: { durable: true },
    });
    await request(server, "/api/exchanges/%2F/allowed-exchange", {
      ...guest,
      method: "PUT",
      jsonBody: { type: "topic", durable: true },
    });
    await request(server, "/api/bindings/%2F/e/allowed-exchange/q/allowed-queue", {
      ...guest,
      method: "POST",
      jsonBody: { routing_key: "public.orders" },
    });

    const deniedPublish = await request(server, "/api/exchanges/%2F/allowed-exchange/publish", {
      ...limited,
      method: "PUT",
      jsonBody: {
        properties: {},
        routing_key: "private.orders",
        payload: "denied",
        payload_encoding: "string",
      },
    });
    assert.equal(deniedPublish.response.status, 403);
    const allowedPublish = await request(server, "/api/exchanges/%2F/allowed-exchange/publish", {
      ...limited,
      method: "PUT",
      jsonBody: {
        properties: {},
        routing_key: "public.orders",
        payload: "allowed",
        payload_encoding: "string",
      },
    });
    assert.deepEqual(allowedPublish.body, { routed: true });

    const deniedGet = await request(server, "/api/queues/%2F/blocked-queue/get", {
      ...limited,
      method: "POST",
      jsonBody: { count: 1, ackmode: "ack_requeue_false", encoding: "auto" },
    });
    assert.equal(deniedGet.response.status, 403);
    const allowedGet = await request(server, "/api/queues/%2F/allowed-queue/get", {
      ...limited,
      method: "POST",
      jsonBody: { count: 1, ackmode: "ack_requeue_false", encoding: "auto" },
    });
    assert.equal(allowedGet.response.status, 200);
    assert.equal(allowedGet.body[0].payload, "allowed");
  }, {
    users: { guest: "guest", limited: "secret" },
    userTags: { limited: ["management"] },
    permissions: {
      guest: {
        "/": { configure: ".*", write: ".*", read: ".*" },
      },
      limited: {
        "/": {
          configure: "^(allowed-queue|blocked-queue|allowed-exchange)$",
          write: "^allowed-exchange$",
          read: "^allowed-queue$",
        },
      },
    },
    topicPermissions: {
      limited: {
        "/": {
          "allowed-exchange": { write: "^public\\.", read: "^$" },
        },
      },
    },
  });
});

test("supports AMQP 1.0 message sections and modify settlement through the Management HTTP API", async () => {
  await withManagement(async (server) => {
    const auth = { username: "guest", password: "guest" };
    const exchangePath = "/api/exchanges/%2F/management-amqp10-exchange";
    const queuePath = "/api/queues/%2F/management-amqp10-queue";
    const quorumQueuePath = "/api/queues/%2F/management-amqp10-quorum";
    const getBody = { count: 1, encoding: "auto", protocol: "amqp" };
    const exchange = await request(server, exchangePath, {
      ...auth,
      method: "PUT",
      jsonBody: { type: "direct", durable: true },
    });
    assert.equal(exchange.response.status, 201);
    const queue = await request(server, queuePath, {
      ...auth,
      method: "PUT",
      jsonBody: { durable: true },
    });
    assert.equal(queue.response.status, 201);
    const quorumQueue = await request(server, quorumQueuePath, {
      ...auth,
      method: "PUT",
      jsonBody: { durable: true, arguments: { "x-queue-type": "quorum" } },
    });
    assert.equal(quorumQueue.response.status, 201);
    const ordinaryBinding = await request(server, "/api/bindings/%2F/e/management-amqp10-exchange/q/management-amqp10-queue", {
      ...auth,
      method: "POST",
      jsonBody: { routing_key: "amqp10.ordinary" },
    });
    assert.equal(ordinaryBinding.response.status, 201);
    const quorumBinding = await request(server, "/api/bindings/%2F/e/management-amqp10-exchange/q/management-amqp10-quorum", {
      ...auth,
      method: "POST",
      jsonBody: { routing_key: "amqp10.quorum" },
    });
    assert.equal(quorumBinding.response.status, 201);

    const published = await request(server, exchangePath + "/publish", {
      ...auth,
      method: "PUT",
      jsonBody: {
        protocol: "amqp",
        properties: {
          message_id: "message-10",
          user_id: "guest",
          content_type: "text/plain",
          creation_time: 1_700_000_000_000,
        },
        header: { durable: true, priority: 7, ttl: 30_000 },
        message_annotations: { "x-origin": "management" },
        application_properties: { category: "orders", count: 3, enabled: true, optional: null },
        routing_key: "amqp10.ordinary",
        payload: "AMQP 1.0",
        payload_encoding: "string",
      },
    });
    assert.deepEqual(published.body, { routed: true });
    const fetched = await request(server, queuePath + "/get", {
      ...auth,
      method: "POST",
      jsonBody: { ...getBody, ackmode: "ack_requeue_false" },
    });
    assert.equal(fetched.response.status, 200);
    assert.equal(fetched.body[0].payload, "AMQP 1.0");
    assert.equal(fetched.body[0].properties.message_id, "message-10");
    assert.equal(fetched.body[0].properties.user_id, "guest");
    assert.equal(fetched.body[0].properties.creation_time, 1_700_000_000_000);
    assert.deepEqual(fetched.body[0].header, { durable: true, priority: 7, ttl: 30_000 });
    assert.deepEqual(fetched.body[0].application_properties, {
      category: "orders",
      count: 3,
      enabled: true,
      optional: null,
    });
    assert.equal(fetched.body[0].message_annotations["x-origin"], "management");
    assert.equal(fetched.body[0].message_annotations["x-exchange"], "management-amqp10-exchange");

    const quorumPublish = await request(server, exchangePath + "/publish", {
      ...auth,
      method: "PUT",
      jsonBody: {
        protocol: "amqp",
        properties: {},
        message_annotations: { "x-note": "before" },
        routing_key: "amqp10.quorum",
        payload: "modify me",
        payload_encoding: "string",
      },
    });
    assert.deepEqual(quorumPublish.body, { routed: true });
    const modified = await request(server, quorumQueuePath + "/get", {
      ...auth,
      method: "POST",
      jsonBody: {
        ...getBody,
        ackmode: "modify",
        annotations: { "x-note": "after" },
      },
    });
    assert.equal(modified.response.status, 200);
    assert.equal(modified.body[0].message_annotations["x-note"], "before");
    const redelivered = await request(server, quorumQueuePath + "/get", {
      ...auth,
      method: "POST",
      jsonBody: { ...getBody, ackmode: "ack_requeue_false" },
    });
    assert.equal(redelivered.body[0].redelivered, true);
    assert.equal(redelivered.body[0].message_annotations["x-note"], "after");
  });
});

test("applies resource and topic permissions to management topology writes", async () => {
  await withManagement(async (server) => {
    const auth = { username: "limited", password: "secret" };
    const deniedQueue = await request(server, "/api/queues/%2F/blocked", {
      ...auth,
      method: "PUT",
      jsonBody: { durable: true },
    });
    assert.equal(deniedQueue.response.status, 403);

    const queue = await request(server, "/api/queues/%2F/allowed-queue", {
      ...auth,
      method: "PUT",
      jsonBody: { durable: true },
    });
    assert.equal(queue.response.status, 201);
    const exchange = await request(server, "/api/exchanges/%2F/allowed-exchange", {
      ...auth,
      method: "PUT",
      jsonBody: { type: "topic", durable: true },
    });
    assert.equal(exchange.response.status, 201);
    const deniedBinding = await request(server, "/api/bindings/%2F/e/allowed-exchange/q/allowed-queue", {
      ...auth,
      method: "POST",
      jsonBody: { routing_key: "private.orders" },
    });
    assert.equal(deniedBinding.response.status, 403);
    const allowedBinding = await request(server, "/api/bindings/%2F/e/allowed-exchange/q/allowed-queue", {
      ...auth,
      method: "POST",
      jsonBody: { routing_key: "public.orders" },
    });
    assert.equal(allowedBinding.response.status, 201);
    const deniedPurge = await request(server, "/api/queues/%2F/allowed-queue/contents", {
      ...auth,
      method: "DELETE",
    });
    assert.equal(deniedPurge.response.status, 403);
  }, {
    users: { guest: "guest", limited: "secret" },
    userTags: { limited: ["management"] },
    permissions: {
      limited: {
        "/": {
          configure: "^(allowed-queue|allowed-exchange)$",
          write: "^allowed-queue$",
          read: "^allowed-exchange$",
        },
      },
    },
    topicPermissions: {
      limited: {
        "/": {
          "allowed-exchange": { write: "^$", read: "^public\\." },
        },
      },
    },
  });
});

test("enforces management tags and virtual-host access for HTTP API reads", async () => {
  await withManagement(async (server) => {
    const noTag = await request(server, "/api/queues", { username: "reader", password: "secret" });
    assert.equal(noTag.response.status, 403);

    const management = await request(server, "/api/queues", { username: "operator", password: "secret" });
    assert.equal(management.response.status, 200);

    const inaccessible = await request(server, "/api/queues/hidden", { username: "operator", password: "secret" });
    assert.equal(inaccessible.response.status, 404);
  }, {
    users: { guest: "guest", reader: "secret", operator: "secret", colon: "secret:with:colon" },
    userTags: { operator: ["management"] },
    permissions: { operator: { "/": { configure: "^$", write: "^$", read: "^$" } } },
  });
});

test("manages internal users and permissions through the HTTP API", async () => {
  await withManagement(async (server) => {
    const admin = { username: "guest", password: "guest" };
    const hash = await request(server, "/api/auth/hash_password", {
      ...admin,
      method: "POST",
      jsonBody: { password: "runtime-secret" },
    });
    assert.equal(hash.response.status, 200);
    assert.equal(typeof hash.body.ok, "string");

    const invalidHash = await request(server, "/api/users/invalid-hash-user", {
      ...admin,
      method: "PUT",
      jsonBody: { password_hash: "not-a-password-hash", tags: ["management"] },
    });
    assert.equal(invalidHash.response.status, 400);
    assert.equal(invalidHash.body.error, "bad_request");
    const invalidHashUser = await request(server, "/api/users/invalid-hash-user", admin);
    assert.equal(invalidHashUser.response.status, 404);

    const created = await request(server, "/api/users/runtime-user", {
      ...admin,
      method: "PUT",
      jsonBody: { password_hash: hash.body.ok, tags: ["management"] },
    });
    assert.equal(created.response.status, 201);
    assert.equal(created.response.headers.get("location"), "/api/users/runtime-user");

    const user = await request(server, "/api/users/runtime-user", admin);
    assert.deepEqual(user.body, {
      name: "runtime-user",
      hashing_algorithm: "rabbit_password_hashing_sha256",
      has_password: true,
      limits: {},
      tags: ["management"],
    });
    assert.equal("password_hash" in user.body, false);

    const monitorCannotManageUsers = await request(server, "/api/users", {
      username: "monitor",
      password: "monitor-secret",
    });
    assert.equal(monitorCannotManageUsers.response.status, 403);

    const managedUser = await request(server, "/api/whoami", {
      username: "runtime-user",
      password: "runtime-secret",
    });
    assert.deepEqual(managedUser.body, { name: "runtime-user", tags: ["management"] });

    const connection = await amqp.connect({
      hostname: "127.0.0.1",
      port: server.address().port,
      username: "runtime-user",
      password: "runtime-secret",
      heartbeat: 0,
    });
    connection.on("error", () => undefined);
    try {
      const beforePermission = await connection.createChannel();
      await beforePermission.assertQueue("runtime-open-access");
      await beforePermission.close();

      const granted = await request(server, "/api/permissions/%2F/runtime-user", {
        ...admin,
        method: "PUT",
        jsonBody: { configure: "^allowed$", write: "^(allowed|amq\\.topic)$", read: "^allowed$" },
      });
      assert.equal(granted.response.status, 201);
      assert.deepEqual(granted.body, undefined);

      const permission = await request(server, "/api/permissions/%2F/runtime-user", admin);
      assert.deepEqual(permission.body, {
        user: "runtime-user",
        vhost: "/",
        configure: "^allowed$",
        write: "^(allowed|amq\\.topic)$",
        read: "^allowed$",
      });
      const userPermissions = await request(server, "/api/users/runtime-user/permissions", admin);
      assert.equal(userPermissions.body.length, 1);

      const topicPermission = await request(server, "/api/topic-permissions/%2F/runtime-user", {
        ...admin,
        method: "PUT",
        jsonBody: { exchange: "amq.topic", write: "^events\\.", read: "^events\\." },
      });
      assert.equal(topicPermission.response.status, 201);
      const topicPermissionList = await request(server, "/api/topic-permissions", admin);
      assert.deepEqual(topicPermissionList.body, [{
        user: "runtime-user",
        vhost: "/",
        exchange: "amq.topic",
        write: "^events\\.",
        read: "^events\\.",
      }]);
      const userTopicPermissions = await request(server, "/api/users/runtime-user/topic-permissions", admin);
      assert.equal(userTopicPermissions.body.length, 1);
      const vhostTopicPermissions = await request(server, "/api/vhosts/%2F/topic-permissions", admin);
      assert.equal(vhostTopicPermissions.body.length, 1);

      const additionalExchange = await request(server, "/api/exchanges/%2F/runtime-topic-exchange", {
        ...admin,
        method: "PUT",
        jsonBody: { type: "topic", durable: true },
      });
      assert.equal(additionalExchange.response.status, 201);
      const additionalTopicPermission = await request(server, "/api/topic-permissions/%2F/runtime-user", {
        ...admin,
        method: "PUT",
        jsonBody: { exchange: "runtime-topic-exchange", write: "^alerts\\.", read: "^alerts\\." },
      });
      assert.equal(additionalTopicPermission.response.status, 204);
      const removedAdditionalTopicPermission = await request(
        server,
        "/api/topic-permissions/%2F/runtime-user/runtime-topic-exchange",
        { ...admin, method: "DELETE" },
      );
      assert.equal(removedAdditionalTopicPermission.response.status, 204);
      const remainingTopicPermissions = await request(server, "/api/users/runtime-user/topic-permissions", admin);
      assert.equal(remainingTopicPermissions.body.length, 1);

      const allowedTopicChannel = await connection.createChannel();
      allowedTopicChannel.on("error", () => undefined);
      assert.equal(allowedTopicChannel.publish("amq.topic", "events.created", Buffer.from("allowed")), true);
      await allowedTopicChannel.close();

      const deniedTopicChannel = await connection.createChannel();
      deniedTopicChannel.on("error", () => undefined);
      const deniedTopicError = new Promise((resolve) => deniedTopicChannel.once("error", resolve));
      deniedTopicChannel.publish("amq.topic", "private.created", Buffer.from("denied"));
      assert.equal((await deniedTopicError).code, 403);

      const allowedChannel = await connection.createChannel();
      await allowedChannel.assertQueue("allowed");
      await allowedChannel.close();

      const updated = await request(server, "/api/users/runtime-user", {
        ...admin,
        method: "PUT",
        jsonBody: { password: "rotated-secret", tags: "management" },
      });
      assert.equal(updated.response.status, 204);
      const oldPassword = await request(server, "/api/whoami", {
        username: "runtime-user",
        password: "runtime-secret",
      });
      assert.equal(oldPassword.response.status, 401);
      const newPassword = await request(server, "/api/whoami", {
        username: "runtime-user",
        password: "rotated-secret",
      });
      assert.equal(newPassword.response.status, 200);

      const deleted = await request(server, "/api/users/runtime-user", {
        ...admin,
        method: "DELETE",
      });
      assert.equal(deleted.response.status, 204);
      const deletedTopicPermissions = await request(server, "/api/topic-permissions", admin);
      assert.deepEqual(deletedTopicPermissions.body, []);
      const deletedUser = await request(server, "/api/whoami", {
        username: "runtime-user",
        password: "rotated-secret",
      });
      assert.equal(deletedUser.response.status, 401);
    } finally {
      await connection.close().catch(() => undefined);
    }
  }, {
    users: { guest: "guest", monitor: "monitor-secret" },
    userTags: { monitor: ["monitoring"] },
  });
});

test("manages validated user limits through the HTTP API", async () => {
  await withManagement(async (server) => {
    const admin = { username: "guest", password: "guest" };
    const operator = { username: "operator", password: "operator-secret" };

    const initiallyEmpty = await request(server, "/api/user-limits", admin);
    assert.deepEqual(initiallyEmpty.body, []);
    const ownLimits = await request(server, "/api/user-limits/operator", operator);
    assert.equal(ownLimits.response.status, 200);
    assert.deepEqual(ownLimits.body, []);

    const setThroughUser = await request(server, "/api/users/operator", {
      ...admin,
      method: "PUT",
      jsonBody: { password: "operator-secret", tags: [], limits: { "max-connections": 12 } },
    });
    assert.equal(setThroughUser.response.status, 204);
    const mergeThroughUser = await request(server, "/api/users/operator", {
      ...admin,
      method: "PUT",
      jsonBody: { password: "operator-secret", tags: [], limits: { "max-channels": 4 } },
    });
    assert.equal(mergeThroughUser.response.status, 204);
    const mergedUser = await request(server, "/api/users/operator", admin);
    assert.deepEqual(mergedUser.body.limits, { "max-connections": 12, "max-channels": 4 });

    const replaceConnectionLimit = await request(server, "/api/user-limits/operator/max-connections", {
      ...admin,
      method: "PUT",
      jsonBody: { value: 9 },
    });
    assert.equal(replaceConnectionLimit.response.status, 204);
    const ownUpdatedLimits = await request(server, "/api/user-limits/operator", operator);
    assert.deepEqual(ownUpdatedLimits.body, [{
      user: "operator",
      value: { "max-connections": 9, "max-channels": 4 },
    }]);
    const allLimits = await request(server, "/api/user-limits", admin);
    assert.deepEqual(allLimits.body, ownUpdatedLimits.body);
    const monitoringLimits = await request(server, "/api/user-limits/operator", {
      username: "monitor",
      password: "monitor-secret",
    });
    assert.deepEqual(monitoringLimits.body, ownUpdatedLimits.body);

    const unsupported = await request(server, "/api/user-limits/operator/unknown-limit", {
      ...admin,
      method: "PUT",
      jsonBody: { value: 1 },
    });
    assert.equal(unsupported.response.status, 400);
    const nonInteger = await request(server, "/api/user-limits/operator/max-channels", {
      ...admin,
      method: "PUT",
      jsonBody: { value: 1.5 },
    });
    assert.equal(nonInteger.response.status, 400);
    const unsupportedUserLimit = await request(server, "/api/users/operator", {
      ...admin,
      method: "PUT",
      jsonBody: { tags: [], limits: { "max-queues": 3 } },
    });
    assert.equal(unsupportedUserLimit.response.status, 400);

    const removeOneLimit = await request(server, "/api/user-limits/operator/max-connections", {
      ...admin,
      method: "DELETE",
    });
    assert.equal(removeOneLimit.response.status, 204);
    const remainingLimits = await request(server, "/api/user-limits/operator", operator);
    assert.deepEqual(remainingLimits.body, [{ user: "operator", value: { "max-channels": 4 } }]);

    const removeAllLimits = await request(server, "/api/user-limits/operator/all", {
      ...admin,
      method: "DELETE",
    });
    assert.equal(removeAllLimits.response.status, 204);
    const noRemainingLimits = await request(server, "/api/user-limits/operator", operator);
    assert.deepEqual(noRemainingLimits.body, []);
    const nonAdminList = await request(server, "/api/user-limits", operator);
    assert.equal(nonAdminList.response.status, 403);
  }, {
    users: { guest: "guest", operator: "operator-secret", monitor: "monitor-secret" },
    userTags: { operator: [], monitor: ["monitoring"] },
  });
});

test("enforces AMQP user connection and channel limits and releases capacity", async () => {
  await withManagement(async (server) => {
    const admin = { username: "guest", password: "guest" };
    const user = { username: "limited", password: "limited-secret" };
    const setLimit = async (name, value) => request(server, `/api/user-limits/limited/${name}`, {
      ...admin,
      method: "PUT",
      jsonBody: { value },
    });

    const connectionLimit = await setLimit("max-connections", 1);
    assert.equal(connectionLimit.response.status, 204);
    const firstConnection = await amqp.connect({
      hostname: "127.0.0.1",
      port: server.address().port,
      username: user.username,
      password: user.password,
      heartbeat: 0,
    });
    firstConnection.on("error", () => undefined);
    await assert.rejects(amqp.connect({
      hostname: "127.0.0.1",
      port: server.address().port,
      username: user.username,
      password: user.password,
      heartbeat: 0,
    }));
    await firstConnection.close();

    const connectionAfterRelease = await amqp.connect({
      hostname: "127.0.0.1",
      port: server.address().port,
      username: user.username,
      password: user.password,
      heartbeat: 0,
    });
    connectionAfterRelease.on("error", () => undefined);
    try {
      assert.equal((await setLimit("max-connections", -1)).response.status, 204);
      assert.equal((await setLimit("max-channels", 1)).response.status, 204);

      const firstChannel = await connectionAfterRelease.createChannel();
      firstChannel.on("error", () => undefined);
      const channelLimitConnection = await amqp.connect({
        hostname: "127.0.0.1",
        port: server.address().port,
        username: user.username,
        password: user.password,
        heartbeat: 0,
      });
      channelLimitConnection.on("error", () => undefined);
      await assert.rejects(channelLimitConnection.createChannel());
      await channelLimitConnection.close().catch(() => undefined);
      await firstChannel.close();

      const channelAfterRelease = await connectionAfterRelease.createChannel();
      channelAfterRelease.on("error", () => undefined);
      await channelAfterRelease.close();
    } finally {
      await connectionAfterRelease.close().catch(() => undefined);
    }
  }, {
    users: { guest: "guest", limited: "limited-secret" },
  });
});

test("enforces virtual-host connection limits across AMQP connections", async () => {
  await withManagement(async (server) => {
    const limit = await request(server, "/api/vhost-limits/%2F/max-connections", {
      username: "guest",
      password: "guest",
      method: "PUT",
      jsonBody: { value: 1 },
    });
    assert.equal(limit.response.status, 204);
    const connect = () => amqp.connect({
      hostname: "127.0.0.1",
      port: server.address().port,
      username: "guest",
      password: "guest",
      heartbeat: 0,
    });
    const firstConnection = await connect();
    firstConnection.on("error", () => undefined);
    await assert.rejects(connect());
    await firstConnection.close();

    let connections = 1;
    for (let attempt = 0; attempt < 20 && connections !== 0; attempt += 1) {
      const details = await request(server, "/api/vhosts/%2F", { username: "guest", password: "guest" });
      connections = details.body.connections;
      if (connections !== 0) await new Promise((resolve) => setTimeout(resolve, 10));
    }
    assert.equal(connections, 0);
    const connectionAfterRelease = await connect();
    connectionAfterRelease.on("error", () => undefined);
    await connectionAfterRelease.close();
  });
});

test("enforces the node AMQP connection limit and reports its health", async () => {
  await withManagement(async (server) => {
    const healthPath = "/api/health/checks/below-node-connection-limit";
    const initialHealth = await request(server, healthPath);
    assert.equal(initialHealth.response.status, 200);
    assert.deepEqual(initialHealth.body, { status: "ok" });

    const options = await request(server, healthPath, { method: "OPTIONS" });
    assert.equal(options.response.status, 204);
    assert.equal(options.response.headers.get("allow"), "GET, OPTIONS");

    const connect = () => amqp.connect({
      hostname: "127.0.0.1",
      port: server.address().port,
      username: "guest",
      password: "guest",
      heartbeat: 0,
    });
    const firstConnection = await connect();
    firstConnection.on("error", () => undefined);

    const reachedLimit = await request(server, healthPath);
    assert.equal(reachedLimit.response.status, 503);
    assert.deepEqual(reachedLimit.body, {
      status: "failed",
      reason: "node connection limit is reached",
    });
    const readinessAtLimit = await request(server, "/api/health/checks/ready-to-serve-clients");
    assert.equal(readinessAtLimit.response.status, 503);
    assert.deepEqual(readinessAtLimit.body, {
      status: "failed",
      reason: "node connection limit is reached",
      connections: 1,
    });
    await assert.rejects(connect());
    await firstConnection.close();

    let health;
    for (let attempt = 0; attempt < 20; attempt += 1) {
      health = await request(server, healthPath);
      if (health.response.status === 200) break;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    assert.equal(health?.response.status, 200);
    assert.deepEqual(health?.body, { status: "ok" });
  }, { connectionMax: 1 });
});

test("applies topic permissions added through the Management HTTP API", async () => {
  await withManagement(async (server) => {
    const admin = { username: "guest", password: "guest" };
    const limited = { username: "limited", password: "secret" };
    const permission = await request(server, "/api/topic-permissions/%2F/limited", {
      ...admin,
      method: "PUT",
      jsonBody: { exchange: "amq.topic", write: "^public\\.", read: "^public\\." },
    });
    assert.equal(permission.response.status, 201);

    const allowed = await request(server, "/api/exchanges/%2F/amq.topic/publish", {
      ...limited,
      method: "PUT",
      jsonBody: {
        properties: {},
        routing_key: "public.orders.created",
        payload: "allowed",
        payload_encoding: "string",
      },
    });
    assert.equal(allowed.response.status, 200);
    assert.deepEqual(allowed.body, { routed: false });

    const denied = await request(server, "/api/exchanges/%2F/amq.topic/publish", {
      ...limited,
      method: "PUT",
      jsonBody: {
        properties: {},
        routing_key: "private.orders.created",
        payload: "denied",
        payload_encoding: "string",
      },
    });
    assert.equal(denied.response.status, 403);
  }, {
    users: { guest: "guest", limited: "secret" },
    userTags: { limited: ["management"] },
    permissions: {
      guest: { "/": { configure: ".*", write: ".*", read: ".*" } },
      limited: { "/": { configure: ".*", write: ".*", read: ".*" } },
    },
  });
});

test("persists management users and permissions when a data directory is configured", async () => {
  const dataDirectory = mkdtempSync(join(tmpdir(), "rabbitmq-management-auth-"));
  let server;
  try {
    server = createRabbitMqServer({
      port: 0,
      dataDirectory,
      management: { host: "127.0.0.1", port: 0 },
    });
    await server.listen();
    const admin = { username: "guest", password: "guest" };
    const created = await request(server, "/api/users/persisted-user", {
      ...admin,
      method: "PUT",
      jsonBody: {
        password: "persisted-secret",
        tags: ["management"],
        limits: { "max-connections": 3, "max-channels": -1 },
      },
    });
    assert.equal(created.response.status, 201);
    const granted = await request(server, "/api/permissions/%2F/persisted-user", {
      ...admin,
      method: "PUT",
      jsonBody: { configure: ".*", write: ".*", read: ".*" },
    });
    assert.equal(granted.response.status, 201);
    const topicPermission = await request(server, "/api/topic-permissions/%2F/persisted-user", {
      ...admin,
      method: "PUT",
      jsonBody: { exchange: "amq.topic", write: ".*", read: ".*" },
    });
    assert.equal(topicPermission.response.status, 201);
    await server.close();
    server = undefined;

    server = createRabbitMqServer({
      port: 0,
      dataDirectory,
      management: { host: "127.0.0.1", port: 0 },
    });
    await server.listen();
    const whoami = await request(server, "/api/whoami", {
      username: "persisted-user",
      password: "persisted-secret",
    });
    assert.equal(whoami.response.status, 200);
    const user = await request(server, "/api/users/persisted-user", admin);
    assert.equal(user.body.has_password, true);
    assert.deepEqual(user.body.limits, { "max-connections": 3, "max-channels": -1 });
    const persistedLimits = await request(server, "/api/user-limits", admin);
    assert.deepEqual(persistedLimits.body, [{
      user: "persisted-user",
      value: { "max-connections": 3, "max-channels": -1 },
    }]);
    const permission = await request(server, "/api/permissions/%2F/persisted-user", admin);
    assert.equal(permission.body.configure, ".*");
    const topicPermissions = await request(server, "/api/users/persisted-user/topic-permissions", admin);
    assert.equal(topicPermissions.body[0].exchange, "amq.topic");
  } finally {
    await server?.close();
    rmSync(dataDirectory, { recursive: true, force: true });
  }
});

test("preserves colons in Basic authentication passwords", async () => {
  await withManagement(async (server) => {
    const whoami = await request(server, "/api/whoami", { username: "colon", password: "secret:with:colon" });
    assert.equal(whoami.response.status, 200);
    assert.deepEqual(whoami.body, { name: "colon", tags: [] });
  }, { users: { colon: "secret:with:colon" } });
});

test("authenticates management API users through the configured provider", async () => {
  await withManagement(async (server) => {
    const whoami = await request(server, "/api/whoami", { username: "provider-user", password: "provider-secret" });
    assert.deepEqual(whoami.body, { name: "provider-user", tags: ["monitoring"] });
    const vhosts = await request(server, "/api/vhosts", { username: "provider-user", password: "provider-secret" });
    assert.deepEqual(vhosts.body.map((vhost) => vhost.name), ["/"]);
  }, {
    authenticationProvider: {
      authenticate: ({ username, secret }) => username === "provider-user" && secret === "provider-secret"
        ? { username, tags: ["monitoring"] }
        : undefined,
    },
  });
});

test("reports active AMQP connections, channels, and unacknowledged queue messages", async () => {
  await withManagement(async (server) => {
    const amqpAddress = server.address();
    const connection = await amqp.connect({ hostname: "127.0.0.1", port: amqpAddress.port });
    let connectionClosed = false;
    connection.once("close", () => { connectionClosed = true; });
    const connectionClosedPromise = new Promise((resolve) => connection.once("close", resolve));
    connection.on("error", () => undefined);
    try {
      const channel = await connection.createChannel();
      await channel.assertQueue("management-metrics", { durable: true });
      let resolveDelivery;
      const delivery = new Promise((resolve) => { resolveDelivery = resolve; });
      await channel.consume("management-metrics", resolveDelivery, { noAck: false });
      channel.sendToQueue("management-metrics", Buffer.from("unacknowledged"));
      await delivery;

      const queue = await request(server, "/api/queues/%2F/management-metrics", {
        username: "guest",
        password: "guest",
      });
      assert.equal(queue.body.messages, 1);
      assert.equal(queue.body.messages_ready, 0);
      assert.equal(queue.body.messages_unacknowledged, 1);
      assert.equal(queue.body.consumers, 1);

      const connections = await request(server, "/api/connections", { username: "guest", password: "guest" });
      assert.equal(connections.body.length, 1);
      assert.equal(connections.body[0].vhost, "/");
      assert.equal(connections.body[0].user, "guest");
      assert.equal(connections.body[0].protocol, "AMQP 0-9-1");
      assert.equal(connections.body[0].channels, 1);
      const connectionName = connections.body[0].name;
      const connectionPath = `/api/connections/${encodeURIComponent(connectionName)}`;
      const connectionDetails = await request(server, connectionPath, { username: "guest", password: "guest" });
      assert.equal(connectionDetails.body.name, connectionName);
      assert.equal(connectionDetails.body.state, "running");
      const virtualHost = await request(server, "/api/vhosts/%2F", { username: "guest", password: "guest" });
      assert.equal(virtualHost.body.messages, 1);
      assert.equal(virtualHost.body.messages_ready, 0);
      assert.equal(virtualHost.body.messages_unacknowledged, 1);
      assert.equal(virtualHost.body.consumers, 1);
      assert.equal(virtualHost.body.queues, 1);
      assert.equal(virtualHost.body.connections, 1);
      assert.equal(virtualHost.body.channels, 1);

      const channelName = connectionName + " (" + String(channel.ch) + ")";
      const channels = await request(server, "/api/channels", { username: "guest", password: "guest" });
      assert.equal(channels.body.length, 1);
      assert.equal(channels.body[0].name, channelName);
      assert.equal(channels.body[0].consumer_count, 1);
      assert.equal(channels.body[0].messages_unacknowledged, 1);
      const channelPath = `/api/channels/${encodeURIComponent(channelName)}`;
      const channelDetails = await request(server, channelPath, { username: "guest", password: "guest" });
      assert.equal(channelDetails.body.name, channelName);
      assert.equal(channelDetails.body.consumer_details.length, 1);
      const connectionChannels = await request(server, `${connectionPath}/channels`, {
        username: "guest",
        password: "guest",
      });
      assert.equal(connectionChannels.body.length, 1);
      const virtualHostConnections = await request(server, "/api/vhosts/%2F/connections", {
        username: "guest",
        password: "guest",
      });
      assert.equal(virtualHostConnections.body.length, 1);
      const virtualHostChannels = await request(server, "/api/vhosts/%2F/channels", {
        username: "guest",
        password: "guest",
      });
      assert.equal(virtualHostChannels.body.length, 1);

      const overview = await request(server, "/api/overview", { username: "guest", password: "guest" });
      assert.equal(overview.body.object_totals.connections, 1);
      assert.equal(overview.body.object_totals.channels, 1);
      assert.equal(overview.body.queue_totals.messages, 1);
      assert.equal(overview.body.queue_totals.messages_unacknowledged, 1);
      const closeResponse = await request(server, connectionPath, {
        username: "guest",
        password: "guest",
        method: "DELETE",
        headers: { "x-reason": "management test" },
      });
      assert.equal(closeResponse.response.status, 204);
      await connectionClosedPromise;
    } finally {
      if (!connectionClosed) await connection.close();
    }
  });
});

test("serves the Management API over HTTPS and supports TLS-only mode", async () => {
  const server = createRabbitMqServer({
    port: 0,
    tls: { port: 0, options: { key: privateKey, cert: certificate } },
    management: { port: false, tls: { port: 0 } },
  });
  await server.listen();
  try {
    assert.equal(server.managementAddress(), null);
    const address = server.managementTlsAddress();
    assert.ok(address && typeof address === "object");
    const result = await requestHttps(address.port, "/api/whoami");
    assert.equal(result.statusCode, 200);
    assert.deepEqual(result.body, { name: "guest", tags: ["administrator"] });
  } finally {
    await server.close();
  }
});

test("closes the Management API listener when the broker shuts down", async () => {
  const server = createRabbitMqServer({ port: 0, management: { port: 0 } });
  await server.listen();
  const address = server.managementAddress();
  assert.ok(address && typeof address === "object");
  const responsePromise = fetch(`http://127.0.0.1:${address.port}/api/whoami`, {
    headers: { authorization: `Basic ${Buffer.from("guest:guest").toString("base64")}` },
  });
  const response = await responsePromise;
  assert.equal(response.status, 200);
  await response.text();
  await server.close();
  assert.equal(server.managementAddress(), null);
});
