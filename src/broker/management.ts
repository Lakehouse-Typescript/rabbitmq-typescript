import { randomUUID, X509Certificate } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import { isIP } from "node:net";
import { connect as connectTls, type TlsOptions } from "node:tls";
import type {
  RabbitMqManagementChannelRecord,
  RabbitMqManagementConnectionRecord,
  RabbitMqManagementConsumerRecord,
} from "./connection.js";
import type { RabbitMqStreamManagementSnapshot } from "./stream-connection.js";
import type { RabbitMqAuthenticatedUser } from "./authentication.js";
import type {
  RabbitMqAuthenticationStore,
  RabbitMqManagedPermission,
  RabbitMqManagedTopicPermission,
  RabbitMqManagedUser,
  RabbitMqPasswordHashingAlgorithm,
  RabbitMqUserLimitName,
  RabbitMqUserLimits,
} from "./auth-store.js";
import type { RabbitMqPolicy, RabbitMqPolicyApplyTo, RabbitMqPolicyJsonValue, RabbitMqPolicyStore } from "./policy-store.js";
import type {
  RabbitMqGlobalRuntimeParameter,
  RabbitMqRuntimeParameter,
  RabbitMqRuntimeParameterStore,
  RabbitMqRuntimeParameterValue,
  RabbitMqVirtualHostLimitName,
  RabbitMqVirtualHostLimits,
} from "./runtime-parameter-store.js";
import type { RabbitMqVirtualHost, RabbitMqVirtualHostStore } from "./virtual-host-store.js";
import {
  compileRabbitMqPermissions,
  compileRabbitMqTopicPermissions,
  type CompiledRabbitMqPermissions,
  type CompiledRabbitMqTopicPermissions,
  type RabbitMqResourcePermissions,
  type RabbitMqTopicResourcePermissions,
} from "./permissions.js";
import {
  BrokerOperationError,
  type BrokerMessage,
  type BrokerState,
  type ExchangeRecord,
  type QueueRecord,
} from "./state.js";
import type { AmqpBasicProperties } from "../protocol/amqp091/content.js";
import {
  decodeAmqp10Message,
  encodeAmqp10Message,
  type Amqp10Message,
  type Amqp10MessageSectionName,
  type Amqp10Value,
} from "../protocol/amqp10/index.js";
import {
  applyRabbitMqAmqp10ModifiedAnnotations,
  decodeRabbitMqAmqp10Message,
  encodeRabbitMqAmqp10Message,
} from "./amqp10-message.js";
import type { AmqpFieldTable, AmqpFieldValue } from "../protocol/amqp091/field-table.js";
import { erlangPhash2Range32, type ErlangHashTerm } from "./consistent-hash.js";

export interface RabbitMqManagementHandlerOptions {
  readonly maxMessageSize: number;
  readonly connectionMax: number;
  readonly amqpConnectionCount: () => number;
  readonly localAlarms: () => readonly RabbitMqManagementAlarmRecord[];
  readonly clusterAlarms: () => Promise<readonly RabbitMqManagementAlarmRecord[]>;
  readonly virtualHosts: readonly string[];
  readonly clusterMemberCount: number;
  readonly streamManagementEnabled: boolean;
  readonly streamManagementDetails: () => Promise<RabbitMqStreamManagementSnapshot>;
  readonly closeStreamManagementConnection: (
    node: string,
    virtualHost: string,
    connectionName: string,
  ) => Promise<boolean>;
  readonly closeManagementConnection: (
    node: string,
    virtualHost: string,
    connectionName: string,
    reason: string | undefined,
  ) => Promise<boolean>;
  readonly managementNodes: (
    nodeName?: string,
    includeTelemetry?: boolean,
  ) => Promise<readonly {
    readonly name: string;
    readonly type: "disc";
    readonly running: boolean;
    readonly being_drained: boolean;
    readonly memory?: RabbitMqManagementNodeMemory | "not_available";
    readonly binary?: RabbitMqManagementNodeBinary | "not_available";
  }[]>;
  readonly quorumQueueStatus: (
    virtualHost: string,
    queue: QueueRecord,
  ) => Promise<readonly { readonly [key: string]: JsonValue }[]>;
  readonly changeQuorumQueueReplicaMembership: (
    virtualHost: string,
    queueName: string,
    node: string,
    add: boolean,
    membership: "voter" | "promotable",
  ) => Promise<void>;
  readonly brokerForVirtualHost: (virtualHost: string) => BrokerState | undefined;
  readonly authenticate: (
    username: string,
    password: string,
    remoteAddress: string | undefined,
  ) => Promise<RabbitMqAuthenticatedUser | undefined>;
  readonly authenticationStore: RabbitMqAuthenticationStore;
  readonly policyStore: RabbitMqPolicyStore;
  readonly runtimeParameterStore: RabbitMqRuntimeParameterStore;
  readonly virtualHostStore: RabbitMqVirtualHostStore;
  readonly metadataStoreInitialized: () => boolean;
  readonly tlsCertificateListeners: () => readonly RabbitMqManagementTlsCertificateListener[];
  readonly defaultQueueType: "classic" | "quorum" | "stream";
  readonly isVirtualHostTracingEnabled: (virtualHost: string) => boolean;
  readonly setVirtualHostTracing: (virtualHost: string, enabled: boolean) => void;
  readonly nodeName: string;
  readonly listenerPorts: () => readonly {
    readonly protocol: string;
    readonly port: number;
  }[];
  readonly isInService: () => boolean;
  readonly alarmReason: () => string | undefined;
  readonly connectionStats: (virtualHosts: ReadonlySet<string>) => {
    readonly connections: number;
    readonly channels: number;
  };
  readonly connectionDetails: (virtualHosts: ReadonlySet<string>) => readonly RabbitMqManagementConnectionRecord[];
  readonly channelDetails: (virtualHosts: ReadonlySet<string>) => readonly RabbitMqManagementChannelRecord[];
  readonly consumerDetails: (virtualHosts: ReadonlySet<string>) => readonly RabbitMqManagementConsumerRecord[];
  readonly unacknowledgedForQueue: (virtualHost: string, queueName: string) => number;
  readonly onError: (error: Error) => void;
}

export interface RabbitMqManagementAlarmRecord {
  readonly resource: string;
  readonly node: string;
}

export interface RabbitMqManagementTlsCertificateListener {
  readonly protocol: string;
  readonly interface: string;
  readonly port: number;
  readonly connectHost: string;
  readonly options: TlsOptions;
}

export interface RabbitMqManagementNodeMemory {
  readonly [key: string]: number;
  readonly total: number;
  readonly rss: number;
  readonly heapTotal: number;
  readonly heapUsed: number;
  readonly external: number;
  readonly arrayBuffers: number;
}

export interface RabbitMqManagementNodeBinary {
  readonly [key: string]: number;
  readonly external: number;
  readonly arrayBuffers: number;
}

type JsonValue = string | number | boolean | null | readonly JsonValue[] | { readonly [key: string]: JsonValue };

interface ManagementRequestContext {
  readonly user: RabbitMqAuthenticatedUser;
  readonly tags: ReadonlySet<string>;
  readonly permissions: CompiledRabbitMqPermissions | undefined;
  readonly topicPermissions: CompiledRabbitMqTopicPermissions | undefined;
}

interface ManagementBindingRecord extends Readonly<Record<string, JsonValue>> {
  readonly source: string;
  readonly vhost: string;
  readonly destination: string;
  readonly destination_type: ManagementBindingKind;
  readonly routing_key: string;
  readonly arguments: { readonly [key: string]: JsonValue };
  readonly properties_key: string;
}

class ManagementHttpError extends Error {
  constructor(
    message: string,
    readonly statusCode: number,
    readonly errorCode: string,
  ) {
    super(message);
    this.name = "ManagementHttpError";
  }
}

const MANAGEMENT_CONNECTION_ID = "rabbitmq-management-http-api";
const RABBITMQ_COMPATIBILITY_VERSION = "4.4.2";
const MANAGEMENT_BODY_SIZE_LIMIT = 20 * 1024 * 1024;
const BINDING_BODY_SIZE_LIMIT = 5_000;
const MANAGEMENT_GET_MAX_MESSAGES = 1_000;
const MANAGEMENT_GET_MAX_PAYLOAD_BYTES = 64 * 1024 * 1024;
const MANAGEMENT_MAX_ROUTING_KEY_BYTES = 255;

const MANAGEMENT_TAGS = new Set(["management", "policymaker", "monitoring", "administrator"]);
const GLOBAL_MANAGEMENT_TAGS = new Set(["monitoring", "administrator"]);
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true });

export function createRabbitMqManagementHandler(options: RabbitMqManagementHandlerOptions) {
  return (request: IncomingMessage, response: ServerResponse): void => {
    void handleRequest(request, response, options).catch((error: unknown) => {
      if (error instanceof ManagementHttpError) {
        sendJson(response, error.statusCode, {
          error: error.errorCode,
          reason: error.message,
        });
        return;
      }
      if (error instanceof RangeError) {
        sendJson(response, 400, { error: "bad_request", reason: error.message });
        return;
      }
      if (error instanceof BrokerOperationError) {
        const status = error.replyCode === 404 ? 404 : error.replyCode === 403 ? 403 : 400;
        sendJson(response, status, { error: status === 404 ? "not_found" : "bad_request", reason: error.message });
        return;
      }
      try {
        options.onError(error instanceof Error ? error : new Error(String(error)));
      } catch {}
      sendJson(response, 500, { error: "internal_error", reason: "Internal Server Error" });
    });
  };
}

async function handleRequest(
  request: IncomingMessage,
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  let url: URL;
  try {
    url = new URL(request.url ?? "/", "http://rabbitmq.local");
  } catch {
    sendJson(response, 400, { error: "bad_request", reason: "Invalid request URL" });
    return;
  }
  const path = decodePath(url.pathname);
  if (path === undefined) {
    sendJson(response, 400, { error: "bad_request", reason: "Invalid path encoding" });
    return;
  }

  if (path[0] !== "api") {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }
  if (path.length === 2 && path[1] === "version") {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    sendJson(response, 200, RABBITMQ_COMPATIBILITY_VERSION);
    return;
  }
  if (path[1] === "health" && path[2] === "checks") {
    if (path.length === 4 && (path[3] === "alarms" || path[3] === "local-alarms")) {
      if (request.method === "OPTIONS") {
        response.setHeader("Allow", "GET, OPTIONS");
        sendNoContent(response, 204);
        return;
      }
      if (request.method !== "GET") {
        methodNotAllowed(response, ["GET", "OPTIONS"]);
        return;
      }
      const context = await authenticateRequest(request, response, options);
      if (context === undefined) return;
      await handleAlarmHealthCheck(response, path[3] === "local-alarms", options);
      return;
    }

    if (path[3] === "port-listener" && path.length === 5) {
      if (request.method === "OPTIONS") {
        response.setHeader("Allow", "GET, OPTIONS");
        sendNoContent(response, 204);
        return;
      }
      if (request.method !== "GET") {
        methodNotAllowed(response, ["GET", "OPTIONS"]);
        return;
      }
      const context = await authenticateRequest(request, response, options);
      if (context === undefined) return;
      handlePortListenerHealthCheck(response, path[4]!, options);
      return;
    }

    if (path[3] === "protocol-listener" && path.length === 5) {
      if (request.method === "OPTIONS") {
        response.setHeader("Allow", "GET, OPTIONS");
        sendNoContent(response, 204);
        return;
      }
      if (request.method !== "GET") {
        methodNotAllowed(response, ["GET", "OPTIONS"]);
        return;
      }
      const context = await authenticateRequest(request, response, options);
      if (context === undefined) return;
      handleProtocolListenerHealthCheck(response, path[4]!, options);
      return;
    }

    if (path[3] === "below-node-connection-limit" && path.length === 4) {
      if (request.method === "OPTIONS") {
        response.setHeader("Allow", "GET, OPTIONS");
        sendNoContent(response, 204);
        return;
      }
      if (request.method !== "GET") {
        methodNotAllowed(response, ["GET", "OPTIONS"]);
        return;
      }
      handleBelowNodeConnectionLimitHealthCheck(response, options);
      return;
    }

    if (path[3] === "certificate-expiration" && path.length === 6) {
      if (request.method === "OPTIONS") {
        response.setHeader("Allow", "GET, OPTIONS");
        sendNoContent(response, 204);
        return;
      }
      if (request.method !== "GET") {
        methodNotAllowed(response, ["GET", "OPTIONS"]);
        return;
      }
      const context = await authenticateRequest(request, response, options);
      if (context === undefined) return;
      await handleCertificateExpirationHealthCheck(response, path[4]!, path[5]!, options);
      return;
    }

    if (path[3] === "metadata-store" && path[4] === "initialized"
      && (path.length === 5 || (path.length === 6 && path[5] === "with-data"))) {
      if (request.method === "OPTIONS") {
        response.setHeader("Allow", "GET, OPTIONS");
        sendNoContent(response, 204);
        return;
      }
      if (request.method !== "GET") {
        methodNotAllowed(response, ["GET", "OPTIONS"]);
        return;
      }
      const context = await authenticateRequest(request, response, options);
      if (context === undefined) return;
      await handleMetadataStoreInitializedHealthCheck(response, path.length === 6, options);
      return;
    }

    if (path[3] === "virtual-hosts" && path.length === 4) {
      if (request.method === "OPTIONS") {
        response.setHeader("Allow", "GET, OPTIONS");
        sendNoContent(response, 204);
        return;
      }
      if (request.method !== "GET") {
        methodNotAllowed(response, ["GET", "OPTIONS"]);
        return;
      }
      const context = await authenticateRequest(request, response, options);
      if (context === undefined) return;
      handleVirtualHostsHealthCheck(response, context, options);
      return;
    }

    if (path[3] === "reached-target-cluster-size" && path.length === 4) {
      if (request.method === "OPTIONS") {
        response.setHeader("Allow", "GET, OPTIONS");
        sendNoContent(response, 204);
        return;
      }
      if (request.method !== "GET") {
        methodNotAllowed(response, ["GET", "OPTIONS"]);
        return;
      }
      await handleReachedTargetClusterSizeHealthCheck(response, options);
      return;
    }

    if (path[3] === "node-is-quorum-critical" && path.length === 4) {
      if (request.method === "OPTIONS") {
        response.setHeader("Allow", "GET, OPTIONS");
        sendNoContent(response, 204);
        return;
      }
      if (request.method !== "GET") {
        methodNotAllowed(response, ["GET", "OPTIONS"]);
        return;
      }
      const context = await authenticateRequest(request, response, options);
      if (context === undefined) return;
      await handleNodeIsQuorumCriticalHealthCheck(response, context, options);
      return;
    }

    if (path[3] === "quorum-queues-without-elected-leaders") {
      const target = readQuorumLeaderHealthCheckTarget(path.slice(4));
      if (target === undefined) {
        sendJson(response, 404, { error: "not_found", reason: "Not Found" });
        return;
      }
      if (request.method === "OPTIONS") {
        response.setHeader("Allow", "GET, OPTIONS");
        sendNoContent(response, 204);
        return;
      }
      if (request.method !== "GET") {
        methodNotAllowed(response, ["GET", "OPTIONS"]);
        return;
      }
      const context = await authenticateRequest(request, response, options);
      if (context === undefined) return;
      await handleQuorumQueuesWithoutElectedLeaders(response, target, context, options);
      return;
    }

    const genericHealthCheck = path.length === 4
      && (path[3] === "is-in-service" || path[3] === "ready-to-serve-clients");
    if (genericHealthCheck && request.method === "OPTIONS") {
      response.setHeader("Allow", "GET, OPTIONS");
      sendNoContent(response, 204);
      return;
    }
    if (request.method !== "GET") {
      methodNotAllowed(response, genericHealthCheck ? ["GET", "OPTIONS"] : ["GET"]);
      return;
    }
    handleHealthCheck(path.slice(3), response, options);
    return;
  }

  const context = await authenticateRequest(request, response, options);
  if (context === undefined) return;
  if (path.length === 2 && path[1] === "whoami") {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    sendJson(response, 200, { name: context.user.username, tags: [...context.tags].sort() });
    return;
  }

  if (path[1] === "user-limits") {
    const ownUserRead = request.method === "GET" && path.length === 3 && path[2] === context.user.username;
    if (!hasManagementAccess(context) && !ownUserRead) {
      sendJson(response, 403, { error: "not_authorised", reason: "Management access is required" });
      return;
    }
    await handleUserLimitsRoute(request, path.slice(2), url, response, context, options);
    return;
  }

  if (path[1] === "parameters") {
    const isVirtualHostLimitWrite = path[2] === "vhost-limits"
      && (request.method === "PUT" || request.method === "DELETE");
    if (isVirtualHostLimitWrite
      ? !requireAdministrator(context, response)
      : !requirePolicyMaker(context, response)) return;
    await handleRuntimeParametersRoute(request, path.slice(2), url, response, options);
    return;
  }

  if (path[1] === "global-parameters") {
    if (!requirePolicyMaker(context, response)) return;
    await handleGlobalRuntimeParametersRoute(request, path.slice(2), url, response, options);
    return;
  }

  if (path[1] === "vhost-limits") {
    if (request.method === "PUT" || request.method === "DELETE") {
      if (!requireAdministrator(context, response)) return;
    } else if (!requirePolicyMaker(context, response)) {
      return;
    }
    await handleVirtualHostLimitsRoute(request, path.slice(2), url, response, options);
    return;
  }

  if (path[1] === "policies" || path[1] === "operator-policies") {
    if (!requirePolicyMaker(context, response)) return;
    await handlePolicyRoute(
      request,
      path.slice(2),
      url,
      response,
      options,
      path[1] === "operator-policies",
    );
    return;
  }

  if (path[1] === "definitions" || path[1] === "all-configuration") {
    await handleDefinitionsRoute(request, path.slice(2), url, response, context, options);
    return;
  }

  if (!hasManagementAccess(context)) {
    sendJson(response, 403, { error: "not_authorised", reason: "Management access is required" });
    return;
  }

  if (path[1] === "nodes") {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    if (!requireMonitoring(context, response)) return;
    if (path.length === 2) {
      const nodes = await options.managementNodes();
      sendJson(response, 200, paginate(nodes.map((node) => ({ ...node })), url));
      return;
    }
    if (path.length === 3) {
      const includeMemory = url.searchParams.get("memory") === "true";
      const includeBinary = url.searchParams.get("binary") === "true";
      const [node] = await options.managementNodes(path[2], includeMemory || includeBinary);
      if (node === undefined) {
        sendJson(response, 404, { error: "not_found", reason: "Node not found" });
        return;
      }
      sendJson(response, 200, {
        name: node.name,
        type: node.type,
        running: node.running,
        being_drained: node.being_drained,
        ...(includeMemory ? { memory: node.memory ?? "not_available" } : {}),
        ...(includeBinary ? { binary: node.binary ?? "not_available" } : {}),
      });
      return;
    }
    if ((path.length === 4 || path.length === 5)
      && path[3] === "memory"
      && (path.length === 4 || path[4] === "relative")) {
      const [node] = await options.managementNodes(path[2], true);
      if (node === undefined) {
        sendJson(response, 404, { error: "not_found", reason: "Node not found" });
        return;
      }
      const memory = node.memory ?? "not_available";
      sendJson(response, 200, {
        memory: path[4] === "relative" && memory !== "not_available"
          ? relativeNodeMemory(memory)
          : memory,
      });
      return;
    }
    if (path.length !== 2 && path.length !== 3) {
      sendJson(response, 404, { error: "not_found", reason: "Not Found" });
      return;
    }
  }

  if (path.length === 2 && path[1] === "cluster-name") {
    if (request.method === "GET") {
      sendJson(response, 200, { name: managementClusterName(options) });
      return;
    }
    if (request.method !== "PUT") {
      methodNotAllowed(response, ["GET", "PUT"]);
      return;
    }
    if (!requireAdministrator(context, response)) return;
    const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
    assertKnownJsonFields(body, "cluster name", ["name"]);
    const name = readRequiredStringAllowEmpty(body, "name");
    await options.runtimeParameterStore.putGlobal({ name: "cluster_name", value: name });
    sendNoContent(response, 204);
    return;
  }

  if (path.length === 3 && path[1] === "auth" && path[2] === "hash_password") {
    if (request.method !== "POST") {
      methodNotAllowed(response, ["POST"]);
      return;
    }
    const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
    const password = body.password;
    if (typeof password !== "string") {
      throw new ManagementHttpError("password must be a string", 400, "bad_request");
    }
    sendJson(response, 200, { ok: options.authenticationStore.saltAndHash(password) });
    return;
  }

  if (path[1] === "users") {
    if (!requireAdministrator(context, response)) return;
    await handleUserRoute(request, path.slice(2), url, response, options);
    return;
  }
  if (path[1] === "permissions") {
    if (!requireAdministrator(context, response)) return;
    await handlePermissionsRoute(request, path.slice(2), response, options);
    return;
  }
  if (path[1] === "topic-permissions") {
    if (!requireAdministrator(context, response)) return;
    await handleTopicPermissionsRoute(request, path.slice(2), response, options);
    return;
  }

  if (path.length === 2 && path[1] === "overview") {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    await sendOverview(response, options, context);
    return;
  }
  if (path.length === 2 && path[1] === "vhosts") {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    const virtualHosts = accessibleVirtualHosts(context, options)
      .map((name) => ({
        ...virtualHostMetadata(options.virtualHostStore.get(name), options.isVirtualHostTracingEnabled(name)),
        name,
        cluster_state: { [options.nodeName]: "running" },
        state: "running",
      }));
    sendJson(response, 200, virtualHosts);
    return;
  }
  if (path[1] === "vhosts" && path.length === 3) {
    const virtualHost = path[2]!;
    if (request.method === "PUT") {
      if (!requireAdministrator(context, response)) return;
      const current = options.virtualHostStore.get(virtualHost);
      const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
      const update = readVirtualHostUpdate(
        body,
        current,
        options.defaultQueueType,
        options.isVirtualHostTracingEnabled(virtualHost),
      );
      try {
        await options.virtualHostStore.put({
          name: virtualHost,
          generation: current?.generation ?? "managed",
          ...update,
          tracing: false,
        });
        options.setVirtualHostTracing(virtualHost, update.tracing);
      } catch (error) {
        if (error instanceof TypeError) {
          throw new ManagementHttpError(error.message, 400, "bad_request");
        }
        throw error;
      }
      response.setHeader("Location", "/api/vhosts/" + encodePathSegment(virtualHost));
      sendNoContent(response, current === undefined ? 201 : 204);
      return;
    }
    if (request.method === "DELETE") {
      if (!requireAdministrator(context, response)) return;
      const current = options.virtualHostStore.get(virtualHost);
      if (current === undefined) {
        sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
        return;
      }
      if (current.protectedFromDeletion) {
        throw new ManagementHttpError("Virtual host is protected from deletion", 400, "bad_request");
      }
      await options.virtualHostStore.delete(virtualHost);
      sendNoContent(response, 204);
      return;
    }
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET", "PUT", "DELETE"]);
      return;
    }
    const broker = accessibleBroker(virtualHost, context, options);
    if (broker === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
      return;
    }
    await sendVirtualHostDetails(virtualHost, broker, response, options);
    return;
  }
  if (path[1] === "vhosts" && path.length === 4 && path[3] === "topic-permissions") {
    if (!requireAdministrator(context, response)) return;
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    const virtualHost = path[2]!;
    if (!options.virtualHosts.includes(virtualHost)) {
      sendJson(response, 400, { error: "bad_request", reason: "Virtual host not found" });
      return;
    }
    sendJson(response, 200, paginate(options.authenticationStore.listVhostTopicPermissions(virtualHost).map(topicPermissionJson), url));
    return;
  }
  if (path[1] === "queues") {
    if (path.length === 7 && path[2] === "quorum" && path[3] === "replicas" && path[4] === "on") {
      await handleQuorumQueueReplicaRoute(path[5]!, path[6]!, request, response, context, options);
      return;
    }
    await handleQueueRoute(request, path.slice(2), url, response, context, options);
    return;
  }
  if (path[1] === "connections") {
    await handleConnectionRoute(request, path.slice(2), url, response, context, options);
    return;
  }
  if (path[1] === "channels") {
    handleChannelRoute(request, path.slice(2), url, response, context, options);
    return;
  }
  if (path[1] === "vhosts" && path.length === 4 && (path[3] === "connections" || path[3] === "channels")) {
    handleVirtualHostConnectionRoute(request, path[2]!, path[3], url, response, context, options);
    return;
  }
  if (path[1] === "consumers") {
    handleConsumerRoute(request, path.slice(2), url, response, context, options);
    return;
  }
  if (path[1] === "stream") {
    if (!options.streamManagementEnabled) {
      sendJson(response, 404, { error: "not_found", reason: "Not Found" });
      return;
    }
    await handleStreamManagementRoute(request, path.slice(2), url, response, context, options);
    return;
  }
  if (path[1] === "exchanges") {
    await handleExchangeRoute(request, path.slice(2), url, response, context, options);
    return;
  }
  if (path[1] === "bindings") {
    await handleBindingRoute(request, path.slice(2), url, response, context, options);
    return;
  }

  sendJson(response, 404, { error: "not_found", reason: "Not Found" });
}

async function handleUserRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const store = options.authenticationStore;
  if (parts.length === 0) {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    sendJson(response, 200, paginate(store.listUsers().map(managedUserJson), url));
    return;
  }
  if (parts.length === 1 && parts[0] === "without-permissions") {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    sendJson(response, 200, paginate(store.listUsersWithoutPermissions().map(managedUserJson), url));
    return;
  }
  if (parts.length === 1 && parts[0] === "bulk-delete") {
    if (request.method !== "POST") {
      methodNotAllowed(response, ["POST"]);
      return;
    }
    const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
    const names = body.users;
    if (!Array.isArray(names) || names.some((name) => typeof name !== "string")) {
      throw new ManagementHttpError("users must be an array of user names", 400, "bad_request");
    }
    if (names.includes("guest")) {
      throw new ManagementHttpError("Protected users cannot be modified via the HTTP API", 400, "bad_request");
    }
    await Promise.all(names.map((name) => store.deleteUser(name as string)));
    sendNoContent(response, 204);
    return;
  }
  if (parts.length === 2 && (parts[1] === "permissions" || parts[1] === "topic-permissions")) {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    const username = parts[0]!;
    if (!store.hasUser(username)) {
      sendJson(response, 404, { error: "not_found", reason: "User not found" });
      return;
    }
    const permissions = parts[1] === "permissions"
      ? store.listUserPermissions(username).map(permissionJson)
      : store.listUserTopicPermissions(username).map(topicPermissionJson);
    sendJson(response, 200, paginate(permissions, url));
    return;
  }
  if (parts.length !== 1) {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }
  const username = parts[0]!;
  const existing = store.getUser(username);
  if (request.method === "GET") {
    if (existing === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "User not found" });
      return;
    }
    sendJson(response, 200, managedUserJson(existing));
    return;
  }
  if (request.method === "DELETE") {
    if (existing === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "User not found" });
      return;
    }
    if (username === "guest") {
      throw new ManagementHttpError("Protected users cannot be modified via the HTTP API", 400, "bad_request");
    }
    await store.deleteUser(username);
    sendNoContent(response, 204);
    return;
  }
  if (request.method !== "PUT") {
    methodNotAllowed(response, ["GET", "PUT", "DELETE"]);
    return;
  }
  if (username === "guest") {
    throw new ManagementHttpError("Protected users cannot be modified via the HTTP API", 400, "bad_request");
  }
  const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
  const update = readUserUpdate(body);
  const initialPermissions = existing === undefined && body.permissions !== undefined
    ? readInitialUserPermissions(body.permissions, options.virtualHosts)
    : [];
  try {
    await store.putUser(username, update);
  } catch (error) {
    if (error instanceof TypeError) {
      throw new ManagementHttpError(error.message, 400, "bad_request");
    }
    throw error;
  }
  for (const permission of initialPermissions) {
    await store.setPermission(permission.vhost, username, permission);
  }
  response.setHeader("Location", "/api/users/" + encodePathSegment(username));
  sendNoContent(response, existing === undefined ? 201 : 204);
}

async function handleUserLimitsRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const store = options.authenticationStore;
  if (parts.length === 0) {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    if (!requireAdministrator(context, response)) return;
    sendJson(response, 200, paginate(store.listUserLimits().map(userLimitsJson), url));
    return;
  }
  if (parts.length !== 1 && parts.length !== 2) {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }

  const username = parts[0]!;
  const limits = store.getUserLimits(username);
  if (limits === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "User not found" });
    return;
  }
  if (parts.length === 1) {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    if (username !== context.user.username && !context.tags.has("administrator") && !context.tags.has("monitoring")) {
      sendJson(response, 403, { error: "not_authorised", reason: "Administrator or monitoring access is required" });
      return;
    }
    const values = Object.keys(limits).length === 0 ? [] : [{ user: username, value: limits }];
    sendJson(response, 200, paginate(values, url));
    return;
  }

  if (!requireAdministrator(context, response)) return;
  const limitName = parts[1]!;
  if (request.method === "PUT") {
    const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
    const value = readUserLimitValue(body.value, limitName);
    const supportedName = readUserLimitName(limitName);
    await store.setUserLimit(username, supportedName, value);
    sendNoContent(response, 204);
    return;
  }
  if (request.method === "DELETE") {
    await store.clearUserLimit(username, limitName);
    sendNoContent(response, 204);
    return;
  }
  methodNotAllowed(response, ["PUT", "DELETE"]);
}

async function handlePermissionsRoute(
  request: IncomingMessage,
  parts: readonly string[],
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const store = options.authenticationStore;
  if (parts.length === 0) {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    sendJson(response, 200, store.listPermissions().map(permissionJson));
    return;
  }
  if (parts.length !== 2) {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }
  const virtualHost = parts[0]!;
  const username = parts[1]!;
  const exists = options.virtualHosts.includes(virtualHost) && store.hasUser(username);
  const current = store.getPermission(virtualHost, username);
  if (request.method === "GET") {
    if (!exists || current === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Permission not found" });
      return;
    }
    sendJson(response, 200, permissionJson(current));
    return;
  }
  if (request.method === "DELETE") {
    if (!exists) {
      sendJson(response, 404, { error: "not_found", reason: "Virtual host or user not found" });
      return;
    }
    await store.clearPermission(virtualHost, username);
    sendNoContent(response, 204);
    return;
  }
  if (request.method !== "PUT") {
    methodNotAllowed(response, ["GET", "PUT", "DELETE"]);
    return;
  }
  if (!exists) {
    throw new ManagementHttpError("Virtual host or user not found", 400, "bad_request");
  }
  const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
  const permission = readResourcePermission(body);
  await store.setPermission(virtualHost, username, permission);
  sendNoContent(response, current === undefined ? 201 : 204);
}

async function handleTopicPermissionsRoute(
  request: IncomingMessage,
  parts: readonly string[],
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const store = options.authenticationStore;
  if (parts.length === 0) {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    sendJson(response, 200, store.listTopicPermissions().map(topicPermissionJson));
    return;
  }
  if (parts.length < 2 || parts.length > 3) {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }
  const virtualHost = parts[0]!;
  const username = parts[1]!;
  const exists = options.virtualHosts.includes(virtualHost) && store.hasUser(username);
  const current = store.listUserVhostTopicPermissions(virtualHost, username);
  if (request.method === "GET") {
    if (!exists || current.length === 0) {
      sendJson(response, 404, { error: "not_found", reason: "Topic permissions not found" });
      return;
    }
    sendJson(response, 200, current.map(topicPermissionJson));
    return;
  }
  if (request.method === "DELETE") {
    if (!exists) {
      sendJson(response, 404, { error: "not_found", reason: "Virtual host or user not found" });
      return;
    }
    await store.clearTopicPermissions(virtualHost, username, parts[2]);
    sendNoContent(response, 204);
    return;
  }
  if (request.method !== "PUT" || parts.length !== 2) {
    methodNotAllowed(response, ["GET", "PUT", "DELETE"]);
    return;
  }
  if (!exists) {
    throw new ManagementHttpError("Virtual host or user not found", 400, "bad_request");
  }
  const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
  const permission = readTopicPermission(body);
  const broker = options.brokerForVirtualHost(virtualHost);
  if (broker === undefined || !broker.hasExchange(permission.exchange)) {
    throw new ManagementHttpError("Exchange not found", 400, "bad_request");
  }
  await store.setTopicPermission(virtualHost, username, permission.exchange, permission);
  sendNoContent(response, current.length === 0 ? 201 : 204);
}

function requireAdministrator(context: ManagementRequestContext, response: ServerResponse): boolean {
  if (context.tags.has("administrator")) return true;
  sendJson(response, 403, { error: "not_authorised", reason: "Administrator access is required" });
  return false;
}

function requireMonitoring(context: ManagementRequestContext, response: ServerResponse): boolean {
  if (context.tags.has("administrator") || context.tags.has("monitoring")) return true;
  sendJson(response, 403, { error: "not_authorised", reason: "Monitoring access is required" });
  return false;
}

function requirePolicyMaker(context: ManagementRequestContext, response: ServerResponse): boolean {
  if (context.tags.has("administrator") || context.tags.has("policymaker")) return true;
  sendJson(response, 403, { error: "not_authorised", reason: "Policy management access is required" });
  return false;
}

async function handlePolicyRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
  operator: boolean,
): Promise<void> {
  const store = options.policyStore;
  if (parts.length === 0) {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    sendJson(response, 200, paginate(store.listPolicies(operator).map(policyJson), url));
    return;
  }

  const virtualHost = parts[0]!;
  if (!options.virtualHosts.includes(virtualHost)) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  if (parts.length === 1) {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    sendJson(response, 200, paginate(store.listPolicies(operator, virtualHost).map(policyJson), url));
    return;
  }
  if (parts.length !== 2) {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }

  const name = parts[1]!;
  const current = store.getPolicy(name, virtualHost, operator);
  if (request.method === "GET") {
    if (current === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Policy not found" });
      return;
    }
    sendJson(response, 200, policyJson(current));
    return;
  }
  if (request.method === "DELETE") {
    if (current === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Policy not found" });
      return;
    }
    await store.deletePolicy(name, virtualHost, operator);
    sendNoContent(response, 204);
    return;
  }
  if (request.method !== "PUT") {
    methodNotAllowed(response, ["GET", "PUT", "DELETE"]);
    return;
  }

  const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
  const policy = readPolicyBody(name, virtualHost, body);
  try {
    await store.putPolicy(policy, operator);
  } catch (error) {
    if (error instanceof TypeError) {
      throw new ManagementHttpError(error.message, 400, "bad_request");
    }
    throw error;
  }
  response.setHeader(
    "Location",
    `/api/${operator ? "operator-policies" : "policies"}/${encodePathSegment(virtualHost)}/${encodePathSegment(name)}`,
  );
  sendNoContent(response, current === undefined ? 201 : 204);
}

async function handleRuntimeParametersRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const store = options.runtimeParameterStore;
  if (parts.length === 0 || parts.length === 1 || parts.length === 2) {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    const component = parts[0];
    const virtualHost = parts[1];
    if (virtualHost !== undefined && !options.virtualHosts.includes(virtualHost)) {
      sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
      return;
    }
    sendJson(response, 200, paginate(store.list(virtualHost, component).map(runtimeParameterJson), url));
    return;
  }
  if (parts.length !== 3) {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }

  const component = parts[0]!;
  const virtualHost = parts[1]!;
  const name = parts[2]!;
  if (!options.virtualHosts.includes(virtualHost)) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  const current = store.get(virtualHost, component, name);
  if (request.method === "GET") {
    if (current === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Runtime parameter not found" });
      return;
    }
    sendJson(response, 200, runtimeParameterJson(current));
    return;
  }
  if (request.method === "DELETE") {
    if (current === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Runtime parameter not found" });
      return;
    }
    await store.delete(virtualHost, component, name);
    sendNoContent(response, 204);
    return;
  }
  if (request.method !== "PUT") {
    methodNotAllowed(response, ["GET", "PUT", "DELETE"]);
    return;
  }

  const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
  assertKnownJsonFields(body, "runtime parameter", ["value", "component", "vhost", "name"]);
  if (body.component !== undefined && body.component !== component) {
    throw new ManagementHttpError("component must match the request path", 400, "bad_request");
  }
  if (body.vhost !== undefined && body.vhost !== virtualHost) {
    throw new ManagementHttpError("vhost must match the request path", 400, "bad_request");
  }
  if (body.name !== undefined && body.name !== name) {
    throw new ManagementHttpError("name must match the request path", 400, "bad_request");
  }
  if (body.value === undefined) {
    throw new ManagementHttpError("value is required", 400, "bad_request");
  }
  try {
    await store.put({ component, vhost: virtualHost, name, value: body.value });
  } catch (error) {
    if (error instanceof TypeError || error instanceof RangeError) {
      throw new ManagementHttpError(error.message, 400, "bad_request");
    }
    throw error;
  }
  response.setHeader(
    "Location",
    `/api/parameters/${encodePathSegment(component)}/${encodePathSegment(virtualHost)}/${encodePathSegment(name)}`,
  );
  sendNoContent(response, current === undefined ? 201 : 204);
}

async function handleGlobalRuntimeParametersRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const store = options.runtimeParameterStore;
  if (parts.length === 0) {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    sendJson(response, 200, paginate(store.listGlobal().map(globalRuntimeParameterJson), url));
    return;
  }
  if (parts.length !== 1) {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }
  const name = parts[0]!;
  const current = store.getGlobal(name);
  if (request.method === "GET") {
    if (current === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Global runtime parameter not found" });
      return;
    }
    sendJson(response, 200, globalRuntimeParameterJson(current));
    return;
  }
  if (request.method === "DELETE") {
    if (current === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Global runtime parameter not found" });
      return;
    }
    await store.deleteGlobal(name);
    sendNoContent(response, 204);
    return;
  }
  if (request.method !== "PUT") {
    methodNotAllowed(response, ["GET", "PUT", "DELETE"]);
    return;
  }
  const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
  assertKnownJsonFields(body, "global runtime parameter", ["value", "name"]);
  if (body.name !== undefined && body.name !== name) {
    throw new ManagementHttpError("name must match the request path", 400, "bad_request");
  }
  if (body.value === undefined) {
    throw new ManagementHttpError("value is required", 400, "bad_request");
  }
  const parameter: RabbitMqGlobalRuntimeParameter = { name, value: body.value };
  try {
    await store.putGlobal(parameter);
  } catch (error) {
    if (error instanceof TypeError || error instanceof RangeError) {
      throw new ManagementHttpError(error.message, 400, "bad_request");
    }
    throw error;
  }
  response.setHeader("Location", "/api/global-parameters/" + encodePathSegment(name));
  sendNoContent(response, current === undefined ? 201 : 204);
}

async function handleVirtualHostLimitsRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const store = options.runtimeParameterStore;
  if (parts.length === 0) {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    const values = options.virtualHostStore.list()
      .map((virtualHost) => ({ vhost: virtualHost.name, value: virtualHostLimitsJson(store.getVirtualHostLimits(virtualHost.name)) }))
      .filter((entry) => Object.keys(entry.value).length > 0);
    sendJson(response, 200, paginate(values, url));
    return;
  }
  if (parts.length === 1) {
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET"]);
      return;
    }
    const virtualHost = parts[0]!;
    if (!options.virtualHosts.includes(virtualHost)) {
      sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
      return;
    }
    const limits = store.getVirtualHostLimits(virtualHost);
    const values = Object.keys(limits).length === 0
      ? []
      : [{ vhost: virtualHost, value: virtualHostLimitsJson(limits) }];
    sendJson(response, 200, paginate(values, url));
    return;
  }
  if (parts.length !== 2) {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }
  const virtualHost = parts[0]!;
  if (!options.virtualHosts.includes(virtualHost)) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  const name = readVirtualHostLimitName(parts[1]!);
  if (request.method === "DELETE") {
    await store.clearVirtualHostLimit(virtualHost, name);
    sendNoContent(response, 204);
    return;
  }
  if (request.method !== "PUT") {
    methodNotAllowed(response, ["PUT", "DELETE"]);
    return;
  }
  const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
  assertKnownJsonFields(body, "virtual host limit", ["value"]);
  const value = readUserLimitValue(body.value, name);
  try {
    await store.setVirtualHostLimit(virtualHost, name, value);
  } catch (error) {
    if (error instanceof TypeError || error instanceof RangeError) {
      throw new ManagementHttpError(error.message, 400, "bad_request");
    }
    throw error;
  }
  sendNoContent(response, 204);
}

function runtimeParameterJson(parameter: RabbitMqRuntimeParameter): JsonValue {
  return {
    component: parameter.component,
    vhost: parameter.vhost,
    name: parameter.name,
    value: parameter.value,
  };
}

function globalRuntimeParameterJson(parameter: RabbitMqGlobalRuntimeParameter): JsonValue {
  return { name: parameter.name, value: parameter.value };
}

function virtualHostLimitsJson(
  limits: RabbitMqVirtualHostLimits,
): { readonly [key: string]: JsonValue } {
  const result: Record<string, JsonValue> = {};
  for (const [name, value] of Object.entries(limits)) {
    if (value !== undefined) result[name] = value;
  }
  return result;
}

function readVirtualHostLimitName(value: string): RabbitMqVirtualHostLimitName {
  if (value === "max-connections" || value === "max-queues") return value;
  throw new ManagementHttpError("Unsupported virtual host limit " + value, 400, "bad_request");
}

async function handleDefinitionsRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  if (!requireAdministrator(context, response)) return;
  if (parts.length > 1) {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }
  const virtualHost = parts[0];
  if (virtualHost !== undefined && !options.virtualHosts.includes(virtualHost)) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  if (request.method === "OPTIONS") {
    response.setHeader("Allow", "HEAD, GET, POST, OPTIONS");
    sendNoContent(response, 204);
    return;
  }
  if (request.method === "HEAD") {
    response.writeHead(200, {
      "Content-Length": 0,
      "Cache-Control": "no-cache",
      "X-Content-Type-Options": "nosniff",
    });
    response.end();
    return;
  }
  if (request.method === "GET") {
    const downloadName = url.searchParams.get("download");
    if (downloadName !== null) {
      if (!/^[!#$%&'*+.^_`|~0-9A-Za-z-]+$/u.test(downloadName)) {
        throw new ManagementHttpError("download must be a valid filename token", 400, "bad_request");
      }
      response.setHeader("Content-Disposition", "attachment; filename=" + downloadName);
    }
    sendJson(response, 200, await buildDefinitionsExport(options, virtualHost));
    return;
  }
  if (request.method === "POST") {
    const definitions = await readDefinitionsRequestBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
    try {
      await applyDefinitions(definitions, virtualHost, options);
    } catch (error) {
      if (error instanceof TypeError || error instanceof RangeError) {
        throw new ManagementHttpError(error.message, 400, "bad_request");
      }
      throw error;
    }
    sendNoContent(response, 204);
    return;
  }
  methodNotAllowed(response, ["HEAD", "GET", "POST", "OPTIONS"]);
}

async function buildDefinitionsExport(
  options: RabbitMqManagementHandlerOptions,
  scopedVirtualHost?: string,
): Promise<Record<string, JsonValue>> {
  const isScoped = scopedVirtualHost !== undefined;
  const virtualHosts = options.virtualHostStore.list()
    .filter((virtualHost) => !isScoped || virtualHost.name === scopedVirtualHost);
  const exchangeDefinitions: JsonValue[] = [];
  const queueDefinitions: JsonValue[] = [];
  const bindingDefinitions: JsonValue[] = [];
  for (const virtualHost of virtualHosts) {
    const broker = options.brokerForVirtualHost(virtualHost.name);
    if (broker === undefined) continue;
    const exchanges = (await broker.listExchanges())
      .filter((exchange) => exchange.name.length > 0 && !exchange.name.startsWith("amq."))
      .sort((left, right) => compareDefinitionNames(left.name, right.name));
    const queues = (await broker.listQueues())
      .filter((queue) => !queue.name.startsWith("amq.")
        && queue.ownerConnectionId === undefined
        && !queue.options.exclusive)
      .sort((left, right) => compareDefinitionNames(left.name, right.name));
    const exchangeNames = new Set(exchanges.map((exchange) => exchange.name));
    const queueNames = new Set(queues.map((queue) => queue.name));
    for (const exchange of exchanges) {
      exchangeDefinitions.push(definitionWithVirtualHost({
        name: exchange.name,
        type: exchange.options.type,
        durable: exchange.options.durable,
        auto_delete: exchange.options.autoDelete,
        internal: exchange.options.internal,
        arguments: fieldTableToJson(exchange.options.arguments),
      }, virtualHost.name, isScoped));
    }
    for (const queue of queues) {
      queueDefinitions.push(definitionWithVirtualHost({
        name: queue.name,
        durable: queue.options.durable,
        auto_delete: queue.options.autoDelete,
        arguments: fieldTableToJson(queue.options.arguments),
      }, virtualHost.name, isScoped));
    }
    for (const binding of await listBindings(virtualHost.name, broker)) {
      if (!exchangeNames.has(binding.source)) continue;
      if (binding.destination_type === "queue" && !queueNames.has(binding.destination)) continue;
      if (binding.destination_type === "exchange" && !exchangeNames.has(binding.destination)) continue;
      bindingDefinitions.push(definitionWithVirtualHost({
        source: binding.source,
        destination: binding.destination,
        destination_type: binding.destination_type,
        routing_key: binding.routing_key,
        arguments: binding.arguments,
      }, virtualHost.name, isScoped));
    }
  }
  const selectedVirtualHost = isScoped
    ? options.virtualHostStore.get(scopedVirtualHost)
    : undefined;
  const policies = options.policyStore.listPolicies(false, scopedVirtualHost)
    .map((policy) => definitionPolicyJson(policy, isScoped));
  const version = RABBITMQ_COMPATIBILITY_VERSION;
  if (isScoped) {
    const virtualHost = selectedVirtualHost;
    if (virtualHost === undefined) {
      throw new ManagementHttpError("Virtual host not found", 404, "not_found");
    }
    return {
      rabbit_version: version,
      rabbitmq_version: version,
      product_name: "RabbitMQ",
      product_version: version,
      rabbitmq_definition_format: "single_virtual_host",
      original_vhost_name: virtualHost.name,
      explanation: "Definitions of virtual host '" + virtualHost.name + "'",
      metadata: {
        description: virtualHost.description,
        tags: definitionTags(virtualHost.tags),
        default_queue_type: virtualHost.defaultQueueType,
      },
      description: virtualHost.description,
      limits: virtualHostLimitsJson(options.runtimeParameterStore.getVirtualHostLimits(virtualHost.name)),
      parameters: options.runtimeParameterStore.list(virtualHost.name).map((parameter) => (
        definitionRuntimeParameterJson(parameter, true)
      )),
      policies,
      exchanges: exchangeDefinitions,
      queues: queueDefinitions,
      bindings: bindingDefinitions,
    };
  }
  return {
    rabbit_version: version,
    rabbitmq_version: version,
    product_name: "RabbitMQ",
    product_version: version,
    rabbitmq_definition_format: "cluster",
    original_cluster_name: managementClusterName(options),
    explanation: "Definitions of cluster '" + managementClusterName(options) + "'",
    users: options.authenticationStore.listUsersForDefinitions().map((user) => ({
      name: user.name,
      password_hash: user.password_hash,
      hashing_algorithm: user.hashing_algorithm,
      limits: user.limits,
      tags: [...user.tags],
    })),
    vhosts: virtualHosts.map((virtualHost) => ({
      name: virtualHost.name,
      metadata: {
        description: virtualHost.description,
        tags: definitionTags(virtualHost.tags),
        default_queue_type: virtualHost.defaultQueueType,
      },
      description: virtualHost.description,
      limits: virtualHostLimitsJson(options.runtimeParameterStore.getVirtualHostLimits(virtualHost.name)),
    })),
    permissions: options.authenticationStore.listPermissions().map(permissionJson),
    topic_permissions: options.authenticationStore.listTopicPermissions().map(topicPermissionJson),
    parameters: options.runtimeParameterStore.list().map((parameter) => definitionRuntimeParameterJson(parameter, false)),
    global_parameters: options.runtimeParameterStore.listGlobal().map(globalRuntimeParameterJson),
    policies: options.policyStore.listPolicies().map(policyJson),
    exchanges: exchangeDefinitions,
    queues: queueDefinitions,
    bindings: bindingDefinitions,
  };
}

function definitionWithVirtualHost(
  definition: Readonly<Record<string, JsonValue>>,
  virtualHost: string,
  scoped: boolean,
): JsonValue {
  return scoped ? { ...definition } : { ...definition, vhost: virtualHost };
}

function definitionPolicyJson(policy: RabbitMqPolicy, scoped: boolean): JsonValue {
  const definition = policyJson(policy);
  if (!scoped || !isJsonObject(definition)) return definition;
  const scopedDefinition = { ...definition };
  delete scopedDefinition.vhost;
  return scopedDefinition;
}

function definitionRuntimeParameterJson(parameter: RabbitMqRuntimeParameter, scoped: boolean): JsonValue {
  const definition: Record<string, JsonValue> = {
    component: parameter.component,
    name: parameter.name,
    value: parameter.value,
  };
  if (!scoped) definition.vhost = parameter.vhost;
  return definition;
}

function definitionTags(value: string): readonly string[] {
  return value.split(/\s+/u).filter((tag) => tag.length > 0);
}

function compareDefinitionNames(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

async function applyDefinitions(
  definitions: { readonly [key: string]: JsonValue },
  scopedVirtualHost: string | undefined,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const isScoped = scopedVirtualHost !== undefined;
  if (isScoped) {
    const limits = readDefinitionVirtualHostLimits(definitions);
    const parameters = definitionItems(definitions, "parameters");
    const policies = definitionItems(definitions, "policies");
    const exchanges = definitionItems(definitions, "exchanges");
    const queues = definitionItems(definitions, "queues");
    const bindings = definitionItems(definitions, "bindings");
    const runtimeParameters = parameters.map((parameter) => readDefinitionRuntimeParameter(parameter, scopedVirtualHost));
    for (const policy of policies) readDefinitionPolicy(policy, scopedVirtualHost);
    for (const exchange of exchanges) readDefinitionExchange(exchange, scopedVirtualHost);
    for (const queue of queues) readDefinitionQueue(queue, scopedVirtualHost);
    for (const binding of bindings) readDefinitionBinding(binding, scopedVirtualHost);
    await applyDefinitionVirtualHostLimits(scopedVirtualHost, limits, options);
    for (const parameter of runtimeParameters) await options.runtimeParameterStore.put(parameter);
    await importDefinitionExchanges(exchanges, scopedVirtualHost, options);
    await importDefinitionPolicies(policies, scopedVirtualHost, options);
    await importDefinitionQueues(queues, scopedVirtualHost, options);
    await importDefinitionBindings(bindings, scopedVirtualHost, options);
    return;
  }

  const globalParameters = definitionItems(definitions, "global_parameters");
  const parameters = definitionItems(definitions, "parameters");
  const users = definitionItems(definitions, "users");
  const virtualHosts = definitionItems(definitions, "vhosts");
  const permissions = definitionItems(definitions, "permissions");
  const topicPermissions = definitionItems(definitions, "topic_permissions");
  const policies = definitionItems(definitions, "policies");
  const exchanges = definitionItems(definitions, "exchanges");
  const queues = definitionItems(definitions, "queues");
  const bindings = definitionItems(definitions, "bindings");
  const runtimeParameters = parameters.map((parameter) => readDefinitionRuntimeParameter(parameter, undefined));
  const parsedGlobalParameters = globalParameters.map(readDefinitionGlobalRuntimeParameter);
  for (const virtualHost of virtualHosts) readDefinitionVirtualHost(virtualHost, options);
  for (const permission of permissions) readDefinitionVhost(permission, undefined);
  for (const permission of topicPermissions) readDefinitionVhost(permission, undefined);
  for (const policy of policies) readDefinitionPolicy(policy, undefined);
  for (const exchange of exchanges) readDefinitionExchange(exchange, undefined);
  for (const queue of queues) readDefinitionQueue(queue, undefined);
  for (const binding of bindings) readDefinitionBinding(binding, undefined);

  for (const user of users) {
    const name = readRequiredStringField(user, "name");
    const update = readUserUpdate({ ...user, tags: definitionUserTags(user.tags) });
    await options.authenticationStore.putUser(name, update);
  }
  for (const virtualHost of virtualHosts) {
    await options.virtualHostStore.put(readDefinitionVirtualHost(virtualHost, options));
    await applyDefinitionVirtualHostLimits(
      readRequiredStringField(virtualHost, "name"),
      readDefinitionVirtualHostLimits(virtualHost),
      options,
    );
  }
  for (const parameter of runtimeParameters) await options.runtimeParameterStore.put(parameter);
  for (const parameter of parsedGlobalParameters) await options.runtimeParameterStore.putGlobal(parameter);
  for (const permission of permissions) {
    await options.authenticationStore.setPermission(
      readDefinitionVhost(permission, undefined),
      readRequiredStringField(permission, "user"),
      readResourcePermission(permission),
    );
  }
  await importDefinitionExchanges(exchanges, undefined, options);
  for (const permission of topicPermissions) {
    const virtualHost = readDefinitionVhost(permission, undefined);
    const parsed = readTopicPermission(permission);
    await options.authenticationStore.setTopicPermission(
      virtualHost,
      readRequiredStringField(permission, "user"),
      parsed.exchange,
      parsed,
    );
  }
  await importDefinitionPolicies(policies, undefined, options);
  await importDefinitionQueues(queues, undefined, options);
  await importDefinitionBindings(bindings, undefined, options);
}

function definitionItems(
  definitions: { readonly [key: string]: JsonValue },
  category: string,
): readonly { readonly [key: string]: JsonValue }[] {
  const value = definitions[category];
  if (value === undefined) return [];
  if (!Array.isArray(value)) {
    throw new ManagementHttpError(category + " must be an array", 400, "bad_request");
  }
  return value.map((item, index) => {
    if (!isJsonObject(item)) {
      throw new ManagementHttpError(category + " entry " + index + " must be an object", 400, "bad_request");
    }
    return item;
  });
}

function readDefinitionVhost(
  item: { readonly [key: string]: JsonValue },
  scopedVirtualHost: string | undefined,
): string {
  return scopedVirtualHost ?? readRequiredStringField(item, "vhost");
}

function readDefinitionVirtualHost(
  item: { readonly [key: string]: JsonValue },
  options: RabbitMqManagementHandlerOptions,
): RabbitMqVirtualHost {
  const name = readRequiredStringField(item, "name");
  const metadata = readObjectField(item, "metadata", {});
  const current = options.virtualHostStore.get(name);
  const description = readStringField(
    item,
    "description",
    readStringField(metadata, "description", current?.description ?? ""),
  );
  const tagsValue = item.tags ?? metadata.tags;
  const tags = definitionVirtualHostTags(tagsValue, current?.tags ?? "");
  const queueTypeValue = metadata.default_queue_type ?? item.default_queue_type;
  const defaultQueueType = queueTypeValue === undefined
    ? current?.defaultQueueType ?? options.defaultQueueType
    : readStringValue(queueTypeValue, "default_queue_type");
  if (defaultQueueType !== "classic" && defaultQueueType !== "quorum" && defaultQueueType !== "stream") {
    throw new ManagementHttpError("default_queue_type must be classic, quorum, or stream", 400, "bad_request");
  }
  readDefinitionVirtualHostLimits(item);
  return {
    name,
    generation: current?.generation ?? "definitions",
    description,
    tags,
    defaultQueueType,
    protectedFromDeletion: current?.protectedFromDeletion ?? false,
    tracing: current?.tracing ?? false,
  };
}

function readDefinitionVirtualHostLimits(
  item: { readonly [key: string]: JsonValue },
): Partial<Record<RabbitMqVirtualHostLimitName, number>> {
  const limits = readObjectField(item, "limits", {});
  const result: Partial<Record<RabbitMqVirtualHostLimitName, number>> = {};
  for (const [name, value] of Object.entries(limits)) {
    const limitName = readVirtualHostLimitName(name);
    result[limitName] = readUserLimitValue(value, name);
  }
  return result;
}

async function applyDefinitionVirtualHostLimits(
  virtualHost: string,
  limits: Partial<Record<RabbitMqVirtualHostLimitName, number>>,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  for (const [name, value] of Object.entries(limits)) {
    if (value === undefined) continue;
    await options.runtimeParameterStore.setVirtualHostLimit(
      virtualHost,
      readVirtualHostLimitName(name),
      value,
    );
  }
}

function readDefinitionRuntimeParameter(
  item: { readonly [key: string]: JsonValue },
  scopedVirtualHost: string | undefined,
): RabbitMqRuntimeParameter {
  const virtualHost = readDefinitionVhost(item, scopedVirtualHost);
  if (scopedVirtualHost !== undefined && item.vhost !== undefined && item.vhost !== scopedVirtualHost) {
    throw new ManagementHttpError("vhost must match the definitions virtual host", 400, "bad_request");
  }
  if (item.value === undefined) {
    throw new ManagementHttpError("Runtime parameter value is required", 400, "bad_request");
  }
  return {
    component: readRequiredStringField(item, "component"),
    vhost: virtualHost,
    name: readRequiredStringField(item, "name"),
    value: item.value as RabbitMqRuntimeParameterValue,
  };
}

function readDefinitionGlobalRuntimeParameter(
  item: { readonly [key: string]: JsonValue },
): RabbitMqGlobalRuntimeParameter {
  if (item.value === undefined) {
    throw new ManagementHttpError("Global runtime parameter value is required", 400, "bad_request");
  }
  const name = readRequiredStringField(item, "name");
  if (name === "cluster_name" && typeof item.value !== "string") {
    throw new ManagementHttpError("cluster_name must be a string", 400, "bad_request");
  }
  return {
    name,
    value: item.value as RabbitMqRuntimeParameterValue,
  };
}

function definitionVirtualHostTags(value: JsonValue | undefined, fallback: string): string {
  if (value === undefined) return fallback;
  if (typeof value === "string") return value;
  if (Array.isArray(value) && value.every((tag) => typeof tag === "string")) return value.join(" ");
  throw new ManagementHttpError("Virtual host tags must be a string or an array of strings", 400, "bad_request");
}

function definitionUserTags(value: JsonValue | undefined): readonly string[] {
  if (value === undefined) return [];
  if (Array.isArray(value) && value.every((tag) => typeof tag === "string")) return value as string[];
  if (typeof value === "string") return value.split(",").map((tag) => tag.trim()).filter((tag) => tag.length > 0);
  throw new ManagementHttpError("User tags must be an array of strings", 400, "bad_request");
}

function readDefinitionPolicy(
  item: { readonly [key: string]: JsonValue },
  scopedVirtualHost: string | undefined,
): RabbitMqPolicy {
  const applyToValue = item["apply-to"];
  const applyTo = applyToValue === undefined ? "all" : readStringValue(applyToValue, "apply-to");
  const validApplyTo = new Set<RabbitMqPolicyApplyTo>([
    "all",
    "exchanges",
    "queues",
    "classic_queues",
    "quorum_queues",
    "streams",
  ]);
  if (!validApplyTo.has(applyTo as RabbitMqPolicyApplyTo)) {
    throw new ManagementHttpError("apply-to is not supported", 400, "bad_request");
  }
  const priority = item.priority === undefined
    ? 0
    : readRequiredIntegerField(item, "priority", Number.MIN_SAFE_INTEGER, Number.MAX_SAFE_INTEGER);
  return {
    name: readRequiredStringField(item, "name"),
    vhost: readDefinitionVhost(item, scopedVirtualHost),
    pattern: readRequiredStringAllowEmpty(item, "pattern"),
    definition: readObjectField(item, "definition", {}) as Readonly<Record<string, RabbitMqPolicyJsonValue>>,
    priority,
    applyTo: applyTo as RabbitMqPolicyApplyTo,
  };
}

function readDefinitionExchange(
  item: { readonly [key: string]: JsonValue },
  scopedVirtualHost: string | undefined,
): { readonly virtualHost: string; readonly name: string; readonly options: {
  readonly type: string;
  readonly durable: boolean;
  readonly autoDelete: boolean;
  readonly internal: boolean;
  readonly arguments: AmqpFieldTable;
} } {
  return {
    virtualHost: readDefinitionVhost(item, scopedVirtualHost),
    name: readRequiredStringField(item, "name"),
    options: {
      type: readRequiredStringField(item, "type"),
      durable: readBooleanField(item, "durable", true),
      autoDelete: readBooleanField(item, "auto_delete", false),
      internal: readBooleanField(item, "internal", false),
      arguments: jsonObjectToFieldTable(readObjectField(item, "arguments", {})),
    },
  };
}

function readDefinitionQueue(
  item: { readonly [key: string]: JsonValue },
  scopedVirtualHost: string | undefined,
): { readonly virtualHost: string; readonly name: string; readonly options: {
  readonly durable: boolean;
  readonly exclusive: boolean;
  readonly autoDelete: boolean;
  readonly arguments: AmqpFieldTable;
} } {
  return {
    virtualHost: readDefinitionVhost(item, scopedVirtualHost),
    name: readRequiredStringField(item, "name"),
    options: {
      durable: readBooleanField(item, "durable", true),
      exclusive: readBooleanField(item, "exclusive", false),
      autoDelete: readBooleanField(item, "auto_delete", false),
      arguments: jsonObjectToFieldTable(readObjectField(item, "arguments", {})),
    },
  };
}

function readDefinitionBinding(
  item: { readonly [key: string]: JsonValue },
  scopedVirtualHost: string | undefined,
): { readonly virtualHost: string; readonly source: string; readonly destination: string;
  readonly destinationType: "queue" | "exchange"; readonly routingKey: string; readonly arguments: AmqpFieldTable } {
  const destinationTypeValue = item.destination_type;
  const destinationType = destinationTypeValue === undefined
    ? "queue"
    : readStringValue(destinationTypeValue, "destination_type");
  if (destinationType !== "queue" && destinationType !== "exchange") {
    throw new ManagementHttpError("destination_type must be queue or exchange", 400, "bad_request");
  }
  return {
    virtualHost: readDefinitionVhost(item, scopedVirtualHost),
    source: readRequiredStringField(item, "source"),
    destination: readRequiredStringField(item, "destination"),
    destinationType,
    routingKey: readStringField(item, "routing_key", ""),
    arguments: jsonObjectToFieldTable(readObjectField(item, "arguments", {})),
  };
}

async function importDefinitionExchanges(
  items: readonly { readonly [key: string]: JsonValue }[],
  scopedVirtualHost: string | undefined,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  for (const item of items) {
    const exchange = readDefinitionExchange(item, scopedVirtualHost);
    if (exchange.name.length === 0 || exchange.name.startsWith("amq.")) continue;
    const broker = options.brokerForVirtualHost(exchange.virtualHost);
    if (broker === undefined) throw new ManagementHttpError("Virtual host not found", 404, "not_found");
    if (broker.hasExchange(exchange.name)) continue;
    await broker.declareExchange(exchange.name, exchange.options, false);
  }
}

async function importDefinitionQueues(
  items: readonly { readonly [key: string]: JsonValue }[],
  scopedVirtualHost: string | undefined,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  for (const item of items) {
    const queue = readDefinitionQueue(item, scopedVirtualHost);
    if (queue.name.startsWith("amq.")) continue;
    const broker = options.brokerForVirtualHost(queue.virtualHost);
    if (broker === undefined) throw new ManagementHttpError("Virtual host not found", 404, "not_found");
    if ((await broker.listQueues()).some((candidate) => candidate.name === queue.name)) continue;
    await broker.declareQueue(queue.name, queue.options, MANAGEMENT_CONNECTION_ID, false);
  }
}

async function importDefinitionBindings(
  items: readonly { readonly [key: string]: JsonValue }[],
  scopedVirtualHost: string | undefined,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  for (const item of items) {
    const binding = readDefinitionBinding(item, scopedVirtualHost);
    if (binding.source.length === 0 || binding.source.startsWith("amq.")) continue;
    if (binding.destinationType === "queue" && binding.destination.startsWith("amq.")) continue;
    if (binding.destinationType === "exchange" && binding.destination.startsWith("amq.")) continue;
    const broker = options.brokerForVirtualHost(binding.virtualHost);
    if (broker === undefined) throw new ManagementHttpError("Virtual host not found", 404, "not_found");
    if (binding.destinationType === "queue") {
      await broker.bindQueue(
        binding.destination,
        binding.source,
        binding.routingKey,
        binding.arguments,
        MANAGEMENT_CONNECTION_ID,
      );
    } else {
      await broker.bindExchange(binding.destination, binding.source, binding.routingKey, binding.arguments);
    }
  }
}

async function importDefinitionPolicies(
  items: readonly { readonly [key: string]: JsonValue }[],
  scopedVirtualHost: string | undefined,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  for (const item of items) {
    await options.policyStore.putPolicy(readDefinitionPolicy(item, scopedVirtualHost));
  }
}

function readPolicyBody(
  name: string,
  virtualHost: string,
  body: { readonly [key: string]: JsonValue },
): RabbitMqPolicy {
  assertKnownJsonFields(body, "policy", ["pattern", "definition", "priority", "apply-to"]);
  if (body.definition === undefined) {
    throw new ManagementHttpError("definition is required", 400, "bad_request");
  }
  const definition = readObjectField(body, "definition", {});
  const applyTo = readRequiredStringField(body, "apply-to");
  const validApplyTo = new Set<RabbitMqPolicyApplyTo>([
    "all",
    "exchanges",
    "queues",
    "classic_queues",
    "quorum_queues",
    "streams",
  ]);
  if (!validApplyTo.has(applyTo as RabbitMqPolicyApplyTo)) {
    throw new ManagementHttpError("apply-to is not supported", 400, "bad_request");
  }
  return {
    name,
    vhost: virtualHost,
    pattern: readRequiredStringAllowEmpty(body, "pattern"),
    definition: definition as Readonly<Record<string, RabbitMqPolicyJsonValue>>,
    priority: readRequiredIntegerField(body, "priority", Number.MIN_SAFE_INTEGER, Number.MAX_SAFE_INTEGER),
    applyTo: applyTo as RabbitMqPolicyApplyTo,
  };
}

function policyJson(policy: RabbitMqPolicy): JsonValue {
  return {
    name: policy.name,
    vhost: policy.vhost,
    pattern: policy.pattern,
    definition: policy.definition as JsonValue,
    priority: policy.priority,
    "apply-to": policy.applyTo,
  };
}

function readUserUpdate(body: { readonly [key: string]: JsonValue }): {
  readonly tags: readonly string[];
  readonly password?: string;
  readonly passwordHash?: string;
  readonly hashingAlgorithm?: RabbitMqPasswordHashingAlgorithm;
  readonly limits?: RabbitMqUserLimits;
} {
  const tagValue = body.tags;
  let tags: string[];
  if (tagValue === undefined && body.administrator !== undefined) {
    const administrator = body.administrator === true || body.administrator === "true";
    if (!administrator && body.administrator !== false && body.administrator !== "false") {
      throw new ManagementHttpError("administrator must be a boolean", 400, "bad_request");
    }
    tags = administrator ? ["administrator"] : [];
  } else if (typeof tagValue === "string") {
    tags = tagValue.split(",").map((tag) => tag.trim()).filter((tag) => tag.length > 0);
  } else if (Array.isArray(tagValue) && tagValue.every((tag) => typeof tag === "string")) {
    tags = tagValue.map((tag) => tag.trim());
  } else {
    throw new ManagementHttpError("tags must be a string or an array of strings", 400, "bad_request");
  }
  const password = body.password;
  const passwordHash = body.password_hash;
  if (password !== undefined && typeof password !== "string") {
    throw new ManagementHttpError("password must be a string", 400, "bad_request");
  }
  if (passwordHash !== undefined && typeof passwordHash !== "string") {
    throw new ManagementHttpError("password_hash must be a string", 400, "bad_request");
  }
  const hashingAlgorithm = body.hashing_algorithm === undefined
    ? undefined
    : readPasswordHashingAlgorithm(body.hashing_algorithm);
  const limits = body.limits === undefined ? undefined : readUserLimits(body.limits);
  return {
    tags,
    ...(password === undefined ? {} : { password }),
    ...(passwordHash === undefined ? {} : { passwordHash }),
    ...(hashingAlgorithm === undefined ? {} : { hashingAlgorithm }),
    ...(limits === undefined ? {} : { limits }),
  };
}

function readUserLimits(value: JsonValue): RabbitMqUserLimits {
  const object = readJsonObject(value, "limits");
  const limits: Partial<Record<RabbitMqUserLimitName, number>> = {};
  for (const [name, limit] of Object.entries(object)) {
    const supportedName = readUserLimitName(name);
    limits[supportedName] = readUserLimitValue(limit, name);
  }
  return limits;
}

function readUserLimitName(value: string): RabbitMqUserLimitName {
  if (value === "max-connections" || value === "max-channels") return value;
  throw new ManagementHttpError("Unsupported user limit " + value, 400, "bad_request");
}

function readUserLimitValue(value: JsonValue | undefined, name: string): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value)) {
    throw new ManagementHttpError(name + " must be an integer", 400, "bad_request");
  }
  return value;
}

function readPasswordHashingAlgorithm(value: JsonValue): RabbitMqPasswordHashingAlgorithm {
  if (value === "rabbit_password_hashing_sha256" || value === "rabbit_password_hashing_sha512"
    || value === "rabbit_password_hashing_md5") return value;
  throw new ManagementHttpError("Unsupported password hashing algorithm", 400, "bad_request");
}

function readInitialUserPermissions(
  value: JsonValue,
  virtualHosts: readonly string[],
): readonly (RabbitMqResourcePermissions & { readonly vhost: string })[] {
  const definitions = readJsonObject(value, "permissions");
  return Object.entries(definitions).map(([vhost, rawPermission]) => {
    if (!virtualHosts.includes(vhost)) {
      throw new ManagementHttpError("Virtual host not found", 400, "bad_request");
    }
    return { vhost, ...readResourcePermission(readJsonObject(rawPermission, "permissions for " + vhost)) };
  });
}

function readResourcePermission(value: { readonly [key: string]: JsonValue }): RabbitMqResourcePermissions {
  return {
    configure: readRequiredStringAllowEmpty(value, "configure"),
    write: readRequiredStringAllowEmpty(value, "write"),
    read: readRequiredStringAllowEmpty(value, "read"),
  };
}

function readTopicPermission(value: { readonly [key: string]: JsonValue }): RabbitMqTopicResourcePermissions & {
  readonly exchange: string;
} {
  return {
    exchange: readRequiredStringField(value, "exchange"),
    write: readRequiredStringAllowEmpty(value, "write"),
    read: readRequiredStringAllowEmpty(value, "read"),
  };
}

function readJsonObject(value: JsonValue, name: string): { readonly [key: string]: JsonValue } {
  if (!isJsonObject(value)) {
    throw new ManagementHttpError(name + " must be an object", 400, "bad_request");
  }
  return value;
}

function managedUserJson(user: RabbitMqManagedUser): JsonValue {
  return {
    name: user.name,
    hashing_algorithm: user.hashing_algorithm,
    has_password: user.has_password,
    limits: user.limits,
    tags: [...user.tags],
  };
}

function userLimitsJson(entry: { readonly user: string; readonly value: RabbitMqUserLimits }): JsonValue {
  return { user: entry.user, value: entry.value };
}

function permissionJson(permission: RabbitMqManagedPermission): JsonValue {
  return {
    user: permission.user,
    vhost: permission.vhost,
    configure: permission.configure,
    write: permission.write,
    read: permission.read,
  };
}

function topicPermissionJson(permission: RabbitMqManagedTopicPermission): JsonValue {
  return {
    user: permission.user,
    vhost: permission.vhost,
    exchange: permission.exchange,
    write: permission.write,
    read: permission.read,
  };
}

function handleConsumerRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): void {
  if (request.method !== "GET") {
    methodNotAllowed(response, ["GET"]);
    return;
  }
  if (parts.length > 1) {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }
  const visibleVirtualHosts = parts.length === 0
    ? new Set(accessibleVirtualHosts(context, options))
    : new Set([parts[0]!]);
  if (parts.length === 1 && accessibleBroker(parts[0]!, context, options) === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  const consumers = visibleConsumerDetails(context, options, visibleVirtualHosts);
  sendJson(response, 200, paginate(consumers.map(describeConsumer), url));
}

async function handleStreamManagementRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const supportsDelete = parts[0] === "connections" && parts.length === 3;
  if (request.method !== "GET" && !(request.method === "DELETE" && supportsDelete)) {
    methodNotAllowed(response, supportsDelete ? ["GET", "DELETE"] : ["GET"]);
    return;
  }
  const snapshot = await options.streamManagementDetails();
  const accessible = new Set(accessibleVirtualHosts(context, options));
  const canSeeAll = [...context.tags].some((tag) => GLOBAL_MANAGEMENT_TAGS.has(tag));
  const connections = snapshot.connections.filter((connection) => (
    accessible.has(connection.vhost) && (canSeeAll || connection.user === context.user.username)
  ));
  const visibleConnectionKeys = new Set(connections.map((connection) => streamManagementConnectionKey(
    connection.node,
    connection.name,
  )));
  const publishers = snapshot.publishers.filter((publisher) => visibleConnectionKeys.has(streamManagementConnectionKey(
    publisher.node,
    publisher.connectionName,
  )));
  const consumers = snapshot.consumers.filter((consumer) => visibleConnectionKeys.has(streamManagementConnectionKey(
    consumer.node,
    consumer.connectionName,
  )));

  if (parts[0] === "connections") {
    if (parts.length === 1) {
      sendJson(response, 200, paginate(connections.map(describeStreamConnection), url));
      return;
    }
    const virtualHost = parts[1]!;
    if (accessibleBroker(virtualHost, context, options) === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
      return;
    }
    const vhostConnections = connections.filter((connection) => connection.vhost === virtualHost);
    if (parts.length === 2) {
      sendJson(response, 200, paginate(vhostConnections.map(describeStreamConnection), url));
      return;
    }
    const connection = vhostConnections.find((candidate) => candidate.name === parts[2]);
    if (connection === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Stream connection not found" });
      return;
    }
    if (parts.length === 3) {
      if (request.method === "DELETE") {
        const closed = await options.closeStreamManagementConnection(connection.node, virtualHost, connection.name);
        if (!closed) {
          sendJson(response, 404, { error: "not_found", reason: "Stream connection not found" });
          return;
        }
        sendNoContent(response, 204);
        return;
      }
      sendJson(response, 200, describeStreamConnection(connection));
      return;
    }
    if (parts.length === 4 && parts[3] === "publishers") {
      sendJson(response, 200, paginate(
        publishers.filter((publisher) => (
          publisher.node === connection.node && publisher.connectionName === connection.name
        ))
          .map((publisher) => describeStreamPublisher(publisher, connection)),
        url,
      ));
      return;
    }
    if (parts.length === 4 && parts[3] === "consumers") {
      sendJson(response, 200, paginate(
        consumers.filter((consumer) => (
          consumer.node === connection.node && consumer.connectionName === connection.name
        ))
          .map((consumer) => describeStreamConsumer(consumer, connection)),
        url,
      ));
      return;
    }
  }

  if (parts[0] === "publishers") {
    if (parts.length === 1) {
      sendJson(response, 200, paginate(publishers.map((publisher) => describeStreamPublisher(
        publisher,
        findStreamManagementConnection(connections, publisher.node, publisher.connectionName),
      )), url));
      return;
    }
    const virtualHost = parts[1]!;
    const broker = accessibleBroker(virtualHost, context, options);
    if (broker === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
      return;
    }
    const vhostPublishers = publishers.filter((publisher) => publisher.vhost === virtualHost);
    if (parts.length === 2) {
      sendJson(response, 200, paginate(vhostPublishers.map((publisher) => describeStreamPublisher(
        publisher,
        findStreamManagementConnection(connections, publisher.node, publisher.connectionName),
      )), url));
      return;
    }
    if (parts.length === 3) {
      const streamName = parts[2]!;
      requireResourcePermission(context, options, virtualHost, "write", "queue", streamName);
      if (!broker.hasQueue(streamName) || broker.getQueue(streamName, context.user.username).queueType !== "stream") {
        sendJson(response, 404, { error: "not_found", reason: "Stream not found" });
        return;
      }
      sendJson(response, 200, paginate(vhostPublishers.filter((publisher) => publisher.stream === streamName).map(
        (publisher) => describeStreamPublisher(
          publisher,
          findStreamManagementConnection(connections, publisher.node, publisher.connectionName),
        ),
      ), url));
      return;
    }
  }

  if (parts[0] === "consumers") {
    if (parts.length === 1) {
      sendJson(response, 200, paginate(consumers.map((consumer) => describeStreamConsumer(
        consumer,
        findStreamManagementConnection(connections, consumer.node, consumer.connectionName),
      )), url));
      return;
    }
    if (parts.length === 2) {
      const virtualHost = parts[1]!;
      if (accessibleBroker(virtualHost, context, options) === undefined) {
        sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
        return;
      }
      sendJson(response, 200, paginate(consumers.filter((consumer) => consumer.vhost === virtualHost).map(
        (consumer) => describeStreamConsumer(
          consumer,
          findStreamManagementConnection(connections, consumer.node, consumer.connectionName),
        ),
      ), url));
      return;
    }
  }
  sendJson(response, 404, { error: "not_found", reason: "Not Found" });
}

type StreamManagementConnection = RabbitMqStreamManagementSnapshot["connections"][number];
type StreamManagementPublisher = RabbitMqStreamManagementSnapshot["publishers"][number];
type StreamManagementConsumer = RabbitMqStreamManagementSnapshot["consumers"][number];

function streamManagementConnectionKey(node: string, name: string): string {
  return JSON.stringify([node, name]);
}

function findStreamManagementConnection(
  connections: readonly StreamManagementConnection[],
  node: string,
  name: string,
): StreamManagementConnection | undefined {
  const key = streamManagementConnectionKey(node, name);
  return connections.find((connection) => streamManagementConnectionKey(connection.node, connection.name) === key);
}

function describeStreamConnection(connection: StreamManagementConnection): JsonValue {
  return {
    name: connection.name,
    node: connection.node,
    vhost: connection.vhost,
    user: connection.user,
    protocol: "RabbitMQ Stream",
    type: "network",
    state: "running",
    connection_state: "running",
    auth_mechanism: connection.authMechanism ?? "PLAIN",
    client_properties: connection.clientProperties,
    connected_at: connection.connectedAt,
    frame_max: connection.frameMax,
    heartbeat: connection.heartbeat,
    host: connection.host ?? null,
    peer_host: connection.peerHost ?? null,
    peer_port: connection.peerPort ?? null,
    port: connection.port ?? null,
    ssl: connection.secure,
    subscriptions: connection.subscriptions,
    publishers: connection.publishers,
  };
}

function describeStreamConnectionDetails(connection: StreamManagementConnection | undefined): JsonValue {
  if (connection === undefined) return {};
  return {
    name: connection.name,
    node: connection.node,
    vhost: connection.vhost,
    user: connection.user,
    host: connection.host ?? null,
    peer_host: connection.peerHost ?? null,
    peer_port: connection.peerPort ?? null,
    port: connection.port ?? null,
  };
}

function describeStreamPublisher(
  publisher: StreamManagementPublisher,
  connection: StreamManagementConnection | undefined,
): JsonValue {
  return {
    publisher_id: publisher.publisherId,
    stream: publisher.stream,
    reference: publisher.reference,
    messages_published: publisher.messagesPublished,
    messages_confirmed: publisher.messagesConfirmed,
    messages_errored: publisher.messagesErrored,
    connection_details: describeStreamConnectionDetails(connection),
  };
}

function describeStreamConsumer(
  consumer: StreamManagementConsumer,
  connection: StreamManagementConnection | undefined,
): JsonValue {
  return {
    subscription_id: consumer.subscriptionId,
    stream: consumer.stream,
    messages_consumed: consumer.messagesConsumed,
    ...(consumer.offset === undefined ? {} : { offset: streamOffsetToJson(consumer.offset) }),
    ...(consumer.offsetLag === undefined ? {} : { offset_lag: streamOffsetToJson(consumer.offsetLag) }),
    credits: consumer.credits,
    active: consumer.active,
    activity_status: consumer.activityStatus,
    properties: consumer.properties,
    connection_details: describeStreamConnectionDetails(connection),
  };
}

function streamOffsetToJson(value: string): number | string {
  const offset = BigInt(value);
  const asNumber = Number(offset);
  return Number.isSafeInteger(asNumber) ? asNumber : value;
}

async function handleConnectionRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const connections = visibleConnectionDetails(context, options);
  if (request.method === "DELETE") {
    const reasonHeader = request.headers["x-reason"];
    const reason = Array.isArray(reasonHeader) ? reasonHeader.join(", ") : reasonHeader;
    if (parts.length === 1) {
      const connection = connections.find((candidate) => candidate.name === parts[0]);
      if (connection === undefined) {
        sendJson(response, 404, { error: "not_found", reason: "Connection not found" });
        return;
      }
      const closed = await options.closeManagementConnection(
        connection.node,
        connection.virtualHost,
        connection.name,
        reason,
      );
      if (!closed) {
        sendJson(response, 404, { error: "not_found", reason: "Connection not found" });
        return;
      }
      sendNoContent(response, 204);
      return;
    }
    if (parts.length === 2 && parts[0] === "username") {
      const targets = connections.filter((connection) => connection.user === parts[1]);
      await Promise.all(targets.map((connection) => options.closeManagementConnection(
        connection.node,
        connection.virtualHost,
        connection.name,
        reason,
      )));
      sendNoContent(response, 204);
      return;
    }
    methodNotAllowed(response, ["GET", "DELETE"]);
    return;
  }
  if (request.method !== "GET") {
    methodNotAllowed(response, ["GET", "DELETE"]);
    return;
  }
  const channels = visibleChannelDetails(context, options);
  if (parts.length === 0) {
    sendJson(response, 200, paginate(connections.map(describeConnection), url));
    return;
  }
  if (parts.length === 2 && parts[0] === "username") {
    const username = parts[1]!;
    sendJson(response, 200, paginate(
      connections.filter((connection) => connection.user === username).map(describeConnection),
      url,
    ));
    return;
  }
  if (parts.length === 2 && parts[1] === "channels") {
    const connection = connections.find((candidate) => candidate.name === parts[0]);
    if (connection === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Connection not found" });
      return;
    }
    sendJson(response, 200, paginate(
      channels
        .filter((channel) => channel.connectionName === connection.name)
        .map((channel) => describeChannel(channel, connection, visibleConsumerDetails(context, options))),
      url,
    ));
    return;
  }
  if (parts.length === 1) {
    const connection = connections.find((candidate) => candidate.name === parts[0]);
    if (connection === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Connection not found" });
      return;
    }
    sendJson(response, 200, describeConnection(connection));
    return;
  }
  sendJson(response, 404, { error: "not_found", reason: "Not Found" });
}

function handleChannelRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): void {
  if (request.method !== "GET") {
    methodNotAllowed(response, ["GET"]);
    return;
  }
  const channels = visibleChannelDetails(context, options);
  const connections = visibleConnectionDetails(context, options);
  const consumers = visibleConsumerDetails(context, options);
  if (parts.length === 0) {
    sendJson(response, 200, paginate(channels.map((channel) => describeChannel(
      channel,
      connections.find((connection) => connection.name === channel.connectionName),
      consumers,
    )), url));
    return;
  }
  if (parts.length === 1) {
    const channel = channels.find((candidate) => candidate.name === parts[0]);
    if (channel === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Channel not found" });
      return;
    }
    sendJson(response, 200, describeChannel(
      channel,
      connections.find((connection) => connection.name === channel.connectionName),
      consumers,
    ));
    return;
  }
  sendJson(response, 404, { error: "not_found", reason: "Not Found" });
}

function handleVirtualHostConnectionRoute(
  request: IncomingMessage,
  virtualHost: string,
  kind: "connections" | "channels",
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): void {
  if (request.method !== "GET") {
    methodNotAllowed(response, ["GET"]);
    return;
  }
  if (accessibleBroker(virtualHost, context, options) === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  const virtualHosts = new Set([virtualHost]);
  if (kind === "connections") {
    sendJson(response, 200, paginate(
      visibleConnectionDetails(context, options, virtualHosts).map(describeConnection),
      url,
    ));
    return;
  }
  const connections = visibleConnectionDetails(context, options, virtualHosts);
  const consumers = visibleConsumerDetails(context, options, virtualHosts);
  sendJson(response, 200, paginate(
    visibleChannelDetails(context, options, virtualHosts).map((channel) => describeChannel(
      channel,
      connections.find((connection) => connection.name === channel.connectionName),
      consumers,
    )),
    url,
  ));
}

function visibleConnectionDetails(
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
  virtualHosts = new Set(accessibleVirtualHosts(context, options)),
): readonly RabbitMqManagementConnectionRecord[] {
  const canSeeAllConnections = [...context.tags].some((tag) => GLOBAL_MANAGEMENT_TAGS.has(tag));
  return options.connectionDetails(virtualHosts).filter((connection) => (
    virtualHosts.has(connection.virtualHost)
    && (canSeeAllConnections || connection.user === context.user.username)
  ));
}

function visibleChannelDetails(
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
  virtualHosts = new Set(accessibleVirtualHosts(context, options)),
): readonly RabbitMqManagementChannelRecord[] {
  const canSeeAllChannels = [...context.tags].some((tag) => GLOBAL_MANAGEMENT_TAGS.has(tag));
  return options.channelDetails(virtualHosts).filter((channel) => (
    virtualHosts.has(channel.virtualHost)
    && (canSeeAllChannels || channel.user === context.user.username)
  ));
}

function describeConnection(connection: RabbitMqManagementConnectionRecord): JsonValue {
  return {
    name: connection.name,
    node: connection.node,
    vhost: connection.virtualHost,
    user: connection.user,
    protocol: connection.protocol,
    type: connection.type,
    state: connection.state,
    channels: connection.channels,
    ...(connection.peerHost === undefined ? {} : { peer_host: connection.peerHost }),
    ...(connection.peerPort === undefined ? {} : { peer_port: connection.peerPort }),
    ...(connection.host === undefined ? {} : { host: connection.host }),
    ...(connection.port === undefined ? {} : { port: connection.port }),
    ...(connection.authMechanism === undefined ? {} : { auth_mechanism: connection.authMechanism }),
    ssl: connection.secure,
    frame_max: connection.frameMax,
    timeout: connection.heartbeat,
    client_properties: fieldTableToJson(connection.clientProperties),
  };
}

function describeChannel(
  channel: RabbitMqManagementChannelRecord,
  connection: RabbitMqManagementConnectionRecord | undefined,
  consumers: readonly RabbitMqManagementConsumerRecord[],
): JsonValue {
  return {
    name: channel.name,
    number: channel.number,
    node: channel.node,
    user: channel.user,
    vhost: channel.virtualHost,
    connection_name: channel.connectionName,
    connection_details: connection === undefined
      ? { name: channel.connectionName, user: channel.user, vhost: channel.virtualHost, node: channel.node }
      : {
        name: connection.name,
        user: connection.user,
        vhost: connection.virtualHost,
        node: connection.node,
        protocol: connection.protocol,
        ...(connection.peerHost === undefined ? {} : { peer_host: connection.peerHost }),
        ...(connection.peerPort === undefined ? {} : { peer_port: connection.peerPort }),
      },
    consumer_count: channel.consumerCount,
    prefetch_count: channel.prefetchCount,
    global_prefetch_count: channel.globalPrefetchCount,
    messages_unacknowledged: channel.messagesUnacknowledged,
    transactional: channel.transactional,
    confirm: channel.publisherConfirm,
    consumer_details: consumers
      .filter((consumer) => consumer.channelDetails?.name === channel.name)
      .map(describeConsumer),
  };
}

async function authenticateRequest(
  request: IncomingMessage,
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
): Promise<ManagementRequestContext | undefined> {
  const credentials = parseBasicCredentials(request.headers.authorization);
  if (credentials === undefined) {
    response.setHeader("WWW-Authenticate", 'Basic realm="RabbitMQ Management", charset="UTF-8"');
    sendJson(response, 401, { error: "unauthorized", reason: "Authentication required" });
    return undefined;
  }
  let user: RabbitMqAuthenticatedUser | undefined;
  try {
    user = await options.authenticate(credentials.username, credentials.password, request.socket.remoteAddress);
  } catch (error) {
    try {
      options.onError(error instanceof Error ? error : new Error(String(error)));
    } catch {}
    sendJson(response, 500, { error: "internal_error", reason: "Authentication failed" });
    return undefined;
  }
  if (user === undefined || (user.expiresAt !== undefined && user.expiresAt <= Date.now())) {
    response.setHeader("WWW-Authenticate", 'Basic realm="RabbitMQ Management", charset="UTF-8"');
    sendJson(response, 401, { error: "unauthorized", reason: "Authentication failed" });
    return undefined;
  }
  if (typeof user.username !== "string" || user.username.length === 0) {
    sendJson(response, 500, { error: "internal_error", reason: "Authentication provider returned an invalid username" });
    return undefined;
  }
  if (user.tags !== undefined && (!Array.isArray(user.tags) || user.tags.some((tag) => typeof tag !== "string"))) {
    sendJson(response, 500, { error: "internal_error", reason: "Authentication provider returned invalid user tags" });
    return undefined;
  }
  if (user.expiresAt !== undefined && !Number.isFinite(user.expiresAt)) {
    sendJson(response, 500, { error: "internal_error", reason: "Authentication provider returned an invalid credential expiry" });
    return undefined;
  }
  try {
    return {
      user,
      tags: new Set(user.tags ?? []),
      permissions: user.permissions === undefined
        ? undefined
        : compileRabbitMqPermissions({ [user.username]: user.permissions }),
      topicPermissions: user.topicPermissions === undefined
        ? undefined
        : compileRabbitMqTopicPermissions({ [user.username]: user.topicPermissions }),
    };
  } catch {
    sendJson(response, 500, { error: "internal_error", reason: "Authentication provider returned invalid permissions" });
    return undefined;
  }
}

function handleHealthCheck(
  parts: readonly string[],
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
): void {
  if (parts.length === 1 && parts[0] === "is-in-service") {
    if (options.isInService()) {
      sendJson(response, 200, { status: "ok" });
    } else {
      sendJson(response, 503, {
        status: "failed",
        reason: "this rabbit node is not currently available to serve",
      });
    }
    return;
  }
  if (parts.length === 1 && parts[0] === "ready-to-serve-clients") {
    if (!options.isInService()) {
      sendJson(response, 503, {
        status: "failed",
        reason: "the rabbit node is not currently available to serve",
      });
      return;
    }
    const amqpListeners = options.listenerPorts().filter((listener) => (
      listener.protocol === "amqp" || listener.protocol === "amqp/ssl"
    ));
    if (amqpListeners.length === 0) {
      sendJson(response, 503, {
        status: "failed",
        reason: "no active listeners for AMQP/AMQPS",
      });
      return;
    }
    const connections = options.amqpConnectionCount();
    if (connections >= options.connectionMax) {
      sendJson(response, 503, {
        status: "failed",
        reason: "node connection limit is reached",
        connections,
      });
      return;
    }
    sendJson(response, 200, { status: "ok" });
    return;
  }
  sendJson(response, 404, { error: "not_found", reason: "Not Found" });
}

function handlePortListenerHealthCheck(
  response: ServerResponse,
  portValue: string,
  options: RabbitMqManagementHandlerOptions,
): void {
  if (!/^[+-]?\d+$/.test(portValue)) {
    sendJson(response, 400, { error: "bad_request", reason: "Invalid port" });
    return;
  }
  const port = Number(portValue);
  if (!Number.isSafeInteger(port)) {
    sendJson(response, 400, { error: "bad_request", reason: "Invalid port" });
    return;
  }
  const listeners = options.listenerPorts();
  if (listeners.some((listener) => listener.port === port)) {
    sendJson(response, 200, { status: "ok", port });
    return;
  }
  sendJson(response, 503, {
    status: "failed",
    reason: "No active listener",
    missing: port,
    ports: listeners.map((listener) => listener.port),
  });
}

function handleProtocolListenerHealthCheck(
  response: ServerResponse,
  requestedValue: string,
  options: RabbitMqManagementHandlerOptions,
): void {
  const activeProtocols = [...new Set(options.listenerPorts().map((listener) => listener.protocol))].sort();
  const activeProtocolSet = new Set(activeProtocols);
  const requestedProtocols = [...new Set(requestedValue.split(",").map(normalizeManagementProtocol))].sort();
  const missingProtocols = requestedProtocols.filter((protocol) => !activeProtocolSet.has(protocol));
  if (missingProtocols.length === 0) {
    sendJson(response, 200, { status: "ok", protocols: activeProtocols });
    return;
  }
  sendJson(response, 503, {
    status: "failed",
    reason: "No active listener",
    missing: missingProtocols,
    protocols: activeProtocols,
  });
}

function normalizeManagementProtocol(protocol: string): string {
  const normalized = protocol.toLowerCase();
  return MANAGEMENT_PROTOCOL_ALIASES.get(normalized) ?? normalized;
}

const MANAGEMENT_PROTOCOL_ALIASES = new Map<string, string>([
  ...["amqp091", "amqp0.9.1", "amqp0-9-1", "amqp0_9_1", "amqp10", "amqp1.0", "amqp1-0", "amqp1_0"]
    .map((alias) => [alias, "amqp"] as const),
  ["amqps", "amqp/ssl"],
  ...["mqtt3.1", "mqtt3.1.1", "mqtt31", "mqtt311", "mqtt3_1", "mqtt3_1_1"]
    .map((alias) => [alias, "mqtt"] as const),
  ...["mqtts", "mqtt+tls", "mqtt+ssl"].map((alias) => [alias, "mqtt/ssl"] as const),
  ["stream-tls", "stream/ssl"],
  ...["stomp1.0", "stomp1.1", "stomp1.2", "stomp10", "stomp11", "stomp12", "stomp1_0", "stomp1_1", "stomp1_2"]
    .map((alias) => [alias, "stomp"] as const),
  ...["stomps", "stomp+tls", "stomp+ssl"].map((alias) => [alias, "stomp/ssl"] as const),
  ["https", "https"],
  ...["http1", "http1.1", "http_api", "management", "management_ui", "ui"]
    .map((alias) => [alias, "http"] as const),
  ...["cli", "distribution"].map((alias) => [alias, "clustering"] as const),
  ...["cli/ssl", "cli/tls", "distribution/ssl", "distribution/tls"]
    .map((alias) => [alias, "clustering/ssl"] as const),
  ...["webmqtt", "web-mqtt", "web_mqtt"].map((alias) => [alias, "http/web-mqtt"] as const),
  ["mqtt-ws", "http/web-mqtt"],
  ...[
    "webmqtt/tls", "web-mqtt/tls", "webmqtt/ssl", "web-mqtt/ssl",
    "webmqtt+tls", "web-mqtt+tls", "webmqtt+ssl", "web-mqtt+ssl",
  ].map((alias) => [alias, "https/web-mqtt"] as const),
  ["mqtt-wss", "https/web-mqtt"],
  ...["webstomp", "web-stomp", "web_stomp"].map((alias) => [alias, "http/web-stomp"] as const),
  ...[
    "webstomp/tls", "web-stomp/tls", "webstomp/ssl", "web-stomp/ssl",
    "webstomp+tls", "web-stomp+tls", "webstomp+ssl", "web-stomp+ssl",
  ].map((alias) => [alias, "https/web-stomp"] as const),
]);

function handleBelowNodeConnectionLimitHealthCheck(
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
): void {
  if (options.amqpConnectionCount() < options.connectionMax) {
    sendJson(response, 200, { status: "ok" });
    return;
  }
  sendJson(response, 503, {
    status: "failed",
    reason: "node connection limit is reached",
  });
}

async function handleAlarmHealthCheck(
  response: ServerResponse,
  localOnly: boolean,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  let alarms: readonly RabbitMqManagementAlarmRecord[];
  try {
    alarms = localOnly ? options.localAlarms() : await options.clusterAlarms();
  } catch {
    sendJson(response, 503, {
      status: "failed",
      reason: "Alarms check timed out",
      alarms: [],
    });
    return;
  }
  if (alarms.length === 0) {
    sendJson(response, 200, { status: "ok" });
    return;
  }
  sendJson(response, 503, {
    status: "failed",
    reason: localOnly
      ? "There are alarms in effect on the node"
      : "There are alarms in effect in the cluster",
    alarms,
  });
}

async function handleCertificateExpirationHealthCheck(
  response: ServerResponse,
  withinValue: string,
  unitValue: string,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  if (!/^[+-]?\d+$/.test(withinValue)) {
    sendJson(response, 400, { error: "bad_request", reason: "Invalid expiration value." });
    return;
  }
  const within = Number(withinValue);
  if (!Number.isSafeInteger(within)) {
    sendJson(response, 400, { error: "bad_request", reason: "Invalid expiration value." });
    return;
  }
  const unit = unitValue.toLowerCase();
  const secondsPerUnit = unit === "days"
    ? 86_400
    : unit === "weeks"
      ? 604_800
      : unit === "months"
        ? 2_628_000
        : unit === "years"
          ? 31_536_000
          : undefined;
  if (secondsPerUnit === undefined) {
    sendJson(response, 400, {
      error: "bad_request",
      reason: "Time unit not recognised. Supported units: days, weeks, months, years.",
    });
    return;
  }
  const expiryLimit = Date.now() + within * secondsPerUnit * 1_000;
  if (!Number.isFinite(expiryLimit)) {
    sendJson(response, 400, { error: "bad_request", reason: "Invalid expiration value." });
    return;
  }

  const now = Date.now();
  const listeners = options.tlsCertificateListeners();
  const expired = (await Promise.all(listeners.map(async (listener) => (
    await inspectTlsCertificateListener(listener, options.nodeName, expiryLimit, now)
  )))).filter((listener): listener is JsonValue => listener !== undefined);
  if (expired.length === 0) {
    sendJson(response, 200, { status: "ok" });
    return;
  }
  sendJson(response, 503, {
    status: "failed",
    reason: "Certificates expiring",
    expired,
  });
}

async function inspectTlsCertificateListener(
  listener: RabbitMqManagementTlsCertificateListener,
  nodeName: string,
  expiryLimit: number,
  now: number,
): Promise<JsonValue | undefined> {
  const hasDynamicCertificates = listener.options.SNICallback !== undefined;
  const shouldProbe = listener.options.pfx !== undefined
    || (hasDynamicCertificates && listener.options.cert === undefined);
  let certificateExpirations: JsonValue[];
  if (shouldProbe) {
    try {
      certificateExpirations = expirationEntriesFromCertificate(
        await readPresentedTlsCertificate(listener),
        expiryLimit,
        now,
      );
    } catch (error) {
      certificateExpirations = [{ error: error instanceof Error ? error.message : String(error) }];
    }
  } else {
    certificateExpirations = certificateExpirationEntries(listener.options.cert, expiryLimit, now);
  }
  const caCertificateExpirations = certificateExpirationEntries(listener.options.ca, expiryLimit, now);
  if (certificateExpirations.length === 0 && caCertificateExpirations.length === 0) return undefined;
  return {
    node: nodeName,
    protocol: listener.protocol,
    interface: listener.interface,
    port: listener.port,
    certfile_expires_on: certificateExpirations,
    cacertfile_expires_on: caCertificateExpirations,
  };
}

function certificateExpirationEntries(
  material: TlsOptions["cert"] | TlsOptions["ca"],
  expiryLimit: number,
  now: number,
): JsonValue[] {
  if (material === undefined) return [];
  const values = Array.isArray(material) ? material : [material];
  const result: JsonValue[] = [];
  for (const value of values) {
    const text = typeof value === "string" ? value : value.toString("utf8");
    const pemBlocks = [...text.matchAll(/-----BEGIN ([A-Z0-9 ]+)-----[\s\S]*?-----END \1-----/g)];
    if (pemBlocks.length === 0) {
      try {
        result.push(...expirationEntriesFromCertificate(new X509Certificate(value), expiryLimit, now));
      } catch {
        result.push({ error: "The certificate file provided does not contain any PEM entry." });
      }
      continue;
    }
    for (const pemBlock of pemBlocks) {
      const entryType = pemBlock[1];
      if (entryType !== "CERTIFICATE") {
        result.push({ error: `The certificate file provided contains a ${entryType} entry` });
        continue;
      }
      try {
        result.push(...expirationEntriesFromCertificate(new X509Certificate(pemBlock[0]), expiryLimit, now));
      } catch {
        result.push({ error: "Malformed certificate entry" });
      }
    }
  }
  return result;
}

function expirationEntriesFromCertificate(
  certificate: X509Certificate,
  expiryLimit: number,
  now: number,
): JsonValue[] {
  const validFrom = Date.parse(certificate.validFrom);
  if (!Number.isFinite(validFrom)) return [{ error: "Invalid date format in certificate" }];
  if (validFrom > now) return [{ error: "Certificate is not yet valid" }];
  const validTo = Date.parse(certificate.validTo);
  if (!Number.isFinite(validTo)) return [{ error: "Invalid date format in certificate" }];
  return validTo < expiryLimit ? [formatCertificateDate(validTo)] : [];
}

function formatCertificateDate(timestamp: number): string {
  return new Date(timestamp).toISOString().slice(0, 19).replace("T", " ");
}

function readPresentedTlsCertificate(
  listener: RabbitMqManagementTlsCertificateListener,
): Promise<X509Certificate> {
  const host = listener.interface === "0.0.0.0"
    ? "127.0.0.1"
    : listener.interface === "::"
      ? "::1"
      : listener.interface;
  const servername = isIP(listener.connectHost) === 0 ? listener.connectHost : undefined;
  const clientCertificateOptions = listener.options.requestCert === true
    ? {
      ...(listener.options.cert === undefined ? {} : { cert: listener.options.cert }),
      ...(listener.options.key === undefined ? {} : { key: listener.options.key }),
      ...(listener.options.pfx === undefined ? {} : { pfx: listener.options.pfx }),
      ...(listener.options.passphrase === undefined ? {} : { passphrase: listener.options.passphrase }),
    }
    : {};
  return new Promise((resolve, reject) => {
    const socket = connectTls({
      host,
      port: listener.port,
      rejectUnauthorized: false,
      ...(servername === undefined ? {} : { servername }),
      ...clientCertificateOptions,
    });
    socket.setTimeout(3_000, () => socket.destroy(new Error("TLS certificate probe timed out")));
    socket.once("secureConnect", () => {
      const certificate = socket.getPeerCertificate();
      if (certificate.raw === undefined) {
        socket.destroy();
        reject(new Error("TLS listener did not present a certificate"));
        return;
      }
      socket.setTimeout(0);
      socket.end();
      resolve(new X509Certificate(certificate.raw));
    });
    socket.once("error", reject);
  });
}

function handleMetadataStoreInitializedHealthCheck(
  response: ServerResponse,
  requireData: boolean,
  options: RabbitMqManagementHandlerOptions,
): void {
  const initialized = options.metadataStoreInitialized();
  const hasVirtualHosts = options.virtualHostStore.list().length > 0;
  if (initialized && (!requireData || hasVirtualHosts)) {
    sendJson(response, 200, { status: "ok" });
    return;
  }
  sendJson(response, 503, {
    status: "failed",
    reason: requireData
      ? "Metadata store has not yet been initialized: it reports to have no virtual hosts"
      : "Metadata store has not yet reported as initialized",
  });
}

function handleVirtualHostsHealthCheck(
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): void {
  const unavailableVirtualHosts = accessibleVirtualHosts(context, options)
    .filter((virtualHost) => options.brokerForVirtualHost(virtualHost) === undefined);
  if (unavailableVirtualHosts.length === 0) {
    sendJson(response, 200, { status: "ok" });
    return;
  }
  sendJson(response, 503, {
    status: "failed",
    reason: "Some virtual hosts are down",
    "virtual-hosts": unavailableVirtualHosts,
  });
}

async function handleReachedTargetClusterSizeHealthCheck(
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const nodes = await options.managementNodes();
  const online = nodes.filter((node) => node.running).length;
  const target = options.clusterMemberCount;
  if (online >= target) {
    sendJson(response, 200, { status: "ok" });
    return;
  }
  sendJson(response, 503, {
    status: "failed",
    reason: `target cluster size not reached: ${online} of ${target} nodes are online`,
    online,
    target,
  });
}

async function handleNodeIsQuorumCriticalHealthCheck(
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  if (options.clusterMemberCount <= 1) {
    sendJson(response, 200, { status: "ok", reason: "single node cluster" });
    return;
  }

  const queues: JsonValue[] = [];
  for (const virtualHost of accessibleVirtualHosts(context, options)) {
    const broker = options.brokerForVirtualHost(virtualHost);
    if (broker === undefined) continue;
    for (const queue of broker.getQueueLeaderLocatorRecords()) {
      if (queue.queueType !== "quorum") continue;
      const memberCount = queue.quorumMemberIds?.length ?? 0;
      if (memberCount === 0) continue;
      const majority = Math.floor(memberCount / 2) + 1;
      const status = await options.quorumQueueStatus(virtualHost, queue);
      const onlineMembers = status.filter((member) => {
        const raftState = member["Raft State"];
        return raftState === "leader" || raftState === "follower";
      }).length;
      if (onlineMembers > majority) continue;
      queues.push(quorumQueueHealthCheckRecord(virtualHost, queue.name));
    }
  }

  if (queues.length === 0) {
    sendJson(response, 200, { status: "ok" });
    return;
  }
  sendJson(response, 503, {
    status: "failed",
    reason: "There are quorum queues that would lose their quorum if the target node is shut down",
    queues,
  });
}

type QuorumLeaderHealthCheckTarget = {
  readonly virtualHost: string | undefined;
  readonly queueNamePattern: string;
};

function readQuorumLeaderHealthCheckTarget(parts: readonly string[]): QuorumLeaderHealthCheckTarget | undefined {
  let virtualHost: string | undefined;
  let pattern = ".*";
  if (parts.length === 1 && parts[0] === "all-vhosts") {
    return { virtualHost, queueNamePattern: pattern };
  }
  if (parts.length === 3 && parts[0] === "all-vhosts" && parts[1] === "pattern") {
    pattern = parts[2]!;
  } else if (parts.length === 2 && parts[0] === "vhost" && parts[1]!.length > 0) {
    virtualHost = parts[1]!;
  } else if (parts.length === 4 && parts[0] === "vhost" && parts[1]!.length > 0 && parts[2] === "pattern") {
    virtualHost = parts[1]!;
    pattern = parts[3]!;
  } else {
    return undefined;
  }
  if (pattern.length === 0) return undefined;
  return { virtualHost, queueNamePattern: pattern };
}

async function handleQuorumQueuesWithoutElectedLeaders(
  response: ServerResponse,
  target: QuorumLeaderHealthCheckTarget,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  let queueNamePattern: RegExp;
  try {
    queueNamePattern = new RegExp(target.queueNamePattern);
  } catch {
    throw new ManagementHttpError(
      "Queue name pattern is not a valid regular expression",
      400,
      "bad_request",
    );
  }
  const virtualHosts = target.virtualHost === undefined
    ? accessibleVirtualHosts(context, options)
    : [target.virtualHost];
  const leaderlessQueues: JsonValue[] = [];
  for (const virtualHost of virtualHosts) {
    const broker = target.virtualHost === undefined
      ? options.brokerForVirtualHost(virtualHost)
      : accessibleBroker(virtualHost, context, options);
    if (broker === undefined) {
      if (target.virtualHost !== undefined) {
        sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
        return;
      }
      continue;
    }
    const matchingQueues = broker.getQueueLeaderLocatorRecords().filter((queue) => (
      queue.queueType === "quorum" && queueNamePattern.test(queue.name)
    ));
    for (let offset = 0; offset < matchingQueues.length; offset += 16) {
      const batch = matchingQueues.slice(offset, offset + 16);
      const results = await Promise.all(batch.map(async (queue) => {
        if (queue.quorumGroupId === undefined && options.clusterMemberCount <= 1) return undefined;
        try {
          const status = await options.quorumQueueStatus(virtualHost, queue);
          if (status.some((member) => member["Raft State"] === "leader")) return undefined;
        } catch {
          return quorumQueueHealthCheckRecord(virtualHost, queue.name);
        }
        return quorumQueueHealthCheckRecord(virtualHost, queue.name);
      }));
      leaderlessQueues.push(...results.filter((queue): queue is JsonValue => queue !== undefined));
    }
  }

  if (leaderlessQueues.length === 0) {
    sendJson(response, 200, { status: "ok" });
    return;
  }
  sendJson(response, 503, {
    status: "failed",
    reason: "Detected quorum queues without an elected leader",
    queues: leaderlessQueues,
  });
}

function quorumQueueHealthCheckRecord(virtualHost: string, queueName: string): JsonValue {
  return {
    readable_name: virtualHost === "/" ? "/" + queueName : virtualHost + "/" + queueName,
    name: queueName,
    virtual_host: virtualHost,
    type: "rabbit_quorum_queue",
  };
}

async function sendOverview(
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
  context: ManagementRequestContext,
): Promise<void> {
  let queueCount = 0;
  let exchangeCount = 0;
  let consumerCount = 0;
  let messages = 0;
  let messagesReady = 0;
  let messagesUnacknowledged = 0;
  const exchangeTypes = new Set(["direct", "fanout", "headers", "topic", "x-consistent-hash", "x-modulus-hash"]);
  const visibleVirtualHosts = accessibleVirtualHosts(context, options);
  for (const virtualHost of visibleVirtualHosts) {
    const broker = options.brokerForVirtualHost(virtualHost);
    if (broker === undefined) continue;
    const queues = await broker.listQueues();
    queueCount += queues.length;
    for (const queue of queues) {
      const stats = await broker.queueStats(queue.name, queue.ownerConnectionId ?? "rabbitmq-management-overview");
      const unacknowledged = options.unacknowledgedForQueue(virtualHost, queue.name);
      consumerCount += stats.consumerCount;
      messages += stats.messageCount + unacknowledged;
      messagesReady += queue.queueType === "stream" ? stats.messageCount : queue.messages.length;
      messagesUnacknowledged += unacknowledged;
    }
    const exchanges = await broker.listExchanges();
    exchangeCount += exchanges.length;
    for (const exchange of exchanges) exchangeTypes.add(exchange.options.type);
  }
  const connectionStats = options.connectionStats(new Set(visibleVirtualHosts));
  const nonHttpListeners = options.listenerPorts().filter((listener) => listener.protocol !== "http" && listener.protocol !== "https");
  sendJson(response, 200, {
    management_version: RABBITMQ_COMPATIBILITY_VERSION,
    rabbitmq_version: RABBITMQ_COMPATIBILITY_VERSION,
    node: options.nodeName,
    cluster_name: managementClusterName(options),
    contexts: options.listenerPorts()
      .filter((listener) => listener.protocol === "http" || listener.protocol === "https")
      .map((listener) => ({ node: options.nodeName, port: listener.port, protocol: listener.protocol })),
    queue_totals: { messages, messages_ready: messagesReady, messages_unacknowledged: messagesUnacknowledged },
    object_totals: {
      connections: connectionStats.connections,
      channels: connectionStats.channels,
      exchanges: exchangeCount,
      queues: queueCount,
      consumers: consumerCount,
    },
    rates_mode: "none",
    exchange_types: [...exchangeTypes].sort().map((name) => ({ name, description: name })),
    listeners: nonHttpListeners.map((listener) => ({ protocol: listener.protocol, port: listener.port })),
  });
}

function managementClusterName(options: RabbitMqManagementHandlerOptions): string {
  const configuredName = options.runtimeParameterStore.getGlobal("cluster_name")?.value;
  return typeof configuredName === "string" ? configuredName : options.nodeName;
}

function relativeNodeMemory(memory: RabbitMqManagementNodeMemory): RabbitMqManagementNodeMemory {
  const asPercent = (value: number): number => {
    if (memory.total === 0) return 0;
    const rounded = Math.round(value / memory.total * 100);
    return value !== 0 && rounded === 0 ? 1 : rounded;
  };
  return {
    total: 100,
    rss: asPercent(memory.rss),
    heapTotal: asPercent(memory.heapTotal),
    heapUsed: asPercent(memory.heapUsed),
    external: asPercent(memory.external),
    arrayBuffers: asPercent(memory.arrayBuffers),
  };
}

async function sendVirtualHostDetails(
  virtualHost: string,
  broker: BrokerState,
  response: ServerResponse,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const queues = await broker.listQueues();
  let messages = 0;
  let messagesReady = 0;
  let messagesUnacknowledged = 0;
  let consumers = 0;
  for (const queue of queues) {
    const stats = await broker.queueStats(queue.name, queue.ownerConnectionId ?? "rabbitmq-management-vhost-read");
    const unacknowledged = options.unacknowledgedForQueue(virtualHost, queue.name);
    messages += stats.messageCount + unacknowledged;
    messagesReady += queue.queueType === "stream" ? stats.messageCount : queue.messages.length;
    messagesUnacknowledged += unacknowledged;
    consumers += stats.consumerCount;
  }
  const exchanges = await broker.listExchanges();
  const connectionStats = options.connectionStats(new Set([virtualHost]));
  sendJson(response, 200, {
      ...virtualHostMetadata(options.virtualHostStore.get(virtualHost), options.isVirtualHostTracingEnabled(virtualHost)),
    name: virtualHost,
    cluster_state: { [options.nodeName]: "running" },
    state: "running",
    messages,
    messages_ready: messagesReady,
    messages_unacknowledged: messagesUnacknowledged,
    consumers,
    queues: queues.length,
    exchanges: exchanges.length,
    connections: connectionStats.connections,
    channels: connectionStats.channels,
  });
}

function virtualHostMetadata(
  virtualHost: RabbitMqVirtualHost | undefined,
  tracing: boolean,
): Record<string, JsonValue> {
  if (virtualHost === undefined) return {};
  return {
    description: virtualHost.description,
    tags: virtualHost.tags,
    default_queue_type: virtualHost.defaultQueueType,
    protected_from_deletion: virtualHost.protectedFromDeletion,
    tracing,
  };
}

function readVirtualHostUpdate(
  body: { readonly [key: string]: JsonValue },
  current: RabbitMqVirtualHost | undefined,
  defaultQueueType: "classic" | "quorum" | "stream",
  currentTracing: boolean,
): Omit<RabbitMqVirtualHost, "name" | "generation"> {
  assertKnownJsonFields(body, "virtual host", [
    "description",
    "tags",
    "default_queue_type",
    "protected_from_deletion",
    "tracing",
  ]);
  const selectedQueueType = readStringField(body, "default_queue_type", current?.defaultQueueType ?? defaultQueueType);
  if (selectedQueueType !== "classic" && selectedQueueType !== "quorum" && selectedQueueType !== "stream") {
    throw new ManagementHttpError("default_queue_type must be classic, quorum, or stream", 400, "bad_request");
  }
  const tracing = readBooleanField(body, "tracing", currentTracing);
  return {
    description: readStringField(body, "description", current?.description ?? ""),
    tags: readStringField(body, "tags", current?.tags ?? ""),
    defaultQueueType: selectedQueueType,
    protectedFromDeletion: readBooleanField(body, "protected_from_deletion", current?.protectedFromDeletion ?? false),
    tracing: body.tracing === false ? false : tracing,
  };
}

async function handleQueueRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  if (parts.length === 4 && parts[0] === "quorum" && parts[3] === "status") {
    if (request.method === "OPTIONS") {
      response.setHeader("Allow", "GET, OPTIONS");
      sendNoContent(response, 204);
      return;
    }
    if (request.method !== "GET") {
      methodNotAllowed(response, ["GET", "OPTIONS"]);
      return;
    }
    await handleQuorumQueueStatus(parts[1]!, parts[2]!, response, context, options);
    return;
  }
  if (parts.length === 2 && request.method === "PUT") {
    await declareQueueFromHttp(parts[0]!, parts[1]!, request, response, context, options);
    return;
  }
  if (parts.length === 2 && request.method === "DELETE") {
    await deleteQueueFromHttp(parts[0]!, parts[1]!, url, response, context, options);
    return;
  }
  if (parts.length === 3 && parts[2] === "get") {
    if (request.method !== "POST") {
      methodNotAllowed(response, ["POST"]);
      return;
    }
    await getMessagesFromHttp(parts[0]!, parts[1]!, request, response, context, options);
    return;
  }
  if (parts.length === 3 && parts[2] === "contents" && request.method === "DELETE") {
    await purgeQueueFromHttp(parts[0]!, parts[1]!, response, context, options);
    return;
  }
  if (request.method === "GET") {
    await handleQueueRead(parts, url, response, context, options);
    return;
  }

  if (parts.length === 0 || (parts.length === 1 && parts[0] === "detailed") || parts.length === 1) {
    methodNotAllowed(response, ["GET"]);
    return;
  }
  if (parts.length === 2) {
    methodNotAllowed(response, ["GET", "PUT", "DELETE"]);
    return;
  }
  if (parts.length === 3 && (parts[2] === "bindings" || parts[2] === "contents")) {
    methodNotAllowed(response, parts[2] === "bindings" ? ["GET"] : ["DELETE"]);
    return;
  }
  sendJson(response, 404, { error: "not_found", reason: "Not Found" });
}

async function handleQuorumQueueReplicaRoute(
  nodeName: string,
  action: string,
  request: IncomingMessage,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const grow = action === "grow";
  if (!grow && action !== "shrink") {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }
  const allowedMethods = grow ? ["POST", "OPTIONS"] : ["DELETE", "OPTIONS"];
  if (!requireAdministrator(context, response)) return;
  if (request.method === "OPTIONS") {
    response.setHeader("Allow", allowedMethods.join(", "));
    sendNoContent(response, 204);
    return;
  }
  const requiredMethod = grow ? "POST" : "DELETE";
  if (request.method !== requiredMethod) {
    methodNotAllowed(response, allowedMethods);
    return;
  }
  const [node] = await options.managementNodes(nodeName);
  if (node === undefined || (grow && !node.running)) {
    sendJson(response, 404, { error: "not_found", reason: "Node not found" });
    return;
  }
  if (!grow) {
    sendNoContent(response, 202);
    void shrinkQuorumQueueReplicasOnNode(nodeName, options).catch((error: unknown) => {
      try {
        options.onError(error instanceof Error ? error : new Error(String(error)));
      } catch {}
    });
    return;
  }

  const body = await readJsonObjectBody(request, BINDING_BODY_SIZE_LIMIT);
  assertKnownJsonFields(body, "quorum replica growth request", [
    "vhost_pattern",
    "queue_pattern",
    "strategy",
    "membership",
  ]);
  const vhostPattern = readRequiredStringAllowEmpty(body, "vhost_pattern");
  const queuePattern = readRequiredStringAllowEmpty(body, "queue_pattern");
  const strategy = readRequiredStringField(body, "strategy");
  if (strategy !== "all" && strategy !== "even") {
    throw new ManagementHttpError("strategy must be all or even", 400, "bad_request");
  }
  const membershipValue = body.membership === undefined
    ? "promotable"
    : readStringValue(body.membership, "membership");
  if (membershipValue !== "voter" && membershipValue !== "promotable") {
    throw new ManagementHttpError("membership must be voter or promotable", 400, "bad_request");
  }
  let vhostRegex: RegExp;
  let queueRegex: RegExp;
  try {
    vhostRegex = new RegExp(vhostPattern);
    queueRegex = new RegExp(queuePattern);
  } catch {
    throw new ManagementHttpError("Replica patterns must be valid regular expressions", 400, "bad_request");
  }

  for (const virtualHost of options.virtualHostStore.list().map((entry) => entry.name)) {
    if (!vhostRegex.test(virtualHost)) continue;
    const broker = options.brokerForVirtualHost(virtualHost);
    if (broker === undefined) continue;
    for (const queue of await broker.listQueues()) {
      if (queue.queueType !== "quorum" || queue.quorumGroupId === undefined
        || queue.quorumMemberIds === undefined || !queueRegex.test(queue.name)
        || (strategy === "even" && queue.quorumMemberIds.length % 2 !== 0)
        || queue.quorumMemberIds.includes(nodeName)) {
        continue;
      }
      try {
        await options.changeQuorumQueueReplicaMembership(
          virtualHost,
          queue.name,
          nodeName,
          true,
          membershipValue,
        );
      } catch (error) {
        try {
          options.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {}
      }
    }
  }
  sendNoContent(response, 204);
}

async function shrinkQuorumQueueReplicasOnNode(
  nodeName: string,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  for (const virtualHost of options.virtualHostStore.list().map((entry) => entry.name)) {
    const broker = options.brokerForVirtualHost(virtualHost);
    if (broker === undefined) continue;
    for (const queue of await broker.listQueues()) {
      if (queue.queueType !== "quorum" || queue.quorumGroupId === undefined
        || !queue.quorumMemberIds?.includes(nodeName)) {
        continue;
      }
      try {
        await options.changeQuorumQueueReplicaMembership(virtualHost, queue.name, nodeName, false, "voter");
      } catch (error) {
        try {
          options.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {}
      }
    }
  }
}

async function handleQuorumQueueStatus(
  virtualHost: string,
  queueName: string,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  const queue = broker.findQueue(queueName);
  if (queue === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Queue not found" });
    return;
  }
  if (queue.queueType !== "quorum") {
    sendJson(response, 503, {
      status: "failed",
      reason: queue.queueType === "classic" ? "classic_queue_not_supported" : "not_quorum_queue",
    });
    return;
  }
  sendJson(response, 200, await options.quorumQueueStatus(virtualHost, queue));
}

async function declareQueueFromHttp(
  virtualHost: string,
  queueName: string,
  request: IncomingMessage,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
  assertKnownJsonFields(body, "queue declaration", ["durable", "exclusive", "auto_delete", "arguments", "node"]);
  const requestedNode = body.node === undefined ? options.nodeName : readStringValue(body.node, "node");
  if (requestedNode !== options.nodeName) {
    throw new ManagementHttpError("Queue node was not found", 404, "not_found");
  }
  const argumentsTable = jsonObjectToFieldTable(readObjectField(body, "arguments", {}));
  const queueOptions = {
    durable: readBooleanField(body, "durable", false),
    exclusive: readBooleanField(body, "exclusive", false),
    autoDelete: readBooleanField(body, "auto_delete", false),
    arguments: argumentsTable,
  };
  requireResourcePermission(context, options, virtualHost, "configure", "queue", queueName);
  const deadLetterExchange = fieldTableString(argumentsTable, "x-dead-letter-exchange");
  if (deadLetterExchange !== undefined) {
    requireResourcePermission(context, options, virtualHost, "write", "exchange", deadLetterExchange);
    requireResourcePermission(context, options, virtualHost, "read", "queue", queueName);
  }
  const existed = (await broker.listQueues()).some((queue) => queue.name === queueName);
  await broker.declareQueue(
    queueName,
    queueOptions,
    MANAGEMENT_CONNECTION_ID,
    false,
    undefined,
    deadLetterExchange === undefined
      ? undefined
      : () => requireTopicPermission(
        context,
        options,
        virtualHost,
        deadLetterExchange,
        "write",
        fieldTableString(argumentsTable, "x-dead-letter-routing-key") ?? "",
        broker,
        true,
      ),
  );
  sendNoContent(response, existed ? 204 : 201);
}

async function deleteQueueFromHttp(
  virtualHost: string,
  queueName: string,
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  if (!(await broker.listQueues()).some((queue) => queue.name === queueName)) {
    sendJson(response, 404, { error: "not_found", reason: "Queue not found" });
    return;
  }
  requireResourcePermission(context, options, virtualHost, "configure", "queue", queueName);
  await broker.deleteQueue(
    queueName,
    MANAGEMENT_CONNECTION_ID,
    url.searchParams.get("if-unused") === "true",
    url.searchParams.get("if-empty") === "true",
  );
  sendNoContent(response, 204);
}

async function purgeQueueFromHttp(
  virtualHost: string,
  queueName: string,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  if (!(await broker.listQueues()).some((queue) => queue.name === queueName)) {
    sendJson(response, 404, { error: "not_found", reason: "Queue not found" });
    return;
  }
  requireResourcePermission(context, options, virtualHost, "read", "queue", queueName);
  await broker.purgeQueue(queueName, MANAGEMENT_CONNECTION_ID);
  sendNoContent(response, 204);
}

type ManagementGetAckMode =
  | "ack_requeue_true"
  | "reject_requeue_true"
  | "ack_requeue_false"
  | "reject_requeue_false"
  | "modify";

async function getMessagesFromHttp(
  virtualHost: string,
  queueName: string,
  request: IncomingMessage,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  if (!(await broker.listQueues()).some((queue) => queue.name === queueName)) {
    sendJson(response, 404, { error: "not_found", reason: "Queue not found" });
    return;
  }
  requireResourcePermission(context, options, virtualHost, "read", "queue", queueName);
  const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
  const protocol = readManagementProtocol(body);
  const count = readRequiredIntegerField(body, "count", 1, MANAGEMENT_GET_MAX_MESSAGES);
  const ackMode = readRequiredStringField(body, "ackmode");
  if (!isManagementGetAckMode(ackMode)) {
    throw new ManagementHttpError("Invalid ackmode value", 400, "bad_request");
  }
  assertKnownJsonFields(body, "queue get request", [
    "count",
    "ackmode",
    "encoding",
    "truncate",
    "protocol",
    ...(ackMode === "modify" ? ["delivery_failed", "undeliverable_here", "annotations"] : []),
  ]);
  if (ackMode === "modify" && protocol !== "amqp") {
    throw new ManagementHttpError("The modify ackmode requires protocol to be amqp.", 400, "bad_request");
  }
  const encoding = readRequiredStringField(body, "encoding");
  if (encoding !== "auto" && encoding !== "base64") {
    throw new ManagementHttpError("Unsupported encoding. Please use auto or base64.", 400, "bad_request");
  }
  const truncate = body.truncate === undefined
    ? undefined
    : readIntegerValue(body.truncate, "truncate", 0, Number.MAX_SAFE_INTEGER);
  const modification = ackMode === "modify" ? readManagementModify(body) : undefined;
  const queueType = broker.getQueue(queueName, MANAGEMENT_CONNECTION_ID).queueType;

  const taken: Array<{ readonly message: BrokerMessage; readonly messageCount: number }> = [];
  const result: JsonValue[] = [];
  let payloadBytes = 0;
  let failure: unknown;
  try {
    while (taken.length < count && payloadBytes < MANAGEMENT_GET_MAX_PAYLOAD_BYTES) {
      const delivery = await broker.takeMessage(queueName, MANAGEMENT_CONNECTION_ID, {
        connectionName: "management",
        channelNumber: 0,
        username: context.user.username,
      });
      if (delivery.message === undefined) break;
      const message = delivery.message;
      if (ackMode === "ack_requeue_false") {
        await broker.acknowledge([{ queueName, message }]);
      } else {
        await broker.markDelivered(queueName, message);
      }
      taken.push({ message, messageCount: delivery.messageCount });
      payloadBytes += message.body.byteLength;
      result.push(messageToManagementGetJson(message, delivery.messageCount, encoding, truncate, protocol));
    }
  } catch (error) {
    failure = error;
  }

  const messages = taken.map(({ message }) => message);
  let deadLetterDestinations: readonly string[] = [];
  if (messages.length > 0) {
    if (ackMode === "ack_requeue_true") {
      await broker.requeue(queueName, messages, false);
    } else if (ackMode === "reject_requeue_true") {
      await broker.requeue(queueName, messages, true);
    } else if (ackMode === "reject_requeue_false") {
      deadLetterDestinations = await broker.deadLetter(
        messages.map((message) => ({ queueName, message })),
        "rejected",
        true,
      );
    } else if (ackMode === "modify" && modification !== undefined) {
      const modifiedMessages = queueType === "quorum"
        ? messages.map((message) => applyRabbitMqAmqp10ModifiedAnnotations(message, modification.annotations))
        : messages;
      if (modification.undeliverableHere) {
        deadLetterDestinations = await broker.deadLetter(
          modifiedMessages.map((message) => ({ queueName, message })),
          "rejected",
          modification.deliveryFailed,
        );
      } else {
        await broker.requeue(queueName, modifiedMessages, modification.deliveryFailed, queueType === "quorum");
      }
    }
  }
  if (messages.length > 0) {
    await broker.dispatchQueue(queueName);
    for (const destination of deadLetterDestinations) {
      if (destination !== queueName) await broker.dispatchQueue(destination);
    }
  }
  if (failure !== undefined) throw failure;
  sendJson(response, 200, result);
}

function isManagementGetAckMode(value: string): value is ManagementGetAckMode {
  return value === "ack_requeue_true"
    || value === "reject_requeue_true"
    || value === "ack_requeue_false"
    || value === "reject_requeue_false"
    || value === "modify";
}

function messageToManagementGetJson(
  message: BrokerMessage,
  messageCount: number,
  encoding: "auto" | "base64",
  truncate: number | undefined,
  protocol: "amqp091" | "amqp",
): JsonValue {
  const amqp10 = protocol === "amqp"
    ? decodeAmqp10Message(encodeRabbitMqAmqp10Message(message))
    : undefined;
  const payload = truncate === undefined || message.body.byteLength < truncate
    ? message.body
    : message.body.subarray(0, truncate);
  let encodedPayload: string;
  let payloadEncoding: "string" | "base64";
  if (encoding === "base64") {
    encodedPayload = payload.toString("base64");
    payloadEncoding = "base64";
  } else {
    try {
      encodedPayload = UTF8_DECODER.decode(payload);
      payloadEncoding = "string";
    } catch {
      encodedPayload = payload.toString("base64");
      payloadEncoding = "base64";
    }
  }
  const result: Record<string, JsonValue> = {
    payload_bytes: message.body.byteLength,
    redelivered: message.redelivered,
    exchange: message.exchange,
    routing_key: message.routingKey,
    message_count: messageCount,
    properties: amqp10 !== undefined
      ? amqp10MessageSectionToJson(amqp10, "properties")
      : basicPropertiesToJson(message.properties),
    payload: encodedPayload,
    payload_encoding: payloadEncoding,
  };
  if (protocol === "amqp") {
    for (const [key, sectionName] of [
      ["header", "header"],
      ["application_properties", "application-properties"],
      ["message_annotations", "message-annotations"],
    ] as const) {
      const section = amqp10MessageSectionToJson(amqp10!, sectionName);
      if (Object.keys(section).length > 0) result[key] = section;
    }
  }
  return result;
}

function amqp10MessageSectionToJson(
  decoded: Amqp10Message,
  sectionName: "header" | "properties" | "application-properties" | "message-annotations",
): { readonly [key: string]: JsonValue } {
  if (sectionName === "properties") {
    return amqp10FieldsToJson(decoded.properties, [
      "message_id",
      "user_id",
      "to",
      "subject",
      "reply_to",
      "correlation_id",
      "content_type",
      "content_encoding",
      "absolute_expiry_time",
      "creation_time",
      "group_id",
      "group_sequence",
      "reply_to_group_id",
    ]);
  }
  if (sectionName === "header") {
    const result = amqp10FieldsToJson(decoded.header, ["durable", "priority", "ttl", "first_acquirer", "delivery_count"]);
    delete (result as Record<string, JsonValue>).first_acquirer;
    return result;
  }
  const mapEntries = sectionName === "application-properties"
    ? decoded.applicationProperties
    : decoded.annotations;
  const result: Record<string, JsonValue> = {};
  for (const [key, value] of mapEntries ?? []) {
    result[String(amqp10ValueToManagementJson(key))] = amqp10ValueToManagementJson(value);
  }
  return result;
}

function amqp10FieldsToJson(
  fields: readonly Amqp10Value[] | undefined,
  names: readonly string[],
): { readonly [key: string]: JsonValue } {
  const result: Record<string, JsonValue> = {};
  for (let index = 0; index < names.length; index += 1) {
    const value = fields?.[index];
    if (value !== undefined && value.type !== "null") result[names[index]!] = amqp10ValueToManagementJson(value);
  }
  return result;
}

function amqp10ValueToManagementJson(value: Amqp10Value): JsonValue {
  switch (value.type) {
    case "null": return null;
    case "boolean": return value.value;
    case "ubyte":
    case "byte":
    case "ushort":
    case "short":
    case "uint":
    case "int":
    case "ulong":
    case "long":
    case "timestamp": return typeof value.value === "bigint" ? bigintToJson(value.value) : value.value;
    case "float":
    case "double": return value.value;
    case "string":
    case "symbol": return value.value;
    case "binary":
      try {
        return UTF8_DECODER.decode(value.value);
      } catch {
        return Buffer.from(value.value).toString("base64");
      }
    case "uuid":
    case "decimal32":
    case "decimal64":
    case "decimal128": return Buffer.from(value.value).toString("base64");
    case "char": return String.fromCodePoint(value.value);
    case "list":
    case "array": return value.value.map(amqp10ValueToManagementJson);
    case "map": {
      const result: Record<string, JsonValue> = {};
      for (const [key, nested] of value.value) {
        result[String(amqp10ValueToManagementJson(key))] = amqp10ValueToManagementJson(nested);
      }
      return result;
    }
    case "described": return "described value";
  }
}

function basicPropertiesToJson(properties: AmqpBasicProperties): { readonly [key: string]: JsonValue } {
  const result: Record<string, JsonValue> = {};
  const stringProperties = [
    ["content_type", properties.contentType],
    ["content_encoding", properties.contentEncoding],
    ["correlation_id", properties.correlationId],
    ["reply_to", properties.replyTo],
    ["expiration", properties.expiration],
    ["message_id", properties.messageId],
    ["type", properties.type],
    ["user_id", properties.userId],
    ["app_id", properties.appId],
    ["cluster_id", properties.clusterId],
  ] as const;
  for (const [key, value] of stringProperties) {
    if (value !== undefined) result[key] = value;
  }
  if (properties.headers !== undefined) result.headers = fieldTableToJson(properties.headers);
  if (properties.deliveryMode !== undefined) result.delivery_mode = properties.deliveryMode;
  if (properties.priority !== undefined) result.priority = properties.priority;
  if (properties.timestamp !== undefined) result.timestamp = bigintToJson(properties.timestamp);
  return result;
}

async function handleQueueRead(
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const consumers = visibleConsumerDetails(context, options);
  if (parts.length === 0 || (parts.length === 1 && parts[0] === "detailed")) {
    const detailed = parts[0] === "detailed";
    const queues: JsonValue[] = [];
    for (const virtualHost of accessibleVirtualHosts(context, options)) {
      const broker = options.brokerForVirtualHost(virtualHost);
      if (broker === undefined) continue;
      for (const queue of await broker.listQueues()) {
        queues.push(await describeQueue(
          virtualHost,
          queue,
          broker,
          options.unacknowledgedForQueue(virtualHost, queue.name),
          detailed,
          consumers,
        ));
      }
    }
    sendJson(response, 200, paginate(queues, url));
    return;
  }
  const virtualHost = parts[0]!;
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  if (parts.length === 1) {
    const queues: JsonValue[] = [];
    for (const queue of await broker.listQueues()) {
      queues.push(await describeQueue(
        virtualHost,
        queue,
        broker,
        options.unacknowledgedForQueue(virtualHost, queue.name),
        true,
        consumers,
      ));
    }
    sendJson(response, 200, paginate(queues, url));
    return;
  }
  if (parts.length === 2) {
    const queue = (await broker.listQueues()).find((candidate) => candidate.name === parts[1]);
    if (queue === undefined) {
      sendJson(response, 404, { error: "not_found", reason: "Queue not found" });
      return;
    }
    sendJson(response, 200, await describeQueue(
      virtualHost,
      queue,
      broker,
      options.unacknowledgedForQueue(virtualHost, queue.name),
      true,
      consumers,
    ));
    return;
  }
  if (parts.length === 3 && parts[2] === "bindings") {
    const queueName = parts[1]!;
    const queueExists = (await broker.listQueues()).some((queue) => queue.name === queueName);
    if (!queueExists) {
      sendJson(response, 404, { error: "not_found", reason: "Queue not found" });
      return;
    }
    const bindings = await listBindings(virtualHost, broker);
    sendJson(response, 200, paginate(bindings.filter(isBindingForQueue(queueName)), url));
    return;
  }
  sendJson(response, 404, { error: "not_found", reason: "Not Found" });
}

async function handleExchangeRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  if (parts.length === 2 && request.method === "PUT") {
    await declareExchangeFromHttp(parts[0]!, parts[1]!, request, response, context, options);
    return;
  }
  if (parts.length === 2 && request.method === "DELETE") {
    await deleteExchangeFromHttp(parts[0]!, parts[1]!, url, response, context, options);
    return;
  }
  if (parts.length === 3 && parts[2] === "publish") {
    if (request.method !== "PUT" && request.method !== "POST") {
      methodNotAllowed(response, ["PUT", "POST"]);
      return;
    }
    await publishMessageFromHttp(parts[0]!, parts[1]!, request, response, context, options);
    return;
  }
  if (request.method === "GET") {
    await handleExchangeRead(parts, url, response, context, options);
    return;
  }
  if (parts.length === 0 || parts.length === 1) {
    methodNotAllowed(response, ["GET"]);
    return;
  }
  if (parts.length === 2) {
    methodNotAllowed(response, ["GET", "PUT", "DELETE"]);
    return;
  }
  sendJson(response, 404, { error: "not_found", reason: "Not Found" });
}

async function publishMessageFromHttp(
  virtualHost: string,
  exchangeName: string,
  request: IncomingMessage,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  if (!(await broker.listExchanges()).some((exchange) => exchange.name === exchangeName)) {
    sendJson(response, 404, { error: "not_found", reason: "Exchange not found" });
    return;
  }
  const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
  const protocol = readManagementProtocol(body);
  assertKnownJsonFields(body, "message publish request", [
    "properties",
    "routing_key",
    "payload",
    "payload_encoding",
    "protocol",
    ...(protocol === "amqp"
      ? ["header", "message_annotations", "application_properties"]
      : []),
  ]);
  const propertiesValue = body.properties;
  if (!isJsonObject(propertiesValue)) {
    throw new ManagementHttpError("properties must be an object", 400, "bad_request");
  }
  const routingKey = readRequiredStringAllowEmpty(body, "routing_key");
  if (Buffer.byteLength(routingKey, "utf8") > MANAGEMENT_MAX_ROUTING_KEY_BYTES) {
    throw new ManagementHttpError("routing_key exceeds 255 bytes", 400, "bad_request");
  }
  const payload = readRequiredStringAllowEmpty(body, "payload");
  const payloadEncoding = readRequiredStringField(body, "payload_encoding");
  let messageBody: Buffer;
  if (payloadEncoding === "string") {
    messageBody = Buffer.from(payload, "utf8");
  } else if (payloadEncoding === "base64") {
    messageBody = decodeManagementBase64(payload);
  } else {
    throw new ManagementHttpError("Unsupported encoding. Please use string or base64.", 400, "bad_request");
  }
  let properties: AmqpBasicProperties;
  let amqp10Message: Buffer | undefined;
  if (protocol === "amqp") {
    amqp10Message = createManagementAmqp10Message(body, propertiesValue, messageBody);
    const content = decodeRabbitMqAmqp10Message(decodeAmqp10Message(amqp10Message));
    messageBody = content.body;
    properties = content.properties;
  } else {
    properties = jsonObjectToBasicProperties(propertiesValue);
    validateCcBccHeaderSize(properties.headers ?? []);
  }
  const messageSize = amqp10Message?.byteLength ?? messageBody.byteLength;
  if (messageSize > options.maxMessageSize) {
    throw new ManagementHttpError(
      "Message size exceeds the configured maximum of " + String(options.maxMessageSize) + " bytes",
      413,
      "payload_too_large",
    );
  }
  if (
    properties.userId !== undefined
    && properties.userId !== context.user.username
    && !context.tags.has("impersonator")
  ) {
    throw new ManagementHttpError("Message user_id does not match the authenticated user", 403, "not_authorised");
  }
  requireResourcePermission(context, options, virtualHost, "write", "exchange", exchangeName);
  requireTopicPermission(context, options, virtualHost, exchangeName, "write", routingKey, broker);
  const message: BrokerMessage = {
    id: randomUUID(),
    body: messageBody,
    properties,
    ...(amqp10Message === undefined ? {} : { amqp10Message }),
    exchange: exchangeName,
    routingKey,
    redelivered: false,
    deliveryAttempted: false,
  };
  broker.validatePublish(exchangeName, message);
  const alarm = options.alarmReason();
  if (alarm !== undefined) {
    throw new ManagementHttpError("Publishing is blocked by a resource alarm: " + alarm, 503, "service_unavailable");
  }
  const published = await broker.publish(exchangeName, routingKey, message, undefined, {
    connectionName: "management",
    channelNumber: 0,
    username: context.user.username,
  });
  if (published.rejected) {
    throw new ManagementHttpError("Unable to publish message. Check queue limits.", 400, "publish_rejected");
  }
  sendJson(response, 200, { routed: published.destinations.length > 0 });
}

function jsonObjectToBasicProperties(
  object: { readonly [key: string]: JsonValue },
): AmqpBasicProperties {
  assertKnownJsonFields(object, "message properties", [
    "content_type",
    "content_encoding",
    "headers",
    "delivery_mode",
    "priority",
    "correlation_id",
    "reply_to",
    "expiration",
    "message_id",
    "timestamp",
    "type",
    "user_id",
    "app_id",
    "cluster_id",
  ]);
  const headers = object.headers === undefined
    ? undefined
    : jsonObjectToFieldTable(readObjectField(object, "headers", {}));
  const timestamp = object.timestamp === undefined
    ? undefined
    : BigInt(readIntegerValue(object.timestamp, "timestamp", 0, Number.MAX_SAFE_INTEGER));
  const properties: AmqpBasicProperties = {
    ...(object.content_type === undefined ? {} : { contentType: readStringValue(object.content_type, "content_type") }),
    ...(object.content_encoding === undefined
      ? {}
      : { contentEncoding: readStringValue(object.content_encoding, "content_encoding") }),
    ...(headers === undefined ? {} : { headers }),
    ...(object.delivery_mode === undefined
      ? {}
      : { deliveryMode: readIntegerValue(object.delivery_mode, "delivery_mode", 0, 255) }),
    ...(object.priority === undefined ? {} : { priority: readIntegerValue(object.priority, "priority", 0, 255) }),
    ...(object.correlation_id === undefined
      ? {}
      : { correlationId: readStringValue(object.correlation_id, "correlation_id") }),
    ...(object.reply_to === undefined ? {} : { replyTo: readStringValue(object.reply_to, "reply_to") }),
    ...(object.expiration === undefined ? {} : { expiration: readStringValue(object.expiration, "expiration") }),
    ...(object.message_id === undefined ? {} : { messageId: readStringValue(object.message_id, "message_id") }),
    ...(timestamp === undefined ? {} : { timestamp }),
    ...(object.type === undefined ? {} : { type: readStringValue(object.type, "type") }),
    ...(object.user_id === undefined ? {} : { userId: readStringValue(object.user_id, "user_id") }),
    ...(object.app_id === undefined ? {} : { appId: readStringValue(object.app_id, "app_id") }),
    ...(object.cluster_id === undefined ? {} : { clusterId: readStringValue(object.cluster_id, "cluster_id") }),
  };
  for (const [name, value] of [
    ["content_type", properties.contentType],
    ["content_encoding", properties.contentEncoding],
    ["correlation_id", properties.correlationId],
    ["reply_to", properties.replyTo],
    ["expiration", properties.expiration],
    ["message_id", properties.messageId],
    ["type", properties.type],
    ["user_id", properties.userId],
    ["app_id", properties.appId],
    ["cluster_id", properties.clusterId],
  ] as const) {
    if (value !== undefined && Buffer.byteLength(value, "utf8") > 255) {
      throw new ManagementHttpError(name + " exceeds the AMQP short string limit", 400, "bad_request");
    }
  }
  return properties;
}

function validateCcBccHeaderSize(headers: AmqpFieldTable): void {
  let bytes = 0;
  for (const key of ["CC", "BCC"]) {
    const value = headers.find(([name]) => name === key)?.[1];
    if (value?.type === "longstr") {
      if (typeof value.value === "string") bytes += Buffer.byteLength(value.value, "utf8");
      else bytes += value.value.byteLength;
    } else if (value?.type === "array") {
      for (const item of value.value) {
        if (item.type === "longstr") {
          bytes += typeof item.value === "string" ? Buffer.byteLength(item.value, "utf8") : item.value.byteLength;
        }
      }
    }
  }
  if (bytes > 16_384) {
    throw new ManagementHttpError("CC and BCC routing keys exceed 16384 bytes", 400, "bad_request");
  }
}

function decodeManagementBase64(value: string): Buffer {
  if (!/^[A-Za-z0-9+/]*={0,2}$/u.test(value) || value.length % 4 === 1
    || value.includes("=") && value.length % 4 !== 0) {
    throw new ManagementHttpError("payload is not valid base64", 400, "bad_request");
  }
  const decoded = Buffer.from(value, "base64");
  const canonical = decoded.toString("base64");
  if (canonical.replace(/=+$/u, "") !== value.replace(/=+$/u, "")) {
    throw new ManagementHttpError("payload is not valid base64", 400, "bad_request");
  }
  return decoded;
}

function readManagementProtocol(
  body: { readonly [key: string]: JsonValue },
): "amqp091" | "amqp" {
  const protocol = body.protocol;
  if (protocol === undefined || protocol === "amqp091") return "amqp091";
  if (protocol === "amqp") return "amqp";
  throw new ManagementHttpError("Unsupported protocol", 400, "bad_request");
}

function createManagementAmqp10Message(
  body: { readonly [key: string]: JsonValue },
  properties: { readonly [key: string]: JsonValue },
  payload: Buffer,
): Buffer {
  const sections: Array<readonly [Amqp10MessageSectionName, Amqp10Value]> = [];
  const header = readObjectField(body, "header", {});
  for (const name of Object.keys(header)) {
    if (name !== "durable" && name !== "priority" && name !== "ttl") {
      throw new ManagementHttpError("Unknown AMQP 1.0 header property " + name, 400, "bad_request");
    }
  }
  const headerFields: Array<Amqp10Value | undefined> = [
    header.durable === undefined ? undefined : { type: "boolean", value: readBooleanField(header, "durable", false) },
    header.priority === undefined
      ? undefined
      : { type: "ubyte", value: readIntegerValue(header.priority, "header.priority", 0, 255) },
    header.ttl === undefined
      ? undefined
      : { type: "uint", value: readIntegerValue(header.ttl, "header.ttl", 0, 0xffff_ffff) },
  ];
  const encodedHeader = trimAmqp10Fields(headerFields);
  if (encodedHeader.length > 0) sections.push(["header", { type: "list", value: encodedHeader }]);

  const annotations = jsonObjectToAmqp10Map(
    readObjectField(body, "message_annotations", {}),
    "message_annotations",
    true,
  );
  if (annotations.length > 0) sections.push(["message-annotations", { type: "map", value: annotations }]);

  const propertyNames = new Set([
    "message_id",
    "user_id",
    "to",
    "subject",
    "reply_to",
    "correlation_id",
    "content_type",
    "content_encoding",
    "absolute_expiry_time",
    "creation_time",
    "group_id",
    "group_sequence",
    "reply_to_group_id",
  ]);
  for (const name of Object.keys(properties)) {
    if (!propertyNames.has(name)) {
      throw new ManagementHttpError("Unknown AMQP 1.0 property " + name, 400, "bad_request");
    }
  }
  const propertyFields: Array<Amqp10Value | undefined> = new Array(13);
  const stringProperties = [
    ["message_id", 0],
    ["to", 2],
    ["subject", 3],
    ["reply_to", 4],
    ["correlation_id", 5],
    ["group_id", 10],
    ["reply_to_group_id", 12],
  ] as const;
  for (const [name, index] of stringProperties) {
    const value = properties[name];
    if (value !== undefined) {
      const stringValue = readStringValue(value, name);
      if (stringValue.length > 0) propertyFields[index] = { type: "string", value: stringValue };
    }
  }
  if (properties.user_id !== undefined) {
    const value = readStringValue(properties.user_id, "user_id");
    if (value.length > 0) propertyFields[1] = { type: "binary", value: Buffer.from(value, "utf8") };
  }
  for (const [name, index] of [["content_type", 6], ["content_encoding", 7]] as const) {
    const value = properties[name];
    if (value !== undefined) {
      const stringValue = readStringValue(value, name);
      if (stringValue.length > 0) propertyFields[index] = { type: "symbol", value: stringValue };
    }
  }
  for (const [name, index] of [["absolute_expiry_time", 8], ["creation_time", 9]] as const) {
    const value = properties[name];
    if (value !== undefined) {
      propertyFields[index] = {
        type: "timestamp",
        value: BigInt(readIntegerValue(value, name, 0, Number.MAX_SAFE_INTEGER)),
      };
    }
  }
  if (properties.group_sequence !== undefined) {
    propertyFields[11] = {
      type: "uint",
      value: readIntegerValue(properties.group_sequence, "group_sequence", 0, 0xffff_ffff),
    };
  }
  const encodedProperties = trimAmqp10Fields(propertyFields);
  if (encodedProperties.length > 0) sections.push(["properties", { type: "list", value: encodedProperties }]);

  const applicationProperties = jsonObjectToAmqp10Map(
    readObjectField(body, "application_properties", {}),
    "application_properties",
    false,
  );
  if (applicationProperties.length > 0) {
    sections.push(["application-properties", { type: "map", value: applicationProperties }]);
  }
  sections.push(["data", { type: "binary", value: payload }]);
  return encodeAmqp10Message(sections);
}

function trimAmqp10Fields(fields: readonly (Amqp10Value | undefined)[]): Amqp10Value[] {
  let last = fields.length - 1;
  while (last >= 0 && fields[last] === undefined) last -= 1;
  return Array.from(fields.slice(0, last + 1), (value) => value ?? { type: "null" });
}

function jsonObjectToAmqp10Map(
  object: { readonly [key: string]: JsonValue },
  name: "message_annotations" | "application_properties" | "annotations",
  symbolKeys: boolean,
): Array<readonly [Amqp10Value, Amqp10Value]> {
  const entries: Array<readonly [Amqp10Value, Amqp10Value]> = [];
  for (const [key, value] of Object.entries(object)) {
    if (symbolKeys && !key.startsWith("x-")) {
      throw new ManagementHttpError(name + " keys must start with x-", 400, "bad_request");
    }
    entries.push([
      { type: symbolKeys ? "symbol" : "string", value: key },
      jsonValueToAmqp10Value(value, name, true),
    ]);
  }
  return entries;
}

function jsonValueToAmqp10Value(value: JsonValue, name: string, allowNull: boolean): Amqp10Value {
  if (typeof value === "string") return { type: "string", value };
  if (typeof value === "boolean") return { type: "boolean", value };
  if (value === null && allowNull) return { type: "null" };
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      throw new ManagementHttpError(name + " values must be finite", 400, "bad_request");
    }
    if (Number.isInteger(value)) {
      if (!Number.isSafeInteger(value)) {
        throw new ManagementHttpError(name + " integer values must be safe integers", 400, "bad_request");
      }
      return { type: "long", value: BigInt(value) };
    }
    return { type: "double", value };
  }
  throw new ManagementHttpError(name + " values must be strings, booleans, numbers, or null", 400, "bad_request");
}

interface ManagementAmqp10Modification {
  readonly deliveryFailed: boolean;
  readonly undeliverableHere: boolean;
  readonly annotations: readonly (readonly [Amqp10Value, Amqp10Value])[];
}

function readManagementModify(body: { readonly [key: string]: JsonValue }): ManagementAmqp10Modification {
  const annotations = jsonObjectToAmqp10Map(readObjectField(body, "annotations", {}), "annotations", true)
    .map(([key, value]) => {
      if (value.type === "null") {
        throw new ManagementHttpError("annotations values cannot be null", 400, "bad_request");
      }
      return [key, value] as const;
    });
  return {
    deliveryFailed: readBooleanField(body, "delivery_failed", false),
    undeliverableHere: readBooleanField(body, "undeliverable_here", false),
    annotations,
  };
}

async function declareExchangeFromHttp(
  virtualHost: string,
  exchangeName: string,
  request: IncomingMessage,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  const body = await readJsonObjectBody(request, MANAGEMENT_BODY_SIZE_LIMIT);
  assertKnownJsonFields(body, "exchange declaration", ["type", "durable", "auto_delete", "internal", "arguments"]);
  const exchangeType = readRequiredStringField(body, "type");
  const argumentsTable = jsonObjectToFieldTable(readObjectField(body, "arguments", {}));
  const exchangeOptions = {
    type: exchangeType,
    durable: readBooleanField(body, "durable", false),
    autoDelete: readBooleanField(body, "auto_delete", false),
    internal: readBooleanField(body, "internal", false),
    arguments: argumentsTable,
  };
  requireResourcePermission(context, options, virtualHost, "configure", "exchange", exchangeName);
  const alternateExchange = fieldTableString(argumentsTable, "alternate-exchange");
  if (alternateExchange !== undefined) {
    requireResourcePermission(context, options, virtualHost, "write", "exchange", alternateExchange);
    requireResourcePermission(context, options, virtualHost, "read", "exchange", exchangeName);
  }
  const existed = (await broker.listExchanges()).some((exchange) => exchange.name === exchangeName);
  await broker.declareExchange(exchangeName, exchangeOptions, false);
  sendNoContent(response, existed ? 204 : 201);
}

async function deleteExchangeFromHttp(
  virtualHost: string,
  exchangeName: string,
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  if (!(await broker.listExchanges()).some((exchange) => exchange.name === exchangeName)) {
    sendJson(response, 404, { error: "not_found", reason: "Exchange not found" });
    return;
  }
  requireResourcePermission(context, options, virtualHost, "configure", "exchange", exchangeName);
  await broker.deleteExchange(exchangeName, url.searchParams.get("if-unused") === "true");
  sendNoContent(response, 204);
}

async function handleExchangeRead(
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  if (parts.length === 0) {
    const exchanges: JsonValue[] = [];
    for (const virtualHost of accessibleVirtualHosts(context, options)) {
      const broker = options.brokerForVirtualHost(virtualHost);
      if (broker === undefined) continue;
      for (const exchange of await broker.listExchanges()) exchanges.push(describeExchange(virtualHost, exchange));
    }
    sendJson(response, 200, paginate(exchanges, url));
    return;
  }
  if (parts.length > 2) {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }
  const virtualHost = parts[0]!;
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  const exchanges = await broker.listExchanges();
  if (parts.length === 1) {
    sendJson(response, 200, paginate(exchanges.map((exchange) => describeExchange(virtualHost, exchange)), url));
    return;
  }
  const exchange = exchanges.find((candidate) => candidate.name === parts[1]);
  if (exchange === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Exchange not found" });
    return;
  }
  sendJson(response, 200, describeExchange(virtualHost, exchange));
}

async function handleBindingRoute(
  request: IncomingMessage,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const bindingKind = bindingRouteKind(parts);
  if (bindingKind !== undefined && parts.length === 5 && request.method === "POST") {
    await createBindingFromHttp(bindingKind, parts, request, response, context, options);
    return;
  }
  if (bindingKind !== undefined && parts.length === 6 && request.method === "DELETE") {
    await deleteBindingFromHttp(bindingKind, parts, response, context, options);
    return;
  }
  if (bindingKind !== undefined && (parts.length === 5 || parts.length === 6) && request.method === "GET") {
    await readBindingRoute(bindingKind, parts, url, response, context, options);
    return;
  }
  if (request.method === "GET" && (parts.length === 0 || parts.length === 1)) {
    await handleBindingRead(parts, url, response, context, options);
    return;
  }
  if (parts.length === 0 || parts.length === 1) {
    methodNotAllowed(response, ["GET"]);
    return;
  }
  if (bindingKind !== undefined && parts.length === 5) {
    methodNotAllowed(response, ["GET", "POST"]);
    return;
  }
  if (bindingKind !== undefined && parts.length === 6) {
    methodNotAllowed(response, ["GET", "DELETE"]);
    return;
  }
  sendJson(response, 404, { error: "not_found", reason: "Not Found" });
}

type ManagementBindingKind = "queue" | "exchange";

function bindingRouteKind(parts: readonly string[]): ManagementBindingKind | undefined {
  if (parts.length < 5 || parts[1] !== "e") return undefined;
  if (parts[3] === "q") return "queue";
  if (parts[3] === "e") return "exchange";
  return undefined;
}

async function createBindingFromHttp(
  kind: ManagementBindingKind,
  parts: readonly string[],
  request: IncomingMessage,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const virtualHost = parts[0]!;
  const exchangeName = parts[2]!;
  const destinationName = parts[4]!;
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  const body = await readJsonObjectBody(request, BINDING_BODY_SIZE_LIMIT);
  assertKnownJsonFields(body, "binding request", ["routing_key", "arguments"]);
  const routingKey = readStringField(body, "routing_key", "");
  const argumentsTable = jsonObjectToFieldTable(readObjectField(body, "arguments", {}));
  if (kind === "queue") {
    requireResourcePermission(context, options, virtualHost, "write", "queue", destinationName);
    requireResourcePermission(context, options, virtualHost, "read", "exchange", exchangeName);
    requireTopicPermission(context, options, virtualHost, exchangeName, "read", routingKey, broker);
    await broker.bindQueue(destinationName, exchangeName, routingKey, argumentsTable, MANAGEMENT_CONNECTION_ID);
  } else {
    requireResourcePermission(context, options, virtualHost, "write", "exchange", destinationName);
    requireResourcePermission(context, options, virtualHost, "read", "exchange", exchangeName);
    requireTopicPermission(context, options, virtualHost, exchangeName, "read", routingKey, broker);
    await broker.bindExchange(destinationName, exchangeName, routingKey, argumentsTable);
  }
  const propertiesKey = packBindingPropertiesKey(routingKey, argumentsTable);
  const destinationType = kind === "queue" ? "q" : "e";
  const location = `/api/bindings/${encodePathSegment(virtualHost)}/e/${encodePathSegment(exchangeName)}`
    + `/${destinationType}/${encodePathSegment(destinationName)}/${encodePathSegment(propertiesKey)}`;
  response.setHeader("Location", location);
  sendNoContent(response, 201);
}

async function readBindingRoute(
  kind: ManagementBindingKind,
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const virtualHost = parts[0]!;
  const exchangeName = parts[2]!;
  const destinationName = parts[4]!;
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  const bindingList = (await listBindings(virtualHost, broker)).filter((binding) => (
    binding.source === exchangeName
    && binding.destination === destinationName
    && binding.destination_type === kind
  ));
  if (parts.length === 5) {
    sendJson(response, 200, paginate(bindingList, url));
    return;
  }
  const propertiesPart = parts[5]!;
  const binding = bindingList.find((candidate) => (
    typeof candidate.properties_key === "string"
    && bindingPropertiesKeyMatches(propertiesPart, candidate.properties_key)
  ));
  if (binding === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Binding not found" });
    return;
  }
  sendJson(response, 200, binding);
}

async function deleteBindingFromHttp(
  kind: ManagementBindingKind,
  parts: readonly string[],
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  const virtualHost = parts[0]!;
  const exchangeName = parts[2]!;
  const destinationName = parts[4]!;
  const propertiesPart = parts[5]!;
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  const binding = await findBindingRecord(broker, kind, exchangeName, destinationName, propertiesPart);
  if (binding === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Binding not found" });
    return;
  }
  if (kind === "queue") {
    requireResourcePermission(context, options, virtualHost, "write", "queue", destinationName);
    requireResourcePermission(context, options, virtualHost, "read", "exchange", exchangeName);
    requireTopicPermission(context, options, virtualHost, exchangeName, "read", binding.routingKey, broker);
    await broker.unbindQueue(
      destinationName,
      exchangeName,
      binding.routingKey,
      binding.arguments,
      MANAGEMENT_CONNECTION_ID,
    );
  } else {
    requireResourcePermission(context, options, virtualHost, "write", "exchange", destinationName);
    requireResourcePermission(context, options, virtualHost, "read", "exchange", exchangeName);
    requireTopicPermission(context, options, virtualHost, exchangeName, "read", binding.routingKey, broker);
    await broker.unbindExchange(destinationName, exchangeName, binding.routingKey, binding.arguments);
  }
  sendNoContent(response, 204);
}

async function findBindingRecord(
  broker: BrokerState,
  kind: ManagementBindingKind,
  exchangeName: string,
  destinationName: string,
  propertiesPart: string,
): Promise<{ readonly routingKey: string; readonly arguments: AmqpFieldTable } | undefined> {
  const exchange = (await broker.listExchanges()).find((candidate) => candidate.name === exchangeName);
  if (exchange === undefined) return undefined;
  if (kind === "queue") {
    const binding = exchange.queueBindings.find((candidate) => (
      candidate.queueName === destinationName
      && bindingPropertiesKeyMatches(propertiesPart, packBindingPropertiesKey(candidate.routingKey, candidate.arguments))
    ));
    return binding;
  }
  const binding = exchange.exchangeBindings.find((candidate) => (
    candidate.destination === destinationName
    && bindingPropertiesKeyMatches(propertiesPart, packBindingPropertiesKey(candidate.routingKey, candidate.arguments))
  ));
  return binding;
}

async function handleBindingRead(
  parts: readonly string[],
  url: URL,
  response: ServerResponse,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): Promise<void> {
  if (parts.length === 0) {
    const bindings: JsonValue[] = [];
    for (const virtualHost of accessibleVirtualHosts(context, options)) {
      const broker = options.brokerForVirtualHost(virtualHost);
      if (broker !== undefined) bindings.push(...await listBindings(virtualHost, broker));
    }
    sendJson(response, 200, paginate(bindings, url));
    return;
  }
  if (parts.length !== 1) {
    sendJson(response, 404, { error: "not_found", reason: "Not Found" });
    return;
  }
  const virtualHost = parts[0]!;
  const broker = accessibleBroker(virtualHost, context, options);
  if (broker === undefined) {
    sendJson(response, 404, { error: "not_found", reason: "Virtual host not found" });
    return;
  }
  sendJson(response, 200, paginate(await listBindings(virtualHost, broker), url));
}

async function listBindings(virtualHost: string, broker: BrokerState): Promise<ManagementBindingRecord[]> {
  const result: ManagementBindingRecord[] = [];
  for (const exchange of await broker.listExchanges()) {
    for (const binding of exchange.queueBindings) {
      result.push({
        source: exchange.name,
        vhost: virtualHost,
        destination: binding.queueName,
        destination_type: "queue",
        routing_key: binding.routingKey,
        arguments: fieldTableToJson(binding.arguments),
        properties_key: packBindingPropertiesKey(binding.routingKey, binding.arguments),
      });
    }
    for (const binding of exchange.exchangeBindings) {
      result.push({
        source: exchange.name,
        vhost: virtualHost,
        destination: binding.destination,
        destination_type: "exchange",
        routing_key: binding.routingKey,
        arguments: fieldTableToJson(binding.arguments),
        properties_key: packBindingPropertiesKey(binding.routingKey, binding.arguments),
      });
    }
  }
  return result;
}

async function describeQueue(
  virtualHost: string,
  queue: QueueRecord,
  broker: BrokerState,
  unacknowledgedCount = 0,
  detailed = true,
  consumers: readonly RabbitMqManagementConsumerRecord[] = [],
): Promise<JsonValue> {
  const stats = await broker.queueStats(queue.name, queue.ownerConnectionId ?? "rabbitmq-management-queue-read");
  const summary = {
    name: queue.name,
    vhost: virtualHost,
    type: queue.queueType,
    durable: queue.options.durable,
    auto_delete: queue.options.autoDelete,
    exclusive: queue.options.exclusive,
    arguments: fieldTableToJson(queue.options.arguments),
    messages: stats.messageCount + unacknowledgedCount,
    messages_ready: queue.queueType === "stream" ? stats.messageCount : queue.messages.length,
    messages_unacknowledged: unacknowledgedCount,
    consumers: stats.consumerCount,
  };
  if (!detailed) return summary;
  return {
    ...summary,
    consumer_details: consumers
      .filter((consumer) => consumer.virtualHost === virtualHost && consumer.queueName === queue.name)
      .map(describeConsumer),
    state: "running",
    ...(queue.streamLeaderId === undefined ? {} : { leader: queue.streamLeaderId }),
    ...(queue.streamMemberIds === undefined ? {} : { members: [...queue.streamMemberIds] }),
    ...(queue.quorumLeaderId === undefined ? {} : { leader: queue.quorumLeaderId }),
    ...(queue.quorumMemberIds === undefined ? {} : { members: [...queue.quorumMemberIds] }),
  };
}

function describeConsumer(consumer: RabbitMqManagementConsumerRecord): JsonValue {
  return {
    arguments: fieldTableToJson(consumer.arguments),
    ...(consumer.channelDetails === undefined ? {} : {
      channel_details: {
        connection_name: consumer.channelDetails.connectionName,
        name: consumer.channelDetails.name,
        node: consumer.channelDetails.node,
        number: consumer.channelDetails.number,
        ...(consumer.channelDetails.peerHost === undefined ? {} : { peer_host: consumer.channelDetails.peerHost }),
        ...(consumer.channelDetails.peerPort === undefined ? {} : { peer_port: consumer.channelDetails.peerPort }),
        user: consumer.channelDetails.user,
      },
    }),
    ack_required: consumer.ackRequired,
    active: consumer.active,
    activity_status: consumer.active ? "up" : "down",
    consumer_tag: consumer.consumerTag,
    ...(consumer.consumerTimeout === undefined ? {} : { consumer_timeout: bigintToJson(consumer.consumerTimeout) }),
    exclusive: consumer.exclusive,
    prefetch_count: consumer.prefetchCount,
    queue: { name: consumer.queueName, vhost: consumer.virtualHost },
  };
}

function visibleConsumerDetails(
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
  virtualHosts = new Set(accessibleVirtualHosts(context, options)),
): readonly RabbitMqManagementConsumerRecord[] {
  const canSeeAllConsumers = [...context.tags].some((tag) => GLOBAL_MANAGEMENT_TAGS.has(tag));
  return options.consumerDetails(virtualHosts).filter((consumer) => (
    virtualHosts.has(consumer.virtualHost)
    && (canSeeAllConsumers
      || (consumer.user ?? consumer.channelDetails?.user) === context.user.username)
  ));
}

function describeExchange(virtualHost: string, exchange: ExchangeRecord): JsonValue {
  return {
    name: exchange.name,
    vhost: virtualHost,
    type: exchange.options.type,
    durable: exchange.options.durable,
    auto_delete: exchange.options.autoDelete,
    internal: exchange.options.internal,
    arguments: fieldTableToJson(exchange.options.arguments),
  };
}

function accessibleVirtualHosts(
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): string[] {
  return options.virtualHosts.filter((virtualHost) => hasVirtualHostAccess(context, virtualHost, options));
}

function accessibleBroker(
  virtualHost: string,
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
): BrokerState | undefined {
  if (!hasVirtualHostAccess(context, virtualHost, options)) return undefined;
  return options.brokerForVirtualHost(virtualHost);
}

function hasVirtualHostAccess(
  context: ManagementRequestContext,
  virtualHost: string,
  options: RabbitMqManagementHandlerOptions,
): boolean {
  if ([...context.tags].some((tag) => GLOBAL_MANAGEMENT_TAGS.has(tag))) return true;
  const username = context.user.username;
  const permissions = options.authenticationStore.permissions;
  if (permissions !== undefined && permissions.get(username)?.has(virtualHost) !== true) return false;
  return context.user.permissions === undefined || context.user.permissions[virtualHost] !== undefined;
}

function requireResourcePermission(
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
  virtualHost: string,
  permission: "configure" | "write" | "read",
  resourceType: "exchange" | "queue",
  resourceName: string,
): void {
  const checkedName = resourceType === "exchange" && resourceName.length === 0
    ? "amq.default"
    : resourceName;
  for (const configuredPermissions of [
    compileStaticPermissions(options),
    context.permissions,
  ]) {
    if (configuredPermissions === undefined) continue;
    const pattern = configuredPermissions
      .get(context.user.username)
      ?.get(virtualHost)?.[permission];
    if (pattern === undefined || !pattern.test(checkedName)) {
      throw new ManagementHttpError("Resource access is not authorised", 403, "not_authorised");
    }
  }
}

function compileStaticPermissions(options: RabbitMqManagementHandlerOptions): CompiledRabbitMqPermissions | undefined {
  return options.authenticationStore.permissions;
}

function compileStaticTopicPermissions(
  options: RabbitMqManagementHandlerOptions,
): CompiledRabbitMqTopicPermissions | undefined {
  return options.authenticationStore.topicPermissions;
}

function requireTopicPermission(
  context: ManagementRequestContext,
  options: RabbitMqManagementHandlerOptions,
  virtualHost: string,
  exchangeName: string,
  permission: "write" | "read",
  routingKey: string,
  broker?: BrokerState,
  allowMissingExchange = false,
): void {
  if (broker !== undefined) {
    if (!broker.hasExchange(exchangeName)) {
      if (!allowMissingExchange) broker.getExchange(exchangeName);
    } else if (broker.getExchange(exchangeName).options.type !== "topic") {
      return;
    }
  }
  const patterns = [compileStaticTopicPermissions(options), context.topicPermissions]
    .flatMap((source) => source === undefined ? [] : [source])
    .map((source) => source
      .get(context.user.username)
      ?.get(virtualHost)
      ?.get(exchangeName))
    .filter((value): value is NonNullable<typeof value> => value !== undefined);
  if (patterns.some((pattern) => !pattern[permission].test(routingKey))) {
    throw new ManagementHttpError("Topic access is not authorised", 403, "not_authorised");
  }
}

async function readJsonObjectBody(
  request: IncomingMessage,
  maximumBytes: number,
): Promise<{ readonly [key: string]: JsonValue }> {
  const body = await readRequestBody(request, maximumBytes);
  return decodeJsonObjectBody(body);
}

async function readDefinitionsRequestBody(
  request: IncomingMessage,
  maximumBytes: number,
): Promise<{ readonly [key: string]: JsonValue }> {
  const contentType = request.headers["content-type"]?.split(";", 1)[0]?.trim().toLowerCase();
  const body = await readRequestBody(request, maximumBytes);
  if (contentType === undefined || contentType === "application/json") {
    return decodeJsonObjectBody(body);
  }
  if (contentType !== "multipart/form-data") {
    throw new ManagementHttpError("Definitions must be uploaded as JSON or multipart form data", 415, "unsupported_media_type");
  }
  const rawContentType = request.headers["content-type"] ?? "";
  const boundaryMatch = /(?:^|;)\s*boundary=(?:"([^"]+)"|([^;\s]+))/iu.exec(rawContentType);
  const boundary = boundaryMatch?.[1] ?? boundaryMatch?.[2];
  if (boundary === undefined || boundary.length === 0) {
    throw new ManagementHttpError("Multipart boundary is missing", 400, "bad_request");
  }
  const file = multipartFileField(body, boundary, "file");
  if (file === undefined) {
    throw new ManagementHttpError("Multipart form field file is required", 400, "bad_request");
  }
  return decodeJsonObjectBody(file);
}

async function readRequestBody(request: IncomingMessage, maximumBytes: number): Promise<Buffer> {
  const contentLength = request.headers["content-length"];
  if (contentLength !== undefined) {
    const length = Number(contentLength);
    if (!Number.isSafeInteger(length) || length < 0) {
      throw new ManagementHttpError("Invalid Content-Length", 400, "bad_request");
    }
    if (length > maximumBytes) {
      throw new ManagementHttpError("Payload size limit exceeded", 413, "payload_too_large");
    }
  }
  const chunks: Buffer[] = [];
  let totalBytes = 0;
  for await (const chunk of request) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    totalBytes += buffer.byteLength;
    if (totalBytes > maximumBytes) {
      throw new ManagementHttpError("Payload size limit exceeded", 413, "payload_too_large");
    }
    chunks.push(buffer);
  }
  return Buffer.concat(chunks, totalBytes);
}

function decodeJsonObjectBody(body: Buffer): { readonly [key: string]: JsonValue } {
  if (body.byteLength === 0) return {};
  let text: string;
  try {
    text = UTF8_DECODER.decode(body);
  } catch {
    throw new ManagementHttpError("Request body must be valid UTF-8", 400, "bad_request");
  }
  if (text.charCodeAt(0) === 0xfeff) text = text.slice(1);
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    throw new ManagementHttpError("Request body must contain valid JSON", 400, "bad_request");
  }
  if (!isJsonObject(value)) {
    throw new ManagementHttpError("Request body must be a JSON object", 400, "bad_request");
  }
  return value;
}

function multipartFileField(body: Buffer, boundary: string, fieldName: string): Buffer | undefined {
  const delimiter = Buffer.from("--" + boundary, "utf8");
  const headerSeparator = Buffer.from("\r\n\r\n", "ascii");
  const bodyDelimiter = Buffer.from("\r\n--" + boundary, "utf8");
  let cursor = 0;
  let file: Buffer | undefined;
  while (cursor < body.byteLength) {
    if (!body.subarray(cursor, cursor + delimiter.byteLength).equals(delimiter)) {
      throw new ManagementHttpError("Malformed multipart form data", 400, "bad_request");
    }
    cursor += delimiter.byteLength;
    if (body.subarray(cursor, cursor + 2).toString("ascii") === "--") break;
    if (body.subarray(cursor, cursor + 2).toString("ascii") !== "\r\n") {
      throw new ManagementHttpError("Malformed multipart form data", 400, "bad_request");
    }
    cursor += 2;
    const headerEnd = body.indexOf(headerSeparator, cursor);
    if (headerEnd < 0) throw new ManagementHttpError("Malformed multipart form data", 400, "bad_request");
    const contentStart = headerEnd + headerSeparator.byteLength;
    const contentEnd = body.indexOf(bodyDelimiter, contentStart);
    if (contentEnd < 0) throw new ManagementHttpError("Malformed multipart form data", 400, "bad_request");
    const headers = body.subarray(cursor, headerEnd).toString("latin1");
    const disposition = /^content-disposition:\s*form-data;([^\r\n]*)/imu.exec(headers)?.[1] ?? "";
    const name = /(?:^|;)\s*name="([^"]*)"/iu.exec(disposition)?.[1];
    if (name === fieldName) file = body.subarray(contentStart, contentEnd);
    cursor = contentEnd + 2;
  }
  return file;
}

function isJsonObject(value: unknown): value is { readonly [key: string]: JsonValue } {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function assertKnownJsonFields(
  object: { readonly [key: string]: JsonValue },
  context: string,
  knownFields: readonly string[],
): void {
  const known = new Set(knownFields);
  const unknownField = Object.keys(object).find((field) => !known.has(field));
  if (unknownField !== undefined) {
    throw new ManagementHttpError(
      "Unknown " + context + " field " + JSON.stringify(unknownField),
      400,
      "bad_request",
    );
  }
}

function readBooleanField(
  object: { readonly [key: string]: JsonValue },
  name: string,
  fallback: boolean,
): boolean {
  const value = object[name];
  if (value === undefined) return fallback;
  if (typeof value !== "boolean") {
    throw new ManagementHttpError(name + " must be a boolean", 400, "bad_request");
  }
  return value;
}

function readStringField(
  object: { readonly [key: string]: JsonValue },
  name: string,
  fallback: string,
): string {
  const value = object[name];
  if (value === undefined) return fallback;
  if (typeof value !== "string") {
    throw new ManagementHttpError(name + " must be a string", 400, "bad_request");
  }
  return value;
}

function readRequiredStringField(object: { readonly [key: string]: JsonValue }, name: string): string {
  const value = object[name];
  if (typeof value !== "string" || value.length === 0) {
    throw new ManagementHttpError(name + " must be a non-empty string", 400, "bad_request");
  }
  return value;
}

function readRequiredStringAllowEmpty(object: { readonly [key: string]: JsonValue }, name: string): string {
  const value = object[name];
  if (typeof value !== "string") {
    throw new ManagementHttpError(name + " must be a string", 400, "bad_request");
  }
  return value;
}

function readStringValue(value: JsonValue, name: string): string {
  if (typeof value !== "string") {
    throw new ManagementHttpError(name + " must be a string", 400, "bad_request");
  }
  return value;
}

function readRequiredIntegerField(
  object: { readonly [key: string]: JsonValue },
  name: string,
  minimum: number,
  maximum: number,
): number {
  const value = object[name];
  if (value === undefined) {
    throw new ManagementHttpError(name + " is required", 400, "bad_request");
  }
  return readIntegerValue(value, name, minimum, maximum);
}

function readIntegerValue(value: JsonValue, name: string, minimum: number, maximum: number): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new ManagementHttpError(
      name + " must be an integer between " + String(minimum) + " and " + String(maximum),
      400,
      "bad_request",
    );
  }
  return value;
}

function readObjectField(
  object: { readonly [key: string]: JsonValue },
  name: string,
  fallback: { readonly [key: string]: JsonValue },
): { readonly [key: string]: JsonValue } {
  const value = object[name];
  if (value === undefined) return fallback;
  if (!isJsonObject(value)) {
    throw new ManagementHttpError(name + " must be an object", 400, "bad_request");
  }
  return value;
}

function jsonObjectToFieldTable(object: { readonly [key: string]: JsonValue }): AmqpFieldTable {
  return Object.entries(object).map(([key, value]) => [key, jsonValueToFieldValue(value)] as const);
}

function jsonValueToFieldValue(value: JsonValue): AmqpFieldValue {
  if (typeof value === "string") return { type: "longstr", value };
  if (typeof value === "boolean") return { type: "bool", value };
  if (value === null) return { type: "void" };
  if (typeof value === "number") {
    if (!Number.isFinite(value) || !Number.isSafeInteger(value) && Number.isInteger(value)) {
      throw new ManagementHttpError("Integer field values must be safe integers", 400, "bad_request");
    }
    return Number.isInteger(value)
      ? { type: "long", value: BigInt(value) }
      : { type: "double", value };
  }
  if (Array.isArray(value)) {
    return { type: "array", value: value.map(jsonValueToFieldValue) };
  }
  if (isJsonObject(value)) return { type: "table", value: jsonObjectToFieldTable(value) };
  throw new ManagementHttpError("Unsupported JSON field value", 400, "bad_request");
}

function fieldTableString(table: AmqpFieldTable, name: string): string | undefined {
  const value = table.find(([key]) => key === name)?.[1];
  if (value?.type !== "longstr") return undefined;
  if (typeof value.value === "string") return value.value;
  try {
    return UTF8_DECODER.decode(value.value);
  } catch {
    return undefined;
  }
}

function packBindingPropertiesKey(routingKey: string, argumentsTable: AmqpFieldTable): string {
  const encodedRoutingKey = quoteBinding(routingKey);
  if (argumentsTable.length === 0) return encodedRoutingKey.length === 0 ? "~" : encodedRoutingKey;
  const hash = erlangPhash2Range32(fieldTableToErlangTerm(argumentsTable));
  const encodedHash = Buffer.allocUnsafe(4);
  encodedHash.writeUInt32BE(hash, 0);
  return encodedRoutingKey + "~" + quoteBinding(encodedHash.toString("base64url"));
}

function fieldTableToErlangTerm(table: AmqpFieldTable): ErlangHashTerm {
  return {
    kind: "list",
    value: table.map(([name, value]) => ({
      kind: "tuple",
      value: [
        { kind: "binary", value: Buffer.from(name, "utf8") },
        { kind: "atom", name: erlangFieldTypeName(value) },
        fieldValueToErlangTerm(value),
      ],
    })),
  };
}

function erlangFieldTypeName(value: AmqpFieldValue): string {
  switch (value.type) {
    case "unsignedByte": return "unsignedbyte";
    case "unsignedShort": return "unsignedshort";
    case "signedInt": return "signedint";
    case "unsignedInt": return "unsignedint";
    default: return value.type;
  }
}

function fieldValueToErlangTerm(value: AmqpFieldValue): ErlangHashTerm {
  switch (value.type) {
    case "longstr":
    case "binary":
      return { kind: "binary", value: typeof value.value === "string" ? Buffer.from(value.value, "utf8") : value.value };
    case "bool":
    case "byte":
    case "unsignedByte":
    case "short":
    case "unsignedShort":
    case "signedInt":
    case "unsignedInt":
    case "long":
    case "timestamp":
      return value.value;
    case "float":
    case "double":
      return { kind: "float", value: value.value };
    case "decimal":
      return { kind: "tuple", value: [value.scale, value.value] };
    case "table":
      return fieldTableToErlangTerm(value.value);
    case "array":
      return {
        kind: "list",
        value: value.value.map((item) => ({
          kind: "tuple",
          value: [
            { kind: "atom", name: erlangFieldTypeName(item) },
            fieldValueToErlangTerm(item),
          ],
        })),
      };
    case "void":
      return { kind: "atom", name: "undefined" };
  }
}

function quoteBinding(value: string): string {
  return encodeURIComponent(value)
    .replace(/[!'()*]/gu, (character) => "%" + character.charCodeAt(0).toString(16).toUpperCase())
    .replace(/~/gu, "%7E")
    .replace(/%20/gu, "+");
}

function bindingPropertiesKeyMatches(received: string, expected: string): boolean {
  if (received === expected) return true;
  try {
    return received === decodeURIComponent(expected.replace(/\+/gu, "%20"));
  } catch {
    return false;
  }
}

function encodePathSegment(value: string): string {
  return encodeURIComponent(value);
}

function methodNotAllowed(response: ServerResponse, allowedMethods: readonly string[]): void {
  response.setHeader("Allow", allowedMethods.join(", "));
  sendJson(response, 405, { error: "method_not_allowed", reason: "Method Not Allowed" });
}

function sendNoContent(response: ServerResponse, statusCode: number): void {
  if (response.headersSent || response.destroyed) return;
  response.writeHead(statusCode, {
    "Content-Length": 0,
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
  });
  response.end();
}

function hasManagementAccess(context: ManagementRequestContext): boolean {
  return [...context.tags].some((tag) => MANAGEMENT_TAGS.has(tag));
}

function paginate(values: readonly JsonValue[], url: URL): readonly JsonValue[] {
  const pageValue = url.searchParams.get("page");
  const pageSizeValue = url.searchParams.get("page_size");
  const page = pageValue === null ? 1 : Number(pageValue);
  const pageSize = pageSizeValue === null ? 100 : Number(pageSizeValue);
  if (!Number.isSafeInteger(page) || page < 1 || !Number.isSafeInteger(pageSize) || pageSize < 1 || pageSize > 500) {
    throw new RangeError("Pagination parameters must use a positive page and a page_size from 1 through 500");
  }
  const start = (page - 1) * pageSize;
  return values.slice(start, start + pageSize);
}

function isBindingForQueue(queueName: string) {
  return (value: JsonValue): value is { readonly [key: string]: JsonValue } => (
    typeof value === "object"
    && value !== null
    && !Array.isArray(value)
    && (value as { readonly [key: string]: JsonValue }).destination === queueName
    && (value as { readonly [key: string]: JsonValue }).destination_type === "queue"
  );
}

function fieldTableToJson(table: AmqpFieldTable): { readonly [key: string]: JsonValue } {
  const result: Record<string, JsonValue> = {};
  for (const [key, value] of table) result[key] = fieldValueToJson(value);
  return result;
}

function fieldValueToJson(value: AmqpFieldValue): JsonValue {
  switch (value.type) {
    case "longstr":
      return Buffer.isBuffer(value.value) || value.value instanceof Uint8Array
        ? Buffer.from(value.value).toString("utf8")
        : value.value;
    case "binary":
      return Buffer.from(value.value).toString("base64");
    case "bool":
    case "float":
    case "double":
    case "byte":
    case "unsignedByte":
    case "short":
    case "unsignedShort":
    case "signedInt":
    case "unsignedInt":
    case "decimal":
      return value.value;
    case "long":
    case "timestamp":
      return value.value >= BigInt(Number.MIN_SAFE_INTEGER) && value.value <= BigInt(Number.MAX_SAFE_INTEGER)
        ? Number(value.value)
        : value.value.toString();
    case "table":
      return fieldTableToJson(value.value);
    case "array":
      return value.value.map(fieldValueToJson);
    case "void":
      return null;
  }
}

function bigintToJson(value: bigint): JsonValue {
  return value >= BigInt(Number.MIN_SAFE_INTEGER) && value <= BigInt(Number.MAX_SAFE_INTEGER)
    ? Number(value)
    : value.toString();
}

function decodePath(pathname: string): string[] | undefined {
  try {
    const segments = pathname.split("/");
    if (segments[0] === "") segments.shift();
    if (segments.at(-1) === "") segments.pop();
    return segments.map((segment) => decodeURIComponent(segment));
  } catch {
    return undefined;
  }
}

function parseBasicCredentials(value: string | undefined): { username: string; password: string } | undefined {
  if (value === undefined) return undefined;
  const match = /^Basic ([A-Za-z0-9+/]+={0,2})$/i.exec(value);
  if (match === null) return undefined;
  try {
    const bytes = Buffer.from(match[1]!, "base64");
    if (bytes.toString("base64").replace(/=+$/u, "") !== match[1]!.replace(/=+$/u, "")) return undefined;
    const decoded = UTF8_DECODER.decode(bytes);
    const separator = decoded.indexOf(":");
    if (separator < 1) return undefined;
    return { username: decoded.slice(0, separator), password: decoded.slice(separator + 1) };
  } catch {
    return undefined;
  }
}

function sendJson(response: ServerResponse, statusCode: number, body: JsonValue | Record<string, unknown>): void {
  if (response.headersSent || response.destroyed) return;
  const data = JSON.stringify(body);
  response.writeHead(statusCode, {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": Buffer.byteLength(data),
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
  });
  response.end(data);
}

function sendText(response: ServerResponse, statusCode: number, body: string): void {
  if (response.headersSent || response.destroyed) return;
  response.writeHead(statusCode, {
    "Content-Type": "text/plain; charset=utf-8",
    "Content-Length": Buffer.byteLength(body),
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
  });
  response.end(body);
}
