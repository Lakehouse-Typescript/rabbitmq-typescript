import { randomBytes, createHash, randomUUID } from "node:crypto";
import { link, lstat, rm, unlink } from "node:fs/promises";
import { totalmem } from "node:os";
import {
  BlockList,
  createServer as createTcpServer,
  isIP,
  type AddressInfo,
  type Server,
  type Socket,
} from "node:net";
import { createServer as createHttpServer, type IncomingMessage } from "node:http";
import { createServer as createTlsServer, TLSSocket, type TlsOptions } from "node:tls";
import { createServer as createHttpsServer } from "node:https";
import { basename, dirname, join } from "node:path";
import type { Duplex } from "node:stream";
import type {
  RabbitMqAuthenticationProvider,
  RabbitMqExternalAuthenticationOptions,
} from "./authentication.js";
import {
  RabbitMqAuthenticationStore,
  type RabbitMqUserLimitLeaseKind,
  type RabbitMqUserLimitLeaseSnapshot,
  type RabbitMqUserLimitLeaseSnapshotPage,
} from "./auth-store.js";
import { RabbitMqPolicyStore } from "./policy-store.js";
import {
  RabbitMqRuntimeParameterStore,
  type RabbitMqRuntimeParameterStoreCommand,
  type RabbitMqVirtualHostConnectionLeaseSnapshot,
  type RabbitMqVirtualHostConnectionLeaseSnapshotPage,
} from "./runtime-parameter-store.js";
import { RabbitMqVirtualHostStore, type RabbitMqVirtualHost } from "./virtual-host-store.js";
import { AmqpConnection, type ConnectionSettings } from "./connection.js";
import {
  RabbitMqStreamConnection,
  type RabbitMqStreamManagementSnapshot,
} from "./stream-connection.js";
import { createEmptySnapshot, RabbitMqJournal } from "./persistence.js";
import {
  isTransientRaftError,
  RabbitMqRaftNode,
  type RabbitMqRaftGroup,
  type RabbitMqRaftManagementSnapshotQuery,
} from "./raft-cluster.js";
import type {
  RabbitMqAmqp10SoleConnectionOwner,
  RabbitMqAmqp10SoleConnectionProbe,
} from "./amqp10-sole-connection.js";
import {
  type RabbitMqPermissions,
  type RabbitMqTopicPermissions,
} from "./permissions.js";
import { BrokerState, RESET_FAILED_INITIALIZATION, type BrokerStateOptions, type QueueRecord } from "./state.js";
import { RabbitMqResourceAlarmMonitor, type RabbitMqResourceAlarmReason } from "./resource-alarms.js";
import {
  createRabbitMqManagementHandler,
  type RabbitMqManagementAlarmRecord,
  type RabbitMqManagementNodeBinary,
  type RabbitMqManagementNodeMemory,
  type RabbitMqManagementTlsCertificateListener,
} from "./management.js";
import { RabbitMqMqttConnection } from "./mqtt-connection.js";
import { RabbitMqMqttRetainedStore } from "./mqtt-retained-store.js";
import { RabbitMqMqttWebSocketTransport } from "./mqtt-websocket.js";
import { WebSocketServer } from "ws";

export type {
  RabbitMqAuthenticationProvider,
  RabbitMqAuthenticationRequest,
  RabbitMqAuthenticationMechanism,
  RabbitMqAuthenticatedUser,
  RabbitMqExternalAuthenticationOptions,
} from "./authentication.js";
export type {
  RabbitMqPermissions,
  RabbitMqResourcePermissions,
  RabbitMqTopicPermissions,
  RabbitMqTopicResourcePermissions,
} from "./permissions.js";

export type RabbitMqQueueType = "classic" | "quorum" | "stream";
export type RabbitMqQueueLeaderLocator = "client-local" | "balanced";

export interface RabbitMqServerOptions {
  readonly host?: string;
  readonly port?: number;
  readonly unixSocketPath?: string;
  readonly tls?: RabbitMqTlsListenerOptions;
  readonly stream?: RabbitMqStreamListenerOptions;
  readonly mqtt?: RabbitMqMqttListenerOptions;
  readonly management?: RabbitMqManagementListenerOptions;
  readonly frameMax?: number;
  readonly initialFrameMax?: number;
  readonly channelMax?: number;
  readonly heartbeat?: number;
  readonly connectionMax?: number;
  readonly handshakeTimeoutMs?: number;
  readonly consumerTimeoutMs?: number;
  readonly maxMessageSize?: number;
  readonly dataDirectory?: string;
  readonly cluster?: RabbitMqServerClusterOptions;
  readonly users?: Readonly<Record<string, string>>;
  readonly userTags?: Readonly<Record<string, readonly string[]>>;
  readonly authenticationProvider?: RabbitMqAuthenticationProvider;
  readonly externalAuthentication?: RabbitMqExternalAuthenticationOptions;
  readonly anonymousLogin?: RabbitMqAnonymousLogin | false;
  readonly virtualHosts?: readonly string[];
  readonly defaultQueueType?: RabbitMqQueueType;
  readonly queueLeaderLocator?: RabbitMqQueueLeaderLocator;
  readonly quorumMemberPlacementTag?: string;
  readonly virtualHostDefaultQueueTypes?: Readonly<Record<string, RabbitMqQueueType>>;
  readonly permissions?: RabbitMqPermissions;
  readonly topicPermissions?: RabbitMqTopicPermissions;
  readonly allowGuestRemote?: boolean;
  readonly allowGlobalQos?: boolean;
  readonly allowTransientNonExclusiveQueues?: boolean;
  readonly allowDeprecatedQueueMasterLocator?: boolean;
  readonly allowDeprecatedAmqp10AddressV1?: boolean;
  readonly memoryHighWatermarkBytes?: number;
  readonly diskFreeLimitBytes?: number;
  readonly resourceAlarmCheckIntervalMs?: number;
  readonly onError?: (error: Error) => void;
}

export interface RabbitMqStreamListenerOptions {
  readonly host?: string;
  readonly port?: number | false;
  readonly frameMax?: number;
  readonly initialFrameMax?: number;
  readonly heartbeat?: number;
  readonly maxSuperStreamPartitions?: number;
  readonly tls?: RabbitMqStreamTlsListenerOptions;
}

export interface RabbitMqMqttListenerOptions {
  readonly host?: string;
  readonly port?: number | false;
  readonly tls?: RabbitMqMqttTlsListenerOptions;
  readonly webSocket?: RabbitMqMqttWebSocketListenerOptions;
  readonly virtualHost?: string;
  readonly allowAnonymous?: boolean;
  readonly prefetch?: number;
  readonly maxPacketSize?: number;
  readonly maxUnauthenticatedPacketSize?: number;
  readonly topicAliasMaximum?: number;
  readonly maxSessionExpiryIntervalSeconds?: number;
}

export interface RabbitMqMqttWebSocketListenerOptions {
  readonly host?: string;
  readonly port?: number | false;
  readonly tls?: RabbitMqMqttWebSocketTlsListenerOptions;
}

export interface RabbitMqMqttWebSocketTlsListenerOptions {
  readonly host?: string;
  readonly port?: number;
  readonly options?: TlsOptions;
}

export interface RabbitMqMqttTlsListenerOptions {
  readonly host?: string;
  readonly port?: number;
  readonly options?: TlsOptions;
}

export interface RabbitMqStreamTlsListenerOptions {
  readonly host?: string;
  readonly port?: number;
  readonly options?: TlsOptions;
}

export interface RabbitMqManagementListenerOptions {
  readonly host?: string;
  readonly port?: number | false;
  readonly tls?: RabbitMqManagementTlsListenerOptions;
}

export interface RabbitMqManagementTlsListenerOptions {
  readonly host?: string;
  readonly port?: number;
  readonly options?: TlsOptions;
}

export interface RabbitMqServerClusterOptions {
  readonly nodeId: string;
  readonly members: readonly RabbitMqServerClusterMember[];
  readonly secret: string;
  readonly tls: RabbitMqServerClusterTlsOptions;
  /**
   * How long a starting node waits for a majority of the members before `listen` fails.
   * Five minutes by default.
   */
  readonly startTimeoutMs?: number;
}

export interface RabbitMqServerClusterMember {
  readonly id: string;
  readonly host: string;
  readonly port: number;
  readonly tags?: Readonly<Record<string, string>>;
  readonly streamHost?: string;
  readonly streamPort?: number;
  readonly streamTlsHost?: string;
  readonly streamTlsPort?: number;
}

export interface RabbitMqServerClusterTlsOptions {
  readonly key: NonNullable<TlsOptions["key"]>;
  readonly cert: NonNullable<TlsOptions["cert"]>;
  readonly ca: NonNullable<TlsOptions["ca"]>;
}

export interface RabbitMqAnonymousLogin {
  readonly username: string;
  readonly secret: string;
}

export interface RabbitMqTlsListenerOptions {
  readonly host?: string;
  readonly port?: number;
  readonly options: TlsOptions;
}

const SAFE_UNIX_SOCKET_PATH_BYTES = 103;
const DEFAULT_USERS = Object.freeze({ guest: "guest" });
const DEFAULT_VIRTUAL_HOSTS = Object.freeze(["/"]);
const DEFAULT_MAX_MESSAGE_SIZE_BYTES = 16 * 1024 * 1024;
const RABBITMQ_QUORUM_MACHINE_VERSION = 9;
const MAX_MESSAGE_SIZE_BYTES = 512 * 1024 * 1024;
const DEFAULT_INITIAL_FRAME_MAX_BYTES = 8192;
const STREAM_MANAGEMENT_SNAPSHOT_PAGE_SIZE = 32;
const DEFAULT_MEMORY_HIGH_WATERMARK_RATIO = 0.6;
const DEFAULT_DISK_FREE_LIMIT_BYTES = 50_000_000;
const DEFAULT_RESOURCE_ALARM_CHECK_INTERVAL_MS = 10_000;
const USER_LIMIT_LEASE_RENEWAL_INTERVAL_MS = 10_000;
const DEFAULT_CLUSTER_START_TIMEOUT_MS = 300_000;
const CLUSTER_START_REPORT_MS = 10_000;
const DEFAULT_MQTT_MAX_PACKET_SIZE_BYTES = 16 * 1024 * 1024;
const DEFAULT_MQTT_MAX_UNAUTHENTICATED_PACKET_SIZE_BYTES = 65_536;
const DEFAULT_MQTT_SESSION_EXPIRY_SECONDS = 1_800;
const MAX_MQTT_PACKET_SIZE_BYTES = 268_435_460;
const MQTT_WEB_SOCKET_SUBPROTOCOLS = new Set(["mqtt", "mqttv3.1"]);
const MANAGEMENT_LOOPBACK_ADDRESSES = new BlockList();
MANAGEMENT_LOOPBACK_ADDRESSES.addSubnet("127.0.0.0", 8, "ipv4");
MANAGEMENT_LOOPBACK_ADDRESSES.addAddress("::1", "ipv6");
MANAGEMENT_LOOPBACK_ADDRESSES.addSubnet("::ffff:127.0.0.0", 104, "ipv6");

export class RabbitMqServer {
  broker: BrokerState;
  private readonly brokers = new Map<string, BrokerState>();
  private readonly brokerVirtualHostGenerations = new Map<string, string>();
  private readonly activeVirtualHosts: string[];
  private readonly listener: Server;
  private readonly unixSocketListener: Server | undefined;
  private readonly unixSocketPath: string | undefined;
  private readonly unixSocketBindPath: string | undefined;
  private readonly tlsListener: Server | undefined;
  private readonly streamListener: Server | undefined;
  private readonly managementListener: Server | undefined;
  private readonly managementTlsListener: Server | undefined;
  private readonly mqttListener: Server | undefined;
  private readonly mqttTlsListener: Server | undefined;
  private readonly mqttWebSocketListener: Server | undefined;
  private readonly mqttWebSocketTlsListener: Server | undefined;
  private readonly mqttWebSocketUpgradeServer: WebSocketServer | undefined;
  private readonly tlsHost: string | undefined;
  private readonly tlsPort: number | undefined;
  private readonly streamHost: string | undefined;
  private readonly streamPort: number | undefined;
  private readonly managementHost: string | undefined;
  private readonly managementPort: number | undefined;
  private readonly managementTlsHost: string | undefined;
  private readonly managementTlsPort: number | undefined;
  private readonly mqttHost: string | undefined;
  private readonly mqttPort: number | undefined;
  private readonly mqttTlsHost: string | undefined;
  private readonly mqttTlsPort: number | undefined;
  private readonly mqttWebSocketHost: string | undefined;
  private readonly mqttWebSocketPort: number | undefined;
  private readonly mqttWebSocketTlsHost: string | undefined;
  private readonly mqttWebSocketTlsPort: number | undefined;
  private readonly mqttVirtualHost: string | undefined;
  private readonly mqttAllowAnonymous: boolean;
  private readonly mqttPrefetch: number;
  private readonly mqttMaxPacketSize: number;
  private readonly mqttMaxUnauthenticatedPacketSize: number;
  private readonly mqttTopicAliasMaximum: number;
  private readonly mqttMaxSessionExpiryIntervalSeconds: number;
  private readonly streamTlsListener: Server | undefined;
  private readonly streamTlsHost: string | undefined;
  private readonly streamTlsPort: number | undefined;
  private readonly streamFrameMax: number | undefined;
  private readonly streamInitialFrameMax: number | undefined;
  private readonly streamHeartbeat: number | undefined;
  private readonly streamMaxSuperStreamPartitions: number;
  private readonly sockets = new Set<Duplex>();
  private readonly activeConnections = new Set<Promise<void>>();
  private readonly amqpConnections = new Set<AmqpConnection>();
  private readonly streamConnections = new Set<RabbitMqStreamConnection>();
  private readonly mqttConnections = new Set<RabbitMqMqttConnection>();
  private readonly mqttSessions = new Map<string, RabbitMqMqttConnection>();
  private readonly mqttRetainedStores = new Map<string, RabbitMqMqttRetainedStore>();
  private readonly resourceAlarmMonitor: RabbitMqResourceAlarmMonitor;
  private readonly authenticationStore: RabbitMqAuthenticationStore;
  private readonly policyStore: RabbitMqPolicyStore;
  private readonly runtimeParameterStore: RabbitMqRuntimeParameterStore;
  private readonly virtualHostStore: RabbitMqVirtualHostStore;
  private readonly defaultQueueType: RabbitMqQueueType;
  private readonly connectionMax: number;
  private readonly brokerStateOptions: BrokerStateOptions;
  private userLimitLeaseRenewalTimer: NodeJS.Timeout | undefined;
  private virtualHostConnectionLeaseRenewalTimer: NodeJS.Timeout | undefined;
  private readonly settings: ConnectionSettings;
  private readonly onError: (error: Error) => void;
  private readonly dataDirectory: string | undefined;
  private readonly clusterNode: RabbitMqRaftNode | undefined;
  private readonly clusterMembers: readonly RabbitMqServerClusterMember[] | undefined;
  private readonly clusterStartTimeoutMs: number;
  private readonly quorumMemberPlacementTag: string | undefined;
  private authenticationClusterGroup: RabbitMqRaftGroup | undefined;
  private policyClusterGroup: RabbitMqRaftGroup | undefined;
  private virtualHostClusterGroup: RabbitMqRaftGroup | undefined;
  private readonly journals = new Map<string, RabbitMqJournal>();
  private initialized = false;
  private initialization: Promise<void> | undefined;
  private listenOperation: Promise<AddressInfo> | undefined;
  private closeOperation: Promise<void> | undefined;
  private closeRequested = false;
  private closed = false;
  private resourceAlarmReason: RabbitMqResourceAlarmReason;
  private unixSocketIdentity: { readonly device: bigint; readonly inode: bigint } | undefined;

  constructor(options: RabbitMqServerOptions = {}) {
    const host = options.host ?? "127.0.0.1";
    const port = options.port ?? 5672;
    const tlsPort = options.tls === undefined
      ? undefined
      : options.tls.port ?? (port === 0 ? 0 : 5671);
    const streamHost = options.stream === undefined ? undefined : options.stream.host ?? host;
    const streamPort = options.stream === undefined || options.stream.port === false
      ? undefined
      : options.stream.port ?? 5552;
    const mqttHost = options.mqtt === undefined ? undefined : options.mqtt.host ?? host;
    const mqttPort = options.mqtt === undefined || options.mqtt.port === false
      ? undefined
      : options.mqtt.port ?? 1883;
    const mqttTlsListenerOptions = options.mqtt?.tls;
    const mqttTlsOptions = mqttTlsListenerOptions?.options ?? options.tls?.options;
    const mqttTlsHost = mqttTlsListenerOptions === undefined
      ? undefined
      : mqttTlsListenerOptions.host ?? mqttHost;
    const mqttTlsPort = mqttTlsListenerOptions === undefined
      ? undefined
      : mqttTlsListenerOptions.port ?? (mqttPort === 0 ? 0 : 8883);
    const mqttWebSocketOptions = options.mqtt?.webSocket;
    const mqttWebSocketPort = mqttWebSocketOptions === undefined || mqttWebSocketOptions.port === false
      ? undefined
      : mqttWebSocketOptions.port ?? 15675;
    const mqttWebSocketHost = mqttWebSocketOptions?.host ?? mqttHost;
    const mqttWebSocketTlsListenerOptions = mqttWebSocketOptions?.tls;
    const mqttWebSocketTlsOptions = mqttWebSocketTlsListenerOptions?.options ?? options.tls?.options;
    const mqttWebSocketTlsHost = mqttWebSocketTlsListenerOptions === undefined
      ? undefined
      : mqttWebSocketTlsListenerOptions.host ?? mqttWebSocketHost;
    const mqttWebSocketTlsPort = mqttWebSocketTlsListenerOptions === undefined
      ? undefined
      : mqttWebSocketTlsListenerOptions.port ?? (mqttWebSocketPort === 0 ? 0 : 15676);
    const streamTlsListenerOptions = options.stream?.tls;
    const streamTlsOptions = streamTlsListenerOptions?.options ?? options.tls?.options;
    const streamTlsHost = streamTlsListenerOptions === undefined
      ? undefined
      : streamTlsListenerOptions.host ?? streamHost;
    const streamTlsPort = streamTlsListenerOptions === undefined
      ? undefined
      : streamTlsListenerOptions.port ?? (streamPort === 0 ? 0 : 5551);
    const managementHost = options.management === undefined ? undefined : options.management.host ?? host;
    const managementPort = options.management === undefined || options.management.port === false
      ? undefined
      : options.management.port ?? 15672;
    const managementTlsListenerOptions = options.management?.tls;
    const managementTlsOptions = managementTlsListenerOptions?.options ?? options.tls?.options;
    const managementTlsHost = managementTlsListenerOptions === undefined
      ? undefined
      : managementTlsListenerOptions.host ?? managementHost;
    const managementTlsPort = managementTlsListenerOptions === undefined
      ? undefined
      : managementTlsListenerOptions.port ?? (managementPort === 0 ? 0 : 15671);
    const streamFrameMax = options.stream === undefined ? undefined : options.stream.frameMax ?? 1_048_576;
    const streamInitialFrameMax = options.stream === undefined
      ? undefined
      : options.stream.initialFrameMax ?? DEFAULT_INITIAL_FRAME_MAX_BYTES;
    const streamHeartbeat = options.stream === undefined ? undefined : options.stream.heartbeat ?? 30;
    const streamMaxSuperStreamPartitions = options.stream?.maxSuperStreamPartitions ?? 1_000;
    const frameMax = options.frameMax ?? 131_072;
    const initialFrameMax = options.initialFrameMax ?? DEFAULT_INITIAL_FRAME_MAX_BYTES;
    const channelMax = options.channelMax ?? 256;
    const heartbeat = options.heartbeat ?? 60;
    const connectionMax = options.connectionMax;
    const handshakeTimeoutMs = options.handshakeTimeoutMs ?? 10_000;
    const consumerTimeoutMs = options.consumerTimeoutMs ?? 1_800_000;
    const maxMessageSize = options.maxMessageSize ?? DEFAULT_MAX_MESSAGE_SIZE_BYTES;
    const virtualHosts = [...new Set(options.virtualHosts ?? DEFAULT_VIRTUAL_HOSTS)];
    this.activeVirtualHosts = virtualHosts;
    validateExternalAuthentication(options.externalAuthentication, options.tls?.options);
    const defaultQueueType = options.defaultQueueType ?? "classic";
    this.defaultQueueType = defaultQueueType;
    this.connectionMax = connectionMax ?? Number.POSITIVE_INFINITY;
    const queueLeaderLocator = options.queueLeaderLocator ?? "client-local";
    const quorumMemberPlacementTag = options.quorumMemberPlacementTag;
    const virtualHostDefaultQueueTypes = options.virtualHostDefaultQueueTypes ?? {};
    if (!isRabbitMqQueueType(defaultQueueType)) {
      throw new TypeError("defaultQueueType must be classic, quorum, or stream");
    }
    if (!isRabbitMqQueueLeaderLocator(queueLeaderLocator)) {
      throw new TypeError("queueLeaderLocator must be client-local or balanced");
    }
    if (quorumMemberPlacementTag !== undefined
      && (typeof quorumMemberPlacementTag !== "string" || quorumMemberPlacementTag.length === 0)) {
      throw new TypeError("quorumMemberPlacementTag must be a non-empty string");
    }
    for (const [virtualHost, queueType] of Object.entries(virtualHostDefaultQueueTypes)) {
      if (!isRabbitMqQueueType(queueType)) {
        throw new TypeError("virtualHostDefaultQueueTypes[" + JSON.stringify(virtualHost) + "] must be classic, quorum, or stream");
      }
      if (virtualHost !== "/" && !virtualHosts.includes(virtualHost)) {
        throw new TypeError("virtualHostDefaultQueueTypes entries must reference a configured virtual host");
      }
    }
    const constrainedMemory = process.constrainedMemory();
    const availableMemory = Number.isSafeInteger(constrainedMemory) && constrainedMemory > 0
      ? constrainedMemory
      : totalmem();
    const memoryHighWatermarkBytes = options.memoryHighWatermarkBytes
      ?? Math.floor(availableMemory * DEFAULT_MEMORY_HIGH_WATERMARK_RATIO);
    const diskFreeLimitBytes = options.diskFreeLimitBytes
      ?? (options.dataDirectory === undefined ? undefined : DEFAULT_DISK_FREE_LIMIT_BYTES);
    const resourceAlarmCheckIntervalMs = options.resourceAlarmCheckIntervalMs
      ?? DEFAULT_RESOURCE_ALARM_CHECK_INTERVAL_MS;
    if (options.dataDirectory !== undefined && options.dataDirectory.trim().length === 0) {
      throw new RangeError("dataDirectory must be a non-empty path");
    }
    if (options.unixSocketPath !== undefined && options.unixSocketPath.trim().length === 0) {
      throw new RangeError("unixSocketPath must be a non-empty path");
    }
    validatePort(port);
    if (tlsPort !== undefined) {
      validatePort(tlsPort);
    }
    if (streamPort !== undefined) {
      validatePort(streamPort);
    }
    if (streamTlsPort !== undefined) {
      validatePort(streamTlsPort);
      if (streamTlsOptions === undefined) {
        throw new TypeError("stream.tls.options or tls.options is required for a Stream TLS listener");
      }
    }
    if (managementPort !== undefined) {
      validatePort(managementPort);
    }
    if (managementTlsPort !== undefined) {
      validatePort(managementTlsPort);
      if (managementTlsOptions === undefined) {
        throw new TypeError("management.tls.options or tls.options is required for a Management TLS listener");
      }
    }
    if (mqttPort !== undefined) {
      validatePort(mqttPort);
    }
    if (mqttTlsPort !== undefined) {
      validatePort(mqttTlsPort);
      if (mqttTlsOptions === undefined) {
        throw new TypeError("mqtt.tls.options or tls.options is required for an MQTT TLS listener");
      }
    }
    if (mqttWebSocketPort !== undefined) {
      validatePort(mqttWebSocketPort);
    }
    if (mqttWebSocketTlsPort !== undefined) {
      validatePort(mqttWebSocketTlsPort);
      if (mqttWebSocketTlsOptions === undefined) {
        throw new TypeError("mqtt.webSocket.tls.options or tls.options is required for an MQTT WebSocket TLS listener");
      }
    }
    if (options.mqtt !== undefined
      && mqttPort === undefined
      && mqttTlsPort === undefined
      && mqttWebSocketPort === undefined
      && mqttWebSocketTlsPort === undefined) {
      throw new TypeError("mqtt must configure a TCP, TLS, or WebSocket listener");
    }
    const mqttVirtualHost = options.mqtt?.virtualHost ?? "/";
    if (options.mqtt !== undefined && !virtualHosts.includes(mqttVirtualHost)) {
      throw new TypeError("mqtt.virtualHost must reference a configured virtual host");
    }
    const mqttPrefetch = options.mqtt?.prefetch ?? 10;
    const mqttMaxPacketSize = options.mqtt?.maxPacketSize ?? DEFAULT_MQTT_MAX_PACKET_SIZE_BYTES;
    const mqttMaxUnauthenticatedPacketSize = options.mqtt?.maxUnauthenticatedPacketSize
      ?? DEFAULT_MQTT_MAX_UNAUTHENTICATED_PACKET_SIZE_BYTES;
    const mqttTopicAliasMaximum = options.mqtt?.topicAliasMaximum ?? 16;
    const mqttMaxSessionExpiryIntervalSeconds = options.mqtt?.maxSessionExpiryIntervalSeconds
      ?? DEFAULT_MQTT_SESSION_EXPIRY_SECONDS;
    validateBoundedInteger(mqttPrefetch, 1, 0xffff, "mqtt.prefetch");
    validateBoundedInteger(mqttMaxPacketSize, 2, MAX_MQTT_PACKET_SIZE_BYTES, "mqtt.maxPacketSize");
    validateBoundedInteger(
      mqttMaxUnauthenticatedPacketSize,
      2,
      MAX_MQTT_PACKET_SIZE_BYTES,
      "mqtt.maxUnauthenticatedPacketSize",
    );
    validateBoundedInteger(mqttTopicAliasMaximum, 0, 0xffff, "mqtt.topicAliasMaximum");
    validateBoundedInteger(
      mqttMaxSessionExpiryIntervalSeconds,
      0,
      Math.floor(0x7fff_ffff / 1_000),
      "mqtt.maxSessionExpiryIntervalSeconds",
    );
    if (options.management !== undefined && managementPort === undefined && managementTlsPort === undefined) {
      throw new TypeError("management must configure an HTTP or HTTPS listener");
    }
    if (options.stream !== undefined) {
      if (streamPort === undefined && streamTlsPort === undefined) {
        throw new TypeError("stream must configure a TCP or TLS listener");
      }
      if (streamFrameMax === undefined || streamInitialFrameMax === undefined || streamHeartbeat === undefined) {
        throw new Error("Stream listener settings were not initialized");
      }
      if (streamFrameMax !== 0) {
        validateBoundedInteger(streamFrameMax, 4, 0xffff_ffff, "stream.frameMax");
      }
      validateBoundedInteger(streamInitialFrameMax, 4, 0xffff_ffff, "stream.initialFrameMax");
      if (streamFrameMax !== 0 && streamInitialFrameMax > streamFrameMax) {
        throw new RangeError("stream.initialFrameMax must not exceed stream.frameMax");
      }
      validateBoundedInteger(streamHeartbeat, 0, 0xffff_ffff, "stream.heartbeat");
      validateBoundedInteger(
        streamMaxSuperStreamPartitions,
        0,
        Number.MAX_SAFE_INTEGER,
        "stream.maxSuperStreamPartitions",
      );
    }
    if (frameMax !== 0) {
      validateBoundedInteger(frameMax, 4096, 0xffff_ffff, "frameMax");
    }
    if (initialFrameMax !== 0) {
      validateBoundedInteger(initialFrameMax, 4096, 0xffff_ffff, "initialFrameMax");
    }
    validateBoundedInteger(channelMax, 0, 0xffff, "channelMax");
    validateBoundedInteger(heartbeat, 0, 0xffff, "heartbeat");
    if (connectionMax !== undefined) {
      validateBoundedInteger(connectionMax, 0, Number.MAX_SAFE_INTEGER, "connectionMax");
    }
    validateBoundedInteger(handshakeTimeoutMs, 0, 0x7fff_ffff, "handshakeTimeoutMs");
    validateBoundedInteger(consumerTimeoutMs, 0, Number.MAX_SAFE_INTEGER, "consumerTimeoutMs");
    validateBoundedInteger(maxMessageSize, 1, MAX_MESSAGE_SIZE_BYTES, "maxMessageSize");
    validateBoundedInteger(memoryHighWatermarkBytes, 0, Number.MAX_SAFE_INTEGER, "memoryHighWatermarkBytes");
    if (diskFreeLimitBytes !== undefined) {
      validateBoundedInteger(diskFreeLimitBytes, 0, Number.MAX_SAFE_INTEGER, "diskFreeLimitBytes");
    }
    validateBoundedInteger(
      resourceAlarmCheckIntervalMs,
      1,
      0x7fff_ffff,
      "resourceAlarmCheckIntervalMs",
    );
    this.onError = options.onError ?? (() => undefined);
    this.resourceAlarmReason = undefined;
    this.dataDirectory = options.dataDirectory;
    this.virtualHostStore = new RabbitMqVirtualHostStore({
      virtualHosts: virtualHosts.map((name) => ({
        name,
        defaultQueueType: virtualHostDefaultQueueTypes[name] ?? defaultQueueType,
      })),
    });
    this.policyStore = new RabbitMqPolicyStore({ virtualHosts });
    this.runtimeParameterStore = new RabbitMqRuntimeParameterStore({
      virtualHosts,
      runtimeNodeId: (options.cluster?.nodeId ?? "rabbit@localhost") + ":" + randomUUID(),
    });
    this.resourceAlarmMonitor = new RabbitMqResourceAlarmMonitor({
      memoryHighWatermarkBytes,
      diskFreeLimitBytes,
      diskPath: diskFreeLimitBytes === undefined ? undefined : this.dataDirectory ?? process.cwd(),
      checkIntervalMs: resourceAlarmCheckIntervalMs,
      onChange: (reason) => this.updateResourceAlarm(reason),
      onError: this.onError,
    });
    if (options.cluster !== undefined && this.dataDirectory === undefined) {
      throw new TypeError("dataDirectory is required when cluster is configured");
    }
    validateClusterMembers(options.cluster);
    const clusterOptions = options.cluster;
    this.clusterNode = clusterOptions === undefined || this.dataDirectory === undefined
      ? undefined
      : new RabbitMqRaftNode({
        nodeId: clusterOptions.nodeId,
        members: clusterOptions.members,
        dataDirectory: join(this.dataDirectory, "raft"),
        secret: clusterOptions.secret,
        tls: clusterOptions.tls,
        // A frame holds at least one message in Base64, next to its properties.
        maxFrameBytes: Math.max(64 * 1024 * 1024, 2 * maxMessageSize + 1024 * 1024),
        onError: this.onError,
        onSoleConnectionProbe: (probe) => this.isAmqp10SoleConnectionActive(probe),
        onSoleConnectionClose: (probe) => this.closeAmqp10SoleConnection(probe),
        onQuorumQueueReplicaPrepare: (request) => this.brokers.get(request.virtualHost)?.prepareQuorumQueueReplica(
          request.queueName,
          request.groupId,
          request.memberIds,
        ) ?? false,
        onManagementSnapshot: (query) => query.collection === "raft-group-status"
          ? this.clusterNode?.getGroup(query.groupId)?.managementStatus() ?? null
          : query.collection === "node-status"
          ? {
            running: this.listener.listening && !this.closeRequested && !this.closed,
            alarms: this.localManagementAlarms(),
            ...(query.telemetry ? this.localManagementNodeTelemetry() : {}),
          }
          : query.collection === "quorum-queue-status"
            ? this.localManagementQuorumQueueSnapshot(query)
          : query.collection === "user-limit-leases"
            ? this.authenticationStore.localUserLimitLeaseSnapshotPage(
              query.username,
              query.leaseKind,
              query.transitionId,
              query.offset,
              query.limit,
            )
            : query.collection === "vhost-connection-leases"
              ? this.runtimeParameterStore.localVirtualHostConnectionLeaseSnapshotPage(
                query.vhost,
                query.transitionId,
                query.offset,
                query.limit,
              )
              : this.localStreamManagementSnapshotPage(query),
        onStreamConnectionClose: (virtualHost, connectionName) => this.closeLocalStreamManagementConnection(
          clusterOptions.nodeId,
          virtualHost,
          connectionName,
        ),
      });
    this.clusterMembers = options.cluster?.members;
    this.clusterStartTimeoutMs = options.cluster?.startTimeoutMs ?? DEFAULT_CLUSTER_START_TIMEOUT_MS;
    validateBoundedInteger(this.clusterStartTimeoutMs, 1, 0x7fff_ffff, "cluster.startTimeoutMs");
    this.quorumMemberPlacementTag = options.quorumMemberPlacementTag;
    const brokerStateOptions: BrokerStateOptions = {
      allowTransientNonExclusiveQueues: options.allowTransientNonExclusiveQueues ?? false,
      allowDeprecatedQueueMasterLocator: options.allowDeprecatedQueueMasterLocator ?? false,
      durableStorage: this.dataDirectory !== undefined,
      defaultQueueType: virtualHostDefaultQueueTypes["/"] ?? defaultQueueType,
      virtualHost: "/",
      nodeName: options.cluster?.nodeId ?? "rabbit@localhost",
      queueLeaderLocator,
      ...(quorumMemberPlacementTag === undefined ? {} : { quorumMemberPlacementTag }),
      resolveQueuePolicyArguments: (queueName, queueType, argumentsTable) => this.policyStore.resolveQueueArguments(
        "/",
        queueName,
        queueType,
        argumentsTable,
      ),
      resolveExchangePolicyArguments: (exchangeName, argumentsTable) => this.policyStore.resolveExchangeArguments(
        "/",
        exchangeName,
        argumentsTable,
      ),
      getVirtualHostQueueLimit: () => this.runtimeParameterStore.getVirtualHostLimit("/", "max-queues"),
      getClusterQueuesForLeaderLocator: () => [...this.brokers.values()]
        .flatMap((broker) => broker.getQueueLeaderLocatorRecords()),
      isSoleConnectionActive: (probe) => this.isAmqp10SoleConnectionActive(probe),
      onSoleConnectionDisplaced: (owner) => this.closeDisplacedAmqp10SoleConnection(owner),
      ...(this.clusterNode === undefined || options.cluster === undefined
        ? {}
        : {
          clustered: true,
          cluster: {
            node: this.clusterNode,
            nodeId: options.cluster.nodeId,
            members: options.cluster.members,
            virtualHost: "/",
          },
        }),
    };
    this.brokerStateOptions = brokerStateOptions;
    this.broker = new BrokerState(this.onError, brokerStateOptions);
    validateUserTags(options.userTags);
    this.authenticationStore = new RabbitMqAuthenticationStore({
      users: options.users ?? DEFAULT_USERS,
      virtualHosts,
      runtimeNodeId: options.cluster?.nodeId ?? "rabbit@localhost",
      ...(options.userTags === undefined ? {} : { userTags: options.userTags }),
      ...(options.permissions === undefined ? {} : { permissions: options.permissions }),
      ...(options.topicPermissions === undefined ? {} : { topicPermissions: options.topicPermissions }),
    });
    if (this.clusterNode !== undefined) {
      this.authenticationStore.setUserLimitLeaseSnapshotter((username, kind, transitionId) => (
        this.readClusterUserLimitLeaseSnapshots(username, kind, transitionId)
      ));
      this.runtimeParameterStore.setVirtualHostConnectionLeaseSnapshotter((vhost, transitionId) => (
        this.readClusterVirtualHostConnectionLeaseSnapshots(vhost, transitionId)
      ));
    }
    const anonymousLogin = options.anonymousLogin ?? { username: "guest", secret: "guest" };
    if (
      anonymousLogin !== false
      && (typeof anonymousLogin.username !== "string"
        || anonymousLogin.username.length === 0
        || typeof anonymousLogin.secret !== "string")
    ) {
      throw new TypeError("anonymousLogin must contain a non-empty username and a string secret");
    }
    this.settings = {
      frameMax,
      initialFrameMax,
      channelMax,
      heartbeat,
      handshakeTimeoutMs,
      consumerTimeoutMs,
      maxMessageSize,
      authenticationStore: this.authenticationStore,
      runtimeParameterStore: this.runtimeParameterStore,
      nodeName: this.clusterNode?.nodeId ?? "rabbit@localhost",
      ...(options.authenticationProvider === undefined
        ? {}
        : { authenticationProvider: options.authenticationProvider }),
      ...(options.externalAuthentication === undefined
        ? {}
        : { externalAuthentication: options.externalAuthentication }),
      anonymousLogin,
      virtualHosts,
      allowGuestRemote: options.allowGuestRemote ?? false,
      allowGlobalQos: options.allowGlobalQos ?? false,
      allowDeprecatedAmqp10AddressV1: options.allowDeprecatedAmqp10AddressV1 ?? false,
      onError: this.onError,
    };
    this.brokers.set("/", this.broker);
    this.brokerVirtualHostGenerations.set("/", "initial");
    for (const virtualHost of this.settings.virtualHosts) {
      if (virtualHost !== "/" && !this.brokers.has(virtualHost)) {
        this.brokers.set(virtualHost, new BrokerState(this.onError, {
          ...brokerStateOptions,
          virtualHost,
          defaultQueueType: virtualHostDefaultQueueTypes[virtualHost] ?? defaultQueueType,
          resolveQueuePolicyArguments: (queueName, queueType, argumentsTable) => this.policyStore.resolveQueueArguments(
            virtualHost,
            queueName,
            queueType,
            argumentsTable,
          ),
          resolveExchangePolicyArguments: (exchangeName, argumentsTable) => this.policyStore.resolveExchangeArguments(
            virtualHost,
            exchangeName,
            argumentsTable,
          ),
          getVirtualHostQueueLimit: () => this.runtimeParameterStore.getVirtualHostLimit(virtualHost, "max-queues"),
          ...(brokerStateOptions.cluster === undefined
            ? {}
            : { cluster: { ...brokerStateOptions.cluster, virtualHost } }),
        }));
        this.brokerVirtualHostGenerations.set(virtualHost, "initial");
      }
    }
    this.policyStore.setApplyListener(async () => {
      await Promise.all([...this.brokers.values()].map((broker) => broker.applyPolicyUpdates()));
    });
    this.virtualHostStore.setApplyListener(() => this.synchronizeVirtualHostsAfterUpdate());
    this.listener = createTcpServer((socket) => this.accept(socket));
    this.listener.on("error", this.onError);
    this.unixSocketPath = options.unixSocketPath;
    this.unixSocketListener = this.unixSocketPath === undefined
      ? undefined
      : createTcpServer((socket) => this.accept(socket, true));
    this.unixSocketListener?.on("error", this.onError);
    this.unixSocketBindPath = this.unixSocketPath === undefined
      ? undefined
      : temporaryUnixSocketPath(this.unixSocketPath);
    this.tlsListener = options.tls === undefined
      ? undefined
      : createTlsServer(options.tls.options, (socket) => this.accept(socket));
    this.tlsListener?.on("error", this.onError);
    this.tlsListener?.on("tlsClientError", this.onError);
    this.tlsListener?.on("connection", (socket) => this.trackSocket(socket));
    this.streamListener = streamPort === undefined
      ? undefined
      : createTcpServer((socket) => this.acceptStream(socket, streamHost, streamPort, false));
    this.streamListener?.on("error", this.onError);
    this.streamTlsListener = streamTlsPort === undefined || streamTlsOptions === undefined
      ? undefined
      : createTlsServer(streamTlsOptions, (socket) => this.acceptStream(socket, streamTlsHost, streamTlsPort, true));
    this.streamTlsListener?.on("error", this.onError);
    this.streamTlsListener?.on("tlsClientError", this.onError);
    this.streamTlsListener?.on("connection", (socket) => this.trackSocket(socket));
    this.mqttListener = mqttPort === undefined
      ? undefined
      : createTcpServer((socket) => this.acceptMqtt(socket, socket.remoteAddress, socket));
    this.mqttListener?.on("error", this.onError);
    this.mqttTlsListener = mqttTlsPort === undefined || mqttTlsOptions === undefined
      ? undefined
      : createTlsServer(mqttTlsOptions, (socket) => this.acceptMqtt(socket, socket.remoteAddress, socket));
    this.mqttTlsListener?.on("error", this.onError);
    this.mqttTlsListener?.on("tlsClientError", this.onError);
    this.mqttTlsListener?.on("connection", (socket) => this.trackSocket(socket));
    this.mqttWebSocketUpgradeServer = mqttWebSocketPort === undefined && mqttWebSocketTlsPort === undefined
      ? undefined
      : new WebSocketServer({
        noServer: true,
        path: "/ws",
        perMessageDeflate: false,
        maxPayload: Math.min(
          Math.max(mqttMaxPacketSize, mqttMaxUnauthenticatedPacketSize) + 4096,
          MAX_MESSAGE_SIZE_BYTES,
        ),
        handleProtocols: (protocols) => [...protocols].find((protocol) => (
          MQTT_WEB_SOCKET_SUBPROTOCOLS.has(protocol)
        )) ?? false,
      });
    this.mqttWebSocketListener = mqttWebSocketPort === undefined
      ? undefined
      : createHttpServer((_request, response) => {
        response.writeHead(426, { connection: "close", upgrade: "websocket" });
        response.end();
      });
    this.mqttWebSocketListener?.on("upgrade", (request, socket, head) => {
      this.acceptMqttWebSocketUpgrade(request, socket, head);
    });
    this.mqttWebSocketListener?.on("error", this.onError);
    this.mqttWebSocketListener?.on("connection", (socket) => this.trackSocket(socket));
    this.mqttWebSocketTlsListener = mqttWebSocketTlsPort === undefined || mqttWebSocketTlsOptions === undefined
      ? undefined
      : createHttpsServer(mqttWebSocketTlsOptions, (_request, response) => {
        response.writeHead(426, { connection: "close", upgrade: "websocket" });
        response.end();
      });
    this.mqttWebSocketTlsListener?.on("upgrade", (request, socket, head) => {
      this.acceptMqttWebSocketUpgrade(request, socket, head);
    });
    this.mqttWebSocketTlsListener?.on("error", this.onError);
    this.mqttWebSocketTlsListener?.on("tlsClientError", this.onError);
    this.mqttWebSocketTlsListener?.on("connection", (socket) => this.trackSocket(socket));
    const clusterPort = this.clusterMembers?.find((member) => member.id === options.cluster?.nodeId)?.port;
    const managementHandler = options.management === undefined
      ? undefined
      : createRabbitMqManagementHandler({
        maxMessageSize: this.settings.maxMessageSize,
        connectionMax: this.connectionMax,
        amqpConnectionCount: () => this.amqpConnections.size,
        localAlarms: () => this.localManagementAlarms(),
        clusterAlarms: () => this.readClusterManagementAlarms(),
        virtualHosts: this.activeVirtualHosts,
        clusterMemberCount: this.clusterMembers?.length ?? 1,
        streamManagementEnabled: options.stream !== undefined,
        virtualHostStore: this.virtualHostStore,
        metadataStoreInitialized: () => this.initialized,
        tlsCertificateListeners: () => [
          managementTlsCertificateListener("amqp/ssl", this.tlsListener, options.tls?.host ?? host, options.tls?.options),
          managementTlsCertificateListener("stream/ssl", this.streamTlsListener, streamTlsHost ?? host, streamTlsOptions),
          managementTlsCertificateListener("mqtt/ssl", this.mqttTlsListener, mqttTlsHost ?? mqttHost ?? host, mqttTlsOptions),
          managementTlsCertificateListener(
            "mqtt/websocket/ssl",
            this.mqttWebSocketTlsListener,
            mqttWebSocketTlsHost ?? mqttWebSocketHost ?? host,
            mqttWebSocketTlsOptions,
          ),
          managementTlsCertificateListener(
            "http/ssl",
            this.managementTlsListener,
            managementTlsHost ?? managementHost ?? host,
            managementTlsOptions,
          ),
        ].filter((listener): listener is RabbitMqManagementTlsCertificateListener => listener !== undefined),
        defaultQueueType: this.defaultQueueType,
        isVirtualHostTracingEnabled: (virtualHost) => this.brokers.get(virtualHost)?.isTracingEnabled() ?? false,
        setVirtualHostTracing: (virtualHost, enabled) => {
          const broker = this.brokers.get(virtualHost);
          if (broker === undefined) throw new RangeError("Virtual host " + virtualHost + " is not configured");
          broker.setTracingEnabled(enabled);
        },
        streamManagementDetails: () => this.readStreamManagementSnapshot(),
        closeStreamManagementConnection: (node, virtualHost, connectionName) => (
          this.closeStreamManagementConnection(node, virtualHost, connectionName)
        ),
        closeManagementConnection: (node, virtualHost, connectionName, reason) => (
          this.closeManagementConnection(node, virtualHost, connectionName, reason)
        ),
        managementNodes: (nodeName, includeTelemetry) => this.readManagementNodes(nodeName, includeTelemetry),
        quorumQueueStatus: (virtualHost, queue) => this.readManagementQuorumQueueStatus(virtualHost, queue),
        brokerForVirtualHost: (virtualHost) => this.brokers.get(virtualHost),
        changeQuorumQueueReplicaMembership: (virtualHost, queueName, node, add, membership) => {
          const broker = this.brokers.get(virtualHost);
          if (broker === undefined) throw new RangeError("Virtual host " + virtualHost + " is not configured");
          return broker.changeQuorumQueueReplicaMembership(queueName, node, add, membership);
        },
        authenticate: async (username, password, remoteAddress) => {
          if (username === "guest" && !(options.allowGuestRemote ?? false) && !isLoopbackAddress(remoteAddress)) {
            return undefined;
          }
          const authenticationProvider = this.settings.authenticationProvider;
          if (authenticationProvider !== undefined) {
            return authenticationProvider.authenticate({
              username,
              secret: password,
              mechanism: "PLAIN",
              ...(remoteAddress === undefined ? {} : { remoteAddress }),
            });
          }
          return this.authenticationStore.authenticate(username, password);
        },
        authenticationStore: this.authenticationStore,
        policyStore: this.policyStore,
        runtimeParameterStore: this.runtimeParameterStore,
        nodeName: options.cluster?.nodeId ?? "rabbit@localhost",
        listenerPorts: () => [
          { protocol: "amqp", port: boundPort(this.listener, port) },
          ...(this.tlsListener === undefined || tlsPort === undefined
            ? []
            : [{ protocol: "amqp/ssl", port: boundPort(this.tlsListener, tlsPort) }]),
          ...(this.streamListener === undefined || streamPort === undefined
            ? []
            : [{ protocol: "stream", port: boundPort(this.streamListener, streamPort) }]),
          ...(this.streamTlsListener === undefined || streamTlsPort === undefined
            ? []
            : [{ protocol: "stream/ssl", port: boundPort(this.streamTlsListener, streamTlsPort) }]),
          ...(this.mqttListener === undefined || mqttPort === undefined
            ? []
            : [{ protocol: "mqtt", port: boundPort(this.mqttListener, mqttPort) }]),
          ...(this.mqttTlsListener === undefined || mqttTlsPort === undefined
            ? []
            : [{ protocol: "mqtt/ssl", port: boundPort(this.mqttTlsListener, mqttTlsPort) }]),
          ...(this.mqttWebSocketListener === undefined || mqttWebSocketPort === undefined
            ? []
            : [{ protocol: "http/web-mqtt", port: boundPort(this.mqttWebSocketListener, mqttWebSocketPort) }]),
          ...(this.mqttWebSocketTlsListener === undefined || mqttWebSocketTlsPort === undefined
            ? []
            : [{ protocol: "https/web-mqtt", port: boundPort(this.mqttWebSocketTlsListener, mqttWebSocketTlsPort) }]),
          ...(this.managementListener === undefined || managementPort === undefined
            ? []
            : [{ protocol: "http", port: boundPort(this.managementListener, managementPort) }]),
          ...(this.managementTlsListener === undefined || managementTlsPort === undefined
            ? []
            : [{ protocol: "https", port: boundPort(this.managementTlsListener, managementTlsPort) }]),
          ...(clusterPort === undefined ? [] : [{ protocol: "clustering/ssl", port: clusterPort }]),
        ],
        isInService: () => this.listener.listening && !this.closeRequested && !this.closed,
        alarmReason: () => this.resourceAlarmReason,
        connectionStats: (visibleVirtualHosts) => {
          const connections = [...this.amqpConnections].filter((connection) => (
            connection.managementVirtualHost !== undefined
            && visibleVirtualHosts.has(connection.managementVirtualHost)
          ));
          const streamConnections = [...this.streamConnections].filter((connection) => (
            connection.managementVirtualHost !== undefined
            && visibleVirtualHosts.has(connection.managementVirtualHost)
          ));
          const mqttConnections = [...this.mqttConnections].filter((connection) => (
            connection.managementVirtualHost !== undefined
            && visibleVirtualHosts.has(connection.managementVirtualHost)
          ));
          return {
            connections: connections.length + streamConnections.length + mqttConnections.length,
            channels: connections.reduce((count, connection) => count + connection.managementChannelCount, 0),
          };
        },
        connectionDetails: (visibleVirtualHosts) => {
          const nodeName = options.cluster?.nodeId ?? "rabbit@localhost";
          return [
            ...[...this.amqpConnections]
              .map((connection) => connection.managementConnection(nodeName))
              .filter((connection) => connection !== undefined),
            ...[...this.streamConnections]
              .map((connection) => connection.managementConnection(nodeName))
              .filter((connection) => connection !== undefined),
            ...[...this.mqttConnections]
              .map((connection) => connection.managementConnection(nodeName))
              .filter((connection) => connection !== undefined),
          ].filter((connection) => visibleVirtualHosts.has(connection.virtualHost));
        },
        channelDetails: (visibleVirtualHosts) => {
          const nodeName = options.cluster?.nodeId ?? "rabbit@localhost";
          return [...this.amqpConnections]
            .flatMap((connection) => connection.managementChannels(nodeName))
            .filter((channel) => visibleVirtualHosts.has(channel.virtualHost));
        },
        consumerDetails: (visibleVirtualHosts) => {
          const nodeName = options.cluster?.nodeId ?? "rabbit@localhost";
          return [...this.amqpConnections]
            .flatMap((connection) => connection.managementConsumers(nodeName))
            .concat([...this.mqttConnections].flatMap((connection) => connection.managementConsumers(nodeName)))
            .filter((consumer) => visibleVirtualHosts.has(consumer.virtualHost));
        },
        unacknowledgedForQueue: (virtualHost, queueName) => [...this.amqpConnections]
          .filter((connection) => connection.managementVirtualHost === virtualHost)
          .reduce((count, connection) => count + connection.managementUnacknowledgedMessageCountForQueue(queueName), 0)
          + [...this.streamConnections]
            .filter((connection) => connection.managementVirtualHost === virtualHost)
            .reduce((count, connection) => count + connection.managementUnacknowledgedMessageCountForQueue(queueName), 0),
        onError: this.onError,
      });
    this.managementListener = managementPort === undefined || managementHandler === undefined
      ? undefined
      : createHttpServer(managementHandler);
    this.managementListener?.on("error", this.onError);
    this.managementTlsListener = managementTlsPort === undefined || managementTlsOptions === undefined || managementHandler === undefined
      ? undefined
      : createHttpsServer(managementTlsOptions, managementHandler);
    this.managementTlsListener?.on("error", this.onError);
    this.managementTlsListener?.on("tlsClientError", this.onError);
    this.host = host;
    this.port = port;
    this.tlsHost = options.tls === undefined ? undefined : options.tls.host ?? host;
    this.tlsPort = tlsPort;
    this.streamHost = streamHost;
    this.streamPort = streamPort;
    this.streamTlsHost = streamTlsHost;
    this.streamTlsPort = streamTlsPort;
    this.managementHost = managementHost;
    this.managementPort = managementPort;
    this.managementTlsHost = managementTlsHost;
    this.managementTlsPort = managementTlsPort;
    this.streamFrameMax = streamFrameMax;
    this.streamInitialFrameMax = streamInitialFrameMax;
    this.streamHeartbeat = streamHeartbeat;
    this.streamMaxSuperStreamPartitions = streamMaxSuperStreamPartitions;
    this.mqttHost = mqttHost;
    this.mqttPort = mqttPort;
    this.mqttTlsHost = mqttTlsHost;
    this.mqttTlsPort = mqttTlsPort;
    this.mqttWebSocketHost = mqttWebSocketHost;
    this.mqttWebSocketPort = mqttWebSocketPort;
    this.mqttWebSocketTlsHost = mqttWebSocketTlsHost;
    this.mqttWebSocketTlsPort = mqttWebSocketTlsPort;
    this.mqttVirtualHost = options.mqtt === undefined ? undefined : mqttVirtualHost;
    this.mqttAllowAnonymous = options.mqtt?.allowAnonymous ?? false;
    this.mqttPrefetch = mqttPrefetch;
    this.mqttMaxPacketSize = mqttMaxPacketSize;
    this.mqttMaxUnauthenticatedPacketSize = mqttMaxUnauthenticatedPacketSize;
    this.mqttTopicAliasMaximum = mqttTopicAliasMaximum;
    this.mqttMaxSessionExpiryIntervalSeconds = mqttMaxSessionExpiryIntervalSeconds;
  }

  private readonly host: string;
  private readonly port: number;

  listen(): Promise<AddressInfo> {
    if (this.closed || this.closeRequested) {
      return Promise.reject(new Error("RabbitMQ server is closed"));
    }
    if (this.listenOperation !== undefined) {
      return this.listenOperation;
    }
    const operation = this.startListening();
    this.listenOperation = operation;
    void operation.then(
      () => {
        if (this.listenOperation === operation) {
          this.listenOperation = undefined;
        }
      },
      () => {
        if (this.listenOperation === operation) {
          this.listenOperation = undefined;
        }
      },
    );
    return operation;
  }

  private async startListening(): Promise<AddressInfo> {
    await this.initialize();
    if (this.closeRequested || this.closed) {
      throw new Error("RabbitMQ server was closed before it started listening");
    }
    const listeners = [
      { server: this.listener, host: this.host, port: this.port },
      ...(this.tlsListener === undefined || this.tlsHost === undefined || this.tlsPort === undefined
        ? []
        : [{ server: this.tlsListener, host: this.tlsHost, port: this.tlsPort }]),
      ...(this.streamListener === undefined || this.streamHost === undefined || this.streamPort === undefined
        ? []
        : [{ server: this.streamListener, host: this.streamHost, port: this.streamPort }]),
      ...(this.streamTlsListener === undefined || this.streamTlsHost === undefined || this.streamTlsPort === undefined
        ? []
        : [{ server: this.streamTlsListener, host: this.streamTlsHost, port: this.streamTlsPort }]),
      ...(this.mqttListener === undefined || this.mqttHost === undefined || this.mqttPort === undefined
        ? []
        : [{ server: this.mqttListener, host: this.mqttHost, port: this.mqttPort }]),
      ...(this.mqttTlsListener === undefined || this.mqttTlsHost === undefined || this.mqttTlsPort === undefined
        ? []
        : [{ server: this.mqttTlsListener, host: this.mqttTlsHost, port: this.mqttTlsPort }]),
      ...(this.mqttWebSocketListener === undefined
        || this.mqttWebSocketHost === undefined
        || this.mqttWebSocketPort === undefined
        ? []
        : [{ server: this.mqttWebSocketListener, host: this.mqttWebSocketHost, port: this.mqttWebSocketPort }]),
      ...(this.mqttWebSocketTlsListener === undefined
        || this.mqttWebSocketTlsHost === undefined
        || this.mqttWebSocketTlsPort === undefined
        ? []
        : [{
          server: this.mqttWebSocketTlsListener,
          host: this.mqttWebSocketTlsHost,
          port: this.mqttWebSocketTlsPort,
        }]),
      ...(this.managementListener === undefined || this.managementHost === undefined || this.managementPort === undefined
        ? []
        : [{ server: this.managementListener, host: this.managementHost, port: this.managementPort }]),
      ...(this.managementTlsListener === undefined
        || this.managementTlsHost === undefined
        || this.managementTlsPort === undefined
        ? []
        : [{ server: this.managementTlsListener, host: this.managementTlsHost, port: this.managementTlsPort }]),
    ];
    const results = await Promise.allSettled(
      [
        ...listeners.map(({ server, host: listenerHost, port: listenerPort }) => (
          listenOn(server, listenerPort, listenerHost)
        )),
        ...(this.unixSocketListener === undefined || this.unixSocketPath === undefined
          ? []
          : [this.listenOnUnixSocket()]),
      ],
    );
    const failure = results.find((result): result is PromiseRejectedResult => result.status === "rejected");
    if (failure !== undefined) {
      await this.closeListeners();
      throw failure.reason;
    }
    if (this.closeRequested || this.closed) {
      await this.closeListeners();
      throw new Error("RabbitMQ server was closed before it started listening");
    }
    const address = this.address();
    if (address === null || typeof address === "string") {
      await this.closeListeners();
      throw new Error("RabbitMQ server has no TCP address");
    }
    this.resourceAlarmMonitor.start();
    for (const broker of this.brokers.values()) {
      void broker.recoverClusterConsumersAfterStartup().catch((error: unknown) => {
        try {
          this.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {
          // Startup recovery errors are isolated from listener startup.
        }
      });
    }
    return address;
  }

  address(): AddressInfo | string | null {
    return this.listener.address();
  }

  tlsAddress(): AddressInfo | string | null {
    return this.tlsListener?.address() ?? null;
  }

  streamAddress(): AddressInfo | string | null {
    return this.streamListener?.address() ?? null;
  }

  streamTlsAddress(): AddressInfo | string | null {
    return this.streamTlsListener?.address() ?? null;
  }

  mqttAddress(): AddressInfo | string | null {
    return this.mqttListener?.address() ?? null;
  }

  mqttTlsAddress(): AddressInfo | string | null {
    return this.mqttTlsListener?.address() ?? null;
  }

  mqttWebSocketAddress(): AddressInfo | string | null {
    return this.mqttWebSocketListener?.address() ?? null;
  }

  mqttWebSocketTlsAddress(): AddressInfo | string | null {
    return this.mqttWebSocketTlsListener?.address() ?? null;
  }

  managementAddress(): AddressInfo | string | null {
    return this.managementListener?.address() ?? null;
  }

  managementTlsAddress(): AddressInfo | string | null {
    return this.managementTlsListener?.address() ?? null;
  }

  unixSocketAddress(): string | null {
    if (this.unixSocketListener?.listening !== true || this.unixSocketIdentity === undefined) {
      return null;
    }
    return this.unixSocketPath ?? null;
  }

  getBroker(virtualHost: string): BrokerState {
    const broker = this.brokers.get(virtualHost);
    if (broker === undefined) {
      throw new RangeError("Virtual host " + virtualHost + " is not configured");
    }
    return broker;
  }

  private createVirtualHostBroker(virtualHost: RabbitMqVirtualHost): BrokerState {
    const cluster = this.brokerStateOptions.cluster;
    return new BrokerState(this.onError, {
      ...this.brokerStateOptions,
      virtualHost: virtualHost.name,
      defaultQueueType: virtualHost.defaultQueueType,
      resolveQueuePolicyArguments: (queueName, queueType, argumentsTable) => this.policyStore.resolveQueueArguments(
        virtualHost.name,
        queueName,
        queueType,
        argumentsTable,
      ),
      resolveExchangePolicyArguments: (exchangeName, argumentsTable) => this.policyStore.resolveExchangeArguments(
        virtualHost.name,
        exchangeName,
        argumentsTable,
      ),
      getVirtualHostQueueLimit: () => this.runtimeParameterStore.getVirtualHostLimit(virtualHost.name, "max-queues"),
      ...(cluster === undefined
        ? {}
        : {
          cluster: {
            ...cluster,
            virtualHost: virtualHost.name,
            virtualHostGeneration: virtualHost.generation,
          },
        }),
    });
  }

  private prepareVirtualHostsForInitialization(): void {
    const definitions = this.virtualHostStore.list();
    const names = definitions.map((virtualHost) => virtualHost.name);
    for (const virtualHost of definitions) {
      let broker = this.brokers.get(virtualHost.name);
      if (broker === undefined || this.brokerVirtualHostGenerations.get(virtualHost.name) !== virtualHost.generation) {
        broker?.stop();
        broker = this.createVirtualHostBroker(virtualHost);
        this.brokers.set(virtualHost.name, broker);
        this.brokerVirtualHostGenerations.set(virtualHost.name, virtualHost.generation);
        if (virtualHost.name === "/") this.broker = broker;
      } else {
        broker.defaultQueueType = virtualHost.defaultQueueType;
      }
    }
    for (const [virtualHost, broker] of this.brokers) {
      if (names.includes(virtualHost)) continue;
      broker.stop();
      this.brokers.delete(virtualHost);
      this.brokerVirtualHostGenerations.delete(virtualHost);
    }
    this.activeVirtualHosts.splice(0, this.activeVirtualHosts.length, ...names);
    this.authenticationStore.setVirtualHosts(names);
    this.policyStore.setVirtualHosts(names);
    this.runtimeParameterStore.setVirtualHosts(names);
  }

  private async synchronizeVirtualHostsAfterUpdate(): Promise<void> {
    const definitions = this.virtualHostStore.list();
    const names = definitions.map((virtualHost) => virtualHost.name);
    const desired = new Set(names);
    for (const virtualHost of definitions) {
      let broker = this.brokers.get(virtualHost.name);
      if (broker === undefined) {
        broker = this.createVirtualHostBroker(virtualHost);
        this.brokers.set(virtualHost.name, broker);
        this.brokerVirtualHostGenerations.set(virtualHost.name, virtualHost.generation);
        if (virtualHost.name === "/") this.broker = broker;
        if (this.initialized) await this.openVirtualHostBroker(virtualHost.name, broker);
      } else {
        broker.defaultQueueType = virtualHost.defaultQueueType;
        this.brokerVirtualHostGenerations.set(virtualHost.name, virtualHost.generation);
      }
    }

    const removed = this.activeVirtualHosts.filter((virtualHost) => !desired.has(virtualHost));
    for (const virtualHost of removed) {
      await this.closeVirtualHostConnections(virtualHost);
      await this.authenticationStore.removeVirtualHost(virtualHost);
      await this.policyStore.removeVirtualHost(virtualHost);
      await this.runtimeParameterStore.removeVirtualHost(virtualHost);
      const broker = this.brokers.get(virtualHost);
      if (broker !== undefined) {
        broker.stop();
        await broker.closeCluster();
        const journal = this.journals.get(virtualHost);
        if (journal !== undefined) {
          await journal.close(virtualHost === "/" ? createEmptySnapshot() : await broker.persistentSnapshot());
          this.journals.delete(virtualHost);
        }
        this.brokers.delete(virtualHost);
        this.brokerVirtualHostGenerations.delete(virtualHost);
      }
      this.mqttRetainedStores.delete(virtualHost);
      if (this.dataDirectory !== undefined && virtualHost !== "/") {
        await rm(getVirtualHostDataDirectory(this.dataDirectory, virtualHost), { recursive: true, force: true });
      }
    }

    this.activeVirtualHosts.splice(0, this.activeVirtualHosts.length, ...names);
    this.authenticationStore.setVirtualHosts(names);
    this.policyStore.setVirtualHosts(names);
    this.runtimeParameterStore.setVirtualHosts(names);
  }

  private async openVirtualHostBroker(virtualHost: string, broker: BrokerState): Promise<void> {
    const dataDirectory = this.dataDirectory;
    if (dataDirectory !== undefined) {
      const journal = new RabbitMqJournal(getVirtualHostDataDirectory(dataDirectory, virtualHost));
      try {
        const snapshot = await journal.open();
        broker.restorePersistentState(snapshot);
        await broker.attachJournal(journal);
        this.journals.set(virtualHost, journal);
      } catch (error) {
        await journal.abort().catch(() => undefined);
        this.brokers.delete(virtualHost);
        throw error;
      }
    }
    await broker.initializeCluster();
  }

  private async closeVirtualHostConnections(virtualHost: string): Promise<void> {
    const nodeName = this.clusterNode?.nodeId ?? "rabbit@localhost";
    for (const connection of [...this.amqpConnections]) {
      if (connection.managementConnection(nodeName)?.virtualHost === virtualHost) {
        await connection.closeForManagement("Virtual host was deleted");
      }
    }
    for (const connection of [...this.mqttConnections]) {
      if (connection.managementConnection(nodeName)?.virtualHost === virtualHost) {
        await connection.closeForManagement("Virtual host was deleted");
      }
    }
    for (const connection of [...this.streamConnections]) {
      if (connection.managementConnection(nodeName)?.virtualHost === virtualHost) {
        connection.closeForManagement();
      }
    }
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    if (this.closed) {
      return Promise.resolve();
    }
    if (this.closeOperation !== undefined) {
      return this.closeOperation;
    }
    this.closeRequested = true;
    const operation = this.closeResources();
    this.closeOperation = operation;
    void operation.then(
      () => {
        this.closed = true;
        if (this.closeOperation === operation) {
          this.closeOperation = undefined;
        }
      },
      () => {
        this.closed = true;
        if (this.closeOperation === operation) {
          this.closeOperation = undefined;
        }
      },
    );
    return operation;
  }

  private async closeResources(): Promise<void> {
    if (this.userLimitLeaseRenewalTimer !== undefined) {
      clearInterval(this.userLimitLeaseRenewalTimer);
      this.userLimitLeaseRenewalTimer = undefined;
    }
    if (this.virtualHostConnectionLeaseRenewalTimer !== undefined) {
      clearInterval(this.virtualHostConnectionLeaseRenewalTimer);
      this.virtualHostConnectionLeaseRenewalTimer = undefined;
    }
    this.resourceAlarmMonitor.stop();
    for (const connection of this.mqttConnections) connection.shutdown();
    const pendingListen = this.listenOperation;
    if (pendingListen !== undefined) {
      await pendingListen.catch(() => undefined);
    }
    await this.closeListeners();
    await Promise.all([...this.activeConnections]);
    await Promise.all([...this.brokers.values()].map((broker) => broker.finishSettlements(2_000)));
    for (const broker of this.brokers.values()) {
      broker.stop();
    }
    const failures: unknown[] = [];
    try {
      await this.clusterNode?.close();
    } catch (error) {
      failures.push(error);
    }
    const journalResults = await Promise.allSettled([...this.journals].map(async ([virtualHost, journal]) => {
      const broker = this.brokers.get(virtualHost);
      if (broker !== undefined) {
        await journal.close(await broker.persistentSnapshot());
      }
    }));
    this.journals.clear();
    failures.push(...journalResults
      .filter((result): result is PromiseRejectedResult => result.status === "rejected")
      .map((result) => result.reason));
    if (failures.length > 0) {
      throw new AggregateError(failures, "RabbitMQ server shutdown failed");
    }
  }

  private async closeListeners(): Promise<void> {
    const listeners = [
      this.listener,
      ...(this.tlsListener === undefined ? [] : [this.tlsListener]),
      ...(this.streamListener === undefined ? [] : [this.streamListener]),
      ...(this.streamTlsListener === undefined ? [] : [this.streamTlsListener]),
      ...(this.mqttListener === undefined ? [] : [this.mqttListener]),
      ...(this.mqttTlsListener === undefined ? [] : [this.mqttTlsListener]),
      ...(this.mqttWebSocketListener === undefined ? [] : [this.mqttWebSocketListener]),
      ...(this.mqttWebSocketTlsListener === undefined ? [] : [this.mqttWebSocketTlsListener]),
      ...(this.managementListener === undefined ? [] : [this.managementListener]),
      ...(this.managementTlsListener === undefined ? [] : [this.managementTlsListener]),
      ...(this.unixSocketListener === undefined ? [] : [this.unixSocketListener]),
    ];
    const closing = listeners
      .filter((listener) => listener.listening)
      .map((listener) => closeListener(listener));
    for (const socket of this.sockets) {
      socket.destroy();
    }
    try {
      await Promise.all(closing);
    } finally {
      await this.removeOwnedUnixSocketFile();
    }
  }

  private async listenOnUnixSocket(): Promise<void> {
    const listener = this.unixSocketListener;
    const socketPath = this.unixSocketPath;
    const bindPath = this.unixSocketBindPath;
    if (listener === undefined || socketPath === undefined || bindPath === undefined) {
      return;
    }
    try {
      await listenOnPath(listener, bindPath);
    } catch (error) {
      if (errorCode(error) !== "EINVAL") throw error;
      const invalid = new Error(
        "EINVAL - Unix socket path is not usable on this system, it may be too long: " + socketPath,
        { cause: error },
      );
      Object.assign(invalid, { code: "EINVAL" });
      throw invalid;
    }
    const stat = await lstat(bindPath, { bigint: true });
    if (!stat.isSocket()) {
      throw new Error("Unix socket listener path does not refer to a socket");
    }
    try {
      await link(bindPath, socketPath);
    } catch (error) {
      if (errorCode(error) === "EEXIST") {
        const collision = new Error("EADDRINUSE - Unix socket path is already in use: " + socketPath);
        Object.assign(collision, { code: "EADDRINUSE" });
        throw collision;
      }
      throw error;
    }
    this.unixSocketIdentity = { device: stat.dev, inode: stat.ino };
    await unlink(bindPath);
  }

  private async removeOwnedUnixSocketFile(): Promise<void> {
    const socketPath = this.unixSocketPath;
    if (this.unixSocketListener?.listening === true) {
      return;
    }
    const identity = this.unixSocketIdentity;
    this.unixSocketIdentity = undefined;
    if (socketPath === undefined || identity === undefined) {
      return;
    }
    try {
      const stat = await lstat(socketPath, { bigint: true });
      if (stat.isSocket() && stat.dev === identity.device && stat.ino === identity.inode) {
        await unlink(socketPath);
      }
    } catch (error) {
      if (errorCode(error) !== "ENOENT") {
        throw error;
      }
    }
  }

  private async initialize(): Promise<void> {
    if (this.initialized) {
      return;
    }
    if (this.initialization !== undefined) {
      await this.initialization;
      return;
    }
    const initialization = (async () => {
      await this.virtualHostStore.initialize(this.dataDirectory);
      this.prepareVirtualHostsForInitialization();
      await Promise.all([
        this.authenticationStore.initialize(this.dataDirectory),
        this.policyStore.initialize(this.dataDirectory),
        this.runtimeParameterStore.initialize(this.dataDirectory),
      ]);
      if (this.dataDirectory === undefined) {
        this.initialized = true;
        return;
      }

      const opened = new Map<string, {
        journal: RabbitMqJournal;
        snapshot: Awaited<ReturnType<RabbitMqJournal["open"]>>;
      }>();
      const restoredBrokers = new Set<BrokerState>();
      try {
        for (const virtualHost of this.brokers.keys()) {
          const journal = new RabbitMqJournal(getVirtualHostDataDirectory(this.dataDirectory, virtualHost));
          const snapshot = await journal.open();
          opened.set(virtualHost, { journal, snapshot });
        }

        for (const { snapshot } of opened.values()) {
          new BrokerState(this.onError).restorePersistentState(snapshot);
        }

        for (const [virtualHost, broker] of this.brokers) {
          const openedJournal = opened.get(virtualHost);
          if (openedJournal === undefined) {
            throw new Error("RabbitMQ journal was not opened for virtual host " + virtualHost);
          }
          restoredBrokers.add(broker);
          broker.restorePersistentState(openedJournal.snapshot);
          await broker.attachJournal(openedJournal.journal);
          this.journals.set(virtualHost, openedJournal.journal);
        }
        await this.clusterNode?.start();
        const startDeadline = Date.now() + this.clusterStartTimeoutMs;
        if (this.clusterNode !== undefined) {
          const members = this.clusterMembers;
          if (members === undefined) throw new Error("Cluster members were not configured");
          this.authenticationClusterGroup = await this.clusterNode.createGroup({
            groupId: "rabbitmq-authentication-store",
            members: members.map((member) => member.id),
            onApply: (command) => this.authenticationStore.applyReplicatedCommand(command),
          });
          this.policyClusterGroup = await this.clusterNode.createGroup({
            groupId: "rabbitmq-policy-store",
            members: members.map((member) => member.id),
            onApply: (command) => isRuntimeParameterGroupCommand(command)
              ? this.runtimeParameterStore.applyReplicatedCommand(command)
              : this.policyStore.applyReplicatedCommand(command),
          });
          this.virtualHostClusterGroup = await this.clusterNode.createGroup({
            groupId: "rabbitmq-virtual-host-store",
            members: members.map((member) => member.id),
            onApply: (command) => this.virtualHostStore.applyReplicatedCommand(command),
          });
          this.virtualHostStore.setCommandSubmitter(async (command) => {
            const group = this.virtualHostClusterGroup;
            if (group === undefined) throw new Error("Cluster virtual host store is not initialized");
            await group.propose(Buffer.from(JSON.stringify({ version: 1, command }), "utf8"));
          });
          this.runtimeParameterStore.setCommandSubmitter(async (command) => {
            const group = this.policyClusterGroup;
            if (group === undefined) throw new Error("Cluster runtime parameter store is not initialized");
            const result = await group.propose(Buffer.from(JSON.stringify({ version: 1, command }), "utf8"));
            return result.value;
          });
          this.policyStore.setCommandSubmitter(async (command) => {
            const group = this.policyClusterGroup;
            if (group === undefined) throw new Error("Cluster policy store is not initialized");
            await group.propose(Buffer.from(JSON.stringify({ version: 1, command }), "utf8"));
          });
          this.authenticationStore.setCommandSubmitter(async (command) => {
            const group = this.authenticationClusterGroup;
            if (group === undefined) throw new Error("Cluster authentication store is not initialized");
            const result = await group.propose(Buffer.from(JSON.stringify({ version: 1, command }), "utf8"));
            return result.value;
          });
          await this.waitForClusterMajority(startDeadline, [
            this.authenticationClusterGroup,
            this.policyClusterGroup,
            this.virtualHostClusterGroup,
          ]);
          await this.retryDuringStart(startDeadline, () => (
            this.authenticationStore.clearRuntimeUserLimitLeases()
          ));
          this.userLimitLeaseRenewalTimer = setInterval(() => {
            void this.authenticationStore.renewRuntimeUserLimitLeases().catch((error: unknown) => {
              this.onError(error instanceof Error ? error : new Error(String(error)));
            });
          }, USER_LIMIT_LEASE_RENEWAL_INTERVAL_MS);
          this.userLimitLeaseRenewalTimer.unref();
          this.virtualHostConnectionLeaseRenewalTimer = setInterval(() => {
            void this.runtimeParameterStore.renewRuntimeVirtualHostConnectionLeases().catch((error: unknown) => {
              this.onError(error instanceof Error ? error : new Error(String(error)));
            });
          }, USER_LIMIT_LEASE_RENEWAL_INTERVAL_MS);
          this.virtualHostConnectionLeaseRenewalTimer.unref();
        }
        for (const [virtualHost, broker] of this.brokers) {
          if (this.dataDirectory !== undefined && !this.journals.has(virtualHost)) {
            await this.openVirtualHostBroker(virtualHost, broker);
          }
        }
        await Promise.all([...this.brokers.values()].map((broker) => (
          this.retryDuringStart(startDeadline, () => broker.initializeCluster())
        )));
        this.initialized = true;
      } catch (error) {
        await Promise.all(
          [...restoredBrokers].map((broker) => broker[RESET_FAILED_INITIALIZATION]()),
        );
        await Promise.all([...opened.values()].map(({ journal }) => journal.abort().catch(() => undefined)));
        this.journals.clear();
        throw error;
      }
    })();
    this.initialization = initialization;
    try {
      await initialization;
    } finally {
      this.initialization = undefined;
    }
  }

  /** Without a majority of the members a node can neither read nor change what the cluster shares. */
  private async waitForClusterMajority(deadline: number, groups: readonly RabbitMqRaftGroup[]): Promise<void> {
    const reportAt = Date.now() + CLUSTER_START_REPORT_MS;
    let reported = false;
    for (const group of groups) {
      while (true) {
        const status = await group.status();
        if (status?.role === "leader" || (status !== null && status.lead != null)) break;
        this.requireStarting();
        if (Date.now() >= deadline) {
          throw new Error("RabbitMQ node could not start: a majority of the cluster members is not available");
        }
        if (!reported && Date.now() >= reportAt) {
          reported = true;
          this.reportStartProblem(new Error("RabbitMQ node is waiting for a majority of the cluster members"));
        }
        await new Promise<void>((resolve) => setTimeout(resolve, 25));
      }
    }
  }

  private async retryDuringStart(deadline: number, operation: () => Promise<void>): Promise<void> {
    while (true) {
      try {
        await operation();
        return;
      } catch (error) {
        this.requireStarting();
        if (Date.now() >= deadline || !isTransientRaftError(error)) throw error;
        this.reportStartProblem(error);
        await new Promise<void>((resolve) => setTimeout(resolve, 100));
      }
    }
  }

  private requireStarting(): void {
    if (this.closeRequested || this.closed) {
      throw new Error("RabbitMQ server was closed before it started listening");
    }
  }

  private reportStartProblem(error: unknown): void {
    try {
      this.onError(error instanceof Error ? error : new Error(String(error)));
    } catch {
      // Error reporting is isolated from the start.
    }
  }

  private accept(socket: Socket, isUnixDomainSocket = false): void {
    if (this.amqpConnections.size >= this.connectionMax) {
      socket.destroy();
      return;
    }
    this.trackSocket(socket);
    const connection = new AmqpConnection(
      socket,
      this.broker,
      this.settings,
      (virtualHost) => this.getBroker(virtualHost),
      isUnixDomainSocket,
    );
    this.amqpConnections.add(connection);
    void connection.setResourceAlarm(this.resourceAlarmReason).catch((error: unknown) => {
      this.onError(error instanceof Error ? error : new Error(String(error)));
    });
    const running = connection.run().catch((error: unknown) => {
      this.onError(error instanceof Error ? error : new Error(String(error)));
    });
    this.activeConnections.add(running);
    void running.finally(() => {
      this.activeConnections.delete(running);
      this.amqpConnections.delete(connection);
    });
  }

  private acceptStream(socket: Socket, host = this.streamHost, port = this.streamPort, secure = false): void {
    this.trackSocket(socket);
    const frameMax = this.streamFrameMax;
    const initialFrameMax = this.streamInitialFrameMax;
    const heartbeat = this.streamHeartbeat;
    if (
      host === undefined
      || port === undefined
      || frameMax === undefined
      || initialFrameMax === undefined
      || heartbeat === undefined
    ) {
      socket.destroy(new Error("RabbitMQ Stream listener is missing its settings"));
      return;
    }
    const connection = new RabbitMqStreamConnection(socket, {
      host,
      port,
      frameMax,
      initialFrameMax,
      heartbeat,
      secure,
      maxMessageSize: this.settings.maxMessageSize,
      maxSuperStreamPartitions: this.streamMaxSuperStreamPartitions,
      handshakeTimeoutMs: this.settings.handshakeTimeoutMs,
      authenticationStore: this.authenticationStore,
      runtimeParameterStore: this.runtimeParameterStore,
      nodeName: this.clusterNode?.nodeId ?? "rabbit@localhost",
      ...(this.settings.authenticationProvider === undefined
        ? {}
        : { authenticationProvider: this.settings.authenticationProvider }),
      allowGuestRemote: this.settings.allowGuestRemote,
      virtualHosts: this.settings.virtualHosts,
      ...(this.clusterMembers === undefined ? {} : { clusterMembers: this.clusterMembers }),
      ...(this.clusterNode === undefined ? {} : { clusterNodeId: this.clusterNode.nodeId }),
      brokerForVirtualHost: (virtualHost) => this.getBroker(virtualHost),
      onError: this.onError,
    });
    this.streamConnections.add(connection);
    const running = connection.run().catch((error: unknown) => {
      this.onError(error instanceof Error ? error : new Error(String(error)));
    });
    this.activeConnections.add(running);
    void running.finally(() => {
      this.activeConnections.delete(running);
      this.streamConnections.delete(connection);
    });
  }

  private acceptMqttWebSocketUpgrade(request: IncomingMessage, socket: Duplex, head: Buffer): void {
    if (this.closeRequested || this.closed) {
      socket.destroy();
      return;
    }
    const websocketServer = this.mqttWebSocketUpgradeServer;
    if (websocketServer === undefined) {
      socket.destroy();
      return;
    }
    let pathname: string;
    try {
      pathname = new URL(request.url ?? "/", "http://localhost").pathname;
    } catch {
      socket.end("HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
      return;
    }
    if (pathname !== "/ws") {
      socket.end("HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
      return;
    }
    const protocolHeader = request.headers["sec-websocket-protocol"];
    const protocols = (Array.isArray(protocolHeader) ? protocolHeader.join(",") : protocolHeader ?? "")
      .split(",")
      .map((protocol) => protocol.trim());
    if (!protocols.some((protocol) => MQTT_WEB_SOCKET_SUBPROTOCOLS.has(protocol))) {
      socket.end("HTTP/1.1 400 Bad Request\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
      return;
    }
    try {
      websocketServer.handleUpgrade(request, socket, head, (websocket) => {
        const remoteAddress = request.socket.remoteAddress;
        this.acceptMqtt(new RabbitMqMqttWebSocketTransport(websocket, remoteAddress), remoteAddress, request.socket);
      });
    } catch (error) {
      this.onError(error instanceof Error ? error : new Error(String(error)));
      socket.destroy();
    }
  }

  private acceptMqtt(
    socket: Duplex & { destroySoon?: () => void },
    remoteAddress?: string,
    networkSocket?: Socket,
  ): void {
    this.trackSocket(socket);
    const virtualHost = this.mqttVirtualHost;
    if (virtualHost === undefined) {
      socket.destroy(new Error("MQTT listener is missing its virtual host"));
      return;
    }
    const broker = this.brokers.get(virtualHost);
    if (broker === undefined) {
      socket.destroy(new Error("MQTT virtual host is unavailable"));
      return;
    }
    let retainedStore = this.mqttRetainedStores.get(virtualHost);
    if (retainedStore === undefined) {
      retainedStore = new RabbitMqMqttRetainedStore(broker, "mqtt-retained:" + virtualHost);
      this.mqttRetainedStores.set(virtualHost, retainedStore);
    }
    const mqttRemoteAddress = remoteAddress ?? networkSocket?.remoteAddress;
    const connection = new RabbitMqMqttConnection(socket, {
      broker,
      settings: this.settings,
      virtualHost,
      allowAnonymous: this.mqttAllowAnonymous,
      prefetch: this.mqttPrefetch,
      maxPacketSize: this.mqttMaxPacketSize,
      maxUnauthenticatedPacketSize: this.mqttMaxUnauthenticatedPacketSize,
      topicAliasMaximum: this.mqttTopicAliasMaximum,
      maxSessionExpiryIntervalSeconds: this.mqttMaxSessionExpiryIntervalSeconds,
      retainedStore,
      ...(mqttRemoteAddress === undefined ? {} : { remoteAddress: mqttRemoteAddress }),
      ...(networkSocket?.remotePort === undefined ? {} : { remotePort: networkSocket.remotePort }),
      ...(networkSocket?.localAddress === undefined ? {} : { localAddress: networkSocket.localAddress }),
      ...(networkSocket?.localPort === undefined ? {} : { localPort: networkSocket.localPort }),
      secure: networkSocket instanceof TLSSocket || socket instanceof TLSSocket,
      onError: this.onError,
      onSessionStart: (key, activeConnection, cleanStart) => (
        this.registerMqttSession(key, activeConnection, cleanStart)
      ),
      onSessionEnd: (key, activeConnection) => this.unregisterMqttSession(key, activeConnection),
    });
    this.mqttConnections.add(connection);
    const running = connection.run().catch((error: unknown) => {
      try {
        this.onError(error instanceof Error ? error : new Error(String(error)));
      } catch {
        // Error reporting is isolated from MQTT connection cleanup.
      }
    });
    this.activeConnections.add(running);
    void running.finally(() => {
      this.activeConnections.delete(running);
      this.mqttConnections.delete(connection);
    });
  }

  private async registerMqttSession(
    key: string,
    connection: RabbitMqMqttConnection,
    cleanStart: boolean,
  ): Promise<void> {
    const virtualHost = this.mqttVirtualHost;
    const broker = virtualHost === undefined ? undefined : this.brokers.get(virtualHost);
    if (broker !== undefined) {
      for (const queueName of connection.mqttSessionQueueNames) {
        if (!broker.hasQueue(queueName)) continue;
        const resumed = await broker.setQueueExpirationDeadline(queueName, undefined);
        if (!resumed && broker.hasQueue(queueName)) {
          await broker.deleteQueue(queueName, "mqtt-session-expiry", false, false);
        }
      }
    }
    const previous = this.mqttSessions.get(key);
    this.mqttSessions.set(key, connection);
    if (previous !== undefined && previous !== connection) {
      const publishWillImmediately = cleanStart
        || previous.mqttSessionExpirySeconds === 0
        || previous.mqttWillDelaySeconds === 0;
      await previous.closeForSessionTakeover(publishWillImmediately);
    }
  }

  private unregisterMqttSession(key: string, connection: RabbitMqMqttConnection): void {
    if (this.mqttSessions.get(key) !== connection) return;
    this.mqttSessions.delete(key);
    const expirySeconds = connection.mqttSessionExpirySeconds;
    const virtualHost = this.mqttVirtualHost;
    if (expirySeconds === undefined || expirySeconds === 0 || virtualHost === undefined) {
      return;
    }
    const broker = this.brokers.get(virtualHost);
    if (broker === undefined) return;
    const expiresAt = BigInt(Date.now()) + BigInt(expirySeconds) * 1_000n;
    void Promise.all(connection.mqttSessionQueueNames.map((queueName) => (
      broker.setQueueExpirationDeadline(queueName, expiresAt)
    ))).catch((error: unknown) => {
      try {
        this.onError(error instanceof Error ? error : new Error(String(error)));
      } catch {
        // Error reporting is isolated from session expiration.
      }
    });
  }

  private updateResourceAlarm(reason: RabbitMqResourceAlarmReason): void {
    this.resourceAlarmReason = reason;
    for (const connection of this.amqpConnections) {
      void connection.setResourceAlarm(reason).catch((error: unknown) => {
        this.onError(error instanceof Error ? error : new Error(String(error)));
      });
    }
  }

  private isAmqp10SoleConnectionActive(probe: RabbitMqAmqp10SoleConnectionProbe): boolean {
    for (const connection of this.amqpConnections) {
      if (connection.isAmqp10SoleConnectionActive(probe)) return true;
    }
    return false;
  }

  private localStreamManagementSnapshot(): RabbitMqStreamManagementSnapshot {
    const nodeName = this.clusterNode?.nodeId ?? "rabbit@localhost";
    const snapshots = [...this.streamConnections].map((connection) => connection.managementSnapshot(nodeName));
    return {
      connections: snapshots.flatMap((snapshot) => snapshot.connections),
      publishers: snapshots.flatMap((snapshot) => snapshot.publishers),
      consumers: snapshots.flatMap((snapshot) => snapshot.consumers),
    };
  }

  private async readManagementNodes(
    requestedNode?: string,
    includeTelemetry = false,
  ): Promise<readonly {
    readonly name: string;
    readonly type: "disc";
    readonly running: boolean;
    readonly being_drained: boolean;
    readonly memory?: RabbitMqManagementNodeMemory | "not_available";
    readonly binary?: RabbitMqManagementNodeBinary | "not_available";
  }[]> {
    const nodeName = this.clusterNode?.nodeId ?? "rabbit@localhost";
    const clusterNode = this.clusterNode;
    const configuredMemberIds = clusterNode?.clusterMemberIds() ?? [nodeName];
    if (requestedNode !== undefined && !configuredMemberIds.includes(requestedNode)) return [];
    const memberIds = requestedNode === undefined ? configuredMemberIds : [requestedNode];
    return await Promise.all(memberIds.map(async (name) => {
      let running = name === nodeName && this.listener.listening && !this.closeRequested && !this.closed;
      let telemetry: {
        readonly memory: RabbitMqManagementNodeMemory | "not_available";
        readonly binary: RabbitMqManagementNodeBinary | "not_available";
      } | undefined = name === nodeName && includeTelemetry
        ? this.localManagementNodeTelemetry()
        : undefined;
      if (name !== nodeName && clusterNode !== undefined) {
        try {
          const snapshot = await clusterNode.queryManagementSnapshot(name, {
            collection: "node-status",
            offset: 0,
            limit: 1,
            ...(includeTelemetry ? { telemetry: true } : {}),
          });
          running = snapshot !== null
            && typeof snapshot === "object"
            && !Array.isArray(snapshot)
            && (snapshot as Record<string, unknown>).running === true;
          if (includeTelemetry && snapshot !== null && typeof snapshot === "object" && !Array.isArray(snapshot)) {
            const remote = snapshot as Record<string, unknown>;
            telemetry = {
              memory: remote.memory as RabbitMqManagementNodeMemory | "not_available",
              binary: remote.binary as RabbitMqManagementNodeBinary | "not_available",
            };
          }
        } catch {
          running = false;
          if (includeTelemetry) telemetry = {
            memory: "not_available",
            binary: "not_available",
          };
        }
      }
      return {
        name,
        type: "disc" as const,
        running,
        being_drained: false,
        ...(telemetry === undefined ? {} : telemetry),
      };
    }));
  }

  private async localManagementQuorumQueueSnapshot(query: Extract<
    RabbitMqRaftManagementSnapshotQuery,
    { readonly collection: "quorum-queue-status" }
  >): Promise<unknown> {
    const broker = this.brokers.get(query.vhost);
    if (broker === undefined) return null;
    const queue = broker.findQueue(query.queueName);
    if (queue?.queueType !== "quorum" || queue.quorumGroupId !== query.groupId) return null;
    const group = this.clusterNode?.getGroup(query.groupId);
    return group === undefined ? null : await group.managementStatus();
  }

  private async readManagementQuorumQueueStatus(
    virtualHost: string,
    queue: QueueRecord,
  ): Promise<readonly { readonly [key: string]: string | number }[]> {
    const nodeName = this.clusterNode?.nodeId ?? "rabbit@localhost";
    const groupId = queue.quorumGroupId;
    const memberIds = [...(queue.quorumMemberIds ?? [nodeName])].sort();
    const placementTag = quorumQueuePlacementTag(queue, this.quorumMemberPlacementTag);
    const availabilityZone = (memberId: string): string | undefined => placementTag === undefined
      ? undefined
      : this.clusterMembers?.find((member) => member.id === memberId)?.tags?.[placementTag] ?? "";
    return await Promise.all(memberIds.map(async (memberId) => {
      if (groupId === undefined || this.clusterNode === undefined) {
        return quorumQueueStatusRow(memberId, undefined, availabilityZone(memberId));
      }
      try {
        const snapshot = await this.clusterNode.queryManagementSnapshot(memberId, {
          collection: "quorum-queue-status",
          vhost: virtualHost,
          queueName: queue.name,
          groupId,
          offset: 0,
          limit: 1,
        });
        return quorumQueueStatusRow(memberId, snapshot, availabilityZone(memberId));
      } catch {
        return quorumQueueStatusUnavailableRow(memberId, "nodedown", "", availabilityZone(memberId));
      }
    }));
  }

  private localManagementNodeTelemetry(): {
    readonly memory: RabbitMqManagementNodeMemory;
    readonly binary: RabbitMqManagementNodeBinary;
  } {
    const usage = process.memoryUsage();
    return {
      memory: {
        total: usage.rss,
        rss: usage.rss,
        heapTotal: usage.heapTotal,
        heapUsed: usage.heapUsed,
        external: usage.external,
        arrayBuffers: usage.arrayBuffers,
      },
      binary: {
        external: usage.external,
        arrayBuffers: usage.arrayBuffers,
      },
    };
  }

  private localManagementAlarms(): readonly RabbitMqManagementAlarmRecord[] {
    const node = this.clusterNode?.nodeId ?? "rabbit@localhost";
    return this.resourceAlarmMonitor.alarms.map((resource) => ({ resource, node }));
  }

  private async readClusterManagementAlarms(): Promise<readonly RabbitMqManagementAlarmRecord[]> {
    const clusterNode = this.clusterNode;
    if (clusterNode === undefined) return this.localManagementAlarms();
    const memberIds = clusterNode.clusterMemberIds();
    const alarmGroups = await Promise.all(memberIds.map(async (node) => {
      if (node === clusterNode.nodeId) return this.localManagementAlarms();
      const snapshot = await clusterNode.queryManagementSnapshot(node, {
        collection: "node-status",
        offset: 0,
        limit: 1,
      });
      if (snapshot === null || typeof snapshot !== "object" || Array.isArray(snapshot)) {
        throw new Error("Cluster alarm status is unavailable");
      }
      const records = (snapshot as Record<string, unknown>).alarms;
      if (!Array.isArray(records) || records.some((record) => (
        record === null
        || typeof record !== "object"
        || Array.isArray(record)
        || typeof (record as Record<string, unknown>).resource !== "string"
        || typeof (record as Record<string, unknown>).node !== "string"
      ))) {
        throw new Error("Cluster alarm status is invalid");
      }
      return records as readonly RabbitMqManagementAlarmRecord[];
    }));
    return alarmGroups.flat();
  }

  private localStreamManagementSnapshotPage(query: RabbitMqRaftManagementSnapshotQuery): unknown {
    if (query.collection === "node-status"
      || query.collection === "raft-group-status"
      || query.collection === "quorum-queue-status"
      || query.collection === "user-limit-leases"
      || query.collection === "vhost-connection-leases") {
      throw new TypeError("This management snapshot requires a dedicated handler");
    }
    const snapshot = this.localStreamManagementSnapshot();
    const records = snapshot[query.collection];
    return {
      total: records.length,
      records: records.slice(query.offset, query.offset + query.limit),
    };
  }

  private async readClusterUserLimitLeaseSnapshots(
    username: string,
    kind: RabbitMqUserLimitLeaseKind,
    transitionId: string,
  ): Promise<readonly RabbitMqUserLimitLeaseSnapshot[]> {
    const clusterNode = this.clusterNode;
    if (clusterNode === undefined) return [];
    const snapshots = await Promise.all(clusterNode.clusterMemberIds().map(async (memberId) => {
      const leases: RabbitMqUserLimitLeaseSnapshot[] = [];
      const deadline = Date.now() + 15_000;
      let total = 0;
      let offset = 0;
      let ready = false;
      while (!ready) {
        const page = readRabbitMqUserLimitLeaseSnapshotPage(
          await clusterNode.queryManagementSnapshot(memberId, {
            collection: "user-limit-leases",
            username,
            leaseKind: kind,
            transitionId,
            offset,
            limit: STREAM_MANAGEMENT_SNAPSHOT_PAGE_SIZE,
          }),
          username,
          kind,
          transitionId,
        );
        ready = page.ready;
        if (ready) {
          total = page.total;
          leases.push(...page.leases);
          offset += page.leases.length;
          while (offset < total) {
            const nextPage = readRabbitMqUserLimitLeaseSnapshotPage(
              await clusterNode.queryManagementSnapshot(memberId, {
                collection: "user-limit-leases",
                username,
                leaseKind: kind,
                transitionId,
                offset,
                limit: STREAM_MANAGEMENT_SNAPSHOT_PAGE_SIZE,
              }),
              username,
              kind,
              transitionId,
            );
            if (!nextPage.ready || nextPage.total !== total) {
              throw new Error("Cluster user limit lease snapshot changed during pagination");
            }
            leases.push(...nextPage.leases);
            offset += nextPage.leases.length;
            if (nextPage.leases.length === 0) break;
          }
          break;
        }
        if (Date.now() >= deadline) {
          throw new Error("Timed out waiting for cluster members to prepare a user limit update");
        }
        await new Promise<void>((resolve) => setTimeout(resolve, 10));
      }
      return leases;
    }));
    return snapshots.flat();
  }

  private async readClusterVirtualHostConnectionLeaseSnapshots(
    vhost: string,
    transitionId: string,
  ): Promise<readonly RabbitMqVirtualHostConnectionLeaseSnapshot[]> {
    const clusterNode = this.clusterNode;
    if (clusterNode === undefined) return [];
    const snapshots = await Promise.all(clusterNode.clusterMemberIds().map(async (memberId) => {
      const leases: RabbitMqVirtualHostConnectionLeaseSnapshot[] = [];
      const deadline = Date.now() + 15_000;
      let total = 0;
      let offset = 0;
      while (true) {
        const page = readRabbitMqVirtualHostConnectionLeaseSnapshotPage(
          await clusterNode.queryManagementSnapshot(memberId, {
            collection: "vhost-connection-leases",
            vhost,
            transitionId,
            offset,
            limit: STREAM_MANAGEMENT_SNAPSHOT_PAGE_SIZE,
          }),
          vhost,
          transitionId,
        );
        if (!page.ready) {
          if (Date.now() >= deadline) {
            throw new Error("Timed out waiting for cluster members to prepare a virtual host connection limit update");
          }
          await new Promise<void>((resolve) => setTimeout(resolve, 10));
          continue;
        }
        if (offset === 0) total = page.total;
        else if (page.total !== total) {
          throw new Error("Cluster virtual host connection lease snapshot changed during pagination");
        }
        leases.push(...page.leases);
        offset += page.leases.length;
        if (offset >= total || page.leases.length === 0) return leases;
      }
    }));
    return snapshots.flat();
  }

  private async readStreamManagementSnapshot(): Promise<RabbitMqStreamManagementSnapshot> {
    const clusterNode = this.clusterNode;
    if (clusterNode === undefined) return this.localStreamManagementSnapshot();
    const snapshots = await Promise.all(clusterNode.clusterMemberIds().map(async (memberId) => {
      try {
        const readCollection = async (
          collection: "connections" | "publishers" | "consumers",
        ): Promise<unknown[]> => {
          const records: unknown[] = [];
          let offset = 0;
          while (true) {
            const page = readRabbitMqStreamManagementSnapshotPage(
              await clusterNode.queryManagementSnapshot(memberId, {
                collection,
                offset,
                limit: STREAM_MANAGEMENT_SNAPSHOT_PAGE_SIZE,
              }),
              collection,
              STREAM_MANAGEMENT_SNAPSHOT_PAGE_SIZE,
            );
            records.push(...page.records);
            offset += page.records.length;
            if (page.records.length === 0 || offset >= page.total) break;
          }
          return records;
        };
        const [connections, publishers, consumers] = await Promise.all([
          readCollection("connections"),
          readCollection("publishers"),
          readCollection("consumers"),
        ]);
        return readRabbitMqStreamManagementSnapshot({ connections, publishers, consumers });
      } catch (error) {
        if (memberId === clusterNode.nodeId) throw error;
        return undefined;
      }
    }));
    const reachable = snapshots.filter((snapshot): snapshot is RabbitMqStreamManagementSnapshot => snapshot !== undefined);
    return {
      connections: reachable.flatMap((snapshot) => snapshot.connections),
      publishers: reachable.flatMap((snapshot) => snapshot.publishers),
      consumers: reachable.flatMap((snapshot) => snapshot.consumers),
    };
  }

  private async closeStreamManagementConnection(
    node: string,
    virtualHost: string,
    connectionName: string,
  ): Promise<boolean> {
    const clusterNode = this.clusterNode;
    if (clusterNode === undefined) {
      return this.closeLocalStreamManagementConnection("rabbit@localhost", virtualHost, connectionName);
    }
    return clusterNode.closeStreamConnection(node, virtualHost, connectionName);
  }

  private async closeManagementConnection(
    node: string,
    virtualHost: string,
    connectionName: string,
    reason: string | undefined,
  ): Promise<boolean> {
    const localNodeName = this.clusterNode?.nodeId ?? "rabbit@localhost";
    if (node !== localNodeName) {
      return this.clusterNode === undefined
        ? false
        : this.clusterNode.closeStreamConnection(node, virtualHost, connectionName);
    }
    for (const connection of this.amqpConnections) {
      const details = connection.managementConnection(localNodeName);
      if (details?.virtualHost === virtualHost && details.name === connectionName) {
        await connection.closeForManagement(reason);
        return true;
      }
    }
    for (const connection of this.mqttConnections) {
      const details = connection.managementConnection(localNodeName);
      if (details?.virtualHost === virtualHost && details.name === connectionName) {
        await connection.closeForManagement(reason);
        return true;
      }
    }
    return this.closeLocalStreamManagementConnection(localNodeName, virtualHost, connectionName);
  }

  private closeLocalStreamManagementConnection(
    node: string,
    virtualHost: string,
    connectionName: string,
  ): boolean {
    for (const connection of this.streamConnections) {
      const details = connection.managementConnection(node);
      if (details?.virtualHost === virtualHost && details.name === connectionName) {
        connection.closeForManagement();
        return true;
      }
    }
    return false;
  }

  private async closeAmqp10SoleConnection(probe: RabbitMqAmqp10SoleConnectionProbe): Promise<boolean> {
    const connection = [...this.amqpConnections].find((candidate) => candidate.matchesAmqp10SoleConnection(probe));
    if (connection === undefined) {
      return false;
    }
    await connection.closeForAmqp10SoleConnectionEnforcement();
    return true;
  }

  private async closeDisplacedAmqp10SoleConnection(
    owner: RabbitMqAmqp10SoleConnectionOwner,
  ): Promise<void> {
    const connection = [...this.amqpConnections].find((candidate) => candidate.id === owner.connectionId);
    if (connection !== undefined) {
      await connection.closeForAmqp10SoleConnectionEnforcement();
    }
  }

  private trackSocket(socket: Duplex): void {
    this.sockets.add(socket);
    socket.once("close", () => this.sockets.delete(socket));
  }
}

function getVirtualHostDataDirectory(baseDirectory: string, virtualHost: string): string {
  if (virtualHost === "/") {
    return baseDirectory;
  }
  const directoryName = createHash("sha256").update(virtualHost, "utf8").digest("hex");
  return join(baseDirectory, "vhosts", directoryName);
}

export function createRabbitMqServer(options: RabbitMqServerOptions = {}): RabbitMqServer {
  return new RabbitMqServer(options);
}

function validatePort(port: number): void {
  if (!Number.isInteger(port) || port < 0 || port > 65_535) {
    throw new RangeError("port must be an integer from 0 through 65535");
  }
}

function validateUserTags(userTags: RabbitMqServerOptions["userTags"]): void {
  if (userTags === undefined) return;
  if (typeof userTags !== "object" || userTags === null || Array.isArray(userTags)) {
    throw new TypeError("userTags must be a record of usernames and tag arrays");
  }
  for (const [username, tags] of Object.entries(userTags)) {
    if (username.length === 0 || !Array.isArray(tags) || tags.some((tag) => typeof tag !== "string")) {
      throw new TypeError("userTags entries must map non-empty usernames to string arrays");
    }
  }
}

function isLoopbackAddress(address: string | undefined): boolean {
  if (address === undefined) return false;
  const addressType = isIP(address);
  return addressType !== 0 && MANAGEMENT_LOOPBACK_ADDRESSES.check(address, addressType === 4 ? "ipv4" : "ipv6");
}

function managementTlsCertificateListener(
  protocol: string,
  server: Server | undefined,
  connectHost: string,
  options: TlsOptions | undefined,
): RabbitMqManagementTlsCertificateListener | undefined {
  if (server === undefined || options === undefined) return undefined;
  const address = server.address();
  if (address === null || typeof address === "string") return undefined;
  return {
    protocol,
    interface: address.address,
    port: address.port,
    connectHost,
    options,
  };
}

function boundPort(server: Server, configuredPort: number): number {
  const address = server.address();
  return address !== null && typeof address !== "string" ? address.port : configuredPort;
}

function validateExternalAuthentication(
  externalAuthentication: RabbitMqExternalAuthenticationOptions | undefined,
  tlsOptions: TlsOptions | undefined,
): void {
  if (externalAuthentication === undefined) {
    return;
  }
  if (tlsOptions === undefined) {
    throw new TypeError("externalAuthentication requires a TLS listener");
  }
  if (tlsOptions.requestCert !== true || tlsOptions.rejectUnauthorized === false) {
    throw new TypeError("externalAuthentication requires verified TLS client certificates");
  }
  if (
    externalAuthentication.usernameFrom !== "distinguishedName"
    && externalAuthentication.usernameFrom !== "commonName"
    && externalAuthentication.usernameFrom !== "subjectAltName"
  ) {
    throw new TypeError("externalAuthentication.usernameFrom must be distinguishedName, commonName, or subjectAltName");
  }
  if (
    externalAuthentication.subjectAltNameType !== undefined
    && externalAuthentication.subjectAltNameType !== "dns"
    && externalAuthentication.subjectAltNameType !== "ip"
    && externalAuthentication.subjectAltNameType !== "email"
    && externalAuthentication.subjectAltNameType !== "uri"
  ) {
    throw new TypeError("externalAuthentication.subjectAltNameType must be dns, ip, email, or uri");
  }
  if (externalAuthentication.subjectAltNameIndex !== undefined) {
    validateBoundedInteger(
      externalAuthentication.subjectAltNameIndex,
      0,
      Number.MAX_SAFE_INTEGER,
      "externalAuthentication.subjectAltNameIndex",
    );
  }
}

function listenOn(server: Server, port: number, host: string): Promise<void> {
  if (server.listening) {
    return Promise.resolve();
  }
  return new Promise<void>((resolve, reject) => {
    const onError = (error: Error): void => {
      server.off("listening", onListening);
      reject(error);
    };
    const onListening = (): void => {
      server.off("error", onError);
      resolve();
    };
    server.once("error", onError);
    server.once("listening", onListening);
    server.listen(port, host);
  });
}

/**
 * Path the listener binds before it is linked into place. Operating systems cap socket
 * paths at little more than 100 bytes, so a long path gets a name no longer than its own.
 */
function temporaryUnixSocketPath(socketPath: string): string {
  const directory = dirname(socketPath);
  const random = randomBytes(16).toString("hex");
  const preferred = join(directory, ".rmq-" + random.slice(0, 12));
  return Buffer.byteLength(preferred) <= SAFE_UNIX_SOCKET_PATH_BYTES
    ? preferred
    : join(directory, random.slice(0, Math.max(1, Buffer.byteLength(basename(socketPath)))));
}

function listenOnPath(server: Server, socketPath: string): Promise<void> {
  if (server.listening) {
    return Promise.resolve();
  }
  return new Promise<void>((resolve, reject) => {
    const onError = (error: Error): void => {
      server.off("listening", onListening);
      reject(error);
    };
    const onListening = (): void => {
      server.off("error", onError);
      resolve();
    };
    server.once("error", onError);
    server.once("listening", onListening);
    server.listen(socketPath);
  });
}

function errorCode(error: unknown): string | undefined {
  if (typeof error !== "object" || error === null || !("code" in error)) {
    return undefined;
  }
  const code = (error as { readonly code?: unknown }).code;
  return typeof code === "string" ? code : undefined;
}

function closeListener(server: Server): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    server.close((error) => {
      if (error !== undefined) {
        reject(error);
      } else {
        resolve();
      }
    });
  });
}

function validateBoundedInteger(value: number, minimum: number, maximum: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new RangeError(name + " must be an integer from " + String(minimum) + " through " + String(maximum));
  }
}

function validateClusterMembers(cluster: RabbitMqServerClusterOptions | undefined): void {
  if (cluster === undefined) return;
  if (cluster.members.length > 0x1_0000) {
    throw new RangeError("cluster.members cannot exceed 65,536 entries");
  }
  for (const member of cluster.members) {
    if (member.tags !== undefined && (!isRecord(member.tags) || !Object.entries(member.tags).every(([key, value]) => (
      key.length > 0 && isString(value)
    )))) {
      throw new TypeError("cluster.members[].tags must be a string-valued object with non-empty keys");
    }
    for (const [name, value] of [
      ["streamHost", member.streamHost],
      ["streamTlsHost", member.streamTlsHost],
    ] as const) {
      if (value !== undefined && (typeof value !== "string" || value.trim().length === 0)) {
        throw new TypeError("cluster.members[]." + name + " must be a non-empty string");
      }
    }
    for (const [name, value] of [
      ["streamPort", member.streamPort],
      ["streamTlsPort", member.streamTlsPort],
    ] as const) {
      if (value !== undefined) {
        validateBoundedInteger(value, 1, 0xffff, "cluster.members[]." + name);
      }
    }
  }
}

function readRabbitMqStreamManagementSnapshot(value: unknown): RabbitMqStreamManagementSnapshot {
  if (!isRecord(value)
    || !Array.isArray(value.connections)
    || !Array.isArray(value.publishers)
    || !Array.isArray(value.consumers)) {
    throw new Error("Cluster member returned an invalid Stream management snapshot");
  }
  const connections = value.connections;
  const publishers = value.publishers;
  const consumers = value.consumers;
  if (!connections.every((entry) => isRecord(entry)
    && isString(entry.name)
    && isString(entry.vhost)
    && isString(entry.user)
    && isString(entry.node)
    && (entry.peerHost === undefined || isString(entry.peerHost))
    && (entry.peerPort === undefined || isNonNegativeInteger(entry.peerPort))
    && (entry.host === undefined || isString(entry.host))
    && (entry.port === undefined || isNonNegativeInteger(entry.port))
    && typeof entry.secure === "boolean"
    && isNonNegativeInteger(entry.frameMax)
    && isNonNegativeInteger(entry.heartbeat)
    && isNonNegativeInteger(entry.connectedAt)
    && (entry.authMechanism === undefined || isString(entry.authMechanism))
    && isStringRecord(entry.clientProperties)
    && isNonNegativeInteger(entry.subscriptions)
    && isNonNegativeInteger(entry.publishers))) {
    throw new Error("Cluster member returned an invalid Stream connection record");
  }
  if (!publishers.every((entry) => isRecord(entry)
    && isString(entry.connectionName)
    && isString(entry.vhost)
    && isString(entry.user)
    && isString(entry.node)
    && isNonNegativeInteger(entry.publisherId)
    && isString(entry.stream)
    && (entry.reference === null || isString(entry.reference))
    && isNonNegativeInteger(entry.messagesPublished)
    && isNonNegativeInteger(entry.messagesConfirmed)
    && isNonNegativeInteger(entry.messagesErrored))) {
    throw new Error("Cluster member returned an invalid Stream publisher record");
  }
  if (!consumers.every((entry) => isRecord(entry)
    && isString(entry.connectionName)
    && isString(entry.vhost)
    && isString(entry.user)
    && isString(entry.node)
    && isNonNegativeInteger(entry.subscriptionId)
    && isString(entry.stream)
    && isNonNegativeInteger(entry.messagesConsumed)
    && (entry.offset === undefined || isString(entry.offset))
    && (entry.offsetLag === undefined || isString(entry.offsetLag))
    && isNonNegativeInteger(entry.credits)
    && typeof entry.active === "boolean"
    && (entry.activityStatus === "up" || entry.activityStatus === "single_active" || entry.activityStatus === "waiting")
    && isStringRecord(entry.properties))) {
    throw new Error("Cluster member returned an invalid Stream consumer record");
  }
  return value as unknown as RabbitMqStreamManagementSnapshot;
}

function readRabbitMqStreamManagementSnapshotPage(
  value: unknown,
  collection: "connections" | "publishers" | "consumers",
  maximumRecords: number,
): { readonly total: number; readonly records: readonly unknown[] } {
  if (!isRecord(value)
    || !isNonNegativeInteger(value.total)
    || !Array.isArray(value.records)
    || value.records.length > maximumRecords) {
    throw new Error("Cluster member returned an invalid Stream management snapshot page");
  }
  const snapshot = readRabbitMqStreamManagementSnapshot({
    connections: collection === "connections" ? value.records : [],
    publishers: collection === "publishers" ? value.records : [],
    consumers: collection === "consumers" ? value.records : [],
  });
  return { total: value.total, records: snapshot[collection] };
}

function readRabbitMqUserLimitLeaseSnapshotPage(
  value: unknown,
  username: string,
  kind: RabbitMqUserLimitLeaseKind,
  transitionId: string,
): RabbitMqUserLimitLeaseSnapshotPage {
  if (!isRecord(value)
    || value.transitionId !== transitionId
    || typeof value.ready !== "boolean"
    || !isNonNegativeInteger(value.total)
    || !Array.isArray(value.leases)) {
    throw new Error("Cluster member returned an invalid user limit lease snapshot page");
  }
  if (!value.ready) {
    if (value.total !== 0 || value.leases.length !== 0) {
      throw new Error("Cluster member returned an unprepared user limit lease snapshot");
    }
    return { transitionId, ready: false, total: 0, leases: [] };
  }
  if (value.leases.some((lease) => !isRecord(lease)
    || lease.username !== username
    || lease.kind !== kind
    || !isString(lease.owner)
    || lease.owner.length === 0
    || !isString(lease.leaseId)
    || lease.leaseId.length === 0
    || !isNonNegativeInteger(lease.expiresAt))) {
    throw new Error("Cluster member returned an invalid user limit lease");
  }
  return {
    transitionId,
    ready: true,
    total: value.total,
    leases: value.leases as unknown as readonly RabbitMqUserLimitLeaseSnapshot[],
  };
}

function readRabbitMqVirtualHostConnectionLeaseSnapshotPage(
  value: unknown,
  vhost: string,
  transitionId: string,
): RabbitMqVirtualHostConnectionLeaseSnapshotPage {
  if (!isRecord(value)
    || value.transitionId !== transitionId
    || typeof value.ready !== "boolean"
    || !isNonNegativeInteger(value.total)
    || !Array.isArray(value.leases)) {
    throw new Error("Cluster member returned an invalid virtual host connection lease snapshot page");
  }
  if (!value.ready) {
    if (value.total !== 0 || value.leases.length !== 0) {
      throw new Error("Cluster member returned an unprepared virtual host connection lease snapshot");
    }
    return { transitionId, ready: false, total: 0, leases: [] };
  }
  if (value.leases.some((lease) => !isRecord(lease)
    || lease.vhost !== vhost
    || !isString(lease.owner)
    || lease.owner.length === 0
    || !isString(lease.leaseId)
    || lease.leaseId.length === 0
    || !isNonNegativeInteger(lease.expiresAt))) {
    throw new Error("Cluster member returned an invalid virtual host connection lease");
  }
  return {
    transitionId,
    ready: true,
    total: value.total,
    leases: value.leases as unknown as readonly RabbitMqVirtualHostConnectionLeaseSnapshot[],
  };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isRuntimeParameterGroupCommand(bytes: Uint8Array): boolean {
  let envelope: unknown;
  try {
    envelope = JSON.parse(Buffer.from(bytes).toString("utf8")) as unknown;
  } catch {
    return false;
  }
  if (!isRecord(envelope) || !isRecord(envelope.command) || typeof envelope.command.type !== "string") return false;
  return envelope.command.type.startsWith("parameter.") || envelope.command.type.startsWith("vhost.connection.lease.");
}

function isStringRecord(value: unknown): value is Readonly<Record<string, string>> {
  return isRecord(value) && Object.values(value).every(isString);
}

function isString(value: unknown): value is string {
  return typeof value === "string";
}

function isNonNegativeInteger(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function quorumQueueStatusRow(
  nodeName: string,
  snapshot: unknown,
  availabilityZone?: string,
): { readonly [key: string]: string | number } {
  const emptyRow = quorumQueueStatusUnavailableRow(
    nodeName,
    "noproc",
    RABBITMQ_QUORUM_MACHINE_VERSION,
    availabilityZone,
  );
  if (!isRecord(snapshot) || !isRecord(snapshot.status)) return emptyRow;
  const status = snapshot.status;
  const raftState = status.role === "leader" || status.role === "candidate" || status.role === "follower"
    ? status.role
    : "unknown";
  return {
    "Node Name": nodeName,
    ...(availabilityZone === undefined ? {} : { AZ: availabilityZone }),
    "Raft State": raftState,
    Membership: "voter",
    "Last Log Index": isNonNegativeInteger(status.lastLogIndex) ? status.lastLogIndex : "",
    "Last Written": isNonNegativeInteger(snapshot.lastWrittenIndex) ? snapshot.lastWrittenIndex : "",
    "Last Applied": isNonNegativeInteger(status.lastApplied) ? status.lastApplied : "",
    "Commit Index": isNonNegativeInteger(status.commitIndex) ? status.commitIndex : "",
    "Snapshot Index": isNonNegativeInteger(snapshot.snapshotIndex) ? snapshot.snapshotIndex : "",
    Term: isNonNegativeInteger(status.term) ? status.term : "",
    "Machine Version": RABBITMQ_QUORUM_MACHINE_VERSION,
  };
}

function quorumQueueStatusUnavailableRow(
  nodeName: string,
  raftState: "noproc" | "nodedown",
  machineVersion: number | "" = "",
  availabilityZone?: string,
): { readonly [key: string]: string | number } {
  return {
    "Node Name": nodeName,
    ...(availabilityZone === undefined ? {} : { AZ: availabilityZone }),
    "Raft State": raftState,
    Membership: "",
    "Last Log Index": "",
    "Last Written": "",
    "Last Applied": "",
    "Commit Index": "",
    "Snapshot Index": "",
    Term: "",
    "Machine Version": machineVersion,
  };
}

function quorumQueuePlacementTag(queue: QueueRecord, fallback: string | undefined): string | undefined {
  const value = queue.options.arguments.find(([name]) => name === "x-member-placement-tag")?.[1];
  if (value?.type !== "longstr") return fallback;
  return typeof value.value === "string" ? value.value : Buffer.from(value.value).toString("utf8");
}

function isRabbitMqQueueType(value: unknown): value is RabbitMqQueueType {
  return value === "classic" || value === "quorum" || value === "stream";
}

function isRabbitMqQueueLeaderLocator(value: unknown): value is RabbitMqQueueLeaderLocator {
  return value === "client-local" || value === "balanced";
}
