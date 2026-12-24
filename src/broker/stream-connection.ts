import { randomUUID } from "node:crypto";
import { BlockList, isIP, type Socket } from "node:net";
import type {
  RabbitMqAuthenticationProvider,
  RabbitMqAuthenticationRequest,
  RabbitMqAuthenticatedUser,
} from "./authentication.js";
import type { RabbitMqAuthenticationStore } from "./auth-store.js";
import type { RabbitMqRuntimeParameterStore } from "./runtime-parameter-store.js";
import { rabbitMqServerProperties } from "./server-properties.js";
import type { RabbitMqManagementConnectionRecord } from "./connection.js";
import { decodeContentHeader } from "../protocol/amqp091/content.js";
import { BrokerOperationError } from "../error-definitions.js";
import { Amqp10ProtocolError } from "../error-definitions.js";
import { decodeRabbitMqAmqp10Message, encodeRabbitMqAmqp10Message } from "./amqp10-message.js";
import { decodeAmqp10Message, setAmqp10MessageAnnotations, type Amqp10Value } from "../protocol/amqp10/index.js";
import {
  RabbitMqStreamFrameDecoder,
  encodeRabbitMqStreamFrame,
  type RabbitMqStreamFrame,
} from "../protocol/stream/frame.js";
import { encodeRabbitMqStreamDeliveryFrame } from "../protocol/stream/delivery.js";
import { RabbitMqStreamReader, RabbitMqStreamWriter } from "../protocol/stream/value.js";
import { OrderedReplies } from "./ordered-replies.js";
import {
  compileRabbitMqPermissions,
  type CompiledRabbitMqPermissions,
} from "./permissions.js";
import {
  type BrokerPublishResult,
  BrokerState,
  type BrokerConsumer,
  type BrokerMessage,
  type BrokerStreamPublisherSequence,
} from "./state.js";
import type { RabbitMqStreamOffsetSpec } from "./stream-queue.js";

const RABBITMQ_STREAM_KEY = Object.freeze({
  DECLARE_PUBLISHER: 0x0001,
  PUBLISH: 0x0002,
  PUBLISH_CONFIRM: 0x0003,
  PUBLISH_ERROR: 0x0004,
  QUERY_PUBLISHER_SEQUENCE: 0x0005,
  DELETE_PUBLISHER: 0x0006,
  SUBSCRIBE: 0x0007,
  DELIVER: 0x0008,
  CREDIT: 0x0009,
  STORE_OFFSET: 0x000a,
  QUERY_OFFSET: 0x000b,
  UNSUBSCRIBE: 0x000c,
  CREATE: 0x000d,
  DELETE: 0x000e,
  METADATA: 0x000f,
  METADATA_UPDATE: 0x0010,
  PEER_PROPERTIES: 0x0011,
  SASL_HANDSHAKE: 0x0012,
  SASL_AUTHENTICATE: 0x0013,
  TUNE: 0x0014,
  OPEN: 0x0015,
  CLOSE: 0x0016,
  HEARTBEAT: 0x0017,
  ROUTE: 0x0018,
  PARTITIONS: 0x0019,
  CONSUMER_UPDATE: 0x001a,
  EXCHANGE_COMMAND_VERSIONS: 0x001b,
  STREAM_STATS: 0x001c,
  CREATE_SUPER_STREAM: 0x001d,
  DELETE_SUPER_STREAM: 0x001e,
  RESOLVE_OFFSET_SPEC: 0x001f,
});

const RABBITMQ_STREAM_RESPONSE_CODE = Object.freeze({
  OK: 0x01,
  STREAM_DOES_NOT_EXIST: 0x02,
  SUBSCRIPTION_ID_ALREADY_EXISTS: 0x03,
  SUBSCRIPTION_ID_DOES_NOT_EXIST: 0x04,
  STREAM_ALREADY_EXISTS: 0x05,
  SASL_MECHANISM_NOT_SUPPORTED: 0x07,
  AUTHENTICATION_FAILURE: 0x08,
  SASL_ERROR: 0x09,
  VIRTUAL_HOST_ACCESS_FAILURE: 0x0c,
  UNKNOWN_FRAME: 0x0d,
  FRAME_TOO_LARGE: 0x0e,
  INTERNAL_ERROR: 0x0f,
  ACCESS_REFUSED: 0x10,
  PRECONDITION_FAILED: 0x11,
  PUBLISHER_DOES_NOT_EXIST: 0x12,
  NO_OFFSET: 0x13,
  SASL_CANNOT_CHANGE_MECHANISM: 0x14,
  SASL_CANNOT_CHANGE_USERNAME: 0x15,
});

const RABBITMQ_STREAM_COMMAND_VERSIONS = Object.freeze([
  [RABBITMQ_STREAM_KEY.DECLARE_PUBLISHER, 1, 1],
  [RABBITMQ_STREAM_KEY.PUBLISH, 1, 2],
  [RABBITMQ_STREAM_KEY.QUERY_PUBLISHER_SEQUENCE, 1, 1],
  [RABBITMQ_STREAM_KEY.DELETE_PUBLISHER, 1, 1],
  [RABBITMQ_STREAM_KEY.SUBSCRIBE, 1, 1],
  [RABBITMQ_STREAM_KEY.CREDIT, 1, 1],
  [RABBITMQ_STREAM_KEY.STORE_OFFSET, 1, 1],
  [RABBITMQ_STREAM_KEY.QUERY_OFFSET, 1, 1],
  [RABBITMQ_STREAM_KEY.UNSUBSCRIBE, 1, 1],
  [RABBITMQ_STREAM_KEY.CREATE, 1, 1],
  [RABBITMQ_STREAM_KEY.DELETE, 1, 1],
  [RABBITMQ_STREAM_KEY.METADATA, 1, 1],
  [RABBITMQ_STREAM_KEY.CLOSE, 1, 1],
  [RABBITMQ_STREAM_KEY.HEARTBEAT, 1, 1],
  [RABBITMQ_STREAM_KEY.ROUTE, 1, 1],
  [RABBITMQ_STREAM_KEY.PARTITIONS, 1, 1],
  [RABBITMQ_STREAM_KEY.STREAM_STATS, 1, 1],
  [RABBITMQ_STREAM_KEY.CREATE_SUPER_STREAM, 1, 1],
  [RABBITMQ_STREAM_KEY.DELETE_SUPER_STREAM, 1, 1],
  [RABBITMQ_STREAM_KEY.RESOLVE_OFFSET_SPEC, 1, 1],
] as const);

const LOOPBACK_ADDRESSES = new BlockList();
LOOPBACK_ADDRESSES.addSubnet("127.0.0.0", 8, "ipv4");
LOOPBACK_ADDRESSES.addAddress("::1", "ipv6");
LOOPBACK_ADDRESSES.addSubnet("::ffff:127.0.0.0", 104, "ipv6");

export interface RabbitMqStreamConnectionOptions {
  readonly host: string;
  readonly port: number;
  readonly frameMax: number;
  readonly initialFrameMax: number;
  readonly heartbeat: number;
  readonly secure: boolean;
  readonly maxMessageSize: number;
  readonly maxSuperStreamPartitions: number;
  readonly handshakeTimeoutMs: number;
  readonly authenticationStore: RabbitMqAuthenticationStore;
  readonly runtimeParameterStore: RabbitMqRuntimeParameterStore;
  readonly nodeName: string;
  readonly authenticationProvider?: RabbitMqAuthenticationProvider;
  readonly allowGuestRemote: boolean;
  readonly virtualHosts: readonly string[];
  readonly clusterMembers?: readonly {
    readonly id: string;
    readonly host: string;
    readonly streamHost?: string;
    readonly streamPort?: number;
    readonly streamTlsHost?: string;
    readonly streamTlsPort?: number;
  }[];
  readonly clusterNodeId?: string;
  readonly brokerForVirtualHost: (virtualHost: string) => BrokerState;
  readonly onError: (error: Error) => void;
}

interface StreamPublisher {
  readonly id: number;
  readonly stream: string;
  readonly reference: string | null;
  messagesPublished: number;
  messagesConfirmed: number;
  messagesErrored: number;
}

interface StreamSubscription {
  readonly id: number;
  readonly stream: string;
  readonly properties: readonly (readonly [string, string])[];
  consumer: BrokerConsumer;
  credit: number;
  active: boolean;
  messagesConsumed: number;
}

export interface RabbitMqStreamManagementSnapshot {
  readonly connections: readonly {
    readonly name: string;
    readonly vhost: string;
    readonly user: string;
    readonly node: string;
    readonly peerHost?: string;
    readonly peerPort?: number;
    readonly host?: string;
    readonly port?: number;
    readonly secure: boolean;
    readonly frameMax: number;
    readonly heartbeat: number;
    readonly connectedAt: number;
    readonly authMechanism?: string;
    readonly clientProperties: Readonly<Record<string, string>>;
    readonly subscriptions: number;
    readonly publishers: number;
  }[];
  readonly publishers: readonly {
    readonly connectionName: string;
    readonly vhost: string;
    readonly user: string;
    readonly node: string;
    readonly publisherId: number;
    readonly stream: string;
    readonly reference: string | null;
    readonly messagesPublished: number;
    readonly messagesConfirmed: number;
    readonly messagesErrored: number;
  }[];
  readonly consumers: readonly {
    readonly connectionName: string;
    readonly vhost: string;
    readonly user: string;
    readonly node: string;
    readonly subscriptionId: number;
    readonly stream: string;
    readonly messagesConsumed: number;
    readonly offset?: string;
    readonly offsetLag?: string;
    readonly credits: number;
    readonly active: boolean;
    readonly activityStatus: "up" | "single_active" | "waiting";
    readonly properties: Readonly<Record<string, string>>;
  }[];
}

interface StreamFrameInput {
  readFrame(): Promise<RabbitMqStreamFrame>;
}

interface StreamMetadataReply {
  readonly name: string | null;
  readonly code: number;
  readonly leaderNodeId?: string;
  readonly replicaNodeIds: readonly string[];
}

export class RabbitMqStreamConnection {
  readonly id = randomUUID();
  private readonly input: StreamFrameInput;
  private readonly frameDecoder: RabbitMqStreamFrameDecoder;
  private readonly peerAddress: string | undefined;
  /** Publish confirms that wait for their messages to be on disk. */
  private readonly publishReplies = new OrderedReplies((error) => {
    if (this.socket.destroyed) return;
    this.reportError(error);
    this.socket.destroy();
  });
  private readonly publishers = new Map<number, StreamPublisher>();
  private readonly subscriptions = new Map<number, StreamSubscription>();
  private readonly clientProperties: Array<readonly [string, string]> = [];
  private username: string | undefined;
  private authMechanism: string | undefined;
  private requestedUsername: string | undefined;
  private saslHandshakeComplete = false;
  private tuneComplete = false;
  private authenticatedPermissions: CompiledRabbitMqPermissions | undefined;
  private broker: BrokerState | undefined;
  private virtualHost: string | undefined;
  private negotiatedFrameMax: number;
  private negotiatedHeartbeat: number;
  private handshakeTimer: NodeJS.Timeout | undefined;
  private heartbeatTimer: NodeJS.Timeout | undefined;
  private lastSentAt = Date.now();
  private lastReceivedAt = Date.now();
  private closed = false;
  private userConnectionLimitAcquired = false;
  private virtualHostConnectionLimitAcquired = false;
  private readonly connectedAt = Date.now();
  private writeTail: Promise<void> = Promise.resolve();

  constructor(
    private readonly socket: Socket,
    private readonly options: RabbitMqStreamConnectionOptions,
  ) {
    this.frameDecoder = new RabbitMqStreamFrameDecoder({ maxFrameSize: options.initialFrameMax });
    this.input = new SocketStreamFrameInput(socket, this.frameDecoder);
    this.peerAddress = socket.remoteAddress;
    this.negotiatedFrameMax = options.frameMax;
    this.negotiatedHeartbeat = options.heartbeat;
    socket.setNoDelay(true);
  }

  get managementVirtualHost(): string | undefined {
    return this.virtualHost;
  }

  managementConnection(nodeName: string): RabbitMqManagementConnectionRecord | undefined {
    if (this.virtualHost === undefined || this.username === undefined || this.closed || this.socket.destroyed) {
      return undefined;
    }
    const peerHost = this.socket.remoteAddress;
    const peerPort = this.socket.remotePort;
    const localHost = this.socket.localAddress;
    const localPort = this.socket.localPort;
    const name = peerHost === undefined || peerPort === undefined || localHost === undefined || localPort === undefined
      ? this.id
      : formatManagementPeerAddress(peerHost, peerPort) + " -> " + formatManagementPeerAddress(localHost, localPort);
    return {
      name,
      virtualHost: this.virtualHost,
      user: this.username,
      node: nodeName,
      protocol: "RabbitMQ Stream",
      type: "network",
      state: "running",
      channels: 0,
      ...(peerHost === undefined ? {} : { peerHost }),
      ...(peerPort === undefined ? {} : { peerPort }),
      ...(localHost === undefined ? {} : { host: localHost }),
      ...(localPort === undefined ? {} : { port: localPort }),
      secure: this.options.secure,
      frameMax: this.negotiatedFrameMax,
      heartbeat: this.negotiatedHeartbeat,
      clientProperties: [],
    };
  }

  managementSnapshot(nodeName: string): RabbitMqStreamManagementSnapshot {
    const connection = this.managementConnection(nodeName);
    if (connection === undefined) {
      return { connections: [], publishers: [], consumers: [] };
    }
    return {
      connections: [{
        name: connection.name,
        vhost: connection.virtualHost,
        user: connection.user,
        node: connection.node,
        ...(connection.peerHost === undefined ? {} : { peerHost: connection.peerHost }),
        ...(connection.peerPort === undefined ? {} : { peerPort: connection.peerPort }),
        ...(connection.host === undefined ? {} : { host: connection.host }),
        ...(connection.port === undefined ? {} : { port: connection.port }),
        secure: connection.secure,
        frameMax: connection.frameMax,
        heartbeat: connection.heartbeat,
        connectedAt: this.connectedAt,
        ...(this.authMechanism === undefined ? {} : { authMechanism: this.authMechanism }),
        clientProperties: Object.fromEntries(this.clientProperties),
        subscriptions: this.subscriptions.size,
        publishers: this.publishers.size,
      }],
      publishers: [...this.publishers.values()].map((publisher) => ({
        connectionName: connection.name,
        vhost: connection.virtualHost,
        user: connection.user,
        node: connection.node,
        publisherId: publisher.id,
        stream: publisher.stream,
        reference: publisher.reference,
        messagesPublished: publisher.messagesPublished,
        messagesConfirmed: publisher.messagesConfirmed,
        messagesErrored: publisher.messagesErrored,
      })),
      consumers: [...this.subscriptions.values()].map((subscription) => {
        const queue = this.broker?.getQueue(subscription.stream, this.id);
        const nextOffset = subscription.consumer.streamNextOffset;
        const streamNextOffset = queue?.streamStateMachine?.nextOffset;
        const singleActiveConsumer = queue?.singleActiveConsumer === true;
        const active = subscription.active
          && queue !== undefined
          && (!singleActiveConsumer || queue.activeConsumer === subscription.consumer);
        return {
          connectionName: connection.name,
          vhost: connection.virtualHost,
          user: connection.user,
          node: connection.node,
          subscriptionId: subscription.id,
          stream: subscription.stream,
          messagesConsumed: subscription.messagesConsumed,
          ...(nextOffset === undefined ? {} : { offset: (nextOffset > 0n ? nextOffset - 1n : 0n).toString() }),
          ...(nextOffset === undefined || streamNextOffset === undefined
            ? {}
            : { offsetLag: (streamNextOffset > nextOffset ? streamNextOffset - nextOffset : 0n).toString() }),
          credits: subscription.credit,
          active,
          activityStatus: active
            ? singleActiveConsumer ? "single_active" as const : "up" as const
            : "waiting" as const,
          properties: Object.fromEntries(subscription.properties),
        };
      }),
    };
  }

  closeForManagement(): void {
    this.socket.destroy();
  }

  get managementUnacknowledgedMessageCount(): number {
    let count = 0;
    for (const subscription of this.subscriptions.values()) {
      count += subscription.consumer.streamOutstandingOffsets?.size ?? 0;
    }
    return count;
  }

  managementUnacknowledgedMessageCountForQueue(queueName: string): number {
    let count = 0;
    for (const subscription of this.subscriptions.values()) {
      if (subscription.stream === queueName) count += subscription.consumer.streamOutstandingOffsets?.size ?? 0;
    }
    return count;
  }

  async run(): Promise<void> {
    if (this.options.handshakeTimeoutMs > 0) {
      this.handshakeTimer = setTimeout(() => {
        this.socket.destroy(new Error("RabbitMQ Stream connection handshake timed out"));
      }, this.options.handshakeTimeoutMs);
      this.handshakeTimer.unref();
    }
    try {
      while (!this.closed) {
        const frame = await this.input.readFrame();
        this.lastReceivedAt = Date.now();
        await this.handleFrame(frame);
      }
    } catch (error) {
      if (!(error instanceof StreamPeerClosedError) && !this.socket.destroyed) {
        this.reportError(error);
      }
      this.socket.destroy();
    } finally {
      this.closed = true;
      if (this.handshakeTimer !== undefined) clearTimeout(this.handshakeTimer);
      if (this.heartbeatTimer !== undefined) clearInterval(this.heartbeatTimer);
      await this.removeAllSubscriptions();
      if (this.userConnectionLimitAcquired && this.username !== undefined) {
        this.userConnectionLimitAcquired = false;
        await this.options.authenticationStore.releaseUserConnection(this.id);
      }
      if (this.virtualHostConnectionLimitAcquired) {
        this.virtualHostConnectionLimitAcquired = false;
        await this.options.runtimeParameterStore.releaseVirtualHostConnection(this.id);
      }
    }
  }

  private async handleFrame(frame: RabbitMqStreamFrame): Promise<void> {
    if (frame.version === 0 || (frame.key > 0x7fff && frame.key !== 0x8014)) {
      throw new Error("Invalid RabbitMQ Stream request key or version");
    }
    switch (frame.key) {
      case RABBITMQ_STREAM_KEY.PEER_PROPERTIES:
        await this.handlePeerProperties(frame);
        return;
      case RABBITMQ_STREAM_KEY.SASL_HANDSHAKE:
        await this.handleSaslHandshake(frame);
        return;
      case RABBITMQ_STREAM_KEY.SASL_AUTHENTICATE:
        await this.handleSaslAuthenticate(frame);
        return;
      // Clients answer the Tune request with either the response key or the request key.
      case RABBITMQ_STREAM_KEY.TUNE:
      case RABBITMQ_STREAM_KEY.TUNE | 0x8000:
        await this.handleTuneResponse(frame);
        return;
      case RABBITMQ_STREAM_KEY.OPEN:
        await this.handleOpen(frame);
        return;
      case RABBITMQ_STREAM_KEY.CREATE:
        await this.handleCreate(frame);
        return;
      case RABBITMQ_STREAM_KEY.DELETE:
        await this.handleDelete(frame);
        return;
      case RABBITMQ_STREAM_KEY.METADATA:
        await this.handleMetadata(frame);
        return;
      case RABBITMQ_STREAM_KEY.ROUTE:
        await this.handleRoute(frame);
        return;
      case RABBITMQ_STREAM_KEY.PARTITIONS:
        await this.handlePartitions(frame);
        return;
      case RABBITMQ_STREAM_KEY.EXCHANGE_COMMAND_VERSIONS:
        await this.handleExchangeCommandVersions(frame);
        return;
      case RABBITMQ_STREAM_KEY.CREATE_SUPER_STREAM:
        await this.handleCreateSuperStream(frame);
        return;
      case RABBITMQ_STREAM_KEY.DELETE_SUPER_STREAM:
        await this.handleDeleteSuperStream(frame);
        return;
      case RABBITMQ_STREAM_KEY.DECLARE_PUBLISHER:
        await this.handleDeclarePublisher(frame);
        return;
      case RABBITMQ_STREAM_KEY.QUERY_PUBLISHER_SEQUENCE:
        await this.handleQueryPublisherSequence(frame);
        return;
      case RABBITMQ_STREAM_KEY.DELETE_PUBLISHER:
        await this.handleDeletePublisher(frame);
        return;
      case RABBITMQ_STREAM_KEY.PUBLISH:
        await this.handlePublish(frame);
        return;
      case RABBITMQ_STREAM_KEY.SUBSCRIBE:
        await this.handleSubscribe(frame);
        return;
      case RABBITMQ_STREAM_KEY.CREDIT:
        await this.handleCredit(frame);
        return;
      case RABBITMQ_STREAM_KEY.STORE_OFFSET:
        await this.handleStoreOffset(frame);
        return;
      case RABBITMQ_STREAM_KEY.QUERY_OFFSET:
        await this.handleQueryOffset(frame);
        return;
      case RABBITMQ_STREAM_KEY.UNSUBSCRIBE:
        await this.handleUnsubscribe(frame);
        return;
      case RABBITMQ_STREAM_KEY.STREAM_STATS:
        await this.handleStreamStats(frame);
        return;
      case RABBITMQ_STREAM_KEY.RESOLVE_OFFSET_SPEC:
        await this.handleResolveOffsetSpecification(frame);
        return;
      case RABBITMQ_STREAM_KEY.CLOSE:
        await this.handleClose(frame);
        return;
      case RABBITMQ_STREAM_KEY.HEARTBEAT:
        this.requireEmptyPayload(frame);
        await this.sendFrame({ key: RABBITMQ_STREAM_KEY.HEARTBEAT, version: frame.version, payload: Buffer.alloc(0) });
        return;
      default:
        await this.handleUnknownFrame(frame);
    }
  }

  private async handlePeerProperties(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    this.clientProperties.splice(0, this.clientProperties.length, ...reader.readArray((values) => [
      this.readRequiredString(values, "client property key"),
      this.readRequiredString(values, "client property value"),
    ] as const));
    reader.expectEnd();
    const properties = rabbitMqServerProperties({
      nodeName: this.options.nodeName,
      clusterName: this.options.runtimeParameterStore.clusterName(this.options.nodeName),
    });
    const writer = new RabbitMqStreamWriter()
      .writeUint32(this.readCorrelationId(frame.payload))
      .writeUint16(RABBITMQ_STREAM_RESPONSE_CODE.OK)
      .writeArray(properties, (values, [name, value]) => {
        values.writeString(name);
        values.writeString(value);
      });
    await this.sendResponse(frame, writer);
  }

  private async handleSaslHandshake(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    reader.expectEnd();
    this.saslHandshakeComplete = true;
    const writer = new RabbitMqStreamWriter()
      .writeUint32(this.readCorrelationId(frame.payload))
      .writeUint16(RABBITMQ_STREAM_RESPONSE_CODE.OK)
      .writeArray(["PLAIN"], (values, mechanism) => values.writeString(mechanism));
    await this.sendResponse(frame, writer);
  }

  private async handleSaslAuthenticate(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const mechanism = reader.readString();
    const data = reader.readBytes();
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    if (!this.saslHandshakeComplete) {
      await this.sendResponse(
        frame,
        new RabbitMqStreamWriter()
          .writeUint32(correlationId)
          .writeUint16(RABBITMQ_STREAM_RESPONSE_CODE.SASL_ERROR)
          .writeBytes(null),
      );
      return;
    }
    if (this.username !== undefined) {
      await this.sendResponse(
        frame,
        new RabbitMqStreamWriter()
          .writeUint32(correlationId)
          .writeUint16(mechanism !== "PLAIN"
            ? RABBITMQ_STREAM_RESPONSE_CODE.SASL_CANNOT_CHANGE_MECHANISM
            : credentialsUsername(data) !== this.requestedUsername
              ? RABBITMQ_STREAM_RESPONSE_CODE.SASL_CANNOT_CHANGE_USERNAME
              : RABBITMQ_STREAM_RESPONSE_CODE.AUTHENTICATION_FAILURE)
          .writeBytes(null),
      );
      return;
    }
    if (mechanism !== "PLAIN") {
      await this.sendResponse(
        frame,
        new RabbitMqStreamWriter()
          .writeUint32(correlationId)
          .writeUint16(RABBITMQ_STREAM_RESPONSE_CODE.SASL_MECHANISM_NOT_SUPPORTED)
          .writeBytes(null),
      );
      return;
    }
    const credentials = data === null ? undefined : parsePlainCredentials(data);
    this.requestedUsername = credentials?.username;
    const user = credentials === undefined
      ? undefined
      : await this.authenticate(credentials.username, credentials.password);
    if (user === undefined) {
      await this.sendResponse(
        frame,
        new RabbitMqStreamWriter()
          .writeUint32(correlationId)
          .writeUint16(RABBITMQ_STREAM_RESPONSE_CODE.AUTHENTICATION_FAILURE)
          .writeBytes(null),
      );
      return;
    }
    if (typeof user.username !== "string" || user.username.length === 0) {
      throw new TypeError("Authentication provider returned an invalid username");
    }
    if (user.expiresAt !== undefined && (!Number.isFinite(user.expiresAt) || user.expiresAt <= Date.now())) {
      await this.sendResponse(
        frame,
        new RabbitMqStreamWriter()
          .writeUint32(correlationId)
          .writeUint16(RABBITMQ_STREAM_RESPONSE_CODE.AUTHENTICATION_FAILURE)
          .writeBytes(null),
      );
      return;
    }
    this.username = user.username;
    this.authMechanism = mechanism;
    this.authenticatedPermissions = user.permissions === undefined
      ? undefined
      : compileRabbitMqPermissions({ [user.username]: user.permissions });
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter()
        .writeUint32(correlationId)
        .writeUint16(RABBITMQ_STREAM_RESPONSE_CODE.OK)
        .writeBytes(null),
    );
    await this.sendFrame({
      key: RABBITMQ_STREAM_KEY.TUNE,
      version: frame.version,
      payload: new RabbitMqStreamWriter()
        .writeUint32(this.options.frameMax)
        .writeUint32(this.options.heartbeat)
        .toBuffer(),
    });
  }

  private async handleTuneResponse(frame: RabbitMqStreamFrame): Promise<void> {
    if (this.username === undefined || this.tuneComplete) {
      throw new Error("RabbitMQ Stream Tune response arrived outside authentication negotiation");
    }
    const reader = new RabbitMqStreamReader(frame.payload);
    const clientFrameMax = reader.readUint32();
    const clientHeartbeat = reader.readUint32();
    reader.expectEnd();
    if (this.options.frameMax === 0) {
      this.negotiatedFrameMax = clientFrameMax;
    } else if (clientFrameMax === 0) {
      this.negotiatedFrameMax = this.options.frameMax;
    } else {
      this.negotiatedFrameMax = Math.min(this.options.frameMax, clientFrameMax);
    }
    if (this.options.heartbeat === 0) {
      this.negotiatedHeartbeat = clientHeartbeat;
    } else if (clientHeartbeat === 0) {
      this.negotiatedHeartbeat = this.options.heartbeat;
    } else {
      this.negotiatedHeartbeat = Math.min(this.options.heartbeat, clientHeartbeat);
    }
    if (this.negotiatedHeartbeat > 0) this.startHeartbeatMonitor();
    this.tuneComplete = true;
  }

  private async handleOpen(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const virtualHost = reader.readString();
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    if (this.username === undefined || !this.tuneComplete || virtualHost === null || this.isOpen()) {
      await this.sendOpenResponse(frame, correlationId, RABBITMQ_STREAM_RESPONSE_CODE.VIRTUAL_HOST_ACCESS_FAILURE);
      return;
    }
    if (!this.options.virtualHosts.includes(virtualHost) || !this.hasVirtualHostAccess(virtualHost)) {
      await this.sendOpenResponse(frame, correlationId, RABBITMQ_STREAM_RESPONSE_CODE.VIRTUAL_HOST_ACCESS_FAILURE);
      return;
    }
    if (!await this.options.authenticationStore.tryAcquireUserConnection(this.username, this.id)) {
      await this.sendOpenResponse(frame, correlationId, RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED);
      return;
    }
    this.userConnectionLimitAcquired = true;
    if (!await this.options.runtimeParameterStore.tryAcquireVirtualHostConnection(virtualHost, this.id)) {
      this.userConnectionLimitAcquired = false;
      await this.options.authenticationStore.releaseUserConnection(this.id);
      await this.sendOpenResponse(frame, correlationId, RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED);
      return;
    }
    this.virtualHostConnectionLimitAcquired = true;
    this.virtualHost = virtualHost;
    this.broker = this.options.brokerForVirtualHost(virtualHost);
    this.frameDecoder.setMaxFrameSize(this.negotiatedFrameMax);
    if (this.handshakeTimer !== undefined) {
      clearTimeout(this.handshakeTimer);
      this.handshakeTimer = undefined;
    }
    await this.sendOpenResponse(frame, correlationId, RABBITMQ_STREAM_RESPONSE_CODE.OK);
  }

  private async handleCreate(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const stream = reader.readString();
    const arguments_ = reader.readArray((values) => [values.readString(), values.readString()] as const);
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    let responseCode: number = RABBITMQ_STREAM_RESPONSE_CODE.OK;
    if (stream === null || !this.isOpen()) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (!this.hasResourcePermission("configure", stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
    } else if (this.broker!.hasQueue(stream)) {
      try {
        const existing = this.broker!.getQueue(stream, this.id);
        responseCode = existing.queueType === "stream"
          ? RABBITMQ_STREAM_RESPONSE_CODE.STREAM_ALREADY_EXISTS
          : RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
      } catch {
        responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
      }
    } else {
      try {
        await this.broker!.declareQueue(
          stream,
          {
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: streamArguments(arguments_),
          },
          this.id,
          false,
        );
      } catch (error) {
        responseCode = responseCodeForBrokerError(error);
      }
    }
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter().writeUint32(correlationId).writeUint16(responseCode),
    );
  }

  private async handleDelete(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const stream = reader.readString();
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    let responseCode: number = RABBITMQ_STREAM_RESPONSE_CODE.OK;
    if (stream === null || !this.isOpen()) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (!this.hasResourcePermission("configure", stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
    } else if (!this.broker!.hasQueue(stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.STREAM_DOES_NOT_EXIST;
    } else {
      try {
        const queue = this.broker!.getQueue(stream, this.id);
        if (queue.queueType !== "stream") {
          responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
        } else {
          await this.broker!.deleteQueue(stream, this.id, false, false);
        }
      } catch (error) {
        responseCode = responseCodeForBrokerError(error);
      }
    }
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter().writeUint32(correlationId).writeUint16(responseCode),
    );
  }

  private async handleMetadata(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const streams = reader.readArray((values) => values.readString());
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    const broker = this.broker;
    const endpointByNodeId = new Map(this.metadataBrokers().map((endpoint) => [endpoint.id, endpoint] as const));
    const requestedStreams = streams.map((stream): StreamMetadataReply => {
      if (stream === null || broker === undefined || !this.isOpen()) {
        return { name: stream, code: RABBITMQ_STREAM_RESPONSE_CODE.VIRTUAL_HOST_ACCESS_FAILURE, replicaNodeIds: [] };
      }
      if (!this.hasResourcePermission("read", stream)) {
        return { name: stream, code: RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED, replicaNodeIds: [] };
      }
      if (!broker.hasQueue(stream)) {
        return { name: stream, code: RABBITMQ_STREAM_RESPONSE_CODE.STREAM_DOES_NOT_EXIST, replicaNodeIds: [] };
      }
      try {
        const queue = broker.getQueue(stream, this.id);
        if (queue.queueType !== "stream") {
          return {
            name: stream,
            code: RABBITMQ_STREAM_RESPONSE_CODE.STREAM_DOES_NOT_EXIST,
            replicaNodeIds: [],
          };
        }
        if (queue.streamMemberIds === undefined || this.options.clusterNodeId === undefined) {
          return { name: stream, code: RABBITMQ_STREAM_RESPONSE_CODE.OK, leaderNodeId: "local", replicaNodeIds: [] };
        }
        const leaderId = queue.streamLeaderId ?? queue.streamMemberIds[0];
        return {
          name: stream,
          code: RABBITMQ_STREAM_RESPONSE_CODE.OK,
          ...(leaderId === undefined ? {} : { leaderNodeId: leaderId }),
          replicaNodeIds: queue.streamMemberIds.filter((memberId) => memberId !== leaderId),
        };
      } catch {
        return { name: stream, code: RABBITMQ_STREAM_RESPONSE_CODE.STREAM_DOES_NOT_EXIST, replicaNodeIds: [] };
      }
    });
    const referencedNodeIds = new Set<string>();
    for (const stream of requestedStreams) {
      if (stream.code !== RABBITMQ_STREAM_RESPONSE_CODE.OK) continue;
      if (stream.leaderNodeId !== undefined) referencedNodeIds.add(stream.leaderNodeId);
      for (const replicaNodeId of stream.replicaNodeIds) referencedNodeIds.add(replicaNodeId);
    }
    const relevantEndpoints = [...referencedNodeIds].flatMap((nodeId) => {
      const endpoint = endpointByNodeId.get(nodeId);
      return endpoint === undefined ? [] : [endpoint];
    }).sort((left, right) => {
      const hostOrder = Buffer.compare(Buffer.from(left.host, "utf8"), Buffer.from(right.host, "utf8"));
      if (hostOrder !== 0) return hostOrder;
      if (left.port !== right.port) return left.port - right.port;
      return left.id < right.id ? -1 : left.id === right.id ? 0 : 1;
    });
    const referenceByEndpoint = new Map<string, number>();
    const referenceByNodeId = new Map<string, number>();
    const brokers: { readonly reference: number; readonly host: string; readonly port: number }[] = [];
    for (const endpoint of relevantEndpoints) {
      const endpointKey = endpoint.host + "\0" + String(endpoint.port);
      let reference = referenceByEndpoint.get(endpointKey);
      if (reference === undefined) {
        reference = brokers.length;
        referenceByEndpoint.set(endpointKey, reference);
        brokers.push({ reference, host: endpoint.host, port: endpoint.port });
      }
      referenceByNodeId.set(endpoint.id, reference);
    }
    const streamMetadata = requestedStreams.map((stream) => ({
      name: stream.name,
      code: stream.code,
      leader: stream.leaderNodeId === undefined ? 0xffff : referenceByNodeId.get(stream.leaderNodeId) ?? 0xffff,
      replicas: stream.replicaNodeIds.flatMap((nodeId) => {
        const reference = referenceByNodeId.get(nodeId);
        return reference === undefined ? [] : [reference];
      }),
    }));
    const writer = new RabbitMqStreamWriter()
      .writeUint32(correlationId)
      .writeArray(brokers, (values, info) => {
        values.writeUint16(info.reference).writeString(info.host).writeUint32(info.port);
      })
      .writeArray(streamMetadata, (values, info) => {
        values.writeString(info.name)
          .writeUint16(info.code)
          .writeUint16(info.leader)
          .writeArray(info.replicas, (replicas, reference) => replicas.writeUint16(reference));
      });
    await this.sendResponse(frame, writer);
  }

  private metadataBrokers(): readonly { readonly id: string; readonly host: string; readonly port: number }[] {
    const members = this.options.clusterMembers;
    const nodeId = this.options.clusterNodeId;
    if (members === undefined || nodeId === undefined) {
      return [{ id: "local", host: this.options.host, port: this.socket.localPort ?? this.options.port }];
    }
    const currentPort = this.socket.localPort ?? this.options.port;
    const sharedPort = this.options.port === 0 ? (this.options.secure ? 5551 : 5552) : this.options.port;
    return members.map((member) => {
      const isCurrentNode = member.id === nodeId;
      const host = this.options.secure
        ? member.streamTlsHost ?? member.streamHost ?? (isCurrentNode ? this.options.host : member.host)
        : member.streamHost ?? (isCurrentNode ? this.options.host : member.host);
      const memberPort = this.options.secure ? member.streamTlsPort : member.streamPort;
      return {
        id: member.id,
        host,
        port: memberPort ?? (isCurrentNode ? currentPort : sharedPort),
      };
    });
  }

  private async handleRoute(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const routingKey = reader.readString();
    const superStream = reader.readString();
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    let responseCode: number = RABBITMQ_STREAM_RESPONSE_CODE.OK;
    let streams: string[] = [];
    if (routingKey === null || superStream === null || !this.isOpen()) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (!this.hasResourcePermission("write", superStream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
    } else {
      try {
        const routed = await this.broker!.routeStreamPartitions(superStream, routingKey);
        if (routed.some((stream) => !this.hasResourcePermission("write", stream))) {
          responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
        } else {
          streams = routed;
        }
      } catch (error) {
        responseCode = responseCodeForBrokerError(error);
      }
    }
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter()
        .writeUint32(correlationId)
        .writeUint16(responseCode)
        .writeArray(streams, (values, stream) => values.writeString(stream)),
    );
  }

  private async handlePartitions(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const superStream = reader.readString();
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    let responseCode: number = RABBITMQ_STREAM_RESPONSE_CODE.OK;
    let streams: string[] = [];
    if (superStream === null || !this.isOpen()) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (!this.hasResourceReadOrWritePermission(superStream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
    } else {
      try {
        const partitions = await this.broker!.streamPartitionsForExchange(superStream);
        if (partitions.some((stream) => !this.hasResourceReadOrWritePermission(stream))) {
          responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
        } else {
          streams = partitions;
        }
      } catch (error) {
        responseCode = responseCodeForBrokerError(error);
      }
    }
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter()
        .writeUint32(correlationId)
        .writeUint16(responseCode)
        .writeArray(streams, (values, stream) => values.writeString(stream)),
    );
  }

  private async handleExchangeCommandVersions(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    reader.readArray((values) => [values.readUint16(), values.readUint16(), values.readUint16()] as const);
    reader.expectEnd();
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter()
        .writeUint32(this.readCorrelationId(frame.payload))
        .writeUint16(RABBITMQ_STREAM_RESPONSE_CODE.OK)
        .writeArray(RABBITMQ_STREAM_COMMAND_VERSIONS, (values, [key, minVersion, maxVersion]) => {
          values.writeUint16(key).writeUint16(minVersion).writeUint16(maxVersion);
        }),
    );
  }

  private async handleCreateSuperStream(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const superStream = reader.readString();
    const partitionValues = reader.readArray((values) => values.readString());
    const bindingKeyValues = reader.readArray((values) => values.readString());
    const properties = reader.readArray((values) => [values.readString(), values.readString()] as const);
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    let responseCode: number = RABBITMQ_STREAM_RESPONSE_CODE.OK;
    const partitions = partitionValues.filter((value): value is string => value !== null);
    const bindingKeys = bindingKeyValues.filter((value): value is string => value !== null);
    const allNamesValid = superStream !== null
      && isValidSuperStreamName(superStream)
      && partitionValues.every((value) => value !== null && isValidSuperStreamName(value));
    if (
      !this.isOpen()
      || !allNamesValid
      || partitionValues.some((value) => value === null)
      || bindingKeyValues.some((value) => value === null)
      || partitions.length !== bindingKeys.length
      || new Set(partitions).size !== partitions.length
      || partitions.length > this.options.maxSuperStreamPartitions
    ) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (!this.hasSuperStreamManagementPermissions(superStream!, partitions)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
    } else if (
      this.broker!.hasExchange(superStream!)
      || partitions.some((partition) => this.broker!.hasQueue(partition))
    ) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.STREAM_ALREADY_EXISTS;
    } else {
      let exchangeCreated = false;
      let currentPartition: string | undefined;
      const createdPartitions: string[] = [];
      try {
        await this.broker!.declareExchange(superStream!, {
          type: "direct",
          durable: true,
          autoDelete: false,
          internal: false,
          arguments: [["x-super-stream", { type: "bool", value: true }]],
        }, false, true);
        exchangeCreated = true;
        const hasLeaderLocator = properties.some(([key]) => (
          key === "leader-locator" || key === "x-queue-leader-locator"
        ));
        const streamProperties = hasLeaderLocator
          ? properties
          : [...properties, ["leader-locator", "balanced"] as const];
        const argumentsTable = streamArguments(streamProperties);
        for (let index = 0; index < partitions.length; index += 1) {
          const partition = partitions[index]!;
          currentPartition = partition;
          await this.broker!.declareQueue(
            partition,
            { durable: true, exclusive: false, autoDelete: false, arguments: argumentsTable },
            this.id,
            false,
            undefined,
            undefined,
            true,
          );
          createdPartitions.push(partition);
          currentPartition = undefined;
        }
        for (let index = 0; index < partitions.length; index += 1) {
          await this.broker!.bindQueue(
            partitions[index]!,
            superStream!,
            bindingKeys[index]!,
            [["x-stream-partition-order", { type: "long", value: BigInt(index) }]],
            this.id,
          );
        }
      } catch (error) {
        const resourceAlreadyExists = (!exchangeCreated && this.broker!.hasExchange(superStream!))
          || (currentPartition !== undefined && this.broker!.hasQueue(currentPartition));
        let cleanupFailed = false;
        for (const partition of createdPartitions.reverse()) {
          try {
            await this.broker!.deleteQueue(partition, this.id, false, false);
          } catch {
            cleanupFailed = true;
          }
        }
        if (exchangeCreated) {
          try {
            await this.broker!.deleteExchange(superStream!, false);
          } catch {
            cleanupFailed = true;
          }
        }
        responseCode = cleanupFailed
          ? RABBITMQ_STREAM_RESPONSE_CODE.INTERNAL_ERROR
          : resourceAlreadyExists
            ? RABBITMQ_STREAM_RESPONSE_CODE.STREAM_ALREADY_EXISTS
            : responseCodeForBrokerError(error);
      }
    }
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter().writeUint32(correlationId).writeUint16(responseCode),
    );
  }

  private async handleDeleteSuperStream(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const superStream = reader.readString();
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    let responseCode: number = RABBITMQ_STREAM_RESPONSE_CODE.OK;
    if (superStream === null || !this.isOpen()) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (!this.hasResourcePermission("configure", superStream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
    } else {
      try {
        const partitions = await this.broker!.streamPartitionsForExchange(superStream);
        if (!this.hasSuperStreamManagementPermissions(superStream, partitions)) {
          responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
        } else {
          for (const partition of [...new Set(partitions)]) {
            await this.broker!.deleteQueue(partition, this.id, false, false);
          }
          await this.broker!.deleteExchange(superStream, false);
        }
      } catch (error) {
        responseCode = responseCodeForBrokerError(error);
      }
    }
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter().writeUint32(correlationId).writeUint16(responseCode),
    );
  }

  private async handleDeclarePublisher(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const publisherId = reader.readUint8();
    const reference = reader.readString();
    const stream = reader.readString();
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    let responseCode: number = RABBITMQ_STREAM_RESPONSE_CODE.OK;
    if (!this.isOpen() || stream === null) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (this.publishers.has(publisherId)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (reference !== null && Buffer.byteLength(reference, "utf8") > 256) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (!this.hasResourcePermission("write", stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
    } else if (!this.isStream(stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.STREAM_DOES_NOT_EXIST;
    } else {
      this.publishers.set(publisherId, {
        id: publisherId,
        stream,
        reference,
        messagesPublished: 0,
        messagesConfirmed: 0,
        messagesErrored: 0,
      });
    }
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter().writeUint32(correlationId).writeUint16(responseCode),
    );
  }

  private async handleQueryPublisherSequence(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const reference = reader.readString();
    const stream = reader.readString();
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    let responseCode: number = RABBITMQ_STREAM_RESPONSE_CODE.NO_OFFSET;
    let sequence = 0n;
    if (!this.isOpen() || stream === null) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (!this.hasResourcePermission("write", stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
    } else if (!this.isStream(stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.STREAM_DOES_NOT_EXIST;
    } else if (reference !== null) {
      if (Buffer.byteLength(reference, "utf8") > 256) {
        responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
      } else {
        const existing = await this.broker!.queryStreamPublisherSequence(reference, stream);
        if (existing !== undefined) {
          responseCode = RABBITMQ_STREAM_RESPONSE_CODE.OK;
          sequence = existing;
        }
      }
    }
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter()
        .writeUint32(correlationId)
        .writeUint16(responseCode)
        .writeUint64(sequence),
    );
  }

  private async handleDeletePublisher(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const publisherId = reader.readUint8();
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    await this.publishReplies.drain();
    const responseCode = this.publishers.delete(publisherId)
      ? RABBITMQ_STREAM_RESPONSE_CODE.OK
      : RABBITMQ_STREAM_RESPONSE_CODE.PUBLISHER_DOES_NOT_EXIST;
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter().writeUint32(correlationId).writeUint16(responseCode),
    );
  }

  private async handlePublish(frame: RabbitMqStreamFrame): Promise<void> {
    if (frame.version !== 1 && frame.version !== 2) {
      throw new Error("Unsupported RabbitMQ Stream Publish version " + String(frame.version));
    }
    const reader = new RabbitMqStreamReader(frame.payload);
    const publisherId = reader.readUint8();
    const messages = reader.readArray((values) => ({
      publishingId: values.readUint64(),
      ...(frame.version === 2 ? { filterValue: values.readString() } : {}),
      message: values.readBytes(),
    }));
    reader.expectEnd();
    const publisher = this.publishers.get(publisherId);
    const confirmations: bigint[] = [];
    const persistence: Array<Promise<unknown>> = [];
    const errors: Array<readonly [bigint, number]> = [];
    if (publisher !== undefined) publisher.messagesPublished += messages.length;
    for (const published of messages) {
      if (publisher === undefined) {
        errors.push([published.publishingId, RABBITMQ_STREAM_RESPONSE_CODE.PUBLISHER_DOES_NOT_EXIST]);
        continue;
      }
      try {
        const { persisted } = await this.publishStreamMessage(
          publisher.stream,
          published.message,
          published.filterValue ?? null,
          publisher.reference === null
            ? undefined
            : {
              reference: publisher.reference,
              stream: publisher.stream,
              publishingId: published.publishingId,
            },
          publisherId,
        );
        confirmations.push(published.publishingId);
        if (persisted !== undefined) persistence.push(persisted);
      } catch (error) {
        errors.push([published.publishingId, responseCodeForBrokerError(error)]);
      }
    }
    await this.publishReplies.send(
      persistence.length === 0 ? undefined : Promise.all(persistence).then(() => undefined),
      async (failure) => {
        if (failure !== undefined) {
          const responseCode = responseCodeForBrokerError(failure);
          errors.push(...confirmations.splice(0).map((publishingId) => [publishingId, responseCode] as const));
        }
        if (publisher !== undefined) {
          publisher.messagesConfirmed += confirmations.length;
          publisher.messagesErrored += errors.length;
        }
        await this.sendPublishOutcomes(frame.version, publisherId, confirmations, errors);
      },
    );
  }

  private async sendPublishOutcomes(
    version: number,
    publisherId: number,
    confirmations: readonly bigint[],
    errors: readonly (readonly [bigint, number])[],
  ): Promise<void> {
    if (confirmations.length > 0) {
      await this.sendFrame({
        key: RABBITMQ_STREAM_KEY.PUBLISH_CONFIRM,
        version,
        payload: new RabbitMqStreamWriter()
          .writeUint8(publisherId)
          .writeArray(confirmations, (writer, publishingId) => writer.writeUint64(publishingId))
          .toBuffer(),
      });
    }
    if (errors.length > 0) {
      await this.sendFrame({
        key: RABBITMQ_STREAM_KEY.PUBLISH_ERROR,
        version,
        payload: new RabbitMqStreamWriter()
          .writeUint8(publisherId)
          .writeArray(errors, (writer, [publishingId, responseCode]) => {
            writer.writeUint64(publishingId).writeUint16(responseCode);
          })
          .toBuffer(),
      });
    }
  }

  private async handleSubscribe(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const subscriptionId = reader.readUint8();
    const stream = this.readRequiredString(reader, "stream");
    const offsetSpec = this.readOffsetSpecification(reader);
    const initialCredit = reader.readUint16();
    const properties = reader.readArray((values) => [
      this.readRequiredString(values, "subscription property key"),
      this.readRequiredString(values, "subscription property value"),
    ] as const);
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    let responseCode: number = RABBITMQ_STREAM_RESPONSE_CODE.OK;
    if (properties.length > 512) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (!this.isOpen()) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (this.subscriptions.has(subscriptionId)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.SUBSCRIPTION_ID_ALREADY_EXISTS;
    } else if (!this.hasResourcePermission("read", stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
    } else if (!this.isStream(stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.STREAM_DOES_NOT_EXIST;
    }

    let subscription: StreamSubscription | undefined;
    if (responseCode === RABBITMQ_STREAM_RESPONSE_CODE.OK) {
      const filterValues = properties
        .filter(([key]) => key.startsWith("filter."))
        .map(([, value]) => value);
      const matchUnfiltered = properties.some(([key, value]) => key === "match-unfiltered" && value === "true");
      subscription = {
        id: subscriptionId,
        stream,
        properties,
        consumer: undefined as unknown as BrokerConsumer,
        credit: initialCredit,
        active: true,
        messagesConsumed: 0,
      };
      subscription.consumer = {
        tag: "stream-" + String(subscriptionId) + "-" + this.id,
        traceContext: {
          connectionName: this.id,
          channelNumber: subscriptionId,
          username: this.username ?? "",
        },
        noAck: true,
        exclusive: false,
        priority: 0n,
        streamOffsetSpec: offsetSpec,
        ...(filterValues.length === 0 ? {} : { streamFilterValues: filterValues }),
        streamMatchUnfiltered: matchUnfiltered,
        canReceive: () => subscription!.active && subscription!.credit > 0 && this.isOpen() && !this.socket.destroyed,
        isConnected: () => subscription!.active && !this.closed && !this.socket.destroyed,
        beginDelivery: () => {
          if (subscription!.credit <= 0) {
            throw new BrokerOperationError("Stream subscription has no delivery credit", 406);
          }
          subscription!.credit -= 1;
        },
        deliver: async (queueName: string, message: BrokerMessage) => {
          if (message.streamOffset === undefined || message.streamTimestampMs === undefined) {
            throw new BrokerOperationError("Stream delivery is missing its offset metadata", 541);
          }
          await this.sendFrame(encodeRabbitMqStreamDeliveryFrame({
            subscriptionId,
            offset: message.streamOffset,
            timestampMs: message.streamTimestampMs,
            message: encodeRabbitMqAmqp10Message(message),
          }));
          subscription!.messagesConsumed += 1;
          await this.broker!.acknowledge([{ queueName, message, consumer: subscription!.consumer }]);
        },
        endDelivery: () => undefined,
        cancel: () => {
          subscription!.active = false;
        },
      };
      try {
        await this.broker!.addConsumer(stream, this.id, subscription.consumer);
        this.subscriptions.set(subscriptionId, subscription);
      } catch (error) {
        responseCode = responseCodeForBrokerError(error);
        subscription.active = false;
        subscription = undefined;
      }
    }
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter().writeUint32(correlationId).writeUint16(responseCode),
    );
    if (responseCode === RABBITMQ_STREAM_RESPONSE_CODE.OK && subscription !== undefined) {
      await this.broker!.dispatchQueue(stream);
    }
  }

  private async handleCredit(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = new RabbitMqStreamReader(frame.payload);
    const subscriptionId = reader.readUint8();
    const credit = reader.readInt16();
    reader.expectEnd();
    const subscription = this.subscriptions.get(subscriptionId);
    const responseCode = subscription === undefined
      ? RABBITMQ_STREAM_RESPONSE_CODE.SUBSCRIPTION_ID_DOES_NOT_EXIST
      : credit < 0
        ? RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED
        : RABBITMQ_STREAM_RESPONSE_CODE.OK;
    if (responseCode !== RABBITMQ_STREAM_RESPONSE_CODE.OK) {
      await this.sendFrame({
        key: frame.key | 0x8000,
        version: frame.version,
        payload: new RabbitMqStreamWriter().writeUint16(responseCode).writeUint8(subscriptionId).toBuffer(),
      });
      return;
    }
    if (subscription !== undefined && credit > 0) {
      subscription.credit = Math.min(0x7fff_ffff, subscription.credit + credit);
      await this.broker!.dispatchQueue(subscription.stream);
    }
  }

  private async handleStoreOffset(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = new RabbitMqStreamReader(frame.payload);
    const reference = this.readRequiredString(reader, "offset reference");
    const stream = this.readRequiredString(reader, "stream");
    const offset = reader.readUint64();
    reader.expectEnd();
    if (Buffer.byteLength(reference, "utf8") > 256 || !this.isOpen()) {
      throw new BrokerOperationError("Stream offset reference or connection is invalid", 406);
    }
    if (!this.hasResourcePermission("read", stream)) {
      throw new BrokerOperationError("Read access to stream " + stream + " was refused", 403);
    }
    if (!this.isStream(stream)) {
      throw new BrokerOperationError("Stream " + stream + " does not exist", 404);
    }
    const username = this.username;
    if (username === undefined) {
      throw new BrokerOperationError("Stream offset storage requires an authenticated user", 403);
    }
    await this.broker!.storeStreamOffset(username, reference, stream, offset);
  }

  private async handleQueryOffset(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const reference = this.readRequiredString(reader, "offset reference");
    const stream = this.readRequiredString(reader, "stream");
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    let responseCode: number = RABBITMQ_STREAM_RESPONSE_CODE.OK;
    let offset = 0n;
    if (!this.isOpen()) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (Buffer.byteLength(reference, "utf8") > 256) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (!this.hasResourcePermission("read", stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
    } else if (!this.isStream(stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.STREAM_DOES_NOT_EXIST;
    } else {
      const stored = this.broker!.queryStreamOffset(this.username!, reference, stream);
      if (stored === undefined) responseCode = RABBITMQ_STREAM_RESPONSE_CODE.NO_OFFSET;
      else offset = stored;
    }
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter()
        .writeUint32(correlationId)
        .writeUint16(responseCode)
        .writeUint64(offset),
    );
  }

  private async handleUnsubscribe(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const subscriptionId = reader.readUint8();
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    const subscription = this.subscriptions.get(subscriptionId);
    const responseCode = subscription === undefined
      ? RABBITMQ_STREAM_RESPONSE_CODE.SUBSCRIPTION_ID_DOES_NOT_EXIST
      : RABBITMQ_STREAM_RESPONSE_CODE.OK;
    if (subscription !== undefined) {
      await this.removeSubscription(subscription);
    }
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter().writeUint32(correlationId).writeUint16(responseCode),
    );
  }

  private async handleStreamStats(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const stream = this.readRequiredString(reader, "stream");
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    let responseCode: number = RABBITMQ_STREAM_RESPONSE_CODE.OK;
    let statistics: Array<readonly [string, bigint]> = [];
    if (!this.isOpen()) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (!this.hasResourcePermission("read", stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
    } else if (!this.isStream(stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.STREAM_DOES_NOT_EXIST;
    } else {
      const stateMachine = this.broker!.getQueue(stream, this.id).streamStateMachine;
      if (stateMachine === undefined || stateMachine.nextOffset === stateMachine.firstOffset) {
        responseCode = RABBITMQ_STREAM_RESPONSE_CODE.NO_OFFSET;
      } else {
        const committedChunkId = stateMachine.nextOffset - 1n;
        statistics = [
          ["first_chunk_id", stateMachine.firstOffset],
          ["last_chunk_id", committedChunkId],
          ["committed_chunk_id", committedChunkId],
        ];
      }
    }
    const writer = new RabbitMqStreamWriter()
      .writeUint32(correlationId)
      .writeUint16(responseCode)
      .writeArray(statistics, (values, [key, value]) => values.writeString(key).writeInt64(value));
    await this.sendResponse(frame, writer);
  }

  private async handleResolveOffsetSpecification(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    const stream = this.readRequiredString(reader, "stream");
    const offsetSpec = this.readOffsetSpecification(reader);
    const properties = reader.readArray((values) => [
      this.readRequiredString(values, "offset property key"),
      this.readRequiredString(values, "offset property value"),
    ] as const);
    reader.expectEnd();
    const correlationId = this.readCorrelationId(frame.payload);
    let responseCode: number = RABBITMQ_STREAM_RESPONSE_CODE.OK;
    let offset = 0n;
    if (properties.length > 512) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (!this.isOpen()) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
    } else if (!this.hasResourcePermission("read", stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
    } else if (!this.isStream(stream)) {
      responseCode = RABBITMQ_STREAM_RESPONSE_CODE.STREAM_DOES_NOT_EXIST;
    } else {
      const stateMachine = this.broker!.getQueue(stream, this.id).streamStateMachine;
      if (stateMachine === undefined) {
        responseCode = RABBITMQ_STREAM_RESPONSE_CODE.STREAM_DOES_NOT_EXIST;
      } else {
        offset = stateMachine.resolveOffset(offsetSpec);
        const filterValues = properties
          .filter(([key]) => key.startsWith("filter."))
          .map(([, value]) => value);
        const matchUnfiltered = properties.some(([key, value]) => key === "match-unfiltered" && value === "true");
        if (filterValues.length > 0) {
          let entry = stateMachine.readAtOrAfter(offset);
          while (entry !== undefined && !streamEntryMatchesFilter(entry.message, filterValues, matchUnfiltered)) {
            entry = stateMachine.readAtOrAfter(entry.offset + 1n);
          }
          offset = entry?.offset ?? stateMachine.nextOffset;
        }
      }
    }
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter()
        .writeUint32(correlationId)
        .writeUint16(responseCode)
        .writeUint16(4)
        .writeUint64(offset),
    );
  }

  private readOffsetSpecification(reader: RabbitMqStreamReader): RabbitMqStreamOffsetSpec {
    const type = reader.readUint16();
    switch (type) {
      case 1:
        return { type: "first" };
      case 2:
        return { type: "last" };
      case 3:
        return { type: "next" };
      case 4:
        return { type: "offset", value: reader.readUint64() };
      case 5:
        return { type: "timestamp", value: reader.readInt64() };
      default:
        throw new BrokerOperationError("Stream offset specification type is unsupported", 406);
    }
  }

  private readRequiredString(reader: RabbitMqStreamReader, name: string): string {
    const value = reader.readString();
    if (value === null) throw new BrokerOperationError("RabbitMQ Stream " + name + " cannot be null", 406);
    return value;
  }

  private async removeSubscription(subscription: StreamSubscription): Promise<void> {
    if (!this.subscriptions.delete(subscription.id)) return;
    subscription.active = false;
    await this.broker?.removeConsumer(subscription.stream, subscription.consumer);
  }

  private async removeAllSubscriptions(): Promise<void> {
    for (const subscription of [...this.subscriptions.values()]) {
      try {
        await this.removeSubscription(subscription);
      } catch (error) {
        this.reportError(error);
      }
    }
  }

  private async publishStreamMessage(
    stream: string,
    messageBytes: Buffer | null,
    filterValue: string | null,
    publisherSequence?: BrokerStreamPublisherSequence,
    publisherId = 0,
  ): Promise<Pick<BrokerPublishResult, "persisted">> {
    if (!this.isOpen() || messageBytes === null) {
      throw new BrokerOperationError("Stream publish requires an open connection and a message", 406);
    }
    if (!this.hasResourcePermission("write", stream)) {
      throw new BrokerOperationError("Write access to stream " + stream + " was refused", 403);
    }
    if (messageBytes.byteLength > this.options.maxMessageSize) {
      throw new BrokerOperationError("Published message exceeds the configured maximum size", 406);
    }
    const decoded = decodeAmqp10Message(messageBytes);
    const content = decodeRabbitMqAmqp10Message(decoded);
    if (content.body.byteLength > this.options.maxMessageSize) {
      throw new BrokerOperationError("Published message body exceeds the configured maximum size", 406);
    }
    const username = this.username;
    if (content.properties.userId !== undefined && content.properties.userId !== username) {
      throw new BrokerOperationError("Published message user-id does not match the authenticated user", 403);
    }
    let amqp10Message = content.raw;
    let properties = content.properties;
    if (filterValue !== null) {
      const annotation: readonly [Amqp10Value, Amqp10Value] = [
        { type: "symbol", value: "x-stream-filter-value" },
        { type: "string", value: filterValue },
      ];
      amqp10Message = setAmqp10MessageAnnotations(amqp10Message, [annotation]);
      properties = {
        ...properties,
        headers: [
          ...(properties.headers ?? []).filter(([key]) => key !== "x-stream-filter-value"),
          ["x-stream-filter-value", { type: "longstr", value: filterValue }],
        ],
      };
    }
    const broker = this.broker!;
    const message = {
      id: randomUUID(),
      body: content.body,
      properties,
      amqp10Message,
      exchange: "",
      routingKey: stream,
      redelivered: false,
      deliveryAttempted: false,
    };
    broker.validatePublish("", message);
    const result = await broker.publish("", stream, message, publisherSequence, {
      connectionName: this.id,
      channelNumber: publisherId,
      username: username ?? "",
    }, { deferPersistence: true });
    if (result.rejected || !result.destinations.includes(stream)) {
      throw new BrokerOperationError("Stream rejected the published message", 406);
    }
    return result;
  }

  private isStream(stream: string): boolean {
    if (!this.isOpen() || !this.broker!.hasQueue(stream)) return false;
    try {
      return this.broker!.getQueue(stream, this.id).queueType === "stream";
    } catch {
      return false;
    }
  }

  private async handleClose(frame: RabbitMqStreamFrame): Promise<void> {
    const reader = this.readerWithCorrelation(frame);
    reader.readUint16();
    reader.readString();
    reader.expectEnd();
    await this.publishReplies.drain();
    await this.sendResponse(
      frame,
      new RabbitMqStreamWriter()
        .writeUint32(this.readCorrelationId(frame.payload))
        .writeUint16(RABBITMQ_STREAM_RESPONSE_CODE.OK),
    );
    this.closed = true;
    this.socket.end();
  }

  private async handleUnknownFrame(frame: RabbitMqStreamFrame): Promise<void> {
    if (frame.payload.byteLength < 4) {
      throw new Error("Unknown RabbitMQ Stream request does not contain a correlation ID");
    }
    await this.sendFrame({
      key: frame.key | 0x8000,
      version: frame.version,
      payload: new RabbitMqStreamWriter()
        .writeUint32(this.readCorrelationId(frame.payload))
        .writeUint16(RABBITMQ_STREAM_RESPONSE_CODE.UNKNOWN_FRAME)
        .toBuffer(),
    });
  }

  private async authenticate(username: string, password: string): Promise<RabbitMqAuthenticatedUser | undefined> {
    if (
      username === "guest"
      && !this.options.allowGuestRemote
      && !isLoopbackAddress(this.peerAddress)
    ) {
      return undefined;
    }
    const request: RabbitMqAuthenticationRequest = {
      username,
      secret: password,
      mechanism: "PLAIN",
      ...(this.peerAddress === undefined ? {} : { remoteAddress: this.peerAddress }),
    };
    if (this.options.authenticationProvider !== undefined) {
      return this.options.authenticationProvider.authenticate(request);
    }
    return this.options.authenticationStore.authenticate(username, password);
  }

  private hasVirtualHostAccess(virtualHost: string): boolean {
    const username = this.username;
    if (username === undefined) return false;
    const permissions = this.options.authenticationStore.permissions;
    if (permissions !== undefined && permissions.get(username)?.has(virtualHost) !== true) {
      return false;
    }
    return this.authenticatedPermissions === undefined
      || this.authenticatedPermissions.get(username)?.has(virtualHost) === true;
  }

  private hasResourcePermission(permission: "configure" | "write" | "read", resourceName: string): boolean {
    const username = this.username;
    const virtualHost = this.virtualHost;
    if (username === undefined || virtualHost === undefined) return false;
    for (const configuredPermissions of [this.options.authenticationStore.permissions, this.authenticatedPermissions]) {
      if (configuredPermissions === undefined) continue;
      const pattern = configuredPermissions.get(username)?.get(virtualHost)?.[permission];
      if (pattern === undefined || !pattern.test(resourceName)) return false;
    }
    return true;
  }

  private hasResourceReadOrWritePermission(resourceName: string): boolean {
    return this.hasResourcePermission("read", resourceName)
      || this.hasResourcePermission("write", resourceName);
  }

  private hasSuperStreamManagementPermissions(superStream: string, partitions: readonly string[]): boolean {
    return this.hasResourcePermission("configure", superStream)
      && this.hasResourcePermission("read", superStream)
      && partitions.every((partition) => (
        this.hasResourcePermission("configure", partition)
        && this.hasResourcePermission("write", partition)
      ));
  }

  private isOpen(): boolean {
    return this.username !== undefined && this.virtualHost !== undefined && this.broker !== undefined;
  }

  private readerWithCorrelation(frame: RabbitMqStreamFrame): RabbitMqStreamReader {
    if (frame.payload.byteLength < 4) {
      throw new Error("RabbitMQ Stream request does not contain a correlation ID");
    }
    const reader = new RabbitMqStreamReader(frame.payload);
    reader.readUint32();
    return reader;
  }

  private readCorrelationId(payload: Uint8Array): number {
    if (payload.byteLength < 4) throw new Error("RabbitMQ Stream request does not contain a correlation ID");
    return Buffer.from(payload).readUInt32BE(0);
  }

  private requireEmptyPayload(frame: RabbitMqStreamFrame): void {
    if (frame.payload.byteLength !== 0) throw new Error("RabbitMQ Stream heartbeat must not contain a payload");
  }

  private async sendOpenResponse(
    request: RabbitMqStreamFrame,
    correlationId: number,
    responseCode: number,
  ): Promise<void> {
    await this.sendResponse(
      request,
      new RabbitMqStreamWriter()
        .writeUint32(correlationId)
        .writeUint16(responseCode)
        .writeArray([], () => undefined),
    );
  }

  private async sendResponse(request: RabbitMqStreamFrame, writer: RabbitMqStreamWriter): Promise<void> {
    await this.sendFrame({ key: request.key | 0x8000, version: request.version, payload: writer.toBuffer() });
  }

  private sendFrame(frame: RabbitMqStreamFrame): Promise<void> {
    const operation = this.writeTail.then(async () => {
      if (this.socket.destroyed) throw new StreamPeerClosedError();
      const bytes = encodeRabbitMqStreamFrame(frame, {
        maxFrameSize: this.isOpen() ? this.negotiatedFrameMax : this.options.initialFrameMax,
      });
      await new Promise<void>((resolve, reject) => {
        this.socket.write(bytes, (error?: Error | null) => {
          if (error !== undefined && error !== null) reject(error);
          else resolve();
        });
      });
      this.lastSentAt = Date.now();
    });
    this.writeTail = operation.catch(() => undefined);
    return operation;
  }

  private startHeartbeatMonitor(): void {
    if (this.heartbeatTimer !== undefined) return;
    const intervalMs = this.negotiatedHeartbeat * 1000;
    this.heartbeatTimer = setInterval(() => {
      if (this.closed || this.socket.destroyed) return;
      const now = Date.now();
      if (now - this.lastReceivedAt > intervalMs * 2) {
        this.socket.destroy(new Error("RabbitMQ Stream heartbeat timed out"));
        return;
      }
      if (now - this.lastSentAt >= Math.max(1, Math.floor(intervalMs / 2))) {
        void this.sendFrame({ key: RABBITMQ_STREAM_KEY.HEARTBEAT, version: 1, payload: Buffer.alloc(0) })
          .catch((error: unknown) => this.reportError(error));
      }
    }, Math.max(1, Math.floor(intervalMs / 2)));
    this.heartbeatTimer.unref();
  }

  private reportError(error: unknown): void {
    try {
      this.options.onError(error instanceof Error ? error : new Error(String(error)));
    } catch {
      return;
    }
  }
}

class SocketStreamFrameInput implements StreamFrameInput {
  private readonly iterator: AsyncIterator<Buffer | Uint8Array>;
  private readonly frames: RabbitMqStreamFrame[] = [];
  private ended = false;

  constructor(socket: Socket, private readonly decoder: RabbitMqStreamFrameDecoder) {
    this.iterator = socket[Symbol.asyncIterator]();
  }

  async readFrame(): Promise<RabbitMqStreamFrame> {
    while (this.frames.length === 0) {
      if (this.ended) throw new StreamPeerClosedError();
      const next = await this.iterator.next();
      if (next.done) {
        this.ended = true;
        this.decoder.finish();
        throw new StreamPeerClosedError();
      }
      this.frames.push(...this.decoder.push(next.value));
    }
    return this.frames.shift()!;
  }
}

class StreamPeerClosedError extends Error {}

function parsePlainCredentials(data: Uint8Array): { readonly username: string; readonly password: string } | undefined {
  const firstSeparator = data.indexOf(0);
  const secondSeparator = firstSeparator < 0 ? -1 : data.indexOf(0, firstSeparator + 1);
  if (firstSeparator < 0 || secondSeparator < 0 || secondSeparator === firstSeparator + 1) return undefined;
  if (firstSeparator !== 0) return undefined;
  try {
    const username = new TextDecoder("utf-8", { fatal: true }).decode(data.subarray(firstSeparator + 1, secondSeparator));
    const password = new TextDecoder("utf-8", { fatal: true }).decode(data.subarray(secondSeparator + 1));
    return username.length === 0 ? undefined : { username, password };
  } catch {
    return undefined;
  }
}

function credentialsUsername(data: Uint8Array | null): string | undefined {
  return data === null ? undefined : parsePlainCredentials(data)?.username;
}

function streamArguments(
  properties: readonly (readonly [string | null, string | null])[],
): readonly (readonly [string, { readonly type: "longstr"; readonly value: string } | { readonly type: "long"; readonly value: bigint }])[] {
  const argumentNames: Readonly<Record<string, string>> = {
    "max-age": "x-max-age",
    "x-max-age": "x-max-age",
    "max-length-bytes": "x-max-length-bytes",
    "x-max-length-bytes": "x-max-length-bytes",
    "max-segment-size-bytes": "x-stream-max-segment-size-bytes",
    "x-stream-max-segment-size-bytes": "x-stream-max-segment-size-bytes",
    "filter-size-bytes": "x-stream-filter-size-bytes",
    "x-stream-filter-size-bytes": "x-stream-filter-size-bytes",
    "initial-cluster-size": "x-initial-cluster-size",
    "x-initial-cluster-size": "x-initial-cluster-size",
    "leader-locator": "x-queue-leader-locator",
    "x-queue-leader-locator": "x-queue-leader-locator",
  };
  const entries: Array<readonly [
    string,
    { readonly type: "longstr"; readonly value: string } | { readonly type: "long"; readonly value: bigint },
  ]> = [["x-queue-type", { type: "longstr", value: "stream" }]];
  const seen = new Set<string>();
  for (const [key, value] of properties) {
    if (key === null || value === null || key.length === 0 || seen.has(key)) {
      throw new BrokerOperationError("Stream creation properties require unique, non-empty keys and values", 406);
    }
    const name = argumentNames[key];
    if (name === undefined) {
      throw new BrokerOperationError("Unsupported stream creation property " + key, 406);
    }
    if (seen.has(name)) {
      throw new BrokerOperationError("Stream creation property " + key + " is duplicated", 406);
    }
    seen.add(name);
    if (name === "x-max-age" || name === "x-queue-leader-locator") {
      entries.push([name, { type: "longstr", value }]);
    } else {
      if (!/^[0-9]+$/.test(value)) {
        throw new BrokerOperationError("Stream creation property " + key + " must be a non-negative integer", 406);
      }
      const integer = BigInt(value);
      if (integer > (1n << 63n) - 1n) {
        throw new BrokerOperationError("Stream creation property " + key + " exceeds the supported maximum", 406);
      }
      entries.push([name, { type: "long", value: integer }]);
    }
  }
  return entries;
}

function responseCodeForBrokerError(error: unknown): number {
  if (error instanceof Amqp10ProtocolError) return RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
  if (error instanceof BrokerOperationError) {
    if (error.replyCode === 403) return RABBITMQ_STREAM_RESPONSE_CODE.ACCESS_REFUSED;
    if (error.replyCode === 404) return RABBITMQ_STREAM_RESPONSE_CODE.STREAM_DOES_NOT_EXIST;
    if (error.replyCode === 406) return RABBITMQ_STREAM_RESPONSE_CODE.PRECONDITION_FAILED;
  }
  return RABBITMQ_STREAM_RESPONSE_CODE.INTERNAL_ERROR;
}

function streamEntryMatchesFilter(
  message: { readonly contentHeader: string },
  filterValues: readonly string[],
  matchUnfiltered: boolean,
): boolean {
  const headers = decodeContentHeader(Buffer.from(message.contentHeader, "base64")).properties.headers ?? [];
  const filter = headers.find(([name]) => name === "x-stream-filter-value")?.[1];
  if (filter === undefined) return matchUnfiltered;
  if (filter.type !== "longstr") return false;
  const value = typeof filter.value === "string" ? filter.value : Buffer.from(filter.value).toString("utf8");
  return filterValues.includes(value);
}

function isLoopbackAddress(address: string | undefined): boolean {
  if (address === undefined) return false;
  const family = isIP(address);
  return family !== 0 && LOOPBACK_ADDRESSES.check(address, family === 4 ? "ipv4" : "ipv6");
}

function formatManagementPeerAddress(address: string, port: number): string {
  return isIP(address) === 6 ? "[" + address + "]:" + String(port) : address + ":" + String(port);
}

function isValidSuperStreamName(name: string): boolean {
  return name.length > 0
    && !name.startsWith("amq.")
    && Buffer.byteLength(name, "utf8") <= 255;
}
