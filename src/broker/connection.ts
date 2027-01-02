import { randomUUID, X509Certificate } from "node:crypto";
import { BlockList, isIP, type Socket } from "node:net";
import { TLSSocket } from "node:tls";
import {
  AMQP10_AMQP_HEADER,
  AMQP10_FRAME_TYPE_AMQP,
  AMQP10_FRAME_TYPE_SASL,
  AMQP10_MIN_FRAME_SIZE,
  AMQP10_SASL_HEADER,
  Amqp10FrameDecoder,
  Amqp10ProtocolError,
  decodeAmqp10Message,
  decodeAmqp10Performative,
  decodeAmqp10ProtocolHeader,
  encodeAmqp10Frame,
  encodeAmqp10Performative,
  encodeAmqp10ProtocolHeader,
  isAmqp10ProtocolHeader,
  isAmqp10SaslProtocolHeader,
  parseRabbitMqAmqp10SourceAddress,
  parseRabbitMqAmqp10TargetAddress,
  type Amqp10Frame,
  type Amqp10Value,
  type RabbitMqAmqp10Address,
  type RabbitMqAmqp10SourceAddress,
} from "../protocol/amqp10/index.js";
import {
  applyRabbitMqAmqp10ModifiedAnnotations,
  decodeRabbitMqAmqp10Message,
  encodeRabbitMqAmqp10Message,
} from "./amqp10-message.js";
import { handleRabbitMqAmqp10ManagementRequest } from "./amqp10-management.js";
import {
  DEFAULT_MAX_FRAME_SIZE,
  decodeContentHeader,
  decodeFieldTable,
  decodeMethod,
  encodeContentHeader,
  encodeFrame,
  encodeMethod,
  isAmqp091ProtocolHeader,
  AmqpProtocolError,
  FrameDecoder,
  FrameType,
  type AmqpBasicProperties,
  type AmqpContentHeader,
  type AmqpFrame,
  type AmqpFieldTable,
  type AmqpMethodArgumentValue,
  type DecodedAmqpMethod,
} from "../protocol/amqp091/index.js";
import type { AmqpFieldValue } from "../protocol/amqp091/field-table.js";
import { getMethodDefinition } from "../protocol/amqp091/method.js";
import type {
  RabbitMqAuthenticationMechanism,
  RabbitMqAuthenticationProvider,
  RabbitMqExternalAuthenticationOptions,
  RabbitMqAuthenticatedUser,
  RabbitMqAuthenticationRequest,
} from "./authentication.js";
import type { RabbitMqAuthenticationStore } from "./auth-store.js";
import { rabbitMqServerProperties } from "./server-properties.js";
import type { RabbitMqRuntimeParameterStore } from "./runtime-parameter-store.js";
import {
  BrokerOperationError,
  BrokerState,
  createServerNamedQueueName,
  DIRECT_REPLY_TO_QUEUE,
  isDirectReplyToQueueName,
  parseRabbitMqStreamFilterSpec,
  parseRabbitMqStreamOffsetSpec,
  type BrokerConsumer,
  type BrokerMessage,
  type BrokerTraceContext,
  type BrokerPublishResult,
} from "./state.js";
import type { RabbitMqStreamOffsetSpec } from "./stream-queue.js";
import {
  parseRabbitMqAmqp10PropertyFilter,
  type RabbitMqAmqp10PropertyFilter,
} from "./amqp10-stream-filter.js";
import type { RabbitMqAmqp10SoleConnectionProbe } from "./amqp10-sole-connection.js";
import {
  parseRabbitMqAmqp10SqlFilter,
  type RabbitMqAmqp10SqlFilter,
} from "./amqp10-sql-filter.js";
import { OrderedReplies } from "./ordered-replies.js";
import {
  compileRabbitMqPermissions,
  compileRabbitMqTopicPermissions,
  type CompiledRabbitMqPermissions,
  type CompiledRabbitMqTopicPermissions,
  type CompiledResourcePermissions,
  type CompiledTopicResourcePermissions,
} from "./permissions.js";

const MAX_CHANNEL_TRANSACTION_PUBLISHES = 10_000;
const MAX_QUORUM_QUEUE_CONSUMER_PREFETCH = 2_000;
const RABBITMQ_FRAME_ERROR_CLOSE_GRACE_MS = 3_000;
type RabbitMqQueueType = "classic" | "quorum" | "stream";
interface Amqp10StreamConsumerOptions {
  readonly consumer: Pick<
    BrokerConsumer,
    | "streamOffsetSpec" | "streamFilterValues" | "streamMatchUnfiltered"
    | "streamAmqp10PropertyFilters" | "streamAmqp10SqlFilter"
  >;
  readonly effectiveFilters?: Amqp10Value;
}

const RABBITMQ_442_CONSUMER_ARGUMENTS_BY_TYPE: Readonly<Record<RabbitMqQueueType, ReadonlySet<string>>> = {
  classic: new Set(["x-priority"]),
  quorum: new Set(["x-priority", "x-consumer-timeout"]),
  stream: new Set(["x-stream-offset", "x-stream-filter", "x-stream-match-unfiltered"]),
};
const RABBITMQ_442_CONSUMER_ARGUMENT_NAMES = new Set(
  Object.values(RABBITMQ_442_CONSUMER_ARGUMENTS_BY_TYPE).flatMap((argumentsForType) => [...argumentsForType]),
);
const LOOPBACK_ADDRESSES = new BlockList();
LOOPBACK_ADDRESSES.addSubnet("127.0.0.0", 8, "ipv4");
LOOPBACK_ADDRESSES.addAddress("::1", "ipv6");
LOOPBACK_ADDRESSES.addSubnet("::ffff:127.0.0.0", 104, "ipv6");

export interface ConnectionSettings {
  readonly frameMax: number;
  readonly initialFrameMax: number;
  readonly channelMax: number;
  readonly heartbeat: number;
  readonly handshakeTimeoutMs: number;
  readonly consumerTimeoutMs: number;
  readonly maxMessageSize: number;
  readonly authenticationStore: RabbitMqAuthenticationStore;
  readonly runtimeParameterStore: RabbitMqRuntimeParameterStore;
  readonly nodeName: string;
  readonly authenticationProvider?: RabbitMqAuthenticationProvider;
  readonly externalAuthentication?: RabbitMqExternalAuthenticationOptions;
  readonly anonymousLogin: { readonly username: string; readonly secret: string } | false;
  readonly virtualHosts: readonly string[];
  readonly allowGuestRemote: boolean;
  readonly allowGlobalQos: boolean;
  readonly allowDeprecatedAmqp10AddressV1: boolean;
  readonly onError: (error: Error) => void;
}

export interface RabbitMqManagementConsumerRecord {
  readonly virtualHost: string;
  readonly queueName: string;
  readonly consumerTag: string;
  readonly ackRequired: boolean;
  readonly active: boolean;
  readonly exclusive: boolean;
  readonly prefetchCount: number;
  readonly arguments: AmqpFieldTable;
  readonly consumerTimeout?: bigint;
  readonly user?: string;
  readonly channelDetails?: {
    readonly connectionName: string;
    readonly name: string;
    readonly node: string;
    readonly number: number;
    readonly peerHost: string | undefined;
    readonly peerPort: number | undefined;
    readonly user: string;
  };
}

export interface RabbitMqManagementConnectionRecord {
  readonly name: string;
  readonly virtualHost: string;
  readonly user: string;
  readonly node: string;
  readonly protocol: string;
  readonly type: "network";
  readonly state: "running" | "closing";
  readonly channels: number;
  readonly peerHost?: string;
  readonly peerPort?: number;
  readonly host?: string;
  readonly port?: number;
  readonly authMechanism?: string;
  readonly secure: boolean;
  readonly frameMax: number;
  readonly heartbeat: number;
  readonly clientProperties: AmqpFieldTable;
}

export interface RabbitMqManagementChannelRecord {
  readonly name: string;
  readonly connectionName: string;
  readonly virtualHost: string;
  readonly user: string;
  readonly node: string;
  readonly protocol: string;
  readonly number: number;
  readonly consumerCount: number;
  readonly prefetchCount: number;
  readonly globalPrefetchCount: number;
  readonly messagesUnacknowledged: number;
  readonly transactional: boolean;
  readonly publisherConfirm: boolean;
}

interface PendingPublish {
  readonly exchange: string;
  readonly routingKey: string;
  readonly mandatory: boolean;
  readonly immediate: boolean;
  readonly confirmTag: bigint;
  header: AmqpContentHeader | undefined;
  readonly chunks: Buffer[];
  receivedBytes: bigint;
}

type TransactionOperation =
  | { readonly type: "publish"; readonly pending: PendingPublish; readonly message: BrokerMessage }
  | { readonly type: "ack"; readonly deliveryTags: readonly bigint[] }
  | {
    readonly type: "reject";
    readonly deliveryTags: readonly bigint[];
    readonly requeue: boolean;
    readonly deliveryFailed: boolean;
  };

interface UnackedDelivery {
  readonly queueName: string;
  readonly message: BrokerMessage;
  readonly consumer: ConsumerState | undefined;
  readonly deliveredAtMs: number;
  readonly timeoutMs: bigint | undefined;
  timeoutTimer: NodeJS.Timeout | undefined;
  settling?: boolean;
  timingOut?: boolean;
}

interface ChannelState {
  readonly id: number;
  readonly consumers: Map<string, ConsumerState>;
  directReplyToRoute: string | undefined;
  readonly unacked: Map<bigint, UnackedDelivery>;
  mostRecentlyDeclaredQueue: string;
  nextDeliveryTag: bigint;
  nextConfirmTag: bigint;
  confirmMode: boolean;
  transacted: boolean;
  transactionOperations: TransactionOperation[];
  transactionalDeliveryTags: Set<bigint>;
  transactionPublishCount: number;
  prefetchCount: number;
  globalPrefetchCount: number;
  globalQosActive: boolean;
  outstandingCount: number;
  pendingPublish: PendingPublish | undefined;
  closing: boolean;
  closed: boolean;
}

interface Amqp10SessionState {
  readonly localChannel: number;
  readonly remoteChannel: number;
  remoteNextOutgoingId: number;
  readonly remoteHandleMax: number;
  remoteIncomingWindow: number;
  remoteOutgoingWindow: number;
  remoteNextIncomingId: number;
  nextOutgoingId: number;
  nextIncomingId: number;
  nextOutgoingDeliveryId: number;
  nextIncomingDeliveryId: number;
  incomingWindow: number;
  readonly outgoingWindow: number;
  readonly links: Map<number, Amqp10LinkState>;
  /** Handles the broker closed and whose closing detach from the peer is still due. */
  readonly closingHandles: Set<number>;
  readonly managementLinkPairs: Map<string, Amqp10ManagementLinkPair>;
  channelLimitAcquired: boolean;
}

interface Amqp10ManagementLinkPair {
  readonly name: string;
  readonly clientTerminusAddress: string | null;
  requestHandle: number | undefined;
  responseHandle: number | undefined;
  readonly pendingResponses: Buffer[];
}

interface Amqp10InboundTransfer {
  readonly deliveryId: number;
  readonly deliveryTag: Buffer;
  readonly settled: boolean;
  readonly messageFormat: number;
  readonly payloads: Buffer[];
  payloadBytes: number;
}

interface Amqp10LinkDelivery {
  readonly queueName: string;
  readonly message: BrokerMessage;
  readonly consumer: BrokerConsumer;
}

interface Amqp10LinkState {
  readonly name: string;
  readonly localHandle: number;
  readonly remoteHandle: number;
  readonly remoteRole: boolean;
  readonly remoteSenderSettleMode: number;
  readonly remoteReceiverSettleMode: number;
  readonly managementKind: "request" | "response" | undefined;
  readonly managementPairName: string | undefined;
  readonly target: RabbitMqAmqp10Address | undefined;
  readonly source: Extract<RabbitMqAmqp10Address, { readonly kind: "queue" }> | undefined;
  readonly unsettled: Map<number, Amqp10LinkDelivery>;
  readonly pendingInboundOutcomes: Map<number, Amqp10Value>;
  localDeliveryCount: number;
  remoteDeliveryCount: number;
  remoteLinkCredit: number;
  remoteDrain: boolean;
  incomingCredit: number;
  incomingTransfer: Amqp10InboundTransfer | undefined;
  consumer: BrokerConsumer | undefined;
  dynamicQueueName: string | undefined;
  registered: boolean;
  closed: boolean;
}

interface Amqp10TerminusRequest {
  readonly address: string | null | undefined;
  readonly durable: number;
  readonly dynamic: boolean;
  readonly capabilities: readonly string[];
}

interface CompiledUserPermissionState {
  readonly permissions: CompiledRabbitMqPermissions | undefined;
  readonly topicPermissions: CompiledRabbitMqTopicPermissions | undefined;
}

interface ConsumerState extends BrokerConsumer {
  readonly queueName: string;
  readonly channel: ChannelState;
  readonly arguments: AmqpFieldTable;
  prefetchLimit: number;
  timeoutMs: bigint | undefined;
  timeoutTimer: NodeJS.Timeout | undefined;
  timeoutInProgress: boolean;
  timeoutNotified: boolean;
  registrationComplete: boolean;
  cancelled: boolean;
  cancelNotificationSent: boolean;
  inFlightDeliveries: number;
  readonly inFlightWaiters: Array<() => void>;
  outstandingCount: number;
}

class ChannelFault extends Error {
  constructor(
    message: string,
    readonly replyCode: number,
  ) {
    super(message);
    this.name = "ChannelFault";
  }
}

class SocketInput {
  private readonly iterator: AsyncIterableIterator<Buffer>;
  private pending = Buffer.alloc(0);
  private readonly frames: AmqpFrame[] = [];
  private readonly amqp10Frames: Amqp10Frame[] = [];
  private ended = false;
  private readonly decoder: FrameDecoder;
  private readonly amqp10Decoder: Amqp10FrameDecoder;

  constructor(socket: Socket, maxFrameSize: number) {
    this.iterator = socket[Symbol.asyncIterator]();
    this.decoder = new FrameDecoder({ maxFrameSize });
    this.amqp10Decoder = new Amqp10FrameDecoder({ maxFrameSize });
  }

  setMaxFrameSize(maxFrameSize: number): void {
    this.decoder.setMaxFrameSize(maxFrameSize);
  }

  setAmqp10MaxFrameSize(maxFrameSize: number): void {
    this.amqp10Decoder.setMaxFrameSize(maxFrameSize);
  }

  async readExactly(byteLength: number): Promise<Buffer> {
    while (this.pending.byteLength < byteLength) {
      await this.readChunk();
    }
    const result = Buffer.from(this.pending.subarray(0, byteLength));
    this.pending = Buffer.from(this.pending.subarray(byteLength));
    return result;
  }

  async readFrame(): Promise<AmqpFrame> {
    while (this.frames.length === 0) {
      if (this.pending.byteLength > 0) {
        const bytes = this.pending;
        this.pending = Buffer.alloc(0);
        this.frames.push(...this.decoder.push(bytes));
        if (this.frames.length > 0) {
          break;
        }
      }
      await this.readChunk();
    }
    return this.frames.shift()!;
  }

  async readAmqp10Frame(): Promise<Amqp10Frame> {
    while (this.amqp10Frames.length === 0) {
      if (this.pending.byteLength > 0) {
        const bytes = this.pending;
        this.pending = Buffer.alloc(0);
        this.amqp10Frames.push(...this.amqp10Decoder.push(bytes));
        if (this.amqp10Frames.length > 0) {
          break;
        }
      }
      await this.readChunk();
    }
    return this.amqp10Frames.shift()!;
  }

  private async readChunk(): Promise<void> {
    if (this.ended) {
      throw new Error("AMQP peer closed the connection");
    }
    let next: IteratorResult<Buffer>;
    try {
      next = await this.iterator.next();
    } catch (error) {
      throw error;
    }
    if (next.done) {
      this.ended = true;
      this.decoder.finish();
      this.amqp10Decoder.finish();
      throw new Error("AMQP peer closed the connection");
    }
    const chunk = Buffer.from(next.value);
    if (this.pending.byteLength === 0) {
      this.pending = chunk;
    } else {
      this.pending = Buffer.concat([this.pending, chunk]);
    }
  }
}

export class AmqpConnection {
  readonly id = randomUUID();
  private readonly input: SocketInput;
  private readonly channels = new Map<number, ChannelState>();
  private readonly amqp10Sessions = new Map<number, Amqp10SessionState>();
  private readonly closingChannels = new Set<number>();
  private authenticatedUsername = "";
  private amqp10ContainerId = "";
  private authenticatedUser: RabbitMqAuthenticatedUser | undefined;
  private authenticatedMechanism: RabbitMqAuthenticationMechanism | undefined;
  private clientProperties: AmqpFieldTable = [];
  private authenticatedPermissions: CompiledRabbitMqPermissions | undefined;
  private authenticatedTopicPermissions: CompiledRabbitMqTopicPermissions | undefined;
  private virtualHost = "";
  private supportsConsumerCancelNotify = false;
  private supportsConnectionBlocked = false;
  private hasPublished = false;
  private resourceAlarmReason: string | undefined;
  private resourceBlocked = false;
  private readonly resourceAlarmWaiters: Array<() => void> = [];
  private resourceAlarmUpdateTail: Promise<void> = Promise.resolve();
  private negotiatedFrameMax: number;
  private negotiatedChannelMax: number;
  private negotiatedHeartbeat: number;
  private lastSentAt = Date.now();
  private lastReceivedAt = Date.now();
  private heartbeatTimer: NodeJS.Timeout | undefined;
  private amqp10IdleTimer: NodeJS.Timeout | undefined;
  private credentialExpiryTimer: NodeJS.Timeout | undefined;
  private connectionCloseTimer: NodeJS.Timeout | undefined;
  private closingConnection = false;
  private userConnectionLimitAcquired = false;
  private virtualHostConnectionLimitAcquired = false;
  private amqp10SoleConnectionCloseOperation: Promise<void> | undefined;
  private writeTail: Promise<void> = Promise.resolve();
  private finished = false;
  private cleanupPromise: Promise<void> | undefined;
  /** Publisher confirms and AMQP 1.0 outcomes that wait for their message to be on disk. */
  private readonly publishReplies = new OrderedReplies((error) => {
    if (this.socket.destroyed) return;
    this.settings.onError(error instanceof Error ? error : new Error(String(error)));
    this.socket.destroy();
  });
  private protocol: "amqp091" | "amqp10" | undefined;
  private amqp10FrameMax: number;
  private amqp10ChannelMax = 0xffff;
  private amqp10SoleConnection: RabbitMqAmqp10SoleConnectionProbe | undefined;

  constructor(
    private readonly socket: Socket,
    private broker: BrokerState,
    private readonly settings: ConnectionSettings,
    private readonly brokerForVirtualHost: (virtualHost: string) => BrokerState,
    private readonly isUnixDomainSocket = false,
  ) {
    this.input = new SocketInput(socket, settings.initialFrameMax);
    this.negotiatedFrameMax = settings.initialFrameMax;
    this.amqp10FrameMax = settings.initialFrameMax;
    this.negotiatedChannelMax = settings.channelMax;
    this.negotiatedHeartbeat = settings.heartbeat;
    socket.setNoDelay(true);
  }

  get managementVirtualHost(): string | undefined {
    return this.virtualHost.length === 0 ? undefined : this.virtualHost;
  }

  managementConnection(nodeName: string): RabbitMqManagementConnectionRecord | undefined {
    if (this.virtualHost.length === 0 || this.finished || this.socket.destroyed) return undefined;
    const protocol = this.protocol === "amqp10" ? "AMQP 1.0" : "AMQP 0-9-1";
    return {
      name: this.managementConnectionName(),
      virtualHost: this.virtualHost,
      user: this.authenticatedUsername,
      node: nodeName,
      protocol,
      type: "network",
      state: this.closingConnection ? "closing" : "running",
      channels: this.channels.size + this.amqp10Sessions.size,
      ...(this.socket.remoteAddress === undefined ? {} : { peerHost: this.socket.remoteAddress }),
      ...(this.socket.remotePort === undefined ? {} : { peerPort: this.socket.remotePort }),
      ...(this.socket.localAddress === undefined ? {} : { host: this.socket.localAddress }),
      ...(this.socket.localPort === undefined ? {} : { port: this.socket.localPort }),
      ...(this.authenticatedMechanism === undefined ? {} : { authMechanism: this.authenticatedMechanism }),
      secure: this.socket instanceof TLSSocket,
      frameMax: protocol === "AMQP 1.0" ? this.amqp10FrameMax : this.negotiatedFrameMax,
      heartbeat: this.negotiatedHeartbeat,
      clientProperties: protocol === "AMQP 1.0" ? [] : this.clientProperties,
    };
  }

  managementChannels(nodeName: string): readonly RabbitMqManagementChannelRecord[] {
    if (this.virtualHost.length === 0 || this.finished || this.socket.destroyed) return [];
    const connectionName = this.managementConnectionName();
    const protocol = this.protocol === "amqp10" ? "AMQP 1.0" : "AMQP 0-9-1";
    const channels: RabbitMqManagementChannelRecord[] = [];
    for (const channel of this.channels.values()) {
      channels.push({
        name: connectionName + " (" + String(channel.id) + ")",
        connectionName,
        virtualHost: this.virtualHost,
        user: this.authenticatedUsername,
        node: nodeName,
        protocol,
        number: channel.id,
        consumerCount: channel.consumers.size,
        prefetchCount: channel.prefetchCount,
        globalPrefetchCount: channel.globalPrefetchCount,
        messagesUnacknowledged: channel.unacked.size,
        transactional: channel.transacted,
        publisherConfirm: channel.confirmMode,
      });
    }
    for (const session of this.amqp10Sessions.values()) {
      const links = [...session.links.values()];
      channels.push({
        name: connectionName + " (" + String(session.localChannel) + ")",
        connectionName,
        virtualHost: this.virtualHost,
        user: this.authenticatedUsername,
        node: nodeName,
        protocol,
        number: session.localChannel,
        consumerCount: links.filter((link) => link.remoteRole && link.consumer !== undefined).length,
        prefetchCount: 0,
        globalPrefetchCount: 0,
        messagesUnacknowledged: links.reduce((count, link) => count + link.unsettled.size, 0),
        transactional: false,
        publisherConfirm: false,
      });
    }
    return channels;
  }

  get managementChannelCount(): number {
    return this.channels.size + this.amqp10Sessions.size;
  }

  get managementUnacknowledgedMessageCount(): number {
    let count = 0;
    for (const channel of this.channels.values()) count += channel.unacked.size;
    return count;
  }

  managementConsumers(nodeName: string): readonly RabbitMqManagementConsumerRecord[] {
    if (this.virtualHost.length === 0 || this.finished || this.socket.destroyed) return [];
    const consumers: RabbitMqManagementConsumerRecord[] = [];
    for (const channel of this.channels.values()) {
      for (const consumer of channel.consumers.values()) {
        if (consumer.directReplyToRoute !== undefined || !consumer.isConnected()) continue;
        const active = this.isManagementConsumerActive(consumer.queueName, consumer);
        consumers.push({
          virtualHost: this.virtualHost,
          queueName: consumer.queueName,
          consumerTag: consumer.tag,
          ackRequired: !consumer.noAck,
          active,
          exclusive: consumer.exclusive,
          prefetchCount: consumer.prefetchLimit,
          arguments: consumer.arguments,
          ...(consumer.timeoutMs === undefined ? {} : { consumerTimeout: consumer.timeoutMs }),
          channelDetails: this.managementChannelDetails(nodeName, channel.id),
        });
      }
    }
    for (const session of this.amqp10Sessions.values()) {
      for (const link of session.links.values()) {
        if (!link.remoteRole || link.source?.kind !== "queue" || link.consumer === undefined || !link.consumer.isConnected()) {
          continue;
        }
        const active = this.isManagementConsumerActive(link.source.queue, link.consumer);
        consumers.push({
          virtualHost: this.virtualHost,
          queueName: link.source.queue,
          consumerTag: link.name,
          ackRequired: !link.consumer.noAck,
          active,
          exclusive: false,
          prefetchCount: 0,
          arguments: [],
          channelDetails: this.managementChannelDetails(nodeName, session.localChannel),
        });
      }
    }
    return consumers;
  }

  private isManagementConsumerActive(queueName: string, consumer: BrokerConsumer): boolean {
    try {
      const queue = this.broker.getQueue(queueName, this.id);
      return !queue.singleActiveConsumer || queue.activeConsumer === consumer;
    } catch {
      return false;
    }
  }

  private managementChannelDetails(
    nodeName: string,
    channelNumber: number,
  ): NonNullable<RabbitMqManagementConsumerRecord["channelDetails"]> {
    const peerHost = this.socket.remoteAddress;
    const peerPort = this.socket.remotePort;
    const connectionName = this.managementConnectionName();
    return {
      connectionName,
      name: connectionName + " (" + String(channelNumber) + ")",
      node: nodeName,
      number: channelNumber,
      peerHost,
      peerPort,
      user: this.authenticatedUsername,
    };
  }

  private managementConnectionName(): string {
    const peerHost = this.socket.remoteAddress;
    const peerPort = this.socket.remotePort;
    const localHost = this.socket.localAddress;
    const localPort = this.socket.localPort;
    return peerHost === undefined || peerPort === undefined || localHost === undefined || localPort === undefined
      ? this.id
      : formatManagementPeerAddress(peerHost, peerPort) + " -> " + formatManagementPeerAddress(localHost, localPort);
  }

  private brokerTraceContext(channelNumber: number): BrokerTraceContext {
    return {
      connectionName: this.managementConnectionName(),
      channelNumber,
      username: this.authenticatedUsername,
    };
  }

  managementUnacknowledgedMessageCountForQueue(queueName: string): number {
    let count = 0;
    for (const channel of this.channels.values()) {
      for (const delivery of channel.unacked.values()) {
        if (delivery.queueName === queueName && this.broker.findDeliveryQueue(queueName, delivery.message)) count += 1;
      }
    }
    return count;
  }

  setResourceAlarm(reason: string | undefined): Promise<void> {
    this.resourceAlarmReason = reason;
    const operation = this.resourceAlarmUpdateTail.then(() => this.applyResourceAlarmState());
    this.resourceAlarmUpdateTail = operation.catch(() => undefined);
    return operation;
  }

  isAmqp10SoleConnectionActive(probe: RabbitMqAmqp10SoleConnectionProbe): boolean {
    return this.matchesAmqp10SoleConnection(probe) && !this.closingConnection;
  }

  matchesAmqp10SoleConnection(probe: RabbitMqAmqp10SoleConnectionProbe): boolean {
    const current = this.amqp10SoleConnection;
    return this.protocol === "amqp10"
      && !this.finished
      && current !== undefined
      && current.connectionId === probe.connectionId
      && current.containerId === probe.containerId
      && current.username === probe.username
      && current.virtualHost === probe.virtualHost;
  }

  closeForAmqp10SoleConnectionEnforcement(): Promise<void> {
    if (this.amqp10SoleConnectionCloseOperation !== undefined) {
      return this.amqp10SoleConnectionCloseOperation;
    }
    if (this.protocol !== "amqp10" || this.finished) return Promise.resolve();
    this.closingConnection = true;
    const operation = (async () => {
      await this.sendAmqp10Frame({
        type: AMQP10_FRAME_TYPE_AMQP,
        channel: 0,
        payload: encodeAmqp10Performative("close", [createAmqp10Error(
          "amqp:resource-locked",
          "connection closed because another connection with the same container-id was established",
          [[
            { type: "symbol", value: "sole-connection-enforcement" },
            { type: "boolean", value: true },
          ]],
        )]),
      });
      this.connectionCloseTimer = setTimeout(() => {
        this.finished = true;
        this.socket.destroy();
      }, 5_000);
      this.connectionCloseTimer.unref();
    })();
    this.amqp10SoleConnectionCloseOperation = operation;
    return operation;
  }

  closeForManagement(reason?: string): Promise<void> {
    const text = reason === undefined || reason.length === 0
      ? "CONNECTION_FORCED - closed via management API"
      : "CONNECTION_FORCED - " + reason;
    return this.initiateConnectionClose(320, text, 0, 0, "amqp:connection:forced");
  }

  async run(): Promise<void> {
    let handshakeComplete = false;
    try {
      await withTimeout(
        this.handshake(),
        this.settings.handshakeTimeoutMs,
        "AMQP handshake timed out",
      );
      handshakeComplete = true;
      while (!this.socket.destroyed && !this.finished) {
        if (this.hasPublished && this.resourceAlarmReason !== undefined) {
          await this.waitForResourceAlarmClear();
          continue;
        }
        if (this.protocol === "amqp10") {
          const frame = await this.input.readAmqp10Frame();
          this.lastReceivedAt = Date.now();
          await this.handleAmqp10Frame(frame);
          continue;
        }
        const frame = await this.input.readFrame();
        this.lastReceivedAt = Date.now();
        if (this.negotiatedFrameMax !== 0 && frame.payload.byteLength + 8 > this.negotiatedFrameMax) {
          throw new AmqpProtocolError("AMQP frame exceeded the negotiated maximum size");
        }
        await this.handleFrame(frame);
      }
    } catch (error) {
      const failure = error instanceof Error ? error : new Error(String(error));
      this.settings.onError(failure);
      if (
        handshakeComplete
        && this.protocol === "amqp10"
        && error instanceof Amqp10ProtocolError
        && !this.socket.destroyed
      ) {
        this.finished = true;
        await this.cleanup();
        try {
          await this.sendAmqp10Frame({
            type: AMQP10_FRAME_TYPE_AMQP,
            channel: 0,
            payload: encodeAmqp10Performative("close", [
              createAmqp10Error("amqp:connection:framing-error", error.message.slice(0, 255)),
            ]),
          });
          await new Promise<void>((resolve) => {
            setTimeout(resolve, RABBITMQ_FRAME_ERROR_CLOSE_GRACE_MS);
          });
        } catch {}
      }
      if (handshakeComplete && error instanceof AmqpProtocolError && !this.socket.destroyed) {
        this.finished = true;
        await this.cleanup();
        try {
          await this.sendMethod(0, "connection.close", {
            "reply-code": 501,
            "reply-text": ("FRAME_ERROR - " + error.message).slice(0, 255),
            "class-id": 0,
            "method-id": 0,
          });
          await new Promise<void>((resolve) => {
            setTimeout(resolve, RABBITMQ_FRAME_ERROR_CLOSE_GRACE_MS);
          });
        } catch {}
      }
      if (!this.socket.destroyed) {
        this.socket.destroy();
      }
    } finally {
      await this.cleanup();
    }
  }

  private cleanup(): Promise<void> {
    if (this.cleanupPromise === undefined) {
      this.cleanupPromise = (async () => {
        this.clearHeartbeat();
        this.clearAmqp10IdleTimeout();
        this.clearCredentialExpiry();
        this.clearConnectionCloseTimer();
        this.resolveResourceAlarmWaiters();
        await this.closeAllChannels();
        await this.closeAmqp10Sessions();
        this.amqp10Sessions.clear();
        const soleConnection = this.amqp10SoleConnection;
        this.amqp10SoleConnection = undefined;
        if (soleConnection !== undefined) {
          await this.broker.releaseAmqp10SoleConnection(soleConnection.containerId, this.id);
        }
        await this.broker.closeConnection(this.id);
        if (this.userConnectionLimitAcquired) {
          this.userConnectionLimitAcquired = false;
          await this.settings.authenticationStore.releaseUserConnection(this.id);
        }
        if (this.virtualHostConnectionLimitAcquired) {
          this.virtualHostConnectionLimitAcquired = false;
          await this.settings.runtimeParameterStore.releaseVirtualHostConnection(this.id);
        }
      })();
    }
    return this.cleanupPromise;
  }

  private async handshake(): Promise<void> {
    const header = await this.input.readExactly(8);
    if (isAmqp10SaslProtocolHeader(header)) {
      this.protocol = "amqp10";
      await this.handshakeAmqp10();
      return;
    }
    if (isAmqp10ProtocolHeader(header)) {
      await this.sendRawBytes(encodeAmqp10ProtocolHeader(AMQP10_SASL_HEADER));
      this.finished = true;
      await this.endSocket();
      return;
    }
    if (!isAmqp091ProtocolHeader(header)) {
      throw new Error("Unsupported AMQP protocol header");
    }
    this.protocol = "amqp091";

    await this.sendMethod(0, "connection.start", {
      "version-major": 0,
      "version-minor": 9,
      "server-properties": [
        ...this.serverProperties().map(([name, value]) => (
          [name, { type: "longstr" as const, value }] as const
        )),
        ["capabilities", {
          type: "table",
          value: [
            ["publisher_confirms", { type: "bool", value: true }],
            ["basic.nack", { type: "bool", value: true }],
            ["consumer_cancel_notify", { type: "bool", value: true }],
            ["connection.blocked", { type: "bool", value: true }],
            ["exchange_exchange_bindings", { type: "bool", value: true }],
            ["consumer_priorities", { type: "bool", value: true }],
            ["authentication_failure_close", { type: "bool", value: true }],
            ["per_consumer_qos", { type: "bool", value: true }],
            ["direct_reply_to", { type: "bool", value: true }],
            ["accept_consumer_cancel_ok", { type: "bool", value: true }],
          ],
        }],
      ],
      mechanisms: Buffer.from(this.authenticationMechanisms().join(" ")),
      locales: Buffer.from("en_US"),
    });

    const startOk = await this.readHandshakeMethod("connection.start-ok");
    this.clientProperties = asTable(startOk.args["client-properties"]);
    this.supportsConsumerCancelNotify = hasClientCapability(
      this.clientProperties,
      "consumer_cancel_notify",
    );
    this.supportsConnectionBlocked = hasClientCapability(
      this.clientProperties,
      "connection.blocked",
    );
    const mechanism = asString(startOk.args.mechanism);
    const response = asBytes(startOk.args.response);
    let credentials: {
      username: string;
      password: string;
      mechanism: RabbitMqAuthenticationMechanism;
    } | undefined;
    if (mechanism === "PLAIN") {
      const plainCredentials = readPlainCredentials(response);
      if (plainCredentials !== undefined) {
        credentials = { ...plainCredentials, mechanism: "PLAIN" };
      }
    } else if (mechanism === "AMQPLAIN") {
      const amqplainCredentials = readAmqplainCredentials(response);
      if (amqplainCredentials !== undefined) {
        credentials = { ...amqplainCredentials, mechanism: "AMQPLAIN" };
      }
    } else if (mechanism === "ANONYMOUS" && this.settings.anonymousLogin !== false) {
      credentials = {
        username: this.settings.anonymousLogin.username,
        password: this.settings.anonymousLogin.secret,
        mechanism: "ANONYMOUS",
      };
    } else if (mechanism === "EXTERNAL") {
      const username = this.externalUsernameFromCertificate();
      if (username !== undefined) {
        credentials = { username, password: "", mechanism: "EXTERNAL" };
      }
    }
    let authenticatedUser: RabbitMqAuthenticatedUser | undefined;
    if (credentials !== undefined) {
      try {
          authenticatedUser = await this.authenticate(
            credentials.username,
            credentials.password,
            credentials.mechanism,
          );
      } catch {
        this.reportAuthenticationProviderError("Authentication provider failed during login");
      }
    }
    if (authenticatedUser === undefined) {
      await this.sendMethod(0, "connection.close", {
        "reply-code": 403,
        "reply-text": "ACCESS_REFUSED - Login was refused",
        "class-id": 0,
        "method-id": 0,
      });
      await this.endSocket();
      this.finished = true;
      return;
    }
    this.authenticatedMechanism = credentials?.mechanism;
    try {
      this.setAuthenticatedUser(authenticatedUser);
    } catch {
      this.reportAuthenticationProviderError("Authentication provider returned invalid user state");
      await this.sendMethod(0, "connection.close", {
        "reply-code": 403,
        "reply-text": "ACCESS_REFUSED - Login was refused",
        "class-id": 0,
        "method-id": 0,
      });
      await this.endSocket();
      this.finished = true;
      return;
    }

    await this.sendMethod(0, "connection.tune", {
      "channel-max": this.settings.channelMax,
      "frame-max": this.settings.frameMax,
      heartbeat: this.settings.heartbeat,
    });
    const tuneOk = await this.readHandshakeMethod("connection.tune-ok");
    const clientChannelMax = asNumber(tuneOk.args["channel-max"]);
    if (
      this.settings.channelMax !== 0
      && (clientChannelMax === 0 || clientChannelMax > this.settings.channelMax)
    ) {
      const unboundedDetail = clientChannelMax === 0 ? " (no limit)" : "";
      await this.sendMethod(0, "connection.close", {
        "reply-code": 530,
        "reply-text": "NOT_ALLOWED - negotiated channel_max = " + String(clientChannelMax)
          + unboundedDetail + " is higher than the maximum allowed value ("
          + String(this.settings.channelMax) + ")",
        "class-id": 10,
        "method-id": 31,
      });
      await this.endSocket();
      this.finished = true;
      return;
    }
    this.negotiatedChannelMax = negotiateLimit(
      this.settings.channelMax,
      clientChannelMax,
    );
    const clientFrameMax = asNumber(tuneOk.args["frame-max"]);
    const frameMaxViolation = clientFrameMax !== 0 && clientFrameMax < 8192
      ? "negotiated frame_max = " + String(clientFrameMax)
        + " is lower than the minimum allowed value (8192)"
      : this.settings.frameMax !== 0
        && (clientFrameMax === 0 || clientFrameMax > this.settings.frameMax)
        ? "negotiated frame_max = " + String(clientFrameMax)
          + (clientFrameMax === 0 ? " (no limit)" : "")
          + " is higher than the maximum allowed value (" + String(this.settings.frameMax) + ")"
        : undefined;
    if (frameMaxViolation !== undefined) {
      await this.sendMethod(0, "connection.close", {
        "reply-code": 530,
        "reply-text": "NOT_ALLOWED - " + frameMaxViolation,
        "class-id": 10,
        "method-id": 31,
      });
      await this.endSocket();
      this.finished = true;
      return;
    }
    this.negotiatedFrameMax = negotiateLimit(
      this.settings.frameMax,
      clientFrameMax,
    );
    this.input.setMaxFrameSize(this.negotiatedFrameMax);
    this.negotiatedHeartbeat = negotiateHeartbeat(
      this.settings.heartbeat,
      asNumber(tuneOk.args.heartbeat),
    );
    if (this.negotiatedHeartbeat > 0) {
      this.startHeartbeat();
    }

    const open = await this.readHandshakeMethod("connection.open");
    const virtualHost = asString(open.args["virtual-host"]);
    if (!this.settings.virtualHosts.includes(virtualHost)) {
      await this.sendMethod(0, "connection.close", {
        "reply-code": 530,
        "reply-text": "NOT_ALLOWED - vhost " + virtualHost + " is unavailable",
        "class-id": 0,
        "method-id": 0,
      });
      await this.endSocket();
      this.finished = true;
      return;
    }
    if (!this.hasVirtualHostAccess(virtualHost)) {
      await this.sendMethod(0, "connection.close", {
        "reply-code": 530,
        "reply-text": "NOT_ALLOWED - access to vhost '" + virtualHost
          + "' refused for user '" + this.authenticatedUsername + "'",
        "class-id": 0,
        "method-id": 40,
      });
      await this.endSocket();
      this.finished = true;
      return;
    }
    if (!await this.settings.authenticationStore.tryAcquireUserConnection(this.authenticatedUsername, this.id)) {
      const limit = this.settings.authenticationStore.getUserLimits(this.authenticatedUsername)?.["max-connections"];
      await this.sendMethod(0, "connection.close", {
        "reply-code": 530,
        "reply-text": "NOT_ALLOWED - connection refused for user '" + this.authenticatedUsername
          + "': user connection limit (" + String(limit) + ") is reached",
        "class-id": 0,
        "method-id": 40,
      });
      await this.endSocket();
      this.finished = true;
      return;
    }
    this.userConnectionLimitAcquired = true;
    if (!await this.settings.runtimeParameterStore.tryAcquireVirtualHostConnection(virtualHost, this.id)) {
      const limit = this.settings.runtimeParameterStore.getVirtualHostLimit(virtualHost, "max-connections");
      this.userConnectionLimitAcquired = false;
      await this.settings.authenticationStore.releaseUserConnection(this.id);
      await this.sendMethod(0, "connection.close", {
        "reply-code": 530,
        "reply-text": "NOT_ALLOWED - connection refused for vhost '" + virtualHost
          + "': vhost connection limit (" + String(limit) + ") is reached",
        "class-id": 0,
        "method-id": 40,
      });
      await this.endSocket();
      this.finished = true;
      return;
    }
    this.virtualHostConnectionLimitAcquired = true;
    this.virtualHost = virtualHost;
    this.broker = this.brokerForVirtualHost(virtualHost);
    await this.sendMethod(0, "connection.open-ok", { "reserved-1": "" });
    this.scheduleCredentialExpiry(this.authenticatedUser);
  }

  private async handshakeAmqp10(): Promise<void> {
    await this.sendRawBytes(encodeAmqp10ProtocolHeader(AMQP10_SASL_HEADER));
    const mechanisms: Amqp10Value[] = [{ type: "symbol", value: "PLAIN" }];
    if (this.settings.anonymousLogin !== false) {
      mechanisms.push({ type: "symbol", value: "ANONYMOUS" });
    }
    if (this.settings.externalAuthentication !== undefined && this.socket instanceof TLSSocket) {
      mechanisms.push({ type: "symbol", value: "EXTERNAL" });
    }
    await this.sendAmqp10Frame({
      type: AMQP10_FRAME_TYPE_SASL,
      channel: 0,
      payload: encodeAmqp10Performative("sasl-mechanisms", [{
        type: "array",
        elementType: "symbol",
        value: mechanisms,
      }]),
    });

    const initFrame = await this.input.readAmqp10Frame();
    if (initFrame.type !== AMQP10_FRAME_TYPE_SASL || initFrame.channel !== 0) {
      throw new Amqp10ProtocolError("Expected an AMQP 1.0 SASL init frame on channel 0");
    }
    const init = decodeAmqp10Performative(initFrame.payload);
    if (init.name !== "sasl-init" || init.payload.byteLength !== 0) {
      throw new Amqp10ProtocolError("Expected an AMQP 1.0 sasl-init performative");
    }
    const mechanism = readAmqp10Symbol(init.fields[0], "sasl-init mechanism");
    const response = init.fields[1];
    let credentials: {
      readonly username: string;
      readonly password: string;
      readonly mechanism: RabbitMqAuthenticationMechanism;
    } | undefined;
    let outcomeCode = 3;
    if (mechanism === "PLAIN") {
      const plainResponse = response === undefined || response.type === "null"
        ? undefined
        : response.type === "binary"
          ? Buffer.from(response.value)
          : undefined;
      const plainCredentials = plainResponse === undefined ? undefined : readPlainCredentials(plainResponse);
      if (plainCredentials !== undefined) {
        credentials = { ...plainCredentials, mechanism: "PLAIN" };
      }
      outcomeCode = 1;
    } else if (mechanism === "ANONYMOUS" && this.settings.anonymousLogin !== false) {
      credentials = {
        username: this.settings.anonymousLogin.username,
        password: this.settings.anonymousLogin.secret,
        mechanism: "ANONYMOUS",
      };
      outcomeCode = 1;
    } else if (mechanism === "EXTERNAL" && this.settings.externalAuthentication !== undefined) {
      const username = this.externalUsernameFromCertificate();
      if (username !== undefined) {
        credentials = { username, password: "", mechanism: "EXTERNAL" };
      }
      outcomeCode = 1;
    }

    let authenticatedUser: RabbitMqAuthenticatedUser | undefined;
    if (credentials !== undefined) {
      try {
        authenticatedUser = await this.authenticate(
          credentials.username,
          credentials.password,
          credentials.mechanism,
        );
      } catch {
        this.reportAuthenticationProviderError("Authentication provider failed during AMQP 1.0 login");
      }
    }
    if (authenticatedUser === undefined) {
      await this.sendAmqp10Frame({
        type: AMQP10_FRAME_TYPE_SASL,
        channel: 0,
          payload: encodeAmqp10Performative("sasl-outcome", [{ type: "ubyte", value: outcomeCode }]),
      });
      this.finished = true;
      await this.endSocket();
      return;
    }
    this.authenticatedMechanism = credentials?.mechanism;
    try {
      this.setAuthenticatedUser(authenticatedUser);
    } catch {
      this.reportAuthenticationProviderError("Authentication provider returned invalid AMQP 1.0 user state");
      await this.sendAmqp10Frame({
        type: AMQP10_FRAME_TYPE_SASL,
        channel: 0,
        payload: encodeAmqp10Performative("sasl-outcome", [{ type: "ubyte", value: 1 }]),
      });
      this.finished = true;
      await this.endSocket();
      return;
    }
    await this.sendAmqp10Frame({
      type: AMQP10_FRAME_TYPE_SASL,
      channel: 0,
      payload: encodeAmqp10Performative("sasl-outcome", [{ type: "ubyte", value: 0 }]),
    });

    const amqpHeader = decodeAmqp10ProtocolHeader(await this.input.readExactly(8));
    if (
      amqpHeader.protocolId !== AMQP10_AMQP_HEADER.protocolId
      || amqpHeader.major !== AMQP10_AMQP_HEADER.major
      || amqpHeader.minor !== AMQP10_AMQP_HEADER.minor
      || amqpHeader.revision !== AMQP10_AMQP_HEADER.revision
    ) {
      throw new Amqp10ProtocolError("Expected the AMQP 1.0 protocol header after SASL authentication");
    }
    await this.sendRawBytes(encodeAmqp10ProtocolHeader(AMQP10_AMQP_HEADER));
    const openFrame = await this.input.readAmqp10Frame();
    if (openFrame.type !== AMQP10_FRAME_TYPE_AMQP || openFrame.channel !== 0) {
      throw new Amqp10ProtocolError("Expected an AMQP 1.0 open frame on channel 0");
    }
    const open = decodeAmqp10Performative(openFrame.payload);
    if (open.name !== "open" || open.payload.byteLength !== 0) {
      throw new Amqp10ProtocolError("Expected an AMQP 1.0 open performative");
    }
    const containerId = readAmqp10String(open.fields[0], "open container-id");
    this.amqp10ContainerId = containerId;
    const requestedHostname = readOptionalAmqp10String(open.fields[1], "open hostname");
    const clientFrameMax = open.fields[2] === undefined || open.fields[2].type === "null"
      ? 0xffff_ffff
      : readAmqp10UnsignedInteger(open.fields[2], "open max-frame-size", "uint");
    const clientChannelMax = open.fields[3] === undefined || open.fields[3].type === "null"
      ? 0xffff
      : readAmqp10UnsignedInteger(open.fields[3], "open channel-max", "ushort");
    const clientIdleTimeoutMs = readOptionalAmqp10Uint(open.fields[4], 0, "open idle timeout");
    const wantsSoleConnection = hasAmqp10Capability(
      open.fields[8],
      "sole-connection-for-container",
    );
    const soleConnectionPolicy = readAmqp10SoleConnectionPolicy(open.fields[9]);
    if (clientFrameMax < AMQP10_MIN_FRAME_SIZE || clientFrameMax > 0xffff_ffff) {
      await this.closeAmqp10Handshake("amqp:invalid-field", "open max-frame-size must be at least 512");
      return;
    }
    if (clientChannelMax > 0xffff) {
      await this.closeAmqp10Handshake("amqp:invalid-field", "open channel-max exceeds the AMQP 1.0 range");
      return;
    }
    if (clientIdleTimeoutMs > 0 && clientIdleTimeoutMs < 1_000) {
      await this.closeAmqp10Handshake("amqp:invalid-field", "AMQP 1.0 idle timeout must be at least 1 second");
      return;
    }
    const virtualHost = requestedHostname?.startsWith("vhost:") === true
      ? requestedHostname.slice("vhost:".length)
      : "/";
    if (!this.settings.virtualHosts.includes(virtualHost)) {
      await this.closeAmqp10Handshake("amqp:not-found", "Virtual host " + virtualHost + " is unavailable");
      return;
    }
    if (!this.hasVirtualHostAccess(virtualHost)) {
      await this.closeAmqp10Handshake(
        "amqp:unauthorized-access",
        "Access to virtual host " + virtualHost + " was refused for user " + this.authenticatedUsername,
      );
      return;
    }

    if (!await this.settings.authenticationStore.tryAcquireUserConnection(this.authenticatedUsername, this.id)) {
      const limit = this.settings.authenticationStore.getUserLimits(this.authenticatedUsername)?.["max-connections"];
      await this.closeAmqp10Handshake(
        "amqp:resource-limit-exceeded",
        "Connection refused for user '" + this.authenticatedUsername
          + "': user connection limit (" + String(limit) + ") is reached",
      );
      return;
    }
    this.userConnectionLimitAcquired = true;
    if (!await this.settings.runtimeParameterStore.tryAcquireVirtualHostConnection(virtualHost, this.id)) {
      const limit = this.settings.runtimeParameterStore.getVirtualHostLimit(virtualHost, "max-connections");
      this.userConnectionLimitAcquired = false;
      await this.settings.authenticationStore.releaseUserConnection(this.id);
      await this.closeAmqp10Handshake(
        "amqp:resource-limit-exceeded",
        "Connection refused for vhost '" + virtualHost
          + "': vhost connection limit (" + String(limit) + ") is reached",
      );
      return;
    }
    this.virtualHostConnectionLimitAcquired = true;

    this.virtualHost = virtualHost;
    this.broker = this.brokerForVirtualHost(virtualHost);
    const serverFrameMax = this.settings.frameMax === 0 ? 0xffff_ffff : this.settings.frameMax;
    this.amqp10FrameMax = Math.min(serverFrameMax, clientFrameMax);
    this.input.setAmqp10MaxFrameSize(this.amqp10FrameMax);
    const serverChannelMax = this.settings.channelMax === 0 ? 0xffff : this.settings.channelMax;
    const negotiatedChannelMax = Math.min(serverChannelMax, clientChannelMax);
    this.amqp10ChannelMax = negotiatedChannelMax;

    if (wantsSoleConnection) {
      const probe: RabbitMqAmqp10SoleConnectionProbe = {
        connectionId: this.id,
        containerId,
        username: this.authenticatedUsername,
        virtualHost,
      };
      this.amqp10SoleConnection = probe;
      let accepted = false;
      try {
        accepted = await this.broker.claimAmqp10SoleConnection(
          containerId,
          this.authenticatedUsername,
          this.id,
          soleConnectionPolicy,
        );
      } catch (error) {
        try {
          this.settings.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {}
      }
      if (!accepted) {
        this.amqp10SoleConnection = undefined;
        await this.sendAmqp10Frame({
          type: AMQP10_FRAME_TYPE_AMQP,
          channel: 0,
          payload: encodeAmqp10Performative("open", [
            { type: "string", value: "rabbitmq-typescript" },
            { type: "null" },
            { type: "uint", value: this.amqp10FrameMax },
            { type: "ushort", value: negotiatedChannelMax },
            this.settings.heartbeat === 0
              ? { type: "null" }
              : {
                type: "uint",
                value: Math.min(0xffff_ffff, Math.floor(this.settings.heartbeat * 500)),
              },
            { type: "null" },
            { type: "null" },
            {
              type: "array",
              elementType: "symbol",
              value: [
                { type: "symbol", value: "LINK_PAIR_V1_0" },
                { type: "symbol", value: "sole-connection-for-container" },
              ],
            },
            { type: "null" },
            {
              type: "map",
              value: [
                ...this.amqp10ServerProperties(),
                [
                  { type: "symbol", value: "amqp:connection-establishment-failed" },
                  { type: "boolean", value: true },
                ],
              ],
            },
          ]),
        });
        await this.sendAmqp10Frame({
          type: AMQP10_FRAME_TYPE_AMQP,
          channel: 0,
          payload: encodeAmqp10Performative("close", [createAmqp10Error(
            "amqp:invalid-field",
            "the container-id is already in use",
            [[
              { type: "symbol", value: "invalid-field" },
              { type: "symbol", value: "container-id" },
            ]],
          )]),
        });
        this.finished = true;
        await this.endSocket();
        return;
      }
    }

    const openFields: Amqp10Value[] = [
      { type: "string", value: "rabbitmq-typescript" },
      { type: "null" },
      { type: "uint", value: this.amqp10FrameMax },
      { type: "ushort", value: negotiatedChannelMax },
      this.settings.heartbeat === 0
        ? { type: "null" }
        : {
          type: "uint",
          value: Math.min(0xffff_ffff, Math.floor(this.settings.heartbeat * 500)),
        },
    ];
    if (wantsSoleConnection) {
      openFields.push(
        { type: "null" },
        { type: "null" },
        {
          type: "array",
          elementType: "symbol",
          value: [
            { type: "symbol", value: "LINK_PAIR_V1_0" },
            { type: "symbol", value: "sole-connection-for-container" },
          ],
        },
        { type: "null" },
        {
          type: "map",
          value: [
            ...this.amqp10ServerProperties(),
            [
              { type: "symbol", value: "sole-connection-detection-policy" },
              { type: "uint", value: 1 },
            ],
          ],
        },
      );
    } else {
      openFields.push(
        { type: "null" },
        { type: "null" },
        {
          type: "array",
          elementType: "symbol",
          value: [{ type: "symbol", value: "LINK_PAIR_V1_0" }],
        },
        { type: "null" },
        { type: "map", value: this.amqp10ServerProperties() },
      );
    }
    await this.sendAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 0,
      payload: encodeAmqp10Performative("open", openFields),
    });
    this.lastReceivedAt = Date.now();
    this.startAmqp10IdleTimeout(clientIdleTimeoutMs);
    this.scheduleCredentialExpiry(this.authenticatedUser);
  }

  private serverProperties(): readonly (readonly [string, string])[] {
    return rabbitMqServerProperties({
      nodeName: this.settings.nodeName,
      clusterName: this.settings.runtimeParameterStore.clusterName(this.settings.nodeName),
    });
  }

  private amqp10ServerProperties(): (readonly [Amqp10Value, Amqp10Value])[] {
    return this.serverProperties().map(([name, value]) => [
      { type: "symbol", value: name },
      { type: "string", value },
    ]);
  }

  private async handleAmqp10Frame(frame: Amqp10Frame): Promise<void> {
    if (frame.type !== AMQP10_FRAME_TYPE_AMQP) {
      await this.closeAmqp10Handshake("amqp:connection:framing-error", "Unexpected AMQP 1.0 frame on this connection");
      return;
    }
    if (frame.channel > this.amqp10ChannelMax) {
      await this.closeAmqp10Handshake("amqp:connection:framing-error", "AMQP 1.0 session channel exceeds negotiated channel-max");
      return;
    }
    if (frame.payload.byteLength === 0) return;
    const performative = decodeAmqp10Performative(frame.payload);
    if (performative.name === "close") {
      await this.publishReplies.drain();
      await this.sendAmqp10Frame({
        type: AMQP10_FRAME_TYPE_AMQP,
        channel: 0,
        payload: encodeAmqp10Performative("close", []),
      });
      this.finished = true;
      await this.endSocket();
      return;
    }
    if (performative.name === "open") {
      await this.closeAmqp10Handshake("amqp:connection:framing-error", "Unexpected AMQP 1.0 connection performative");
      return;
    }
    // Sessions may use every channel up to channel-max, including channel 0.
    if (performative.name === "begin") {
      await this.beginAmqp10Session(frame.channel, performative.fields, performative.payload);
      return;
    }
    const session = this.amqp10Sessions.get(frame.channel);
    if (session === undefined) {
      await this.closeAmqp10Handshake("amqp:connection:framing-error", "AMQP 1.0 frame received on a channel without a session");
      return;
    }
    if (performative.name === "end") {
      await this.publishReplies.drain();
      this.amqp10Sessions.delete(frame.channel);
      await this.closeAmqp10Session(session);
      await this.sendAmqp10Frame({
        type: AMQP10_FRAME_TYPE_AMQP,
        channel: session.localChannel,
        payload: encodeAmqp10Performative("end", []),
      });
      return;
    }
    switch (performative.name) {
      case "attach":
        await this.attachAmqp10Link(session, performative.fields, performative.payload);
        return;
      case "flow":
        await this.flowAmqp10Link(session, performative.fields, performative.payload);
        return;
      case "transfer":
        await this.receiveAmqp10Transfer(session, performative.fields, performative.payload);
        return;
      case "disposition":
        await this.settleAmqp10Link(session, performative.fields, performative.payload);
        return;
      case "detach":
        await this.detachAmqp10Link(session, performative.fields, performative.payload);
        return;
      default:
        await this.endAmqp10Session(frame.channel, "amqp:not-implemented", "AMQP 1.0 session performative is not implemented");
    }
  }

  private async attachAmqp10Link(
    session: Amqp10SessionState,
    fields: readonly Amqp10Value[],
    payload: Uint8Array,
  ): Promise<void> {
    if (payload.byteLength !== 0) {
      await this.endAmqp10Session(session.localChannel, "amqp:illegal-state", "AMQP 1.0 attach cannot include a message payload");
      return;
    }
    let link: Amqp10LinkState | undefined;
    try {
      const name = readAmqp10String(fields[0], "attach name");
      const remoteHandle = readAmqp10UnsignedInteger(fields[1], "attach handle", "uint");
      if (session.links.has(remoteHandle) || session.closingHandles.has(remoteHandle)) {
        await this.endAmqp10Session(session.localChannel, "amqp:session:handle-in-use", "AMQP 1.0 link handle is already in use");
        return;
      }
      const remoteRole = readAmqp10Boolean(fields[2], "attach role");
      if (remoteHandle > session.remoteHandleMax) {
        await this.refuseAmqp10Link(session, name, remoteHandle, remoteRole, "amqp:invalid-field", "AMQP 1.0 link handle exceeds the negotiated maximum");
        return;
      }
      const remoteSenderSettleMode = readOptionalAmqp10Ubyte(fields[3], 2, "attach sender settle mode");
      const remoteReceiverSettleMode = readOptionalAmqp10Ubyte(fields[4], 0, "attach receiver settle mode");
      if (remoteSenderSettleMode > 2 || remoteReceiverSettleMode > 1) {
        await this.refuseAmqp10Link(session, name, remoteHandle, remoteRole, "amqp:invalid-field", "AMQP 1.0 link settlement mode is invalid");
        return;
      }
      const sourceValue = fields[5];
      const targetValue = fields[6];
      const sourceTerminus = readAmqp10TerminusRequest(sourceValue, 0x28, "attach source");
      const targetTerminus = readAmqp10TerminusRequest(targetValue, 0x29, "attach target");
      let sourceAddress = sourceTerminus.address;
      let targetAddress = targetTerminus.address;
      const managementKind = amqp10ManagementLinkKind(remoteRole, sourceAddress, targetAddress);
      const paired = hasAmqp10PairedLinkProperty(fields[13]);
      if (managementKind !== undefined) {
        if (!paired) {
          await this.refuseAmqp10Link(
            session,
            name,
            remoteHandle,
            remoteRole,
            "amqp:invalid-field",
            "AMQP 1.0 management links require the paired property",
          );
          return;
        }
        if (sourceTerminus.dynamic || targetTerminus.dynamic) {
          await this.refuseAmqp10Link(
            session,
            name,
            remoteHandle,
            remoteRole,
            "amqp:invalid-field",
            "AMQP 1.0 management links cannot use dynamic termini",
          );
          return;
        }
        if (managementKind === "request" && remoteSenderSettleMode !== 1) {
          await this.refuseAmqp10Link(
            session,
            name,
            remoteHandle,
            remoteRole,
            "amqp:invalid-field",
            "AMQP 1.0 management requests require settled sender mode",
          );
          return;
        }
        await this.attachAmqp10ManagementLink(session, {
          name,
          remoteHandle,
          remoteRole,
          remoteSenderSettleMode,
          remoteReceiverSettleMode,
          managementKind,
          clientTerminusAddress: (managementKind === "request" ? sourceAddress : targetAddress) ?? null,
          sourceValue: sourceValue ?? { type: "null" },
          targetValue: targetValue ?? { type: "null" },
        });
        return;
      }
      if (paired) {
        await this.refuseAmqp10Link(
          session,
          name,
          remoteHandle,
          remoteRole,
          "amqp:not-implemented",
          "AMQP 1.0 link pairing is supported for management links",
        );
        return;
      }
      const hasOppositeTerminus = remoteRole
        ? targetTerminus.dynamic || (targetAddress !== undefined && targetAddress !== null)
        : sourceTerminus.dynamic || (sourceAddress !== undefined && sourceAddress !== null);
      if (remoteRole && (
        hasOppositeTerminus
        || (sourceTerminus.dynamic
          ? sourceAddress !== undefined && sourceAddress !== null
          : typeof sourceAddress !== "string")
      )) {
        await this.refuseAmqp10Link(session, name, remoteHandle, remoteRole, "amqp:invalid-field", "AMQP 1.0 receiver links require a source address");
        return;
      }
      if (!remoteRole && (
        hasOppositeTerminus
        || (targetTerminus.dynamic
          ? targetAddress !== undefined && targetAddress !== null
          : targetAddress === undefined)
      )) {
        await this.refuseAmqp10Link(session, name, remoteHandle, remoteRole, "amqp:invalid-field", "AMQP 1.0 sender links require a target address");
        return;
      }
      if ([...session.links.values()].some((candidate) => candidate.name === name)) {
        await this.refuseAmqp10Link(session, name, remoteHandle, remoteRole, "amqp:resource-locked", "AMQP 1.0 link name is already in use on this session");
        return;
      }

      let dynamicQueueName: string | undefined;
      let dynamicQueueCapability: string | undefined;
      if (remoteRole && sourceTerminus.dynamic) {
        dynamicQueueCapability = sourceTerminus.capabilities.includes("rabbitmq:volatile-queue")
          && remoteSenderSettleMode === 1
          ? "rabbitmq:volatile-queue"
          : sourceTerminus.capabilities.includes("temporary-queue")
            ? "temporary-queue"
            : undefined;
        if (dynamicQueueCapability === undefined) {
          throw new BrokerOperationError("AMQP 1.0 dynamic source requires the temporary-queue capability", 540);
        }
        if (dynamicQueueCapability === "rabbitmq:volatile-queue" && remoteSenderSettleMode !== 1) {
          throw new BrokerOperationError("AMQP 1.0 volatile queues require settled sender deliveries", 540);
        }
        dynamicQueueName = await this.createAmqp10DynamicQueue(name);
        sourceAddress = amqp10QueueAddress(dynamicQueueName);
      } else if (!remoteRole && targetTerminus.dynamic) {
        if (!targetTerminus.capabilities.includes("temporary-queue")) {
          throw new BrokerOperationError("AMQP 1.0 dynamic target requires the temporary-queue capability", 540);
        }
        dynamicQueueCapability = "temporary-queue";
        dynamicQueueName = await this.createAmqp10DynamicQueue(name);
        targetAddress = amqp10QueueAddress(dynamicQueueName);
      }

      const parsedSource = remoteRole
        ? parseRabbitMqAmqp10SourceAddress(sourceAddress as string, {
          allowDeprecatedV1: this.settings.allowDeprecatedAmqp10AddressV1,
        })
        : undefined;
      const source = parsedSource === undefined
        ? undefined
        : await this.resolveAmqp10SourceAddress(parsedSource, sourceTerminus.durable);
      const target = remoteRole
        ? undefined
        : parseRabbitMqAmqp10TargetAddress(targetAddress ?? null, {
          allowDeprecatedV1: this.settings.allowDeprecatedAmqp10AddressV1,
        });
      if (target?.kind === "queue" && target.autoDeclare === true) {
        await this.declareAmqp10AddressQueue(target.queue, targetTerminus.durable);
      }
      const createdLink: Amqp10LinkState = {
        name,
        localHandle: remoteHandle,
        remoteHandle,
        remoteRole,
        remoteSenderSettleMode,
        remoteReceiverSettleMode,
        managementKind: undefined,
        managementPairName: undefined,
        source,
        target,
        unsettled: new Map(),
        pendingInboundOutcomes: new Map(),
        localDeliveryCount: 0,
        remoteDeliveryCount: remoteRole && fields[9]?.type === "uint"
          ? readAmqp10UnsignedInteger(fields[9], "attach initial delivery count", "uint")
          : 0,
        remoteLinkCredit: 0,
        remoteDrain: false,
        incomingCredit: remoteRole ? 0 : 32,
        incomingTransfer: undefined,
        consumer: undefined,
        dynamicQueueName,
        registered: false,
        closed: false,
      };
      link = createdLink;
      session.links.set(remoteHandle, createdLink);

      let sourceValueForReply: Amqp10Value = sourceValue ?? { type: "null" };
      let targetValueForReply: Amqp10Value = targetValue ?? { type: "null" };
      if (remoteRole) {
        const queueName = source!.queue;
        this.requireResourcePermission("read", "queue", queueName);
        const queue = this.broker.getQueue(queueName, this.id);
        const streamOptions = queue.queueType === "stream"
          ? readAmqp10StreamConsumerOptions(sourceValue)
          : undefined;
        createdLink.consumer = this.createAmqp10Consumer(
          session,
          createdLink,
          queueName,
          queue.queueType,
          streamOptions?.consumer,
        );
        await this.broker.addConsumer(queueName, this.id, createdLink.consumer);
        sourceValueForReply = sourceTerminus.dynamic
          ? createAmqp10DynamicTerminus(
            0x28,
            sourceAddress as string,
            dynamicQueueCapability!,
          )
          : createAmqp10Terminus(
            0x28,
            sourceAddress as string,
            streamOptions?.effectiveFilters,
            queue.queueType === "quorum" ? ["rabbitmq:deferral-tokens"] : undefined,
            sourceTerminus.durable,
          );
      } else {
        this.validateAmqp10TargetAddress(target!);
        targetValueForReply = targetTerminus.dynamic
          ? createAmqp10DynamicTerminus(0x29, targetAddress as string, dynamicQueueCapability!)
          : createAmqp10Terminus(0x29, targetAddress ?? null, undefined, undefined, targetTerminus.durable);
      }

      await this.sendAmqp10Frame({
        type: AMQP10_FRAME_TYPE_AMQP,
        channel: session.localChannel,
        payload: encodeAmqp10Performative("attach", [
          { type: "string", value: name },
          { type: "uint", value: createdLink.localHandle },
          { type: "boolean", value: !remoteRole },
          { type: "ubyte", value: remoteSenderSettleMode },
          { type: "ubyte", value: remoteReceiverSettleMode },
          sourceValueForReply,
          targetValueForReply,
          { type: "map", value: [] },
          { type: "boolean", value: false },
          remoteRole ? { type: "uint", value: createdLink.localDeliveryCount } : { type: "null" },
          { type: "ulong", value: BigInt(this.settings.maxMessageSize) },
        ]),
      });
      createdLink.registered = true;
      if (remoteRole) {
        await this.broker.dispatchQueue(source!.queue);
      } else {
        await this.sendAmqp10LinkFlow(session, createdLink);
      }
    } catch (error) {
      if (link !== undefined) {
        await this.closeAmqp10Link(session, link);
      }
      const condition = amqp10ConditionForError(error);
      const description = (error instanceof Error ? error.message : String(error)).slice(0, 255);
      if (link?.registered === true) {
        await this.sendAmqp10Detach(session, link.localHandle, true, condition, description);
        return;
      }
      const [name, handle, role] = fields;
      if (name?.type !== "string" || handle?.type !== "uint" || role?.type !== "boolean") {
        await this.endAmqp10Session(session.localChannel, condition, description);
        return;
      }
      await this.refuseAmqp10Link(session, name.value, Number(handle.value), role.value, condition, description);
    }
  }

  /**
   * Refuses a link as AMQP 1.0 section 2.6.3 describes: the attach is answered with an
   * empty local terminus and followed at once by a closing detach that carries the reason.
   */
  private async refuseAmqp10Link(
    session: Amqp10SessionState,
    name: string,
    handle: number,
    remoteRole: boolean,
    condition: string,
    description: string,
  ): Promise<void> {
    await this.sendAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: session.localChannel,
      payload: encodeAmqp10Performative("attach", [
        { type: "string", value: name },
        { type: "uint", value: handle },
        { type: "boolean", value: !remoteRole },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        { type: "null" },
        remoteRole ? { type: "uint", value: 0 } : { type: "null" },
      ]),
    });
    await this.sendAmqp10Detach(session, handle, true, condition, description);
  }

  private async attachAmqp10ManagementLink(
    session: Amqp10SessionState,
    attachment: {
      readonly name: string;
      readonly remoteHandle: number;
      readonly remoteRole: boolean;
      readonly remoteSenderSettleMode: number;
      readonly remoteReceiverSettleMode: number;
      readonly managementKind: "request" | "response";
      readonly clientTerminusAddress: string | null;
      readonly sourceValue: Amqp10Value;
      readonly targetValue: Amqp10Value;
    },
  ): Promise<void> {
    const { name, remoteHandle, remoteRole, remoteSenderSettleMode, remoteReceiverSettleMode } = attachment;
    if ([...session.links.values()].some((candidate) => (
      candidate.name === name && candidate.managementKind !== undefined
        && candidate.managementKind === attachment.managementKind
    ))) {
      throw new BrokerOperationError("AMQP 1.0 management link half is already attached", 406);
    }
    if ([...session.links.values()].some((candidate) => (
      candidate.name === name && candidate.managementKind === undefined
    ))) {
      throw new BrokerOperationError("AMQP 1.0 link name is already in use on this session", 405);
    }

    let pair = session.managementLinkPairs.get(name);
    if (pair !== undefined && pair.clientTerminusAddress !== attachment.clientTerminusAddress) {
      throw new BrokerOperationError("AMQP 1.0 paired management links use different client termini", 406);
    }
    if (pair === undefined) {
      pair = {
        name,
        clientTerminusAddress: attachment.clientTerminusAddress,
        requestHandle: undefined,
        responseHandle: undefined,
        pendingResponses: [],
      };
    }
    if (attachment.managementKind === "request" && pair.requestHandle !== undefined) {
      throw new BrokerOperationError("AMQP 1.0 management request half is already attached", 406);
    }
    if (attachment.managementKind === "response" && pair.responseHandle !== undefined) {
      throw new BrokerOperationError("AMQP 1.0 management response half is already attached", 406);
    }

    const createdLink: Amqp10LinkState = {
      name,
      localHandle: remoteHandle,
      remoteHandle,
      remoteRole,
      remoteSenderSettleMode,
      remoteReceiverSettleMode,
      managementKind: attachment.managementKind,
      managementPairName: name,
      source: undefined,
      target: undefined,
      unsettled: new Map(),
      pendingInboundOutcomes: new Map(),
      localDeliveryCount: 0,
      remoteDeliveryCount: 0,
      remoteLinkCredit: 0,
      remoteDrain: false,
      incomingCredit: 0,
      incomingTransfer: undefined,
      consumer: undefined,
      dynamicQueueName: undefined,
      registered: false,
      closed: false,
    };
    if (attachment.managementKind === "request") pair.requestHandle = remoteHandle;
    else pair.responseHandle = remoteHandle;
    session.managementLinkPairs.set(name, pair);
    session.links.set(remoteHandle, createdLink);

    await this.sendAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: session.localChannel,
      payload: encodeAmqp10Performative("attach", [
        { type: "string", value: name },
        { type: "uint", value: remoteHandle },
        { type: "boolean", value: !remoteRole },
        { type: "ubyte", value: 1 },
        { type: "ubyte", value: remoteReceiverSettleMode },
        attachment.sourceValue,
        attachment.targetValue,
        { type: "map", value: [] },
        { type: "boolean", value: false },
        remoteRole ? { type: "uint", value: 0 } : { type: "null" },
        { type: "ulong", value: BigInt(this.settings.maxMessageSize) },
        { type: "null" },
        { type: "null" },
        {
          type: "map",
          value: [[{ type: "symbol", value: "paired" }, { type: "boolean", value: true }]],
        },
      ]),
    });
    createdLink.registered = true;
    await this.grantAmqp10ManagementRequestCredit(session, pair);
  }

  private async grantAmqp10ManagementRequestCredit(
    session: Amqp10SessionState,
    pair: Amqp10ManagementLinkPair,
  ): Promise<void> {
    if (pair.requestHandle === undefined || pair.responseHandle === undefined || pair.pendingResponses.length > 0) return;
    const requestLink = session.links.get(pair.requestHandle);
    const responseLink = session.links.get(pair.responseHandle);
    if (requestLink === undefined || responseLink === undefined || requestLink.closed || responseLink.closed) return;
    if (requestLink.incomingCredit > 4) return;
    requestLink.incomingCredit = 8;
    await this.sendAmqp10LinkFlow(session, requestLink);
  }

  private async flushAmqp10ManagementResponses(
    session: Amqp10SessionState,
    pair: Amqp10ManagementLinkPair,
  ): Promise<void> {
    if (pair.requestHandle === undefined || pair.responseHandle === undefined) return;
    const requestLink = session.links.get(pair.requestHandle);
    const responseLink = session.links.get(pair.responseHandle);
    if (requestLink === undefined || responseLink === undefined || requestLink.closed || responseLink.closed) return;
    while (pair.pendingResponses.length > 0) {
      const outstanding = (responseLink.localDeliveryCount - responseLink.remoteDeliveryCount) >>> 0;
      if (outstanding >= responseLink.remoteLinkCredit) return;
      const response = pair.pendingResponses[0]!;
      const deliveryId = session.nextOutgoingDeliveryId;
      const sent = await this.sendAmqp10Transfer(session, responseLink, deliveryId, response, true, Buffer.alloc(0));
      if (!sent) return;
      pair.pendingResponses.shift();
      session.nextOutgoingDeliveryId = (session.nextOutgoingDeliveryId + 1) >>> 0;
      responseLink.localDeliveryCount = (responseLink.localDeliveryCount + 1) >>> 0;
    }
    await this.grantAmqp10ManagementRequestCredit(session, pair);
  }

  private async processAmqp10ManagementRequest(
    session: Amqp10SessionState,
    link: Amqp10LinkState,
    transfer: Amqp10InboundTransfer,
  ): Promise<void> {
    const pairName = link.managementPairName;
    const pair = pairName === undefined ? undefined : session.managementLinkPairs.get(pairName);
    const responseLink = pair?.responseHandle === undefined ? undefined : session.links.get(pair.responseHandle);
    if (pair === undefined || responseLink === undefined || responseLink.closed) {
      await this.endAmqp10Session(session.localChannel, "amqp:precondition-failed", "AMQP 1.0 management link pair is incomplete");
      return;
    }
    const outstanding = (responseLink.localDeliveryCount - responseLink.remoteDeliveryCount) >>> 0;
    if (outstanding + pair.pendingResponses.length >= responseLink.remoteLinkCredit) {
      await this.endAmqp10Session(session.localChannel, "amqp:precondition-failed", "AMQP 1.0 management response link has insufficient credit");
      return;
    }
    let response: Buffer;
    try {
      response = await handleRabbitMqAmqp10ManagementRequest(
        Buffer.concat(transfer.payloads, transfer.payloadBytes),
        {
          broker: this.broker,
          connectionId: this.id,
          virtualHost: this.virtualHost,
          requireAnyResourcePermission: (resourceType, resourceName) => {
            this.requireAnyResourcePermission(resourceType, resourceName);
          },
          requireResourcePermission: (permission, resourceType, resourceName) => {
            this.requireResourcePermission(permission, resourceType, resourceName);
          },
          requireTopicPermission: (permission, exchangeName, routingKey) => {
            this.requireTopicPermission(permission, exchangeName, routingKey);
          },
          updateCredential: (credential) => this.updateAmqp10Credential(credential),
        },
      );
    } catch (error) {
      await this.endAmqp10Session(
        session.localChannel,
        amqp10ConditionForError(error),
        error instanceof Error ? error.message.slice(0, 255) : String(error).slice(0, 255),
      );
      return;
    }
    if (response.byteLength > this.settings.maxMessageSize) {
      await this.endAmqp10Session(session.localChannel, "amqp:link:message-size-exceeded", "AMQP 1.0 management response exceeds the configured maximum size");
      return;
    }
    pair.pendingResponses.push(response);
    await this.flushAmqp10ManagementResponses(session, pair);
  }

  private validateAmqp10TargetAddress(address: RabbitMqAmqp10Address): void {
    if (address.kind === "anonymous") return;
    if (address.kind === "queue") {
      this.requireResourcePermission("write", "exchange", "");
      this.broker.getQueue(address.queue, this.id);
      return;
    }
    this.requireResourcePermission("write", "exchange", address.exchange);
    if (address.routingKeyFromSubject !== true) {
      this.requireTopicPermission("write", address.exchange, address.routingKey);
    }
    if (!this.broker.hasExchange(address.exchange)) {
      throw new BrokerOperationError("Exchange " + address.exchange + " does not exist", 404);
    }
  }

  private async resolveAmqp10SourceAddress(
    address: RabbitMqAmqp10SourceAddress,
    durable: number,
  ): Promise<Extract<RabbitMqAmqp10Address, { readonly kind: "queue" }>> {
    if (address.kind === "queue") {
      if (address.autoDeclare === true) {
        await this.declareAmqp10AddressQueue(address.queue, durable);
      }
      return { kind: "queue", queue: address.queue };
    }
    if (!this.broker.hasExchange(address.exchange)) {
      throw new BrokerOperationError("Exchange " + address.exchange + " does not exist", 404);
    }
    this.requireResourcePermission("read", "exchange", address.exchange);
    this.requireTopicPermission("read", address.exchange, address.bindingKey);
    const queueName = createServerNamedQueueName();
    await this.declareAmqp10AddressQueue(queueName, durable);
    this.requireResourcePermission("write", "queue", queueName);
    await this.broker.bindQueue(queueName, address.exchange, address.bindingKey, [], this.id);
    return { kind: "queue", queue: queueName };
  }

  private async declareAmqp10AddressQueue(queueName: string, durable: number): Promise<void> {
    this.requireResourcePermission("configure", "queue", queueName);
    await this.broker.declareQueue("", {
      durable: durable !== 0,
      exclusive: false,
      autoDelete: false,
      arguments: [["x-queue-type", { type: "longstr", value: "classic" }]],
    }, this.id, false, queueName);
  }

  private async createAmqp10DynamicQueue(linkName: string): Promise<string> {
    const prefix = Buffer.byteLength(this.amqp10ContainerId, "utf8")
      + Buffer.byteLength(linkName, "utf8") < 150
      ? "amq.dyn-" + this.amqp10ContainerId + "-" + linkName
      : "amq.dyn.gen";
    const queueName = createServerNamedQueueName(prefix);
    this.requireResourcePermission("configure", "queue", queueName);
    await this.broker.declareQueue("", {
      durable: false,
      exclusive: true,
      autoDelete: false,
      arguments: [["x-queue-type", { type: "longstr", value: "classic" }]],
    }, this.id, false, queueName);
    return queueName;
  }

  private createAmqp10Consumer(
    session: Amqp10SessionState,
    link: Amqp10LinkState,
    queueName: string,
    queueType: RabbitMqQueueType,
    streamOptions: Amqp10StreamConsumerOptions["consumer"] | undefined,
  ): BrokerConsumer {
    const tag = "amqp10:" + String(session.localChannel) + ":" + link.name + ":" + randomUUID();
    const noAck = queueType !== "stream"
      && (link.remoteReceiverSettleMode === 0 || link.remoteSenderSettleMode === 1);
    const consumer: BrokerConsumer = {
      tag,
      deliveryOwnerId: this.id + ":amqp10:" + String(session.localChannel) + ":" + String(link.remoteHandle),
      traceContext: this.brokerTraceContext(session.localChannel),
      noAck,
      exclusive: false,
      priority: 0n,
      ...streamOptions,
      isRegistered: () => link.registered && consumer.isConnected(),
      hasOutstandingDeliveries: () => link.unsettled.size > 0,
      canReceive: () => {
        const outstanding = (link.localDeliveryCount - link.remoteDeliveryCount) >>> 0;
        return link.registered
          && !link.closed
          && !this.finished
          && !this.socket.destroyed
          && session.remoteIncomingWindow > 0
          && outstanding < link.remoteLinkCredit;
      },
      availableDeliveries: () => Math.min(
        session.remoteIncomingWindow,
        link.remoteLinkCredit - ((link.localDeliveryCount - link.remoteDeliveryCount) >>> 0),
      ),
      isConnected: () => !link.closed && !this.finished && !this.socket.destroyed,
      beginDelivery: () => undefined,
      deliver: async (deliveredQueueName, message) => {
        if (link.closed || !link.registered) return;
        const deliveryId = session.nextOutgoingDeliveryId;
        const settled = consumer.noAck || link.remoteSenderSettleMode === 1;
        const encodedMessage = encodeRabbitMqAmqp10Message(message);
        const sent = await this.sendAmqp10Transfer(session, link, deliveryId, encodedMessage, settled);
        if (!sent) {
          link.remoteLinkCredit = 0;
          await this.returnAmqp10Delivery({ queueName: deliveredQueueName, message, consumer }, false);
          return;
        }
        session.nextOutgoingDeliveryId = (session.nextOutgoingDeliveryId + 1) >>> 0;
        link.localDeliveryCount = (link.localDeliveryCount + 1) >>> 0;
        if (settled) {
          await this.broker.acknowledge([{ queueName: deliveredQueueName, message, consumer }]);
        } else {
          link.unsettled.set(deliveryId, { queueName: deliveredQueueName, message, consumer });
        }
      },
      endDelivery: () => undefined,
      cancel: () => {
        link.closed = true;
      },
    };
    return consumer;
  }

  private async flowAmqp10Link(
    session: Amqp10SessionState,
    fields: readonly Amqp10Value[],
    payload: Uint8Array,
  ): Promise<void> {
    if (payload.byteLength !== 0) {
      await this.endAmqp10Session(session.localChannel, "amqp:illegal-state", "AMQP 1.0 flow cannot include a message payload");
      return;
    }
    const incomingWindow = readOptionalAmqp10Uint(fields[1], session.remoteIncomingWindow, "flow incoming window");
    const remoteNextOutgoingId = readOptionalAmqp10Uint(fields[2], session.remoteNextOutgoingId, "flow next outgoing id");
    session.remoteNextOutgoingId = remoteNextOutgoingId;
    session.nextIncomingId = remoteNextOutgoingId;
    const remoteOutgoingWindow = readOptionalAmqp10Uint(fields[3], session.remoteOutgoingWindow, "flow outgoing window");
    session.remoteOutgoingWindow = remoteOutgoingWindow;
    const nextIncomingIdValue = fields[0];
    if (nextIncomingIdValue !== undefined && nextIncomingIdValue.type !== "null") {
      session.remoteNextIncomingId = readAmqp10UnsignedInteger(nextIncomingIdValue, "flow next incoming id", "uint");
    }
    session.remoteIncomingWindow = (
      session.remoteNextIncomingId + incomingWindow - session.nextOutgoingId
    ) >>> 0;
    const echo = readOptionalAmqp10Boolean(fields[9], false, "flow echo");
    const handleValue = fields[4];
    if (handleValue === undefined || handleValue.type === "null") {
      for (const pair of session.managementLinkPairs.values()) {
        await this.flushAmqp10ManagementResponses(session, pair);
      }
      if (echo) await this.sendAmqp10SessionFlow(session);
      return;
    }
    const handle = readAmqp10UnsignedInteger(handleValue, "flow handle", "uint");
    const link = session.links.get(handle);
    if (link === undefined) {
      if (session.closingHandles.has(handle)) return;
      await this.endAmqp10Session(session.localChannel, "amqp:session:unattached-handle", "AMQP 1.0 flow refers to an unattached link handle");
      return;
    }
    let deferredTokens: readonly string[];
    try {
      deferredTokens = readAmqp10DeferredTokens(fields[10]);
    } catch (error) {
      await this.endAmqp10Session(
        session.localChannel,
        "amqp:invalid-field",
        error instanceof Error ? error.message : "AMQP 1.0 flow deferral tokens are invalid",
      );
      return;
    }
    if (deferredTokens.length > 256) {
      await this.endAmqp10Session(session.localChannel, "amqp:resource-limit-exceeded", "AMQP 1.0 flow includes more than 256 deferral tokens");
      return;
    }
    if (link.remoteRole) {
      link.remoteDeliveryCount = readOptionalAmqp10Uint(fields[5], link.remoteDeliveryCount, "flow delivery count");
      link.remoteLinkCredit = readOptionalAmqp10Uint(fields[6], link.remoteLinkCredit, "flow link credit");
      link.remoteDrain = readOptionalAmqp10Boolean(fields[8], false, "flow drain");
      if (deferredTokens.length > 0 && link.consumer !== undefined && link.source?.kind === "queue") {
        await this.broker.claimQuorumDeferredMessages(link.source.queue, link.consumer, deferredTokens);
      }
      if (link.consumer !== undefined && link.source?.kind === "queue") {
        await this.broker.dispatchQueueAndWaitForIdle(link.source.queue);
      }
      if (link.remoteDrain) {
        const sentSinceRemoteCount = (link.localDeliveryCount - link.remoteDeliveryCount) >>> 0;
        if (sentSinceRemoteCount < link.remoteLinkCredit) {
          link.localDeliveryCount = (
            link.localDeliveryCount + link.remoteLinkCredit - sentSinceRemoteCount
          ) >>> 0;
        }
        await this.sendAmqp10SenderLinkFlow(session, link);
      } else if (echo) {
        await this.sendAmqp10SenderLinkFlow(session, link);
      }
    } else if (echo) {
      await this.sendAmqp10LinkFlow(session, link);
    }
    if (link.managementKind === "response" && link.managementPairName !== undefined) {
      const pair = session.managementLinkPairs.get(link.managementPairName);
      if (pair !== undefined) await this.flushAmqp10ManagementResponses(session, pair);
    }
  }

  private async sendAmqp10SenderLinkFlow(session: Amqp10SessionState, link: Amqp10LinkState): Promise<void> {
    await this.sendAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: session.localChannel,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: session.nextIncomingId },
        { type: "uint", value: session.incomingWindow },
        { type: "uint", value: session.nextOutgoingId },
        { type: "uint", value: session.outgoingWindow },
        { type: "uint", value: link.localHandle },
        { type: "uint", value: link.localDeliveryCount },
        { type: "uint", value: link.remoteLinkCredit },
        { type: "null" },
        { type: "boolean", value: link.remoteDrain },
      ]),
    });
  }

  private async sendAmqp10LinkFlow(session: Amqp10SessionState, link: Amqp10LinkState): Promise<void> {
    await this.sendAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: session.localChannel,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: session.nextIncomingId },
        { type: "uint", value: session.incomingWindow },
        { type: "uint", value: session.nextOutgoingId },
        { type: "uint", value: session.outgoingWindow },
        { type: "uint", value: link.localHandle },
        { type: "uint", value: link.localDeliveryCount },
        { type: "uint", value: link.incomingCredit },
      ]),
    });
  }

  private async receiveAmqp10Transfer(
    session: Amqp10SessionState,
    fields: readonly Amqp10Value[],
    payload: Uint8Array,
  ): Promise<void> {
    const remoteHandle = readAmqp10UnsignedInteger(fields[0], "transfer handle", "uint");
    const link = session.links.get(remoteHandle);
    if (link?.remoteRole === true || (link === undefined && !session.closingHandles.has(remoteHandle))) {
      await this.endAmqp10Session(session.localChannel, "amqp:session:unattached-handle", "AMQP 1.0 transfer refers to an unknown or receiving link");
      return;
    }
    if (session.incomingWindow === 0 || session.remoteOutgoingWindow === 0) {
      await this.endAmqp10Session(session.localChannel, "amqp:session:window-violation", "AMQP 1.0 peer exceeded the session transfer window");
      return;
    }
    session.incomingWindow -= 1;
    session.remoteOutgoingWindow -= 1;
    session.nextIncomingId = (session.nextIncomingId + 1) >>> 0;

    const deliveryIdValue = fields[1];
    if (link === undefined) {
      // Sent before the peer saw the link close. The delivery is dropped, and its place
      // in the session's window and delivery sequence is still accounted for.
      if (deliveryIdValue?.type === "uint") {
        session.nextIncomingDeliveryId = (Number(deliveryIdValue.value) + 1) >>> 0;
      }
      if (session.incomingWindow <= 1_024) {
        session.incomingWindow = 2_048;
        await this.sendAmqp10SessionFlow(session);
      }
      return;
    }
    const more = readOptionalAmqp10Boolean(fields[5], false, "transfer more");
    let transfer = link.incomingTransfer;
    if (transfer === undefined) {
      if (link.incomingCredit === 0) {
        await this.sendAmqp10Detach(session, remoteHandle, true, "amqp:link:transfer-limit-exceeded", "AMQP 1.0 sender exceeded the granted link credit");
        await this.closeAmqp10Link(session, link);
        return;
      }
      const deliveryId = readAmqp10UnsignedInteger(deliveryIdValue, "transfer delivery id", "uint");
      if (deliveryId !== session.nextIncomingDeliveryId) {
        await this.endAmqp10Session(session.localChannel, "amqp:session:invalid-field", "AMQP 1.0 delivery id is out of sequence");
        return;
      }
      const deliveryTag = fields[2];
      if (deliveryTag?.type !== "binary") {
        await this.endAmqp10Session(session.localChannel, "amqp:invalid-field", "AMQP 1.0 transfer delivery tag must be binary");
        return;
      }
      const messageFormat = fields[3] === undefined || fields[3].type === "null"
        ? 0
        : readAmqp10UnsignedInteger(fields[3], "transfer message format", "uint");
      if (messageFormat !== 0) {
        await this.sendAmqp10Detach(session, remoteHandle, true, "amqp:link:message-size-exceeded", "AMQP 1.0 message format is unsupported");
        await this.closeAmqp10Link(session, link);
        return;
      }
      const settled = readOptionalAmqp10Boolean(fields[4], false, "transfer settled");
      if ((link.remoteSenderSettleMode === 0 && settled) || (link.remoteSenderSettleMode === 1 && !settled)) {
        await this.endAmqp10Session(session.localChannel, "amqp:invalid-field", "AMQP 1.0 transfer settlement does not match the negotiated sender mode");
        return;
      }
      link.incomingCredit -= 1;
      link.localDeliveryCount = (link.localDeliveryCount + 1) >>> 0;
      session.nextIncomingDeliveryId = (session.nextIncomingDeliveryId + 1) >>> 0;
      transfer = {
        deliveryId,
        deliveryTag: Buffer.from(deliveryTag.value),
        settled,
        messageFormat,
        payloads: [],
        payloadBytes: 0,
      };
      link.incomingTransfer = transfer;
    } else if (deliveryIdValue !== undefined && deliveryIdValue.type !== "null") {
      await this.endAmqp10Session(session.localChannel, "amqp:invalid-field", "AMQP 1.0 continuation transfer repeated a delivery id");
      return;
    }

    if (payload.byteLength > 0) {
      transfer.payloadBytes += payload.byteLength;
      if (transfer.payloadBytes > this.settings.maxMessageSize) {
        await this.sendAmqp10Detach(session, remoteHandle, true, "amqp:link:message-size-exceeded", "AMQP 1.0 message exceeds the configured maximum size");
        await this.closeAmqp10Link(session, link);
        return;
      }
      transfer.payloads.push(Buffer.from(payload));
    }
    const aborted = readOptionalAmqp10Boolean(fields[9], false, "transfer aborted");
    if (aborted) {
      link.incomingTransfer = undefined;
      if (!transfer.settled) {
        await this.sendAmqp10InboundOutcome(session, link, transfer.deliveryId, makeAmqp10Outcome("released"), transfer.settled);
      }
    } else if (!more) {
      link.incomingTransfer = undefined;
      await this.publishAmqp10Message(session, link, transfer);
    }
    if ((aborted || !more) && link.incomingCredit < 16 && link.managementKind === undefined) {
      link.incomingCredit = 32;
      await this.sendAmqp10LinkFlow(session, link);
    }

    if (session.incomingWindow <= 1_024) {
      session.incomingWindow = 2_048;
      await this.sendAmqp10SessionFlow(session);
    }
  }

  private async publishAmqp10Message(
    session: Amqp10SessionState,
    link: Amqp10LinkState,
    transfer: Amqp10InboundTransfer,
  ): Promise<void> {
    if (link.managementKind === "request") {
      await this.processAmqp10ManagementRequest(session, link, transfer);
      return;
    }
    try {
      const wireMessage = Buffer.concat(transfer.payloads, transfer.payloadBytes);
      const amqpMessage = decodeAmqp10Message(wireMessage);
      const messageContent = decodeRabbitMqAmqp10Message(amqpMessage);
      let target = link.target;
      if (target?.kind === "anonymous") {
        const to = amqpMessage.properties?.[2];
        if (to?.type !== "string") {
          await this.sendAmqp10InboundOutcome(session, link, transfer.deliveryId, makeAmqp10Rejected("amqp:invalid-field", "Anonymous sender message must include the properties to address"), transfer.settled);
          return;
        }
        target = parseRabbitMqAmqp10TargetAddress(to.value);
      }
      if (target === undefined) {
        await this.sendAmqp10InboundOutcome(session, link, transfer.deliveryId, makeAmqp10Rejected("amqp:invalid-field", "AMQP 1.0 sender link has no target"), transfer.settled);
        return;
      }
      const subject = amqpMessage.properties?.[3];
      const routingKeyFromSubject = subject?.type === "string" ? subject.value : "";
      const exchange = target.kind === "exchange" ? target.exchange : "";
      const routingKey = target.kind === "queue"
        ? target.queue
        : target.kind === "exchange"
          ? target.routingKeyFromSubject === true ? routingKeyFromSubject : target.routingKey
          : "";
      const message: BrokerMessage = {
        id: randomUUID(),
        body: messageContent.body,
        properties: messageContent.properties,
        amqp10Message: messageContent.raw,
        exchange,
        routingKey,
        redelivered: false,
        deliveryAttempted: false,
      };
      if (
        message.properties.userId !== undefined
        && message.properties.userId !== this.authenticatedUsername
        && !this.authenticatedUser?.tags?.includes("impersonator")
      ) {
        await this.sendAmqp10InboundOutcome(session, link, transfer.deliveryId, makeAmqp10Rejected("amqp:unauthorized-access", "Message user-id does not match the authenticated user"), transfer.settled);
        return;
      }
      this.requireResourcePermission("write", "exchange", exchange);
      this.requireTopicPermissionsForMessage(exchange, message);
      this.broker.validatePublish(exchange, message);
      this.hasPublished = true;
      await this.setResourceAlarm(this.resourceAlarmReason);
      await this.waitForResourceAlarmClear();
      const result = await this.broker.publish(
        exchange,
        routingKey,
        message,
        undefined,
        this.brokerTraceContext(session.localChannel),
        { deferPersistence: true },
      );
      if (transfer.settled) return;
      await this.publishReplies.send(result.persisted, async (failure, stored) => {
        if (link.closed) return;
        const outcome = (stored ?? result).rejected
          ? makeAmqp10Rejected("amqp:resource-limit-exceeded", "A target queue rejected the message")
          : result.destinations.length === 0
            ? makeAmqp10Outcome("released")
            : makeAmqp10Outcome("accepted");
        await this.sendAmqp10InboundOutcome(
          session,
          link,
          transfer.deliveryId,
          failure === undefined
            ? outcome
            : makeAmqp10Rejected("amqp:internal-error", failure.message.slice(0, 255)),
          false,
        );
      });
    } catch (error) {
      const condition = amqp10ConditionForError(error);
      const description = error instanceof Error ? error.message : String(error);
      await this.sendAmqp10InboundOutcome(
        session,
        link,
        transfer.deliveryId,
        makeAmqp10Rejected(condition, description.slice(0, 255)),
        transfer.settled,
      );
    }
  }

  private async sendAmqp10InboundOutcome(
    session: Amqp10SessionState,
    link: Amqp10LinkState,
    deliveryId: number,
    outcome: Amqp10Value,
    senderSettled: boolean,
  ): Promise<void> {
    if (senderSettled) return;
    const receiverSettled = link.remoteReceiverSettleMode === 0;
    if (!receiverSettled) link.pendingInboundOutcomes.set(deliveryId, outcome);
    await this.sendAmqp10Disposition(session, true, deliveryId, deliveryId, receiverSettled, outcome);
  }

  private async settleAmqp10Link(
    session: Amqp10SessionState,
    fields: readonly Amqp10Value[],
    payload: Uint8Array,
  ): Promise<void> {
    if (payload.byteLength !== 0) {
      await this.endAmqp10Session(session.localChannel, "amqp:illegal-state", "AMQP 1.0 disposition cannot include a message payload");
      return;
    }
    const role = readAmqp10Boolean(fields[0], "disposition role");
    const first = readAmqp10UnsignedInteger(fields[1], "disposition first", "uint");
    const last = readOptionalAmqp10Uint(fields[2], first, "disposition last");
    const settled = readOptionalAmqp10Boolean(fields[3], false, "disposition settled");
    const state = fields[4];
    const count = (last - first) >>> 0;
    if (count > 100_000) {
      await this.endAmqp10Session(session.localChannel, "amqp:invalid-field", "AMQP 1.0 disposition range is too large");
      return;
    }
    for (let offset = 0; offset <= count; offset += 1) {
      const deliveryId = (first + offset) >>> 0;
      if (role) {
        const match = findAmqp10UnsettledDelivery(session, deliveryId);
        if (match === undefined) continue;
        const outcome = amqp10OutcomeName(state);
        await this.applyAmqp10DeliveryOutcome(match.link, deliveryId, match.delivery, outcome, state);
        if (!settled && match.link.remoteReceiverSettleMode === 1) {
          await this.sendAmqp10Disposition(session, false, deliveryId, deliveryId, true, state ?? makeAmqp10Outcome("accepted"));
        }
      } else {
        const match = findAmqp10PendingInboundOutcome(session, deliveryId);
        if (match === undefined) continue;
        match.link.pendingInboundOutcomes.delete(deliveryId);
        await this.sendAmqp10Disposition(session, true, deliveryId, deliveryId, true, match.outcome);
      }
    }
  }

  private async applyAmqp10DeliveryOutcome(
    link: Amqp10LinkState,
    deliveryId: number,
    delivery: Amqp10LinkDelivery,
    outcome: "accepted" | "released" | "rejected" | "modified",
    state: Amqp10Value | undefined,
  ): Promise<void> {
    link.unsettled.delete(deliveryId);
    const queue = this.broker.findDeliveryQueue(delivery.queueName, delivery.message);
    if (queue === undefined) return;
    if (outcome === "accepted") {
      await this.broker.acknowledge([{ queueName: delivery.queueName, message: delivery.message, consumer: delivery.consumer }]);
    } else if (outcome === "rejected") {
      if (queue.queueType === "stream") {
        await this.broker.acknowledge([{ queueName: delivery.queueName, message: delivery.message, consumer: delivery.consumer }]);
      } else {
        await this.broker.deadLetter([{ queueName: delivery.queueName, message: delivery.message }], "rejected", true);
      }
    } else if (outcome === "modified") {
      const modified = readAmqp10ModifiedOutcome(state);
      const message = queue.queueType === "quorum"
        ? applyRabbitMqAmqp10ModifiedAnnotations(delivery.message, modified.annotations.slice(0, 32))
        : delivery.message;
      if (modified.undeliverableHere && queue.queueType !== "stream") {
        await this.broker.deadLetter(
          [{ queueName: delivery.queueName, message }],
          "rejected",
          modified.deliveryFailed,
        );
      } else {
        await this.returnAmqp10Delivery(
          { ...delivery, message },
          modified.deliveryFailed,
          queue.queueType === "quorum",
        );
      }
    } else {
      await this.returnAmqp10Delivery(delivery, false);
    }
    if (this.broker.hasQueue(delivery.queueName)) await this.broker.dispatchQueue(delivery.queueName);
  }

  private async returnAmqp10Delivery(
    delivery: Amqp10LinkDelivery,
    deliveryFailed: boolean,
    persistMessageUpdates = false,
  ): Promise<void> {
    const queue = this.broker.findDeliveryQueue(delivery.queueName, delivery.message);
    if (queue === undefined) return;
    if (queue.queueType === "stream") {
      const offset = delivery.message.streamOffset;
      if (offset !== undefined) {
        const consumer = delivery.consumer;
        consumer.streamNextOffset = consumer.streamNextOffset === undefined || offset < consumer.streamNextOffset
          ? offset
          : consumer.streamNextOffset;
        consumer.streamOutstandingOffsets?.delete(offset);
        const redeliveryOffsets = consumer.streamRedeliveryOffsets ?? new Set<bigint>();
        redeliveryOffsets.add(offset);
        consumer.streamRedeliveryOffsets = redeliveryOffsets;
      }
      await this.broker.dispatchQueue(delivery.queueName);
      return;
    }
    let message = delivery.message;
    let deferredToken: string | undefined;
    if (queue.quorumStateMachine !== undefined) {
      const deferral = readRabbitMqAmqp10Deferral(message);
      const nowMs = BigInt(Date.now());
      if (deferral.deliveryTime !== undefined && deferral.deliveryTime > nowMs) {
        message = {
          ...message,
          quorumReadyAt: deferral.deliveryTime,
          ...(deferral.token === undefined ? {} : { quorumDeferralToken: deferral.token }),
        };
        if (deferral.token === undefined) delete message.quorumDeferralToken;
        deferredToken = deferral.token;
        persistMessageUpdates = true;
      } else if (message.quorumReadyAt !== undefined || message.quorumDeferralToken !== undefined) {
        message = { ...message };
        delete message.quorumReadyAt;
        delete message.quorumDeferralToken;
      }
    }
    await this.broker.requeue(
      delivery.queueName,
      [message],
      deliveryFailed,
      persistMessageUpdates,
      deferredToken,
    );
  }

  private async detachAmqp10Link(
    session: Amqp10SessionState,
    fields: readonly Amqp10Value[],
    payload: Uint8Array,
  ): Promise<void> {
    if (payload.byteLength !== 0) {
      await this.endAmqp10Session(session.localChannel, "amqp:illegal-state", "AMQP 1.0 detach cannot include a message payload");
      return;
    }
    const handle = readAmqp10UnsignedInteger(fields[0], "detach handle", "uint");
    const link = session.links.get(handle);
    if (session.closingHandles.delete(handle) && link === undefined) return;
    await this.publishReplies.drain();
    const closed = readOptionalAmqp10Boolean(fields[1], false, "detach closed");
    if (link !== undefined) await this.closeAmqp10Link(session, link);
    await this.sendAmqp10Detach(session, handle, closed || link !== undefined);
  }

  private async closeAmqp10Link(session: Amqp10SessionState, link: Amqp10LinkState): Promise<void> {
    if (link.closed && link.consumer === undefined && link.unsettled.size === 0 && link.dynamicQueueName === undefined) return;
    link.closed = true;
    if (link.consumer !== undefined) {
      const consumer = link.consumer;
      consumer.cancel();
      if (link.source?.kind === "queue") {
        await this.broker.removeConsumer(link.source.queue, consumer);
      }
      link.consumer = undefined;
    }
    const deliveries = [...link.unsettled.values()];
    link.unsettled.clear();
    for (const delivery of deliveries) await this.returnAmqp10Delivery(delivery, false);
    link.pendingInboundOutcomes.clear();
    link.incomingTransfer = undefined;
    session.links.delete(link.remoteHandle);
    if (link.managementPairName !== undefined && link.managementKind !== undefined) {
      const pair = session.managementLinkPairs.get(link.managementPairName);
      if (pair !== undefined) {
        if (link.managementKind === "request") pair.requestHandle = undefined;
        else pair.responseHandle = undefined;
        pair.pendingResponses.length = 0;
        if (pair.requestHandle === undefined && pair.responseHandle === undefined) {
          session.managementLinkPairs.delete(pair.name);
        } else if (pair.responseHandle === undefined && pair.requestHandle !== undefined) {
          const requestLink = session.links.get(pair.requestHandle);
          if (requestLink !== undefined) requestLink.incomingCredit = 0;
        }
      }
    }
    const dynamicQueueName = link.dynamicQueueName;
    link.dynamicQueueName = undefined;
    if (dynamicQueueName !== undefined) {
      await this.deleteAmqp10DynamicQueue(dynamicQueueName, link);
    }
  }

  private async deleteAmqp10DynamicQueue(queueName: string, creator: Amqp10LinkState): Promise<void> {
    for (const session of this.amqp10Sessions.values()) {
      for (const link of [...session.links.values()]) {
        if (link === creator || !amqp10LinkUsesQueue(link, queueName)) continue;
        await this.closeAmqp10Link(session, link);
        await this.sendAmqp10Detach(
          session,
          link.remoteHandle,
          true,
          "amqp:resource-deleted",
          "AMQP 1.0 dynamic queue was deleted",
        );
      }
    }
    if (this.broker.hasQueue(queueName)) {
      await this.broker.deleteQueue(queueName, this.id, false, false);
    }
  }

  private async closeAmqp10Session(session: Amqp10SessionState): Promise<void> {
    if (session.channelLimitAcquired) {
      session.channelLimitAcquired = false;
      await this.settings.authenticationStore.releaseUserChannel(
        this.id + ":amqp10:" + String(session.localChannel),
      );
    }
    for (const link of [...session.links.values()]) await this.closeAmqp10Link(session, link);
  }

  private async closeAmqp10Sessions(): Promise<void> {
    for (const session of this.amqp10Sessions.values()) await this.closeAmqp10Session(session);
  }

  private async sendAmqp10Detach(
    session: Amqp10SessionState,
    handle: number,
    closed: boolean,
    condition?: string,
    description = "",
  ): Promise<void> {
    if (condition !== undefined) session.closingHandles.add(handle);
    await this.sendAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: session.localChannel,
      payload: encodeAmqp10Performative("detach", [
        { type: "uint", value: handle },
        { type: "boolean", value: closed },
        ...(condition === undefined ? [] : [createAmqp10Error(condition, description)]),
      ]),
    });
  }

  private async sendAmqp10Disposition(
    session: Amqp10SessionState,
    role: boolean,
    first: number,
    last: number,
    settled: boolean,
    state: Amqp10Value,
  ): Promise<void> {
    await this.sendAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: session.localChannel,
      payload: encodeAmqp10Performative("disposition", [
        { type: "boolean", value: role },
        { type: "uint", value: first },
        last === first ? { type: "null" } : { type: "uint", value: last },
        { type: "boolean", value: settled },
        state,
      ]),
    });
  }

  private async sendAmqp10SessionFlow(session: Amqp10SessionState): Promise<void> {
    await this.sendAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: session.localChannel,
      payload: encodeAmqp10Performative("flow", [
        { type: "uint", value: session.nextIncomingId },
        { type: "uint", value: session.incomingWindow },
        { type: "uint", value: session.nextOutgoingId },
        { type: "uint", value: session.outgoingWindow },
      ]),
    });
  }

  private async sendAmqp10Transfer(
    session: Amqp10SessionState,
    link: Amqp10LinkState,
    deliveryId: number,
    message: Buffer,
    settled: boolean,
    deliveryTag = Buffer.from(String(deliveryId)),
  ): Promise<boolean> {
    const frameLimit = this.amqp10FrameMax === 0 ? 0xffff_ffff : this.amqp10FrameMax;
    const chunks: Array<{ prefix: Buffer; body: Buffer }> = [];
    let offset = 0;
    let first = true;
    do {
      const baseFields = first
        ? [
          { type: "uint", value: link.localHandle } as Amqp10Value,
          { type: "uint", value: deliveryId } as Amqp10Value,
          { type: "binary", value: Buffer.from(deliveryTag) } as Amqp10Value,
          { type: "uint", value: 0 } as Amqp10Value,
          { type: "boolean", value: settled } as Amqp10Value,
        ]
        : [
          { type: "uint", value: link.localHandle } as Amqp10Value,
          { type: "null" } as Amqp10Value,
          { type: "null" } as Amqp10Value,
          { type: "null" } as Amqp10Value,
          { type: "null" } as Amqp10Value,
        ];
      const moreFields = [...baseFields, { type: "boolean", value: true } as Amqp10Value];
      const morePrefix = encodeAmqp10Performative("transfer", moreFields);
      const maxBodyBytes = frameLimit - 8 - morePrefix.byteLength;
      if (maxBodyBytes < 0) throw new Amqp10ProtocolError("Negotiated frame size cannot hold an AMQP 1.0 transfer");
      const remaining = message.byteLength - offset;
      const isFinal = remaining <= maxBodyBytes;
      const bodyLength = isFinal ? remaining : maxBodyBytes;
      const fields = isFinal ? [...baseFields, { type: "boolean", value: false } as Amqp10Value] : moreFields;
      const prefix = isFinal ? encodeAmqp10Performative("transfer", fields) : morePrefix;
      chunks.push({ prefix, body: message.subarray(offset, offset + bodyLength) });
      offset += bodyLength;
      first = false;
      if (message.byteLength === 0) break;
    } while (offset < message.byteLength);

    if (chunks.length > session.remoteIncomingWindow) return false;
    for (const chunk of chunks) {
      await this.sendAmqp10Frame({
        type: AMQP10_FRAME_TYPE_AMQP,
        channel: session.localChannel,
        payload: Buffer.concat([chunk.prefix, chunk.body]),
      });
      session.remoteIncomingWindow -= 1;
      session.nextOutgoingId = (session.nextOutgoingId + 1) >>> 0;
    }
    return true;
  }

  private async beginAmqp10Session(
    channel: number,
    fields: readonly Amqp10Value[],
    payload: Uint8Array,
  ): Promise<void> {
    if (payload.byteLength !== 0 || this.amqp10Sessions.has(channel)) {
      await this.endAmqp10Session(channel, "amqp:illegal-state", "Invalid or duplicate AMQP 1.0 session begin");
      return;
    }
    const remoteChannel = fields[0];
    if (remoteChannel !== undefined && remoteChannel.type !== "null") {
      await this.endAmqp10Session(channel, "amqp:illegal-state", "Unexpected AMQP 1.0 session begin response");
      return;
    }
    const remoteNextOutgoingId = readAmqp10UnsignedInteger(fields[1], "begin next-outgoing-id", "uint");
    const remoteIncomingWindow = readAmqp10UnsignedInteger(fields[2], "begin incoming-window", "uint");
    const remoteOutgoingWindow = readAmqp10UnsignedInteger(fields[3], "begin outgoing-window", "uint");
    const remoteHandleMax = fields[4] === undefined || fields[4].type === "null"
      ? 0xffff_ffff
      : readAmqp10UnsignedInteger(fields[4], "begin handle-max", "uint");
    const leaseId = this.id + ":amqp10:" + String(channel);
    if (!await this.settings.authenticationStore.tryAcquireUserChannel(this.authenticatedUsername, leaseId)) {
      const limit = this.settings.authenticationStore.getUserLimits(this.authenticatedUsername)?.["max-channels"];
      await this.endAmqp10Session(
        channel,
        "amqp:resource-limit-exceeded",
        "Number of channels opened for user '" + this.authenticatedUsername
          + "' has reached the maximum allowed user limit of " + String(limit),
      );
      return;
    }
    const session: Amqp10SessionState = {
      localChannel: channel,
      remoteChannel: channel,
      remoteNextOutgoingId,
      remoteHandleMax,
      remoteIncomingWindow,
      remoteOutgoingWindow,
      remoteNextIncomingId: 0,
      nextOutgoingId: 0,
      nextIncomingId: 0,
      nextOutgoingDeliveryId: 0,
      nextIncomingDeliveryId: 0,
      incomingWindow: 2_048,
      outgoingWindow: 2_048,
      links: new Map(),
      closingHandles: new Set(),
      managementLinkPairs: new Map(),
      channelLimitAcquired: true,
    };
    this.amqp10Sessions.set(channel, session);
    await this.sendAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: session.localChannel,
      payload: encodeAmqp10Performative("begin", [
        { type: "ushort", value: session.remoteChannel },
        { type: "uint", value: session.nextOutgoingId },
        { type: "uint", value: session.incomingWindow },
        { type: "uint", value: session.outgoingWindow },
        { type: "uint", value: 0xffff_ffff },
      ]),
    });
  }

  private async endAmqp10Session(channel: number, condition: string, description: string): Promise<void> {
    await this.publishReplies.drain();
    const session = this.amqp10Sessions.get(channel);
    if (session !== undefined) await this.closeAmqp10Session(session);
    this.amqp10Sessions.delete(channel);
    await this.sendAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel,
      payload: encodeAmqp10Performative("end", [createAmqp10Error(condition, description)]),
    });
  }

  private async closeAmqp10Handshake(condition: string, description: string): Promise<void> {
    await this.sendAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 0,
      payload: encodeAmqp10Performative("close", [createAmqp10Error(condition, description)]),
    });
    this.finished = true;
    await this.endSocket();
  }

  private sendAmqp10Frame(frame: Amqp10Frame): Promise<void> {
    const encoded = encodeAmqp10Frame(frame, { maxFrameSize: this.amqp10FrameMax });
    this.lastSentAt = Date.now();
    return this.sendRawBytes(encoded);
  }

  private sendRawBytes(bytes: Buffer): Promise<void> {
    const write = this.writeTail.then(() => writeSocket(this.socket, bytes));
    this.writeTail = write.catch(() => undefined);
    return write;
  }

  private async readHandshakeMethod(expectedName: string): Promise<DecodedAmqpMethod> {
    const frame = await this.input.readFrame();
    if (frame.type !== FrameType.Method || frame.channel !== 0) {
      throw new Error("Expected AMQP method " + expectedName + " on channel 0");
    }
    const method = decodeMethod(frame.payload);
    if (method.name !== expectedName) {
      throw new Error("Expected AMQP method " + expectedName + " and received " + method.name);
    }
    return method;
  }

  private async authenticate(
    username: string,
    password: string,
    mechanism: RabbitMqAuthenticationMechanism,
  ): Promise<RabbitMqAuthenticatedUser | undefined> {
    if (
      username === "guest"
      && !this.settings.allowGuestRemote
      && !this.isUnixDomainSocket
      && !isLoopback(this.socket.remoteAddress)
    ) {
      return undefined;
    }
    const remoteAddress = this.socket.remoteAddress;
    const request: RabbitMqAuthenticationRequest = {
      username,
      secret: password,
      ...(mechanism === "EXTERNAL" ? { mechanism } : {}),
      ...(remoteAddress === undefined ? {} : { remoteAddress }),
    };
    if (this.settings.authenticationProvider !== undefined) {
      return this.settings.authenticationProvider.authenticate(request);
    }
    return this.settings.authenticationStore.authenticate(username, password, mechanism);
  }

  private authenticationMechanisms(): string[] {
    const mechanisms = ["PLAIN", "AMQPLAIN"];
    if (this.settings.anonymousLogin !== false) {
      mechanisms.push("ANONYMOUS");
    }
    if (this.settings.externalAuthentication !== undefined && this.socket instanceof TLSSocket) {
      mechanisms.push("EXTERNAL");
    }
    return mechanisms;
  }

  private externalUsernameFromCertificate(): string | undefined {
    const externalAuthentication = this.settings.externalAuthentication;
    if (externalAuthentication === undefined || !(this.socket instanceof TLSSocket) || !this.socket.authorized) {
      return undefined;
    }
    const peerCertificate = this.socket.getPeerCertificate(true);
    if (!Buffer.isBuffer(peerCertificate.raw) || peerCertificate.raw.byteLength === 0) {
      return undefined;
    }
    let certificate: X509Certificate;
    try {
      certificate = new X509Certificate(peerCertificate.raw);
    } catch {
      return undefined;
    }
    switch (externalAuthentication.usernameFrom) {
      case "distinguishedName": {
        const subject = certificate.subject
          .split("\n")
          .reverse()
          .join(",");
        return subject.length === 0 ? undefined : subject;
      }
      case "commonName": {
        const commonName = certificate.toLegacyObject().subject.CN;
        if (Array.isArray(commonName)) {
          const joined = commonName.join(",");
          return joined.length === 0 ? undefined : joined;
        }
        return typeof commonName === "string" && commonName.length > 0 ? commonName : undefined;
      }
      case "subjectAltName":
        return readCertificateSubjectAltName(
          certificate.subjectAltName,
          externalAuthentication.subjectAltNameType ?? "dns",
          externalAuthentication.subjectAltNameIndex ?? 0,
        );
    }
  }

  private compileUserPermissionState(user: RabbitMqAuthenticatedUser): CompiledUserPermissionState {
    if (typeof user.username !== "string" || user.username.length === 0) {
      throw new TypeError("Authentication provider returned an invalid username");
    }
    if (
      user.tags !== undefined
      && (!Array.isArray(user.tags) || user.tags.some((tag) => typeof tag !== "string"))
    ) {
      throw new TypeError("Authentication provider returned invalid user tags");
    }
    if (user.expiresAt !== undefined && !Number.isFinite(user.expiresAt)) {
      throw new TypeError("Authentication provider returned an invalid credential expiry");
    }
    return {
      permissions: user.permissions === undefined
        ? undefined
        : compileRabbitMqPermissions({ [user.username]: user.permissions }),
      topicPermissions: user.topicPermissions === undefined
        ? undefined
        : compileRabbitMqTopicPermissions({ [user.username]: user.topicPermissions }),
    };
  }

  private setAuthenticatedUser(
    user: RabbitMqAuthenticatedUser,
    permissions = this.compileUserPermissionState(user),
  ): void {
    this.authenticatedUser = user;
    this.authenticatedUsername = user.username;
    this.authenticatedPermissions = permissions.permissions;
    this.authenticatedTopicPermissions = permissions.topicPermissions;
  }

  private hasVirtualHostAccess(
    virtualHost: string,
    username = this.authenticatedUsername,
    authenticatedPermissions = this.authenticatedPermissions,
  ): boolean {
    if (
      this.settings.authenticationStore.permissions !== undefined
      && this.settings.authenticationStore.permissions.get(username)?.has(virtualHost) !== true
    ) {
      return false;
    }
    return authenticatedPermissions === undefined
      || authenticatedPermissions.get(username)?.has(virtualHost) === true;
  }

  private async handleFrame(frame: AmqpFrame): Promise<void> {
    if (frame.type === FrameType.Heartbeat) {
      return;
    }
    if (this.closingConnection) {
      if (frame.channel === 0 && frame.type === FrameType.Method) {
        await this.handleConnectionFrame(frame);
      }
      return;
    }
    if (frame.channel === 0) {
      await this.handleConnectionFrame(frame);
      return;
    }
    const method = frame.type === FrameType.Method ? decodeMethod(frame.payload) : undefined;
    if (this.closingChannels.has(frame.channel)) {
      if (method?.name === "channel.close-ok") {
        this.closingChannels.delete(frame.channel);
      }
      return;
    }
    if (method?.name === "channel.open" && !this.channels.has(frame.channel)) {
      await this.openChannel(frame.channel);
      return;
    }
    const channel = this.channels.get(frame.channel);
    if (channel === undefined) {
      await this.sendMethod(0, "connection.close", {
        "reply-code": 504,
        "reply-text": "CHANNEL_ERROR - frame received on a closed channel",
        "class-id": 0,
        "method-id": 0,
      });
      this.finished = true;
      await this.endSocket();
      return;
    }
    if (channel.closing) {
      return;
    }

    try {
      if (frame.type === FrameType.Method) {
        if (channel.pendingPublish !== undefined) {
          throw new ChannelFault("UNEXPECTED_FRAME - content was incomplete", 505);
        }
        if (method?.name === "channel.open") {
          throw new ChannelFault("CHANNEL_ERROR - channel is already open", 504);
        }
        await this.handleChannelMethod(channel, method!);
      } else {
        await this.handleContentFrame(channel, frame);
      }
    } catch (error) {
      const code = error instanceof BrokerOperationError || error instanceof ChannelFault
        ? error.replyCode
        : 540;
      const message = error instanceof Error ? error.message : "INTERNAL_ERROR";
      const methodName = frame.type === FrameType.Method
        ? safeDecodeMethodName(frame.payload)
        : "basic.publish";
      await this.closeChannel(channel, code, message, methodName);
    }
  }

  /** After a clean close the client can rely on everything it did before, also if the broker crashes. */
  private async finishBeforeClose(): Promise<void> {
    await this.publishReplies.drain();
    // The broker reports a failed disk itself, and that is no reason to keep the client waiting.
    await this.broker.waitForPersistence().catch(() => undefined);
  }

  private async handleConnectionFrame(frame: AmqpFrame): Promise<void> {
    if (frame.type !== FrameType.Method) {
      await this.sendMethod(0, "connection.close", {
        "reply-code": 504,
        "reply-text": "CHANNEL_ERROR - non-method frame received on channel 0",
        "class-id": 0,
        "method-id": 0,
      });
      this.finished = true;
      await this.endSocket();
      return;
    }
    const method = decodeMethod(frame.payload);
    if (method.name === "connection.close-ok" && this.closingConnection) {
      this.clearConnectionCloseTimer();
      this.finished = true;
      await this.endSocket();
      return;
    }
    if (this.closingConnection) {
      if (method.name === "connection.close") {
        this.clearConnectionCloseTimer();
        this.finished = true;
        await this.cleanup();
        await this.sendMethod(0, "connection.close-ok");
        await this.endSocket();
      }
      return;
    }
    if (method.name === "connection.close") {
      await this.publishReplies.drain();
      this.finished = true;
      await this.cleanup();
      await this.finishBeforeClose();
      await this.sendMethod(0, "connection.close-ok");
      await this.endSocket();
      return;
    }
    if (method.name === "connection.update-secret") {
      await this.updateConnectionSecret(method.args);
      return;
    }
    await this.initiateConnectionClose(
      504,
      "CHANNEL_ERROR - unexpected method in connection state running",
      method.classId,
      method.methodId,
    );
  }

  private async updateConnectionSecret(
    args: Readonly<Record<string, AmqpMethodArgumentValue>>,
  ): Promise<void> {
    const currentUser = this.authenticatedUser;
    if (currentUser === undefined) {
      await this.refuseSecretUpdate();
      return;
    }
    if (currentUser.expiresAt !== undefined && currentUser.expiresAt <= Date.now()) {
      await this.refuseSecretUpdate();
      return;
    }
    const newSecret = asBytes(args["new-secret"]);
    const reason = asString(args.reason);
    const remoteAddress = this.socket.remoteAddress;
    let updatedUser: RabbitMqAuthenticatedUser | undefined;
    try {
      if (this.settings.authenticationProvider?.updateSecret !== undefined) {
        updatedUser = await this.settings.authenticationProvider.updateSecret(
          currentUser,
          newSecret,
          reason,
          {
            username: currentUser.username,
            ...(this.authenticatedMechanism === "EXTERNAL"
              ? { mechanism: this.authenticatedMechanism }
              : {}),
            ...(remoteAddress === undefined ? {} : { remoteAddress }),
          },
        );
      } else if (currentUser.expiresAt === undefined) {
        updatedUser = currentUser;
      }
    } catch {
      this.reportAuthenticationProviderError("Authentication provider failed to update a connection secret");
    }
    if (updatedUser === undefined || updatedUser.username !== currentUser.username) {
      await this.refuseSecretUpdate();
      return;
    }

    let permissionState: CompiledUserPermissionState;
    try {
      permissionState = this.compileUserPermissionState(updatedUser);
    } catch {
      this.reportAuthenticationProviderError("Authentication provider returned invalid refreshed user state");
      await this.refuseSecretUpdate();
      return;
    }
    if (updatedUser.expiresAt !== undefined && updatedUser.expiresAt <= Date.now()) {
      await this.refuseSecretUpdate();
      return;
    }
    if (!this.hasVirtualHostAccess(this.virtualHost, updatedUser.username, permissionState.permissions)) {
      await this.refuseSecretUpdate();
      return;
    }

    this.setAuthenticatedUser(updatedUser, permissionState);
    this.scheduleCredentialExpiry(updatedUser);
    await this.reauthorizeConsumers();
    await this.sendMethod(0, "connection.update-secret-ok");
  }

  private async updateAmqp10Credential(credential: Buffer): Promise<boolean> {
    const currentUser = this.authenticatedUser;
    const updateSecret = this.settings.authenticationProvider?.updateSecret;
    if (currentUser === undefined || updateSecret === undefined) return false;
    if (currentUser.expiresAt !== undefined && currentUser.expiresAt <= Date.now()) return false;
    let updatedUser: RabbitMqAuthenticatedUser | undefined;
    try {
      updatedUser = await updateSecret.call(
        this.settings.authenticationProvider,
        currentUser,
        credential,
        "AMQP management token renewal",
        {
          username: currentUser.username,
          ...(this.authenticatedMechanism === "EXTERNAL"
            ? { mechanism: this.authenticatedMechanism }
            : {}),
          ...(this.socket.remoteAddress === undefined ? {} : { remoteAddress: this.socket.remoteAddress }),
        },
      );
    } catch {
      this.reportAuthenticationProviderError("Authentication provider failed to update an AMQP credential");
      return false;
    }
    if (updatedUser === undefined || updatedUser.username !== currentUser.username) return false;
    let permissionState: CompiledUserPermissionState;
    try {
      permissionState = this.compileUserPermissionState(updatedUser);
    } catch {
      this.reportAuthenticationProviderError("Authentication provider returned invalid refreshed user state");
      return false;
    }
    if (updatedUser.expiresAt !== undefined && updatedUser.expiresAt <= Date.now()) return false;
    if (!this.hasVirtualHostAccess(this.virtualHost, updatedUser.username, permissionState.permissions)) return false;
    this.setAuthenticatedUser(updatedUser, permissionState);
    this.scheduleCredentialExpiry(updatedUser);
    await this.reauthorizeConsumers();
    return true;
  }

  private async refuseSecretUpdate(): Promise<void> {
    await this.initiateConnectionClose(
      530,
      "NOT_ALLOWED - New secret was refused",
      10,
      70,
    );
  }

  private async initiateConnectionClose(
    replyCode: number,
    replyText: string,
    classId: number,
    methodId: number,
    amqp10Condition?: string,
  ): Promise<void> {
    if (this.closingConnection || this.finished) {
      return;
    }
    this.closingConnection = true;
    await this.publishReplies.drain();
    if (this.protocol === "amqp10") {
      const condition = amqp10Condition ?? (replyCode === 320 || replyCode === 530
        ? "amqp:unauthorized-access"
        : "amqp:internal-error");
      await this.sendAmqp10Frame({
        type: AMQP10_FRAME_TYPE_AMQP,
        channel: 0,
        payload: encodeAmqp10Performative("close", [
          createAmqp10Error(condition, replyText.slice(0, 255)),
        ]),
      });
    } else {
      await this.sendMethod(0, "connection.close", {
        "reply-code": replyCode,
        "reply-text": replyText.slice(0, 255),
        "class-id": classId,
        "method-id": methodId,
      });
    }
    this.connectionCloseTimer = setTimeout(() => {
      this.finished = true;
      this.socket.destroy();
    }, 5000);
    this.connectionCloseTimer.unref();
  }

  private scheduleCredentialExpiry(user: RabbitMqAuthenticatedUser | undefined): void {
    this.clearCredentialExpiry();
    if (user?.expiresAt === undefined) {
      return;
    }
    const scheduleNextCheck = (): void => {
      if (this.finished || this.socket.destroyed || this.authenticatedUser !== user) {
        return;
      }
      const remainingMs = user.expiresAt! - Date.now();
      if (remainingMs <= 0) {
        void this.initiateConnectionClose(320, "CONNECTION_FORCED - credential expired", 0, 0);
        return;
      }
      const delayMs = Math.min(remainingMs, 2_147_483_647);
      this.credentialExpiryTimer = setTimeout(() => {
        this.credentialExpiryTimer = undefined;
        scheduleNextCheck();
      }, delayMs);
      this.credentialExpiryTimer.unref();
    };
    scheduleNextCheck();
  }

  private clearCredentialExpiry(): void {
    if (this.credentialExpiryTimer !== undefined) {
      clearTimeout(this.credentialExpiryTimer);
      this.credentialExpiryTimer = undefined;
    }
  }

  private clearConnectionCloseTimer(): void {
    if (this.connectionCloseTimer !== undefined) {
      clearTimeout(this.connectionCloseTimer);
      this.connectionCloseTimer = undefined;
    }
  }

  private reportAuthenticationProviderError(message: string): void {
    try {
      this.settings.onError(new Error(message));
    } catch {
      return;
    }
  }

  private async reauthorizeConsumers(): Promise<void> {
    for (const channel of this.channels.values()) {
      for (const consumer of [...channel.consumers.values()]) {
        if (!this.hasResourcePermission("read", "queue", consumer.queueName)) {
          consumer.cancel();
          await this.broker.removeConsumer(consumer.queueName, consumer);
          await waitForConsumerIdle(consumer);
        }
      }
    }
  }

  private async openChannel(channelId: number): Promise<void> {
    if (this.negotiatedChannelMax !== 0 && channelId > this.negotiatedChannelMax) {
      await this.sendMethod(0, "connection.close", {
        "reply-code": 504,
        "reply-text": "CHANNEL_ERROR - channel number exceeds channel-max",
        "class-id": 20,
        "method-id": 10,
      });
      this.finished = true;
      await this.endSocket();
      return;
    }
    const leaseId = this.id + ":amqp091:" + String(channelId);
    if (!await this.settings.authenticationStore.tryAcquireUserChannel(this.authenticatedUsername, leaseId)) {
      const limit = this.settings.authenticationStore.getUserLimits(this.authenticatedUsername)?.["max-channels"];
      await this.sendMethod(0, "connection.close", {
        "reply-code": 530,
        "reply-text": "NOT_ALLOWED - number of channels opened for user '" + this.authenticatedUsername
          + "' has reached the maximum allowed user limit of " + String(limit),
        "class-id": 0,
        "method-id": 0,
      });
      this.finished = true;
      await this.endSocket();
      return;
    }
    const channel: ChannelState = {
      id: channelId,
      consumers: new Map(),
      directReplyToRoute: undefined,
      unacked: new Map(),
      mostRecentlyDeclaredQueue: "",
      nextDeliveryTag: 1n,
      nextConfirmTag: 1n,
      confirmMode: false,
      transacted: false,
      transactionOperations: [],
      transactionalDeliveryTags: new Set(),
      transactionPublishCount: 0,
      prefetchCount: 0,
      globalPrefetchCount: 0,
      globalQosActive: false,
      outstandingCount: 0,
      pendingPublish: undefined,
      closing: false,
      closed: false,
    };
    this.channels.set(channelId, channel);
    await this.sendMethod(channelId, "channel.open-ok", { "reserved-1": Buffer.alloc(0) });
  }

  private async handleChannelMethod(channel: ChannelState, method: DecodedAmqpMethod): Promise<void> {
    const args = method.args;
    switch (method.name) {
      case "access.request":
        await this.sendMethod(channel.id, "access.request-ok", { ticket: 1 });
        return;
      case "channel.open":
        throw new ChannelFault("CHANNEL_ERROR - channel is already open", 504);
      case "channel.close":
        await this.finishBeforeClose();
        channel.closing = true;
        await this.sendMethod(channel.id, "channel.close-ok");
        await this.closeChannelState(channel);
        return;
      case "channel.flow":
        if (!asBoolean(args.active)) {
          throw new ChannelFault("NOT_IMPLEMENTED - channel.flow with active=false", 540);
        }
        await this.sendMethod(channel.id, "channel.flow-ok", { active: true });
        return;
      case "exchange.declare": {
        const exchange = asString(args.exchange);
        const exchangeType = asString(args.type);
        const passive = asBoolean(args.passive);
        const exchangeArguments = asTable(args.arguments);
        if (passive) {
          this.requireAnyResourcePermission("exchange", exchange);
        } else {
          this.requireResourcePermission("configure", "exchange", exchange);
          const alternateExchange = readTableLongString(exchangeArguments, "alternate-exchange");
          if (alternateExchange !== undefined) {
            this.requireResourcePermission("write", "exchange", alternateExchange);
            this.requireResourcePermission("read", "exchange", exchange);
          }
        }
        await this.broker.declareExchange(exchange, {
          type: exchangeType,
          durable: asBoolean(args.durable),
          autoDelete: asBoolean(args["auto-delete"]),
          internal: asBoolean(args.internal),
          arguments: exchangeArguments,
        }, passive);
        if (!asBoolean(args["no-wait"])) {
          await this.sendMethod(channel.id, "exchange.declare-ok");
        }
        return;
      }
      case "exchange.delete": {
        const exchange = asString(args.exchange);
        this.requireResourcePermission("configure", "exchange", exchange);
        await this.broker.deleteExchange(exchange, asBoolean(args["if-unused"]));
        if (!asBoolean(args["no-wait"])) {
          await this.sendMethod(channel.id, "exchange.delete-ok");
        }
        return;
      }
      case "exchange.bind": {
        const destination = asString(args.destination);
        const source = asString(args.source);
        const routingKey = asString(args["routing-key"]);
        this.requireResourcePermission("write", "exchange", destination);
        this.requireResourcePermission("read", "exchange", source);
        this.requireTopicPermission("read", source, routingKey);
        await this.broker.bindExchange(
          destination,
          source,
          routingKey,
          asTable(args.arguments),
        );
        if (!asBoolean(args["no-wait"])) {
          await this.sendMethod(channel.id, "exchange.bind-ok");
        }
        return;
      }
      case "exchange.unbind": {
        const source = asString(args.source);
        const routingKey = asString(args["routing-key"]);
        this.requireResourcePermission("write", "exchange", asString(args.destination));
        this.requireResourcePermission("read", "exchange", source);
        this.requireTopicPermission("read", source, routingKey);
        await this.broker.unbindExchange(
          asString(args.destination),
          source,
          routingKey,
          asTable(args.arguments),
        );
        if (!asBoolean(args["no-wait"])) {
          await this.sendMethod(channel.id, "exchange.unbind-ok");
        }
        return;
      }
      case "queue.declare": {
        const requestedQueueName = asString(args.queue);
        const passive = asBoolean(args.passive);
        const declaredQueueArguments = asTable(args.arguments);
        const queueArguments = passive
          ? declaredQueueArguments
          : removeFirstTableEntry(declaredQueueArguments, "x-name-prefix");
        const requestedQueueOptions = {
          durable: asBoolean(args.durable),
          exclusive: asBoolean(args.exclusive),
          autoDelete: asBoolean(args["auto-delete"]),
          arguments: queueArguments,
        };
        const queueOptions = passive
          ? requestedQueueOptions
          : this.broker.prepareQueueDeclarationOptions(requestedQueueOptions);
        const queueType = readTableLongString(queueOptions.arguments, "x-queue-type")
          ?? this.broker.defaultQueueType;
        if (requestedQueueName.length === 0 && !passive && queueType !== "classic") {
          throw new ChannelFault(
            "PRECONDITION_FAILED - Cannot declare a server-named queue for type " + queueType,
            406,
          );
        }
        const generatedQueueName = requestedQueueName.length === 0 && !passive
          ? createServerNamedQueueName(readServerNamedQueuePrefix(declaredQueueArguments))
          : undefined;
        const permissionQueueName = generatedQueueName ?? requestedQueueName;
        const deadLetterExchange = readTableLongString(queueOptions.arguments, "x-dead-letter-exchange");
        const deadLetterRoutingKey = readTableLongString(queueOptions.arguments, "x-dead-letter-routing-key");
        if (passive) {
          if (requestedQueueName.length > 0) {
            this.requireAnyResourcePermission("queue", requestedQueueName);
          }
        } else {
          this.requireResourcePermission("configure", "queue", permissionQueueName);
          if (deadLetterExchange !== undefined) {
            this.requireResourcePermission("write", "exchange", deadLetterExchange);
            this.requireResourcePermission("read", "queue", permissionQueueName);
          }
        }
        if (isDirectReplyToQueueName(requestedQueueName)) {
          channel.mostRecentlyDeclaredQueue = requestedQueueName;
          const stats = requestedQueueName === DIRECT_REPLY_TO_QUEUE
            ? {
              messageCount: 0,
              consumerCount: channel.directReplyToRoute === undefined ? 0 : 1,
            }
            : this.broker.directReplyToQueueStats(requestedQueueName);
          if (!asBoolean(args["no-wait"])) {
            await this.sendMethod(channel.id, "queue.declare-ok", {
              queue: requestedQueueName,
              "message-count": stats.messageCount,
              "consumer-count": stats.consumerCount,
            });
          }
          return;
        }
        const queue = await this.broker.declareQueue(
          requestedQueueName,
          queueOptions,
          this.id,
          passive,
          generatedQueueName,
          !passive && deadLetterExchange !== undefined
            ? () => this.requireDeadLetterTopicPermission(deadLetterExchange, deadLetterRoutingKey)
            : undefined,
        );
        channel.mostRecentlyDeclaredQueue = queue.name;
        if (!asBoolean(args["no-wait"])) {
          const stats = await this.broker.queueStats(queue.name, this.id);
          await this.sendMethod(channel.id, "queue.declare-ok", {
            queue: queue.name,
            "message-count": stats.messageCount,
            "consumer-count": stats.consumerCount,
          });
        }
        return;
      }
      case "queue.bind": {
        const requestedQueueName = asString(args.queue);
        const queueName = this.resolveQueueName(channel, requestedQueueName);
        const requestedRoutingKey = asString(args["routing-key"]);
        const routingKey = requestedQueueName.length === 0 && requestedRoutingKey.length === 0
          ? queueName
          : requestedRoutingKey;
        this.requireResourcePermission("write", "queue", queueName);
        const exchangeName = asString(args.exchange);
        this.requireResourcePermission("read", "exchange", exchangeName);
        this.requireTopicPermission("read", exchangeName, routingKey);
        await this.broker.bindQueue(
          queueName,
          exchangeName,
          routingKey,
          asTable(args.arguments),
          this.id,
        );
        if (!asBoolean(args["no-wait"])) {
          await this.sendMethod(channel.id, "queue.bind-ok");
        }
        return;
      }
      case "queue.unbind": {
        const requestedQueueName = asString(args.queue);
        const queueName = this.resolveQueueName(channel, requestedQueueName);
        const requestedRoutingKey = asString(args["routing-key"]);
        const routingKey = requestedQueueName.length === 0 && requestedRoutingKey.length === 0
          ? queueName
          : requestedRoutingKey;
        this.requireResourcePermission("write", "queue", queueName);
        const exchangeName = asString(args.exchange);
        this.requireResourcePermission("read", "exchange", exchangeName);
        this.requireTopicPermission("read", exchangeName, routingKey);
        await this.broker.unbindQueue(
          queueName,
          exchangeName,
          routingKey,
          asTable(args.arguments),
          this.id,
        );
        await this.sendMethod(channel.id, "queue.unbind-ok");
        return;
      }
      case "queue.purge": {
        const queueName = this.resolveQueueName(channel, asString(args.queue));
        this.requireResourcePermission("read", "queue", queueName);
        const messageCount = await this.broker.purgeQueue(queueName, this.id);
        if (!asBoolean(args["no-wait"])) {
          await this.sendMethod(channel.id, "queue.purge-ok", { "message-count": messageCount });
        }
        return;
      }
      case "queue.delete": {
        const queueName = this.resolveQueueName(channel, asString(args.queue));
        this.requireResourcePermission("configure", "queue", queueName);
        const messageCount = await this.broker.deleteQueue(
          queueName,
          this.id,
          asBoolean(args["if-unused"]),
          asBoolean(args["if-empty"]),
        );
        if (!asBoolean(args["no-wait"])) {
          await this.sendMethod(channel.id, "queue.delete-ok", { "message-count": messageCount });
        }
        return;
      }
      case "basic.qos": {
        const prefetchCount = asNumber(args["prefetch-count"]);
        const global = asBoolean(args.global);
        let dispatchConsumers = false;
        if (global && !this.settings.allowGlobalQos) {
          throw new ChannelFault("PRECONDITION_FAILED - global QoS is disabled", 406);
        }
        if (global) {
          const consumerQueues = [...channel.consumers.values()]
            .filter((consumer) => consumer.directReplyToRoute === undefined)
            .map((consumer) => this.broker.getQueue(consumer.queueName, this.id));
          if (consumerQueues.some((queue) => queue.queueType === "stream")) {
            throw new ChannelFault("NOT_IMPLEMENTED - stream queues do not support global QoS", 540);
          }
          if (consumerQueues.some((queue) => queue.queueType === "quorum")) {
            throw new ChannelFault("PRECONDITION_FAILED - global QoS is unsupported for quorum queues", 406);
          }
          channel.globalPrefetchCount = prefetchCount;
          channel.globalQosActive = true;
          dispatchConsumers = true;
        } else {
          channel.prefetchCount = prefetchCount;
        }
        await this.sendMethod(channel.id, "basic.qos-ok");
        if (dispatchConsumers) {
          await this.dispatchChannelConsumerQueues(channel);
        }
        return;
      }
      case "basic.consume":
        await this.consume(channel, args);
        return;
      case "basic.cancel":
        await this.cancelConsumer(channel, asString(args["consumer-tag"]), asBoolean(args["no-wait"]));
        return;
      case "basic.cancel-ok":
        return;
      case "basic.publish":
        if (asBoolean(args.immediate)) {
          throw new ChannelFault("NOT_IMPLEMENTED - immediate delivery is unavailable", 540);
        }
        this.requireResourcePermission("write", "exchange", asString(args.exchange));
        if (channel.transacted && channel.transactionPublishCount >= MAX_CHANNEL_TRANSACTION_PUBLISHES) {
          throw new ChannelFault(
            "PRECONDITION_FAILED - transaction has reached the maximum of "
              + String(MAX_CHANNEL_TRANSACTION_PUBLISHES)
              + " uncommitted publishes",
            406,
          );
        }
        this.hasPublished = true;
        await this.setResourceAlarm(this.resourceAlarmReason);
        await this.waitForResourceAlarmClear();
        channel.pendingPublish = {
          exchange: asString(args.exchange),
          routingKey: asString(args["routing-key"]),
          mandatory: asBoolean(args.mandatory),
          immediate: asBoolean(args.immediate),
          confirmTag: channel.confirmMode ? channel.nextConfirmTag++ : 0n,
          header: undefined,
          chunks: [],
          receivedBytes: 0n,
        };
        return;
      case "basic.get":
        await this.getMessage(channel, args);
        return;
      case "basic.ack":
        await this.acknowledge(channel, asBigInt(args["delivery-tag"]), asBoolean(args.multiple));
        return;
      case "basic.reject":
        await this.reject(channel, asBigInt(args["delivery-tag"]), asBoolean(args.requeue), false, true);
        return;
      case "basic.nack":
        await this.reject(
          channel,
          asBigInt(args["delivery-tag"]),
          asBoolean(args.requeue),
          asBoolean(args.multiple),
          false,
        );
        return;
      case "basic.recover":
      case "basic.recover-async":
        if (!asBoolean(args.requeue)) {
          throw new ChannelFault("NOT_IMPLEMENTED - basic.recover with requeue=false", 540);
        }
        await this.recover(channel);
        if (method.name === "basic.recover") {
          await this.sendMethod(channel.id, "basic.recover-ok");
        }
        return;
      case "basic.credit":
      case "basic.credit-ok":
      case "basic.credit-drained":
        throw new ChannelFault("COMMAND_INVALID - unimplemented method", 503);
      case "confirm.select":
        if (channel.transacted) {
          throw new ChannelFault("PRECONDITION_FAILED - publisher confirms cannot be selected on a transactional channel", 406);
        }
        channel.confirmMode = true;
        if (!asBoolean(args.nowait)) {
          await this.sendMethod(channel.id, "confirm.select-ok");
        }
        return;
      case "tx.select":
        if (channel.confirmMode) {
          throw new ChannelFault("PRECONDITION_FAILED - transactions cannot be selected on a confirm channel", 406);
        }
        channel.transacted = true;
        await this.sendMethod(channel.id, "tx.select-ok");
        return;
      case "tx.commit":
        await this.commitTransaction(channel);
        return;
      case "tx.rollback":
        if (!channel.transacted) {
          throw new ChannelFault("PRECONDITION_FAILED - channel is not transactional", 406);
        }
        channel.transactionOperations.length = 0;
        channel.transactionalDeliveryTags.clear();
        channel.transactionPublishCount = 0;
        await this.sendMethod(channel.id, "tx.rollback-ok");
        return;
      default:
        throw new ChannelFault("NOT_IMPLEMENTED - " + method.name, 540);
    }
  }

  private async handleContentFrame(channel: ChannelState, frame: AmqpFrame): Promise<void> {
    const pending = channel.pendingPublish;
    if (pending === undefined) {
      throw new ChannelFault("UNEXPECTED_FRAME - content frame without basic.publish", 505);
    }
    if (frame.type === FrameType.Header) {
      if (pending.header !== undefined) {
        throw new ChannelFault("UNEXPECTED_FRAME - duplicate content header", 505);
      }
      const header = decodeContentHeader(frame.payload);
      if (header.bodySize > BigInt(this.settings.maxMessageSize)) {
        throw new ChannelFault(
          "PRECONDITION_FAILED - message size " + header.bodySize.toString()
            + " is larger than configured max size " + String(this.settings.maxMessageSize),
          406,
        );
      }
      pending.header = header;
      if (header.bodySize === 0n) {
        await this.finishPublish(channel, pending);
      }
      return;
    }
    if (frame.type !== FrameType.Body || pending.header === undefined) {
      throw new ChannelFault("UNEXPECTED_FRAME - expected content header or body", 505);
    }
    pending.receivedBytes += BigInt(frame.payload.byteLength);
    if (pending.receivedBytes > pending.header.bodySize) {
      throw new ChannelFault("CONTENT_TOO_LARGE - body frames exceed the declared body size", 311);
    }
    pending.chunks.push(Buffer.from(frame.payload));
    if (pending.receivedBytes === pending.header.bodySize) {
      await this.finishPublish(channel, pending);
    }
  }

  private async finishPublish(channel: ChannelState, pending: PendingPublish): Promise<void> {
    if (channel.pendingPublish !== pending || pending.header === undefined) {
      return;
    }
    channel.pendingPublish = undefined;
    const directReplyToRoute = pending.header.properties.replyTo === DIRECT_REPLY_TO_QUEUE
      ? channel.directReplyToRoute
      : undefined;
    if (pending.header.properties.replyTo === DIRECT_REPLY_TO_QUEUE && directReplyToRoute === undefined) {
      throw new ChannelFault("PRECONDITION_FAILED - Direct Reply-To consumer is not active on this channel", 406);
    }
    const message: BrokerMessage = {
      id: randomUUID(),
      body: Buffer.concat(pending.chunks, Number(pending.header.bodySize)),
      properties: directReplyToRoute === undefined
        ? pending.header.properties
        : { ...pending.header.properties, replyTo: directReplyToRoute },
      exchange: pending.exchange,
      routingKey: pending.routingKey,
      redelivered: false,
      deliveryAttempted: false,
    };
    this.requireResourcePermission("write", "exchange", pending.exchange);
    if (
      message.properties.userId !== undefined
      && message.properties.userId !== this.authenticatedUsername
      && !this.authenticatedUser?.tags?.includes("impersonator")
    ) {
      throw new ChannelFault(
        "PRECONDITION_FAILED - user_id property set to '"
          + message.properties.userId
          + "' but authenticated user was '"
          + this.authenticatedUsername
          + "'",
        406,
      );
    }
    this.requireTopicPermissionsForMessage(pending.exchange, message);
    if (channel.transacted) {
      this.broker.validatePublish(pending.exchange, message);
      channel.transactionOperations.push({ type: "publish", pending, message });
      channel.transactionPublishCount += 1;
      return;
    }
    await this.routePublish(channel, pending, message);
  }

  private async routePublish(
    channel: ChannelState,
    pending: PendingPublish,
    message: BrokerMessage,
    sendPublisherConfirm = true,
  ): Promise<BrokerPublishResult> {
    const result = await this.broker.publish(
      pending.exchange,
      pending.routingKey,
      message,
      undefined,
      this.brokerTraceContext(channel.id),
      { deferPersistence: true },
    );
    if (pending.mandatory && result.destinations.length === 0) {
      await this.sendContent(channel.id, message, "basic.return", {
        "reply-code": 312,
        "reply-text": "NO_ROUTE",
        exchange: pending.exchange,
        "routing-key": pending.routingKey,
      });
    }
    if (sendPublisherConfirm && channel.confirmMode) {
      await this.publishReplies.send(result.persisted, async (failure, stored) => {
        if (channel.closing || channel.closed) return;
        const rejected = (stored ?? result).rejected || failure !== undefined;
        await this.sendMethod(
          channel.id,
          rejected ? "basic.nack" : "basic.ack",
          {
            "delivery-tag": pending.confirmTag,
            multiple: false,
            ...(rejected ? { requeue: false } : {}),
          },
        );
      });
    }
    return result;
  }

  private async commitTransaction(channel: ChannelState): Promise<void> {
    if (!channel.transacted) {
      throw new ChannelFault("PRECONDITION_FAILED - channel is not transactional", 406);
    }
    // A timed-out consumer can leave its channel open. Check all staged tags
    // before publishing, then keep the timers from reclaiming them during commit.
    for (const tag of channel.transactionalDeliveryTags) {
      const delivery = channel.unacked.get(tag);
      if (delivery === undefined || delivery.timingOut) {
        throw new ChannelFault("PRECONDITION_FAILED - delivery acknowledgement timed out", 406);
      }
    }
    this.markDeliveriesSettling(channel, channel.transactionalDeliveryTags);
    const publications: BrokerPublishResult[] = [];
    for (const operation of channel.transactionOperations) {
      if (operation.type === "publish") {
        publications.push(await this.routePublish(channel, operation.pending, operation.message, false));
      }
    }
    for (const operation of channel.transactionOperations) {
      if (operation.type === "ack") {
        await this.applyAcknowledgement(channel, operation.deliveryTags, true);
      } else if (operation.type === "reject") {
        await this.applyRejection(
          channel,
          operation.deliveryTags,
          operation.requeue,
          operation.deliveryFailed,
        );
      }
    }
    channel.transactionOperations.length = 0;
    channel.transactionalDeliveryTags.clear();
    channel.transactionPublishCount = 0;
    const outcomes = await Promise.allSettled([
      ...publications.map((publication) => publication.persisted ?? publication),
      this.broker.waitForPersistence(),
    ]);
    if (outcomes.some((outcome) => outcome.status === "rejected" || outcome.value?.rejected === true)) {
      throw new ChannelFault("PRECONDITION_FAILED - partial tx completion", 406);
    }
    await this.sendMethod(channel.id, "tx.commit-ok");
  }

  private async consume(
    channel: ChannelState,
    args: Readonly<Record<string, AmqpMethodArgumentValue>>,
  ): Promise<void> {
    const queueName = this.resolveQueueName(channel, asString(args.queue));
    this.requireResourcePermission("read", "queue", queueName);
    const queue = isDirectReplyToQueueName(queueName)
      ? undefined
      : this.broker.getQueue(queueName, this.id);
    if (
      channel.globalQosActive
      && queue?.queueType === "stream"
    ) {
      throw new ChannelFault("NOT_IMPLEMENTED - stream queues do not support global QoS", 540);
    }
    if (
      channel.globalQosActive
      && queue?.queueType === "quorum"
    ) {
      throw new ChannelFault("PRECONDITION_FAILED - global QoS is unsupported for quorum queues", 406);
    }
    const tag = asString(args["consumer-tag"]) || "ctag-" + randomUUID();
    const noAck = asBoolean(args["no-ack"]);
    if (queue?.queueType === "stream" && channel.prefetchCount === 0) {
      throw new ChannelFault("PRECONDITION_FAILED - consumer prefetch count is not set for stream " + queueName, 406);
    }
    if (queue?.queueType === "stream" && noAck) {
      throw new ChannelFault("NOT_IMPLEMENTED - automatic acknowledgement is not supported by stream " + queueName, 540);
    }
    const directReplyToRoute = queueName === DIRECT_REPLY_TO_QUEUE
      ? DIRECT_REPLY_TO_QUEUE + "." + randomUUID()
      : undefined;
    if (directReplyToRoute !== undefined && !noAck) {
      throw new ChannelFault("PRECONDITION_FAILED - Direct Reply-To requires automatic acknowledgements", 406);
    }
    if (directReplyToRoute !== undefined && channel.directReplyToRoute !== undefined) {
      throw new ChannelFault("PRECONDITION_FAILED - channel already has a Direct Reply-To consumer", 406);
    }
    if (channel.consumers.has(tag)) {
      throw new ChannelFault("PRECONDITION_FAILED - consumer tag is already in use", 530);
    }
    const exclusive = asBoolean(args.exclusive);
    const consumerArguments = asTable(args.arguments);
    if (queue !== undefined) {
      validateConsumerArgumentSupport(consumerArguments, queue.queueType);
    }
    const consumerTimeoutOverride = queue?.queueType === "quorum"
      ? readConsumerTimeout(consumerArguments)
      : undefined;
    const priority = queue?.queueType === "stream" ? 0n : readConsumerPriority(consumerArguments);
    const streamOffsetSpec = queue?.queueType === "stream"
      ? parseRabbitMqStreamOffsetSpec(
        consumerArguments.find(([name]) => name === "x-stream-offset")?.[1],
      )
      : undefined;
    const streamFilterSpec = queue?.queueType === "stream"
      ? parseRabbitMqStreamFilterSpec(consumerArguments)
      : undefined;
    const consumer: ConsumerState = {
      tag,
      deliveryOwnerId: this.id + ":" + String(channel.id) + ":" + tag,
      traceContext: this.brokerTraceContext(channel.id),
      queueName,
      channel,
      arguments: consumerArguments,
      noAck,
      exclusive,
      priority,
      ...(directReplyToRoute === undefined ? {} : { directReplyToRoute }),
      ...(streamOffsetSpec === undefined ? {} : { streamOffsetSpec }),
      ...(streamFilterSpec?.filterValues === undefined
        ? {}
        : { streamFilterValues: streamFilterSpec.filterValues }),
      ...(streamFilterSpec?.matchUnfiltered === undefined
        ? {}
        : { streamMatchUnfiltered: streamFilterSpec.matchUnfiltered }),
      prefetchLimit: channel.prefetchCount,
      timeoutMs: undefined,
      timeoutTimer: undefined,
      timeoutInProgress: false,
      timeoutNotified: false,
      registrationComplete: false,
      cancelled: false,
      cancelNotificationSent: false,
      inFlightDeliveries: 0,
      inFlightWaiters: [],
      outstandingCount: 0,
      cancel: () => {
        this.clearConsumerTimeout(consumer);
        consumer.cancelled = true;
        if (channel.consumers.get(tag) === consumer) {
          channel.consumers.delete(tag);
        }
        if (channel.directReplyToRoute === directReplyToRoute) {
          channel.directReplyToRoute = undefined;
        }
        this.notifyConsumerCancellation(channel, consumer);
      },
      beginDelivery: () => {
        consumer.inFlightDeliveries += 1;
      },
      isConnected: () => (
        !consumer.cancelled
        && channel.consumers.get(tag) === consumer
        && !channel.closing
        && !channel.closed
        && !this.socket.destroyed
      ),
      isRegistered: () => consumer.registrationComplete && consumer.isConnected(),
      hasOutstandingDeliveries: () => consumer.outstandingCount > 0,
      canReceive: () => (
        consumer.isConnected()
        && consumer.registrationComplete
        && (
          noAck
          || (
            (consumer.prefetchLimit === 0 || consumer.outstandingCount < consumer.prefetchLimit)
            && (channel.globalPrefetchCount === 0 || channel.outstandingCount < channel.globalPrefetchCount)
          )
        )
      ),
      availableDeliveries: () => {
        if (noAck) return Number.POSITIVE_INFINITY;
        // Other consumers of the channel use the same slots.
        if (channel.globalPrefetchCount !== 0) return 1;
        return consumer.prefetchLimit === 0
          ? Number.POSITIVE_INFINITY
          : consumer.prefetchLimit - consumer.outstandingCount;
      },
      deliver: async (boundQueueName, message) => {
        if (channel.closed) {
          return;
        }
        const deliveryTag = channel.nextDeliveryTag++;
        if (noAck) {
          await this.broker.acknowledge([{ queueName: boundQueueName, message }]);
        } else {
          channel.unacked.set(deliveryTag, {
            queueName: boundQueueName,
            message,
            consumer,
            deliveredAtMs: Date.now(),
            timeoutMs: consumer.timeoutMs,
            timeoutTimer: undefined,
          });
          consumer.outstandingCount += 1;
          channel.outstandingCount += 1;
          this.scheduleConsumerTimeout(consumer);
        }
        try {
          await this.sendContent(channel.id, message, "basic.deliver", {
            "consumer-tag": tag,
            "delivery-tag": deliveryTag,
            redelivered: message.redelivered,
            exchange: message.exchange,
            "routing-key": message.routingKey,
          });
        } catch {
          this.socket.destroy();
        }
      },
      endDelivery: () => {
        consumer.inFlightDeliveries = Math.max(0, consumer.inFlightDeliveries - 1);
        this.notifyConsumerCancellation(channel, consumer);
        if (consumer.inFlightDeliveries === 0) {
          for (const resolve of consumer.inFlightWaiters.splice(0)) {
            resolve();
          }
        }
      },
    };

    channel.consumers.set(tag, consumer);
    if (directReplyToRoute !== undefined) {
      channel.directReplyToRoute = directReplyToRoute;
    }
    try {
      if (directReplyToRoute === undefined) {
        const queue = await this.broker.addConsumer(queueName, this.id, consumer);
        if (queue.queueType === "quorum") {
          consumer.prefetchLimit = consumer.prefetchLimit === 0
            ? MAX_QUORUM_QUEUE_CONSUMER_PREFETCH
            : Math.min(consumer.prefetchLimit, MAX_QUORUM_QUEUE_CONSUMER_PREFETCH);
          consumer.timeoutMs = consumerTimeoutOverride
            ?? readConsumerTimeout(queue.options.arguments)
            ?? BigInt(this.settings.consumerTimeoutMs);
        }
      } else {
        this.broker.addDirectReplyToConsumer(consumer);
      }
    } catch (error) {
      channel.consumers.delete(tag);
      if (channel.directReplyToRoute === directReplyToRoute) {
        channel.directReplyToRoute = undefined;
      }
      throw error;
    }
    if (!asBoolean(args["no-wait"])) {
      await this.sendMethod(channel.id, "basic.consume-ok", { "consumer-tag": tag });
    }
    consumer.registrationComplete = true;
    this.notifyConsumerCancellation(channel, consumer);
    if (!consumer.cancelled && directReplyToRoute === undefined) {
      await this.broker.dispatchQueue(queueName);
    }
  }

  private async cancelConsumer(channel: ChannelState, tag: string, noWait: boolean): Promise<void> {
    const consumer = channel.consumers.get(tag);
    if (consumer === undefined) {
      if (!noWait) {
        await this.sendMethod(channel.id, "basic.cancel-ok", { "consumer-tag": tag });
      }
      return;
    }
    channel.consumers.delete(tag);
    this.clearConsumerTimeout(consumer);
    consumer.cancelled = true;
    if (channel.directReplyToRoute === consumer.directReplyToRoute) {
      channel.directReplyToRoute = undefined;
    }
    await this.broker.removeConsumer(consumer.queueName, consumer);
    this.scheduleConsumerTimeout(consumer);
    if (!noWait) {
      await this.sendMethod(channel.id, "basic.cancel-ok", { "consumer-tag": tag });
    }
  }

  private notifyConsumerCancellation(channel: ChannelState, consumer: ConsumerState): void {
    if (
      !consumer.cancelled
      || !consumer.registrationComplete
      || consumer.inFlightDeliveries > 0
      || consumer.cancelNotificationSent
    ) {
      return;
    }
    consumer.cancelNotificationSent = true;
    if (!this.supportsConsumerCancelNotify || channel.closed || this.socket.destroyed) {
      return;
    }
    void this.sendMethod(channel.id, "basic.cancel", {
      "consumer-tag": consumer.tag,
      "no-wait": true,
    }).catch(() => this.socket.destroy());
  }

  private async getMessage(
    channel: ChannelState,
    args: Readonly<Record<string, AmqpMethodArgumentValue>>,
  ): Promise<void> {
    const queueName = this.resolveQueueName(channel, asString(args.queue));
    this.requireResourcePermission("read", "queue", queueName);
    const result = await this.broker.takeMessage(queueName, this.id, this.brokerTraceContext(channel.id));
    if (result.message === undefined) {
      await this.sendMethod(channel.id, "basic.get-empty", { "reserved-1": "" });
      return;
    }
    const noAck = asBoolean(args["no-ack"]);
    const deliveryTag = channel.nextDeliveryTag++;
    if (noAck) {
      await this.broker.acknowledge([{ queueName, message: result.message }]);
    } else {
      await this.broker.markDelivered(queueName, result.message);
      const timeoutMs = result.queueType === "quorum"
        ? result.consumerTimeoutMs ?? BigInt(this.settings.consumerTimeoutMs)
        : undefined;
      channel.unacked.set(deliveryTag, {
        queueName,
        message: result.message,
        consumer: undefined,
        deliveredAtMs: Date.now(),
        timeoutMs,
        timeoutTimer: undefined,
      });
      if (timeoutMs !== undefined) {
        this.scheduleDeliveryTimeout(channel, deliveryTag);
      }
    }
    await this.sendContent(channel.id, result.message, "basic.get-ok", {
      "delivery-tag": deliveryTag,
      redelivered: result.message.redelivered,
      exchange: result.message.exchange,
      "routing-key": result.message.routingKey,
      "message-count": result.messageCount,
    });
    await this.broker.dispatchQueue(queueName);
  }

  private resolveQueueName(channel: ChannelState, requestedName: string): string {
    if (requestedName.length > 0) {
      return requestedName;
    }
    if (channel.mostRecentlyDeclaredQueue.length === 0) {
      throw new ChannelFault("NOT_FOUND - no previously declared queue", 404);
    }
    return channel.mostRecentlyDeclaredQueue;
  }

  private hasResourcePermission(
    permission: keyof CompiledResourcePermissions,
    resourceType: "exchange" | "queue",
    resourceName: string,
  ): boolean {
    const checkedName = resourceType === "exchange" && resourceName.length === 0
      ? "amq.default"
      : resourceName;
    for (const configuredPermissions of [this.settings.authenticationStore.permissions, this.authenticatedPermissions]) {
      if (configuredPermissions === undefined) {
        continue;
      }
      const pattern = configuredPermissions
        .get(this.authenticatedUsername)
        ?.get(this.virtualHost)?.[permission];
      if (pattern === undefined || !pattern.test(checkedName)) {
        return false;
      }
    }
    return true;
  }

  private requireResourcePermission(
    permission: keyof CompiledResourcePermissions,
    resourceType: "exchange" | "queue",
    resourceName: string,
  ): void {
    if (!this.hasResourcePermission(permission, resourceType, resourceName)) {
      throw this.resourceAccessRefused(resourceType, resourceName);
    }
  }

  private requireAnyResourcePermission(resourceType: "exchange" | "queue", resourceName: string): void {
    if (
      !this.hasResourcePermission("configure", resourceType, resourceName)
      && !this.hasResourcePermission("write", resourceType, resourceName)
      && !this.hasResourcePermission("read", resourceType, resourceName)
    ) {
      throw this.resourceAccessRefused(resourceType, resourceName);
    }
  }

  private requireTopicPermissionsForMessage(exchangeName: string, message: BrokerMessage): void {
    if (this.settings.authenticationStore.topicPermissions === undefined && this.authenticatedTopicPermissions === undefined) {
      return;
    }
    const exchange = this.broker.getExchange(exchangeName);
    if (exchange.options.type !== "topic") {
      return;
    }
    for (const routingKey of messageRoutingKeys(message)) {
      this.requireTopicPermission("write", exchangeName, routingKey);
    }
  }

  private requireTopicPermission(
    permission: keyof CompiledTopicResourcePermissions,
    exchangeName: string,
    routingKey: string,
  ): void {
    const patterns = this.topicPermissionPatterns(exchangeName);
    if (patterns.length === 0) {
      return;
    }
    const exchange = this.broker.getExchange(exchangeName);
    if (exchange.options.type !== "topic") {
      return;
    }
    if (patterns.every((pattern) => pattern[permission].test(routingKey))) {
      return;
    }
    this.refuseTopicPermission(permission, exchangeName, routingKey);
  }

  private requireDeadLetterTopicPermission(exchangeName: string, routingKey: string | undefined): void {
    const patterns = this.topicPermissionPatterns(exchangeName);
    if (patterns.length === 0) {
      return;
    }
    if (
      this.broker.hasExchange(exchangeName)
      && this.broker.getExchange(exchangeName).options.type !== "topic"
    ) {
      return;
    }
    if (routingKey === undefined || patterns.some((pattern) => !pattern.write.test(routingKey))) {
      this.refuseTopicPermission("write", exchangeName, routingKey ?? "");
    }
  }

  private topicPermissionPatterns(exchangeName: string): CompiledTopicResourcePermissions[] {
    const patterns: CompiledTopicResourcePermissions[] = [];
    const configuredPattern = this.settings.authenticationStore.topicPermissions
      ?.get(this.authenticatedUsername)
      ?.get(this.virtualHost)
      ?.get(exchangeName);
    const authenticatedPattern = this.authenticatedTopicPermissions
      ?.get(this.authenticatedUsername)
      ?.get(this.virtualHost)
      ?.get(exchangeName);
    if (configuredPattern !== undefined) {
      patterns.push(configuredPattern);
    }
    if (authenticatedPattern !== undefined) {
      patterns.push(authenticatedPattern);
    }
    return patterns;
  }

  private refuseTopicPermission(
    permission: keyof CompiledTopicResourcePermissions,
    exchangeName: string,
    routingKey: string,
  ): never {
    throw new ChannelFault(
      "ACCESS_REFUSED - " + permission + " access to routing key '" + routingKey
        + "' on topic exchange '" + exchangeName
        + "' refused for user '" + this.authenticatedUsername + "'",
      403,
    );
  }

  private resourceAccessRefused(resourceType: "exchange" | "queue", resourceName: string): ChannelFault {
    return new ChannelFault(
      "ACCESS_REFUSED - access to " + resourceType + " '" + resourceName
        + "' refused for user '" + this.authenticatedUsername + "'",
      403,
    );
  }

  private async acknowledge(channel: ChannelState, deliveryTag: bigint, multiple: boolean): Promise<void> {
    const tags = this.deliveryTags(channel, deliveryTag, multiple);
    if (channel.transacted) {
      this.stageTransactionSettlement(channel, { type: "ack", deliveryTags: tags });
      return;
    }
    await this.applyAcknowledgement(channel, tags);
  }

  private async applyAcknowledgement(
    channel: ChannelState,
    tags: readonly bigint[],
    waitForReplication = false,
  ): Promise<void> {
    const queues = new Set<string>();
    const deliveries = tags.map((tag) => channel.unacked.get(tag)!);
    this.markDeliveriesSettling(channel, tags);
    await this.broker.acknowledge(deliveries, { waitForReplication });
    const consumers = new Set<ConsumerState>();
    for (const tag of tags) {
      const delivery = channel.unacked.get(tag)!;
      channel.unacked.delete(tag);
      this.clearDeliveryTimeout(delivery);
      this.releaseConsumerSlot(channel, delivery.consumer);
      if (delivery.consumer !== undefined) {
        consumers.add(delivery.consumer);
      }
      queues.add(delivery.queueName);
    }
    for (const consumer of consumers) {
      this.scheduleConsumerTimeout(consumer);
    }
    await this.dispatchQueuesAfterSlotRelease(channel, queues);
  }

  private async reject(
    channel: ChannelState,
    deliveryTag: bigint,
    requeue: boolean,
    multiple: boolean,
    deliveryFailed: boolean,
  ): Promise<void> {
    const tags = this.deliveryTags(channel, deliveryTag, multiple);
    if (channel.transacted) {
      this.stageTransactionSettlement(channel, {
        type: "reject",
        deliveryTags: tags,
        requeue,
        deliveryFailed,
      });
      return;
    }
    await this.applyRejection(channel, tags, requeue, deliveryFailed);
  }

  private async applyRejection(
    channel: ChannelState,
    tags: readonly bigint[],
    requeue: boolean,
    deliveryFailed: boolean,
  ): Promise<void> {
    this.markDeliveriesSettling(channel, tags);
    const dispatchQueues = new Set(tags.map((tag) => channel.unacked.get(tag)!.queueName));
    if (!requeue) {
      for (const queueName of await this.broker.deadLetter(
        tags.map((tag) => channel.unacked.get(tag)!),
        "rejected",
        deliveryFailed,
      )) {
        dispatchQueues.add(queueName);
      }
    }
    const grouped = new Map<string, BrokerMessage[]>();
    const consumers = new Set<ConsumerState>();
    for (const tag of tags) {
      const delivery = channel.unacked.get(tag)!;
      channel.unacked.delete(tag);
      this.clearDeliveryTimeout(delivery);
      this.releaseConsumerSlot(channel, delivery.consumer);
      if (delivery.consumer !== undefined) {
        consumers.add(delivery.consumer);
      }
      if (requeue) {
        const messages = grouped.get(delivery.queueName) ?? [];
        messages.push(delivery.message);
        grouped.set(delivery.queueName, messages);
      }
    }
    for (const [queueName, messages] of grouped) {
      await this.broker.requeue(queueName, messages, deliveryFailed);
    }
    for (const consumer of consumers) {
      this.scheduleConsumerTimeout(consumer);
    }
    await this.dispatchQueuesAfterSlotRelease(channel, dispatchQueues);
  }

  private deliveryTags(channel: ChannelState, deliveryTag: bigint, multiple: boolean): bigint[] {
    const all = multiple && deliveryTag === 0n;
    const { unacked, transactionalDeliveryTags } = channel;
    if (!all && (!unacked.has(deliveryTag) || transactionalDeliveryTags.has(deliveryTag))) {
      throw new ChannelFault("PRECONDITION_FAILED - unknown delivery tag " + String(deliveryTag), 406);
    }

    const tags: bigint[] = [];
    if (multiple) {
      // Staged deliveries stay in unacked for rollback, but cannot be settled twice.
      for (const tag of unacked.keys()) {
        if ((all || tag <= deliveryTag) && !transactionalDeliveryTags.has(tag)) {
          tags.push(tag);
        }
      }
    } else {
      tags.push(deliveryTag);
    }
    if (tags.some((tag) => unacked.get(tag)?.timingOut === true)) {
      throw new ChannelFault("PRECONDITION_FAILED - delivery acknowledgement timed out", 406);
    }
    return tags;
  }

  private stageTransactionSettlement(
    channel: ChannelState,
    operation: Extract<TransactionOperation, { type: "ack" | "reject" }>,
  ): void {
    for (const tag of operation.deliveryTags) {
      channel.transactionalDeliveryTags.add(tag);
    }
    if (operation.deliveryTags.length > 0) {
      channel.transactionOperations.push(operation);
    }
  }

  private async recover(channel: ChannelState): Promise<void> {
    const grouped = new Map<string, BrokerMessage[]>();
    const recoveredTags: bigint[] = [];
    const consumers = new Set<ConsumerState>();
    const streamQueues = new Set<string>();
    for (const [tag, delivery] of channel.unacked) {
      if (channel.transactionalDeliveryTags.has(tag) || delivery.timingOut === true) {
        continue;
      }
      recoveredTags.push(tag);
      if (delivery.consumer !== undefined) {
        consumers.add(delivery.consumer);
      }
      const queue = this.broker.findDeliveryQueue(delivery.queueName, delivery.message);
      if (queue === undefined) continue;
      if (queue.queueType === "stream") {
        const streamOffset = delivery.message.streamOffset;
        if (delivery.consumer !== undefined && streamOffset !== undefined) {
          delivery.consumer.streamNextOffset = delivery.consumer.streamNextOffset === undefined
            || streamOffset < delivery.consumer.streamNextOffset
            ? streamOffset
            : delivery.consumer.streamNextOffset;
          delivery.consumer.streamOutstandingOffsets?.delete(streamOffset);
          const redeliveryOffsets = delivery.consumer.streamRedeliveryOffsets ?? new Set<bigint>();
          redeliveryOffsets.add(streamOffset);
          delivery.consumer.streamRedeliveryOffsets = redeliveryOffsets;
        }
        streamQueues.add(delivery.queueName);
        continue;
      }
      const messages = grouped.get(delivery.queueName) ?? [];
      messages.push(delivery.message);
      grouped.set(delivery.queueName, messages);
    }
    this.markDeliveriesSettling(channel, recoveredTags);
    for (const tag of recoveredTags) {
      const delivery = channel.unacked.get(tag)!;
      channel.unacked.delete(tag);
      this.clearDeliveryTimeout(delivery);
      this.releaseConsumerSlot(channel, delivery.consumer);
    }
    for (const [queueName, messages] of grouped) {
      await this.broker.requeue(queueName, messages, false);
    }
    for (const consumer of consumers) {
      this.scheduleConsumerTimeout(consumer);
    }
    await this.dispatchQueuesAfterSlotRelease(channel, [...grouped.keys(), ...streamQueues]);
  }

  private async dispatchQueuesAfterSlotRelease(
    channel: ChannelState,
    queueNames: Iterable<string>,
  ): Promise<void> {
    const queuesToDispatch = new Set(queueNames);
    if (channel.globalPrefetchCount !== 0) {
      for (const queueName of this.channelConsumerQueueNames(channel)) {
        queuesToDispatch.add(queueName);
      }
    }
    for (const queueName of queuesToDispatch) {
      await this.broker.dispatchQueue(queueName);
    }
  }

  private async dispatchChannelConsumerQueues(channel: ChannelState): Promise<void> {
    for (const queueName of this.channelConsumerQueueNames(channel)) {
      await this.broker.dispatchQueue(queueName);
    }
  }

  private channelConsumerQueueNames(channel: ChannelState): Set<string> {
    return new Set(
      [...channel.consumers.values()]
        .filter((consumer) => consumer.directReplyToRoute === undefined)
        .map((consumer) => consumer.queueName),
    );
  }

  private releaseConsumerSlot(channel: ChannelState, consumer: ConsumerState | undefined): void {
    if (consumer === undefined) {
      return;
    }
    consumer.outstandingCount = Math.max(0, consumer.outstandingCount - 1);
    channel.outstandingCount = Math.max(0, channel.outstandingCount - 1);
  }

  private markDeliveriesSettling(channel: ChannelState, tags: Iterable<bigint>): void {
    for (const tag of tags) {
      const delivery = channel.unacked.get(tag);
      if (delivery === undefined || delivery.settling) continue;
      delivery.settling = true;
      this.clearDeliveryTimeout(delivery);
    }
  }

  private scheduleConsumerTimeout(consumer: ConsumerState): void {
    if (consumer.outstandingCount === 0) {
      this.clearConsumerTimeout(consumer);
      return;
    }
    // All deliveries of this consumer have the same timeout. Its current timer
    // can wake early after an ack, but expiry rechecks every remaining deadline.
    if (consumer.timeoutTimer !== undefined || consumer.timeoutMs === undefined || consumer.timeoutInProgress) {
      return;
    }
    let earliestDeadline: bigint | undefined;
    for (const delivery of consumer.channel.unacked.values()) {
      if (
        delivery.consumer !== consumer
        || delivery.settling === true
        || delivery.timingOut === true
        || delivery.timeoutMs === undefined
      ) {
        continue;
      }
      const deadline = BigInt(delivery.deliveredAtMs) + delivery.timeoutMs;
      if (earliestDeadline === undefined || deadline < earliestDeadline) {
        earliestDeadline = deadline;
      }
    }
    if (earliestDeadline === undefined) {
      return;
    }
    const delayMs = boundedTimerDelay(earliestDeadline - BigInt(Date.now()));
    const timer = setTimeout(() => {
      if (consumer.timeoutTimer !== timer) {
        return;
      }
      consumer.timeoutTimer = undefined;
      void this.expireConsumerDeliveries(consumer).catch(() => this.socket.destroy());
    }, delayMs);
    timer.unref();
    consumer.timeoutTimer = timer;
  }

  private clearConsumerTimeout(consumer: ConsumerState): void {
    if (consumer.timeoutTimer !== undefined) {
      clearTimeout(consumer.timeoutTimer);
      consumer.timeoutTimer = undefined;
    }
  }

  private scheduleDeliveryTimeout(channel: ChannelState, deliveryTag: bigint): void {
    const delivery = channel.unacked.get(deliveryTag);
    if (
      delivery === undefined
      || delivery.timeoutMs === undefined
      || delivery.consumer !== undefined
      || delivery.settling === true
      || delivery.timingOut === true
    ) {
      return;
    }
    this.clearDeliveryTimeout(delivery);
    const deadline = BigInt(delivery.deliveredAtMs) + delivery.timeoutMs;
    const timer = setTimeout(() => {
      if (delivery.timeoutTimer !== timer || channel.unacked.get(deliveryTag) !== delivery) {
        return;
      }
      delivery.timeoutTimer = undefined;
      void this.expireSingleDelivery(channel, deliveryTag, delivery).catch(() => this.socket.destroy());
    }, boundedTimerDelay(deadline - BigInt(Date.now())));
    timer.unref();
    delivery.timeoutTimer = timer;
  }

  private clearDeliveryTimeout(delivery: UnackedDelivery): void {
    if (delivery.timeoutTimer !== undefined) {
      clearTimeout(delivery.timeoutTimer);
      delivery.timeoutTimer = undefined;
    }
  }

  private async expireConsumerDeliveries(consumer: ConsumerState): Promise<void> {
    const channel = consumer.channel;
    if (channel.closed || consumer.timeoutInProgress) {
      return;
    }
    const now = BigInt(Date.now());
    const tags = [...channel.unacked]
      .filter(([, delivery]) => (
        delivery.consumer === consumer
        && delivery.settling !== true
        && delivery.timingOut !== true
        && delivery.timeoutMs !== undefined
        && BigInt(delivery.deliveredAtMs) + delivery.timeoutMs <= now
      ))
      .map(([tag]) => tag);
    if (tags.length === 0) {
      this.scheduleConsumerTimeout(consumer);
      return;
    }
    consumer.timeoutInProgress = true;
    for (const tag of tags) {
      const delivery = channel.unacked.get(tag);
      if (delivery !== undefined) {
        delivery.timingOut = true;
      }
    }

    const isRegistered = channel.consumers.get(consumer.tag) === consumer;
    if (this.supportsConsumerCancelNotify && isRegistered) {
      consumer.timeoutNotified = true;
      consumer.cancel();
      await this.broker.removeConsumer(consumer.queueName, consumer);
      await waitForConsumerIdle(consumer);
      const queues = await this.requeueTimedOutDeliveries(channel, tags);
      consumer.timeoutInProgress = false;
      this.scheduleConsumerTimeout(consumer);
      await this.dispatchQueuesAfterSlotRelease(channel, queues);
      return;
    }

    if (this.supportsConsumerCancelNotify && consumer.timeoutNotified) {
      const queues = await this.requeueTimedOutDeliveries(channel, tags);
      consumer.timeoutInProgress = false;
      this.scheduleConsumerTimeout(consumer);
      await this.dispatchQueuesAfterSlotRelease(channel, queues);
      return;
    }

    if (isRegistered) {
      consumer.cancel();
      await this.broker.removeConsumer(consumer.queueName, consumer);
      await waitForConsumerIdle(consumer);
    }
    await this.requeueTimedOutDeliveries(channel, tags);
    if (!channel.closed) {
      await this.closeChannel(
        channel,
        406,
        "PRECONDITION_FAILED - delivery acknowledgement on channel "
          + String(channel.id)
          + " timed out",
        "unknown",
      );
    }
  }

  private async expireSingleDelivery(
    channel: ChannelState,
    deliveryTag: bigint,
    delivery: UnackedDelivery,
  ): Promise<void> {
    if (
      channel.closed
      || channel.unacked.get(deliveryTag) !== delivery
      || delivery.settling === true
      || delivery.timingOut === true
      || delivery.timeoutMs === undefined
    ) {
      return;
    }
    const deadline = BigInt(delivery.deliveredAtMs) + delivery.timeoutMs;
    if (deadline > BigInt(Date.now())) {
      this.scheduleDeliveryTimeout(channel, deliveryTag);
      return;
    }
    delivery.timingOut = true;
    await this.requeueTimedOutDeliveries(channel, [deliveryTag]);
    if (!channel.closed) {
      await this.closeChannel(
        channel,
        406,
        "PRECONDITION_FAILED - delivery acknowledgement on channel "
          + String(channel.id)
          + " timed out",
        "unknown",
      );
    }
  }

  private async requeueTimedOutDeliveries(
    channel: ChannelState,
    tags: readonly bigint[],
  ): Promise<Set<string>> {
    const grouped = new Map<string, BrokerMessage[]>();
    const deliveries = tags.flatMap((tag) => {
      const delivery = channel.unacked.get(tag);
      return delivery === undefined ? [] : [{ tag, delivery }];
    });
    for (const { delivery } of deliveries) {
      delivery.timingOut = true;
      this.clearDeliveryTimeout(delivery);
      if (delivery.consumer !== undefined) {
        this.clearConsumerTimeout(delivery.consumer);
      }
      const messages = grouped.get(delivery.queueName) ?? [];
      messages.push(delivery.message);
      grouped.set(delivery.queueName, messages);
    }
    for (const [queueName, messages] of grouped) {
      await this.broker.requeue(queueName, messages, false);
    }
    for (const { tag, delivery } of deliveries) {
      if (channel.unacked.get(tag) !== delivery) {
        continue;
      }
      channel.unacked.delete(tag);
      this.clearDeliveryTimeout(delivery);
      this.releaseConsumerSlot(channel, delivery.consumer);
    }
    return new Set(grouped.keys());
  }

  private async sendContent(
    channel: number,
    message: BrokerMessage,
    name: "basic.return" | "basic.deliver" | "basic.get-ok",
    args: Readonly<Record<string, AmqpMethodArgumentValue>>,
  ): Promise<void> {
    const headers = message.properties.headers;
    const bccIndex = headers?.findIndex(([key]) => key === "BCC") ?? -1;
    const outboundMessage = bccIndex === -1 || headers === undefined
      ? message
      : (() => {
        const { headers: _headers, ...properties } = message.properties;
        void _headers;
        const visibleHeaders = headers.filter(([key]) => key !== "BCC");
        return {
          ...message,
          properties: visibleHeaders.length === 0
            ? properties
            : { ...properties, headers: visibleHeaders },
        };
      })();
    const options = { maxFrameSize: this.negotiatedFrameMax };
    const method = encodeFrame({ type: FrameType.Method, channel, payload: encodeMethod(name, args) }, options);
    const { body, properties } = outboundMessage;
    const header = encodeFrame({
      type: FrameType.Header,
      channel,
      payload: encodeContentHeader({ classId: 60, weight: 0, bodySize: BigInt(body.length), properties }),
    }, options);
    // Keep small deliveries in one socket write. Frame limits apply to each frame separately.
    const maxPayload = (this.negotiatedFrameMax || DEFAULT_MAX_FRAME_SIZE) - 8;
    const smallHeader = header.length <= 4096;
    if (smallHeader && body.length <= Math.min(maxPayload, 4096)) {
      const frames = [method, header];
      if (body.length > 0) frames.push(encodeFrame({ type: FrameType.Body, channel, payload: body }, options));
      await this.sendEncoded(Buffer.concat(frames));
      return;
    }

    // Encode only the next body fragment after the previous write completes.
    if (smallHeader) {
      await this.sendEncoded(Buffer.concat([method, header]));
    } else {
      await this.sendEncoded(method);
      await this.sendEncoded(header);
    }
    for (let offset = 0; offset < body.length; offset += maxPayload) {
      await this.sendFrame({ type: FrameType.Body, channel, payload: body.subarray(offset, offset + maxPayload) });
    }
  }

  private async sendMethod(
    channel: number,
    name: string,
    args: Readonly<Record<string, AmqpMethodArgumentValue>> = {},
  ): Promise<void> {
    await this.sendFrame({
      type: FrameType.Method,
      channel,
      payload: encodeMethod(name, args),
    });
  }

  private sendFrame(frame: AmqpFrame): Promise<void> {
    return this.sendEncoded(encodeFrame(frame, { maxFrameSize: this.negotiatedFrameMax }));
  }

  private sendEncoded(encoded: Buffer): Promise<void> {
    this.lastSentAt = Date.now();
    const write = this.writeTail.then(() => writeSocket(this.socket, encoded));
    this.writeTail = write.catch(() => undefined);
    return write;
  }

  private async closeChannel(
    channel: ChannelState,
    replyCode: number,
    replyText: string,
    failedMethodName: string,
  ): Promise<void> {
    await this.publishReplies.drain();
    if (channel.closed || channel.closing) {
      return;
    }
    channel.closing = true;
    const methodDefinition = safeGetMethodDefinition(failedMethodName);
    this.closingChannels.add(channel.id);
    try {
      await this.sendMethod(channel.id, "channel.close", {
        "reply-code": replyCode,
        "reply-text": replyText.slice(0, 255),
        "class-id": methodDefinition?.classId ?? 0,
        "method-id": methodDefinition?.methodId ?? 0,
      });
    } catch {
      this.socket.destroy();
    }
    await this.closeChannelState(channel);
  }

  private async closeChannelState(channel: ChannelState): Promise<void> {
    if (channel.closed) {
      return;
    }
    channel.closing = true;
    channel.closed = true;
    channel.transactionOperations.length = 0;
    channel.transactionalDeliveryTags.clear();
    channel.transactionPublishCount = 0;
    this.channels.delete(channel.id);
    await this.settings.authenticationStore.releaseUserChannel(this.id + ":amqp091:" + String(channel.id));
    const grouped = new Map<string, BrokerMessage[]>();
    for (const delivery of [...channel.unacked.entries()].sort(([left], [right]) => (
      left < right ? -1 : left > right ? 1 : 0
    ))) {
      const [tag, item] = delivery;
      channel.unacked.delete(tag);
      this.clearDeliveryTimeout(item);
      if (item.consumer !== undefined) {
        this.clearConsumerTimeout(item.consumer);
      }
      const messages = grouped.get(item.queueName) ?? [];
      messages.push(item.message);
      grouped.set(item.queueName, messages);
    }
    for (const consumer of channel.consumers.values()) {
      consumer.cancel();
      await this.broker.removeConsumer(consumer.queueName, consumer);
    }
    channel.consumers.clear();
    for (const [queueName, messages] of grouped) {
      await this.broker.requeue(queueName, messages);
    }
  }

  private async closeAllChannels(): Promise<void> {
    for (const channel of [...this.channels.values()]) {
      await this.closeChannelState(channel);
    }
  }

  private startHeartbeat(): void {
    const intervalMs = Math.max(250, this.negotiatedHeartbeat * 500);
    this.heartbeatTimer = setInterval(() => {
      const now = Date.now();
      if (!this.resourceBlocked && now - this.lastReceivedAt > this.negotiatedHeartbeat * 2_000) {
        this.socket.destroy();
        return;
      }
      if (now - this.lastSentAt >= intervalMs) {
        void this.sendFrame({
          type: FrameType.Heartbeat,
          channel: 0,
          payload: Buffer.alloc(0),
        }).catch(() => this.socket.destroy());
      }
    }, intervalMs);
    this.heartbeatTimer.unref();
  }

  private startAmqp10IdleTimeout(peerIdleTimeoutMs: number): void {
    const localIdleTimeoutMs = this.settings.heartbeat > 0
      ? this.settings.heartbeat * 1_000
      : 0;
    if (localIdleTimeoutMs === 0 && peerIdleTimeoutMs === 0) return;
    const tickCandidates = [
      localIdleTimeoutMs > 0 ? localIdleTimeoutMs / 4 : Number.POSITIVE_INFINITY,
      peerIdleTimeoutMs > 0 ? peerIdleTimeoutMs / 4 : Number.POSITIVE_INFINITY,
    ];
    const intervalMs = Math.max(100, Math.min(1_000, ...tickCandidates));
    this.amqp10IdleTimer = setInterval(() => {
      if (this.finished || this.socket.destroyed) return;
      const now = Date.now();
      if (!this.resourceBlocked
        && localIdleTimeoutMs > 0
        && now - this.lastReceivedAt >= localIdleTimeoutMs) {
        void this.closeAmqp10ForIdleTimeout();
        return;
      }
      const peerSendIntervalMs = Math.floor(peerIdleTimeoutMs / 2);
      if (peerIdleTimeoutMs > 0 && now - this.lastSentAt >= peerSendIntervalMs) {
        void this.sendAmqp10EmptyFrame().catch(() => this.socket.destroy());
      }
    }, intervalMs);
    this.amqp10IdleTimer.unref();
  }

  private async sendAmqp10EmptyFrame(): Promise<void> {
    this.lastSentAt = Date.now();
    await this.sendRawBytes(encodeAmqp10Frame({
      type: AMQP10_FRAME_TYPE_AMQP,
      channel: 0,
      payload: Buffer.alloc(0),
    }, { maxFrameSize: this.amqp10FrameMax }));
  }

  private async closeAmqp10ForIdleTimeout(): Promise<void> {
    if (this.finished || this.socket.destroyed) return;
    this.finished = true;
    this.clearAmqp10IdleTimeout();
    try {
      await this.sendAmqp10Frame({
        type: AMQP10_FRAME_TYPE_AMQP,
        channel: 0,
        payload: encodeAmqp10Performative("close", [
          createAmqp10Error("amqp:resource-limit-exceeded", "AMQP 1.0 connection exceeded its idle timeout"),
        ]),
      });
    } catch {
      this.socket.destroy();
      return;
    }
    this.connectionCloseTimer = setTimeout(() => this.socket.destroy(), RABBITMQ_FRAME_ERROR_CLOSE_GRACE_MS);
    this.connectionCloseTimer.unref();
  }

  private clearAmqp10IdleTimeout(): void {
    if (this.amqp10IdleTimer !== undefined) {
      clearInterval(this.amqp10IdleTimer);
      this.amqp10IdleTimer = undefined;
    }
  }

  private async applyResourceAlarmState(): Promise<void> {
    if (this.resourceAlarmReason !== undefined && this.hasPublished) {
      if (!this.resourceBlocked) {
        this.resourceBlocked = true;
        if (this.supportsConnectionBlocked && !this.socket.destroyed) {
          await this.sendMethod(0, "connection.blocked", { reason: this.resourceAlarmReason });
        }
        if (!this.socket.destroyed) {
          this.socket.pause();
        }
      }
      return;
    }
    if (this.resourceAlarmReason === undefined) {
      if (this.resourceBlocked) {
        if (this.supportsConnectionBlocked && !this.socket.destroyed) {
          await this.sendMethod(0, "connection.unblocked");
        }
        this.resourceBlocked = false;
        if (!this.socket.destroyed) {
          this.socket.resume();
        }
      }
      this.resolveResourceAlarmWaiters();
    }
  }

  private waitForResourceAlarmClear(): Promise<void> {
    if (this.resourceAlarmReason === undefined || this.socket.destroyed) {
      return Promise.resolve();
    }
    return new Promise<void>((resolve) => {
      const finish = (): void => {
        this.socket.off("close", finish);
        const waiterIndex = this.resourceAlarmWaiters.indexOf(finish);
        if (waiterIndex !== -1) {
          this.resourceAlarmWaiters.splice(waiterIndex, 1);
        }
        resolve();
      };
      this.resourceAlarmWaiters.push(finish);
      this.socket.once("close", finish);
    });
  }

  private resolveResourceAlarmWaiters(): void {
    for (const resolve of this.resourceAlarmWaiters.splice(0)) {
      resolve();
    }
  }

  private clearHeartbeat(): void {
    if (this.heartbeatTimer !== undefined) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = undefined;
    }
  }

  private async endSocket(): Promise<void> {
    if (this.socket.destroyed) {
      return;
    }
    this.socket.end();
  }
}

function safeDecodeMethodName(payload: Uint8Array): string {
  try {
    return decodeMethod(payload).name;
  } catch {
    return "unknown";
  }
}

function waitForConsumerIdle(consumer: ConsumerState): Promise<void> {
  if (consumer.inFlightDeliveries === 0) {
    return Promise.resolve();
  }
  return new Promise<void>((resolve) => consumer.inFlightWaiters.push(resolve));
}

function safeGetMethodDefinition(name: string): ReturnType<typeof getMethodDefinition> | undefined {
  try {
    return getMethodDefinition(name);
  } catch {
    return undefined;
  }
}

function asString(value: AmqpMethodArgumentValue | undefined): string {
  if (typeof value === "string") {
    return value;
  }
  throw new ChannelFault("SYNTAX_ERROR - expected an AMQP short string", 502);
}

function asBytes(value: AmqpMethodArgumentValue | undefined): Buffer {
  if (value instanceof Uint8Array) {
    return Buffer.from(value);
  }
  throw new ChannelFault("SYNTAX_ERROR - expected AMQP bytes", 502);
}

function asNumber(value: AmqpMethodArgumentValue | undefined): number {
  if (typeof value === "number" && Number.isInteger(value)) {
    return value;
  }
  throw new ChannelFault("SYNTAX_ERROR - expected an AMQP integer", 502);
}

function asBigInt(value: AmqpMethodArgumentValue | undefined): bigint {
  if (typeof value === "bigint") {
    return value;
  }
  if (typeof value === "number" && Number.isSafeInteger(value)) {
    return BigInt(value);
  }
  throw new ChannelFault("SYNTAX_ERROR - expected an exact AMQP integer", 502);
}

function asBoolean(value: AmqpMethodArgumentValue | undefined): boolean {
  if (typeof value === "boolean") {
    return value;
  }
  throw new ChannelFault("SYNTAX_ERROR - expected an AMQP bit", 502);
}

function asTable(value: AmqpMethodArgumentValue | undefined): AmqpFieldTable {
  if (Array.isArray(value)) {
    return value as AmqpFieldTable;
  }
  throw new ChannelFault("SYNTAX_ERROR - expected an AMQP field table", 502);
}

function readTableLongString(table: AmqpFieldTable, name: string): string | undefined {
  const value = table.find(([key]) => key === name)?.[1];
  if (value === undefined || value.type !== "longstr") {
    return undefined;
  }
  return typeof value.value === "string"
    ? value.value
    : Buffer.from(value.value).toString("utf8");
}

function readServerNamedQueuePrefix(table: AmqpFieldTable): string {
  const value = table.find(([key]) => key === "x-name-prefix")?.[1];
  if (value === undefined || value.type !== "longstr") {
    return "amq.gen";
  }
  const prefixBytes = typeof value.value === "string"
    ? Buffer.from(value.value, "utf8")
    : Buffer.from(value.value);
  if (prefixBytes.byteLength === 0) {
    return "amq.gen";
  }
  const prefix = prefixBytes.toString("utf8").replace(/[\r\n]/g, "");
  if (prefixBytes.byteLength > 64) {
    throw new ChannelFault(
      "PRECONDITION_FAILED - Queue name prefix '" + prefix + "' exceeds the 64-byte limit",
      406,
    );
  }
  return prefix;
}

function removeFirstTableEntry(table: AmqpFieldTable, name: string): AmqpFieldTable {
  const index = table.findIndex(([key]) => key === name);
  if (index === -1) {
    return table;
  }
  return [...table.slice(0, index), ...table.slice(index + 1)];
}

function messageRoutingKeys(message: BrokerMessage): string[] {
  const headers = message.properties.headers ?? [];
  return [
    message.routingKey,
    ...readHeaderLongStringArray(headers, "CC"),
    ...readHeaderLongStringArray(headers, "BCC"),
  ];
}

function readHeaderLongStringArray(table: AmqpFieldTable, name: string): string[] {
  const value = table.find(([key]) => key === name)?.[1];
  if (value?.type !== "array") {
    return [];
  }
  return value.value.flatMap((item) => {
    if (item.type !== "longstr") {
      return [];
    }
    return [typeof item.value === "string" ? item.value : Buffer.from(item.value).toString("utf8")];
  });
}

function readConsumerPriority(argumentsTable: AmqpFieldTable): bigint {
  const value = argumentsTable.find(([name]) => name === "x-priority")?.[1];
  if (value === undefined) {
    return 0n;
  }
  switch (value.type) {
    case "long":
      return value.value;
    case "byte":
    case "unsignedByte":
    case "short":
    case "unsignedShort":
    case "signedInt":
    case "unsignedInt":
      if (Number.isSafeInteger(value.value)) {
        return BigInt(value.value);
      }
      break;
    default:
      break;
  }
  throw new ChannelFault("PRECONDITION_FAILED - consumer priority must be an integer", 406);
}

function readConsumerTimeout(argumentsTable: AmqpFieldTable): bigint | undefined {
  const value = argumentsTable.find(([name]) => name === "x-consumer-timeout")?.[1];
  if (value === undefined) {
    return undefined;
  }
  let integer: bigint;
  switch (value.type) {
    case "long":
      integer = value.value;
      break;
    case "byte":
    case "unsignedByte":
    case "short":
    case "unsignedShort":
    case "signedInt":
    case "unsignedInt":
      if (Number.isSafeInteger(value.value)) {
        integer = BigInt(value.value);
        break;
      }
      throw new ChannelFault("PRECONDITION_FAILED - x-consumer-timeout must be a non-negative integer", 406);
    default:
      throw new ChannelFault("PRECONDITION_FAILED - x-consumer-timeout must use an integer AMQP field type", 406);
  }
  if (integer < 0n) {
    throw new ChannelFault("PRECONDITION_FAILED - x-consumer-timeout must be a non-negative integer", 406);
  }
  return integer;
}

function validateConsumerArgumentSupport(argumentsTable: AmqpFieldTable, queueType: RabbitMqQueueType): void {
  const supportedArguments = RABBITMQ_442_CONSUMER_ARGUMENTS_BY_TYPE[queueType];
  for (const [name] of argumentsTable) {
    if (RABBITMQ_442_CONSUMER_ARGUMENT_NAMES.has(name) && !supportedArguments.has(name)) {
      throw new ChannelFault(name + " is not supported for " + queueType + " queues", 406);
    }
  }
}

function boundedTimerDelay(remainingMs: bigint): number {
  if (remainingMs <= 0n) {
    return 0;
  }
  const maxDelayMs = 0x7fff_ffffn;
  return Number(remainingMs > maxDelayMs ? maxDelayMs : remainingMs);
}

function hasClientCapability(clientProperties: AmqpFieldTable, name: string): boolean {
  const capabilities = clientProperties.find(([key]) => key === "capabilities")?.[1];
  if (capabilities?.type !== "table") {
    return false;
  }
  const capability = capabilities.value.find(([key]) => key === name)?.[1];
  return capability?.type === "bool" && capability.value;
}

function readPlainCredentials(response: Buffer): { username: string; password: string } | undefined {
  const parts = response.toString("utf8").split("\0");
  return parts.length === 3 && parts[1] !== undefined && parts[2] !== undefined
    ? { username: parts[1], password: parts[2] }
    : undefined;
}

function readAmqp10Symbol(value: Amqp10Value | undefined, fieldName: string): string {
  if (value?.type !== "symbol") {
    throw new Amqp10ProtocolError("Expected an AMQP 1.0 symbol for " + fieldName);
  }
  return value.value;
}

function readAmqp10String(value: Amqp10Value | undefined, fieldName: string): string {
  if (value?.type !== "string") {
    throw new Amqp10ProtocolError("Expected an AMQP 1.0 string for " + fieldName);
  }
  return value.value;
}

function hasAmqp10Capability(value: Amqp10Value | undefined, capability: string): boolean {
  return value?.type === "array"
    && value.elementType === "symbol"
    && value.value.some((item) => item.type === "symbol" && item.value === capability);
}

function readAmqp10SoleConnectionPolicy(
  value: Amqp10Value | undefined,
): "refuse-connection" | "close-existing" {
  if (value?.type !== "map") return "refuse-connection";
  const entry = value.value.find(([key]) => (
    key.type === "symbol" && key.value === "sole-connection-enforcement-policy"
  ));
  return entry?.[1].type === "uint" && entry[1].value === 1
    ? "close-existing"
    : "refuse-connection";
}

function readOptionalAmqp10String(value: Amqp10Value | undefined, fieldName: string): string | undefined {
  if (value === undefined || value.type === "null") return undefined;
  return readAmqp10String(value, fieldName);
}

function readAmqp10UnsignedInteger(
  value: Amqp10Value | undefined,
  fieldName: string,
  expectedType: "uint" | "ushort",
): number {
  if (value?.type !== expectedType || typeof value.value !== "number") {
    throw new Amqp10ProtocolError("Expected an AMQP 1.0 " + expectedType + " for " + fieldName);
  }
  return value.value;
}

function createAmqp10Error(
  condition: string,
  description: string,
  info?: readonly (readonly [Amqp10Value, Amqp10Value])[],
): Amqp10Value {
  return {
    type: "described",
    descriptor: { type: "ulong", value: 0x1dn },
    value: {
      type: "list",
      value: [
        { type: "symbol", value: condition },
        { type: "string", value: description },
        ...(info === undefined ? [] : [{ type: "map", value: info } as Amqp10Value]),
      ],
    },
  };
}

function createAmqp10Terminus(
  descriptor: number,
  address: string | null,
  sourceFilters?: Amqp10Value,
  sourceCapabilities?: readonly string[],
  durable = 0,
): Amqp10Value {
  const fields: Amqp10Value[] = [
    address === null ? { type: "null" } : { type: "string", value: address },
    { type: "ubyte", value: durable },
    { type: "null" },
    { type: "null" },
    { type: "boolean", value: false },
  ];
  if (descriptor === 0x28) {
    fields.push(
      { type: "null" },
      { type: "null" },
      sourceFilters ?? { type: "null" },
    );
    if (sourceCapabilities !== undefined && sourceCapabilities.length > 0) {
      fields.push(
        { type: "null" },
        { type: "null" },
        {
          type: "array",
          elementType: "symbol",
          value: sourceCapabilities.map((capability) => ({ type: "symbol", value: capability })),
        },
      );
    }
  }
  return {
    type: "described",
    descriptor: { type: "ulong", value: BigInt(descriptor) },
    value: { type: "list", value: fields },
  };
}

function createAmqp10DynamicTerminus(
  descriptor: number,
  address: string,
  capability: string,
): Amqp10Value {
  const capabilityArray: Amqp10Value = {
    type: "array",
    elementType: "symbol",
    value: [{ type: "symbol", value: capability }],
  };
  const fields: Amqp10Value[] = [
    { type: "string", value: address },
    { type: "ubyte", value: 0 },
    { type: "symbol", value: "link-detach" },
    { type: "uint", value: 0 },
    { type: "boolean", value: true },
    createAmqp10DynamicNodeProperties(),
  ];
  if (descriptor === 0x28) {
    fields.push(
      { type: "symbol", value: "move" },
      { type: "null" },
      makeAmqp10Outcome("released"),
      {
        type: "array",
        elementType: "symbol",
        value: [
          { type: "symbol", value: "amqp:accepted:list" },
          { type: "symbol", value: "amqp:rejected:list" },
          { type: "symbol", value: "amqp:released:list" },
          { type: "symbol", value: "amqp:modified:list" },
        ],
      },
      capabilityArray,
    );
  } else {
    fields.push(capabilityArray);
  }
  return {
    type: "described",
    descriptor: { type: "ulong", value: BigInt(descriptor) },
    value: { type: "list", value: fields },
  };
}

function createAmqp10DynamicNodeProperties(): Amqp10Value {
  return {
    type: "map",
    value: [
      [
        { type: "symbol", value: "lifetime-policy" },
        {
          type: "described",
          descriptor: { type: "symbol", value: "amqp:delete-on-close:list" },
          value: { type: "list", value: [] },
        },
      ],
      [
        { type: "symbol", value: "supported-dist-modes" },
        {
          type: "array",
          elementType: "symbol",
          value: [{ type: "symbol", value: "move" }],
        },
      ],
    ],
  };
}

function readAmqp10StreamConsumerOptions(sourceValue: Amqp10Value | undefined): Amqp10StreamConsumerOptions {
  if (sourceValue === undefined || sourceValue.type === "null") {
    return { consumer: {} };
  }
  if (
    sourceValue.type !== "described"
    || sourceValue.descriptor.type !== "ulong"
    || sourceValue.descriptor.value !== 0x28n
    || sourceValue.value.type !== "list"
  ) {
    throw new RangeError("AMQP 1.0 stream source has an invalid terminus type");
  }

  const filters = sourceValue.value.value[7];
  if (filters === undefined || filters.type !== "map") {
    return { consumer: {} };
  }

  let streamOffsetSpec: RabbitMqStreamOffsetSpec | undefined;
  let streamFilterValues: string[] | undefined;
  let streamMatchUnfiltered: boolean | undefined;
  const propertyFilters: RabbitMqAmqp10PropertyFilter[] = [];
  const propertyFilterSections = new Set<RabbitMqAmqp10PropertyFilter["section"]>();
  let sqlFilter: RabbitMqAmqp10SqlFilter | undefined;
  const effectiveFilters: (readonly [Amqp10Value, Amqp10Value])[] = [];
  let selectedMessageFilter: "none" | "property" | "sql" = "none";
  for (const [key, filter] of filters.value) {
    if (key.type !== "symbol" || filter.type !== "described") continue;

    const propertyFilter = parseRabbitMqAmqp10PropertyFilter(filter);
    if (propertyFilter !== undefined) {
      if (
        selectedMessageFilter === "sql"
        || propertyFilterSections.has(propertyFilter.section)
      ) {
        continue;
      }
      selectedMessageFilter = "property";
      propertyFilterSections.add(propertyFilter.section);
      propertyFilters.push(propertyFilter);
      effectiveFilters.push([key, filter]);
      continue;
    }
    if (key.value === "sql-filter") {
      const parsedFilter = parseRabbitMqAmqp10SqlFilter(filter);
      if (parsedFilter === undefined || selectedMessageFilter !== "none") continue;
      sqlFilter = parsedFilter;
      selectedMessageFilter = "sql";
      effectiveFilters.push([key, filter]);
      continue;
    }
    if (filter.descriptor.type !== "symbol") continue;

    switch (filter.descriptor.value) {
      case "rabbitmq:stream-offset-spec": {
        if (key.type !== "symbol") break;
        const offsetValue = amqp10StreamOffsetValue(filter.value);
        if (offsetValue === undefined) break;
        if (streamOffsetSpec === undefined) {
          streamOffsetSpec = parseRabbitMqStreamOffsetSpec(offsetValue);
        }
        effectiveFilters.push([key, filter]);
        break;
      }
      case "rabbitmq:stream-filter": {
        if (key.type !== "symbol") break;
        const values = amqp10StreamFilterValues(filter.value);
        if (values === undefined) break;
        if (streamFilterValues === undefined) streamFilterValues = values;
        effectiveFilters.push([key, filter]);
        break;
      }
      case "rabbitmq:stream-match-unfiltered": {
        if (key.type !== "symbol" || filter.value.type !== "boolean") break;
        if (streamMatchUnfiltered === undefined) streamMatchUnfiltered = filter.value.value;
        effectiveFilters.push([key, filter]);
        break;
      }
      default:
        break;
    }
  }

  return {
    consumer: {
      ...(streamOffsetSpec === undefined ? {} : { streamOffsetSpec }),
      ...(streamFilterValues === undefined ? {} : { streamFilterValues }),
      ...(streamMatchUnfiltered === undefined ? {} : { streamMatchUnfiltered }),
      ...(propertyFilters.length === 0 ? {} : { streamAmqp10PropertyFilters: propertyFilters }),
      ...(sqlFilter === undefined ? {} : { streamAmqp10SqlFilter: sqlFilter }),
    },
    effectiveFilters: { type: "map", value: effectiveFilters },
  };
}

function amqp10StreamOffsetValue(value: Amqp10Value): AmqpFieldValue | undefined {
  switch (value.type) {
    case "string":
    case "symbol":
      return { type: "longstr", value: value.value };
    case "timestamp":
      return { type: "timestamp", value: value.value / 1_000n };
    case "ubyte":
      return { type: "unsignedByte", value: value.value as number };
    case "byte":
      return value.value < 0 ? undefined : { type: "byte", value: value.value as number };
    case "ushort":
      return { type: "unsignedShort", value: value.value as number };
    case "short":
      return value.value < 0 ? undefined : { type: "short", value: value.value as number };
    case "uint":
      return { type: "unsignedInt", value: value.value as number };
    case "int":
      return value.value < 0 ? undefined : { type: "signedInt", value: value.value as number };
    case "ulong":
    case "long":
      return BigInt(value.value) < 0n ? undefined : { type: "long", value: BigInt(value.value) };
    default:
      return undefined;
  }
}

function amqp10StreamFilterValues(value: Amqp10Value): string[] | undefined {
  if (value.type === "string") return [value.value];
  if (value.type === "list") {
    return value.value.flatMap((item) => item.type === "string" ? [item.value] : []);
  }
  return undefined;
}

function readAmqp10TerminusRequest(
  value: Amqp10Value | undefined,
  expectedDescriptor: number,
  fieldName: string,
): Amqp10TerminusRequest {
  if (value === undefined || value.type === "null") {
    return { address: undefined, durable: 0, dynamic: false, capabilities: [] };
  }
  if (
    value.type !== "described"
    || value.descriptor.type !== "ulong"
    || value.descriptor.value !== BigInt(expectedDescriptor)
    || value.value.type !== "list"
  ) {
    throw new RangeError("AMQP 1.0 " + fieldName + " has an invalid terminus type");
  }
  const fields = value.value.value;
  const addressValue = fields[0];
  let address: string | null | undefined;
  if (addressValue === undefined) {
    address = undefined;
  } else if (addressValue.type === "null") {
    address = null;
  } else if (addressValue.type === "string") {
    address = addressValue.value;
  } else {
    throw new RangeError("AMQP 1.0 " + fieldName + " address must be a string or null");
  }
  const durable = readOptionalAmqp10Ubyte(fields[1], 0, fieldName + " durable");
  if (durable > 2) {
    throw new RangeError("AMQP 1.0 " + fieldName + " durable value is invalid");
  }
  const dynamic = readOptionalAmqp10Boolean(fields[4], false, fieldName + " dynamic");
  const capabilitiesValue = fields[expectedDescriptor === 0x28 ? 10 : 6];
  let capabilities: string[] = [];
  if (capabilitiesValue !== undefined && capabilitiesValue.type !== "null") {
    if (capabilitiesValue.type !== "array" || capabilitiesValue.elementType !== "symbol") {
      throw new RangeError("AMQP 1.0 " + fieldName + " capabilities must be an array of symbols");
    }
    capabilities = capabilitiesValue.value.map((capability) => {
      if (capability.type !== "symbol") {
        throw new RangeError("AMQP 1.0 " + fieldName + " capabilities must contain symbols");
      }
      return capability.value;
    });
  }
  return { address, durable, dynamic, capabilities };
}

function amqp10QueueAddress(queueName: string): string {
  return "/queues/" + encodeURIComponent(queueName);
}

function readAmqp10Boolean(value: Amqp10Value | undefined, fieldName: string): boolean {
  if (value?.type !== "boolean") {
    throw new Amqp10ProtocolError("Expected an AMQP 1.0 boolean for " + fieldName);
  }
  return value.value;
}

function readOptionalAmqp10Boolean(value: Amqp10Value | undefined, fallback: boolean, fieldName: string): boolean {
  if (value === undefined || value.type === "null") return fallback;
  return readAmqp10Boolean(value, fieldName);
}

function readOptionalAmqp10Ubyte(value: Amqp10Value | undefined, fallback: number, fieldName: string): number {
  if (value === undefined || value.type === "null") return fallback;
  if (value.type !== "ubyte" || typeof value.value !== "number") {
    throw new Amqp10ProtocolError("Expected an AMQP 1.0 ubyte for " + fieldName);
  }
  return value.value;
}

function readOptionalAmqp10Uint(value: Amqp10Value | undefined, fallback: number, fieldName: string): number {
  if (value === undefined || value.type === "null") return fallback;
  return readAmqp10UnsignedInteger(value, fieldName, "uint");
}

function makeAmqp10Outcome(outcome: "accepted" | "released"): Amqp10Value {
  return {
    type: "described",
    descriptor: { type: "ulong", value: outcome === "accepted" ? 0x24n : 0x26n },
    value: { type: "list", value: [] },
  };
}

function makeAmqp10Rejected(condition: string, description: string): Amqp10Value {
  return {
    type: "described",
    descriptor: { type: "ulong", value: 0x25n },
    value: { type: "list", value: [createAmqp10Error(condition, description)] },
  };
}

function readAmqp10ModifiedOutcome(value: Amqp10Value | undefined): {
  readonly deliveryFailed: boolean;
  readonly undeliverableHere: boolean;
  readonly annotations: readonly (readonly [Amqp10Value, Amqp10Value])[];
} {
  if (
    value?.type !== "described"
    || value.descriptor.type !== "ulong"
    || value.descriptor.value !== 0x27n
    || value.value.type !== "list"
  ) {
    throw new Amqp10ProtocolError("Expected an AMQP 1.0 modified outcome");
  }
  const fields = value.value.value;
  const annotations = fields[2];
  if (annotations !== undefined && annotations.type !== "null" && annotations.type !== "map") {
    throw new Amqp10ProtocolError("AMQP 1.0 modified message-annotations must be a map");
  }
  return {
    deliveryFailed: readOptionalAmqp10Boolean(fields[0], false, "modified delivery-failed"),
    undeliverableHere: readOptionalAmqp10Boolean(fields[1], false, "modified undeliverable-here"),
    annotations: annotations?.type === "map" ? annotations.value : [],
  };
}

function readAmqp10DeferredTokens(value: Amqp10Value | undefined): readonly string[] {
  if (value === undefined || value.type === "null") return [];
  if (value.type !== "map") {
    throw new Amqp10ProtocolError("AMQP 1.0 flow properties must be a map");
  }
  const property = value.value.find(([key]) => (
    key.type === "symbol" && key.value === "rabbitmq:deferral-tokens"
  ));
  if (property === undefined) return [];
  const tokens = property[1];
  if (tokens.type !== "array" || tokens.elementType !== "string") {
    throw new Amqp10ProtocolError("rabbitmq:deferral-tokens must be an AMQP array of strings");
  }
  const values: string[] = [];
  for (const token of tokens.value) {
    if (token.type !== "string") {
      throw new Amqp10ProtocolError("rabbitmq:deferral-tokens must contain only strings");
    }
    if (Buffer.byteLength(token.value, "utf8") > 256) {
      throw new Amqp10ProtocolError("RabbitMQ AMQP 1.0 deferral tokens are limited to 256 UTF-8 bytes");
    }
    values.push(token.value);
  }
  return values;
}

function readRabbitMqAmqp10Deferral(message: BrokerMessage): {
  readonly token?: string;
  readonly deliveryTime?: bigint;
} {
  let token: string | undefined;
  let deliveryTime: bigint | undefined;
  if (message.amqp10Message !== undefined) {
    for (const [key, value] of decodeAmqp10Message(message.amqp10Message).annotations ?? []) {
      if (key.type !== "symbol") continue;
      if (key.value === "x-opt-deferral-token" && value.type === "string") {
        token = Buffer.byteLength(value.value, "utf8") <= 256 ? value.value : undefined;
      } else if (key.value === "x-opt-delivery-time") {
        deliveryTime = amqp10IntegerMilliseconds(value);
      }
    }
  }
  for (const [name, value] of message.properties.headers ?? []) {
    if (token === undefined && name === "x-opt-deferral-token" && value.type === "longstr") {
      const candidate = typeof value.value === "string"
        ? value.value
        : decodeUtf8Token(value.value);
      token = candidate !== undefined && Buffer.byteLength(candidate, "utf8") <= 256 ? candidate : undefined;
    } else if (deliveryTime === undefined && name === "x-opt-delivery-time") {
      const candidate = value.type === "timestamp"
        ? value.value * 1_000n
        : value.type === "long"
          ? value.value
          : value.type === "unsignedInt"
            ? BigInt(value.value)
            : undefined;
      if (candidate !== undefined) deliveryTime = candidate;
    }
  }
  return {
    ...(token === undefined ? {} : { token }),
    ...(deliveryTime === undefined ? {} : { deliveryTime }),
  };
}

function amqp10IntegerMilliseconds(value: Amqp10Value): bigint | undefined {
  if (value.type === "timestamp") return value.value;
  if (
    value.type === "ubyte"
    || value.type === "byte"
    || value.type === "ushort"
    || value.type === "short"
    || value.type === "uint"
    || value.type === "int"
    || value.type === "ulong"
    || value.type === "long"
  ) {
    const integer = typeof value.value === "bigint" ? value.value : BigInt(value.value);
    return integer >= 0n ? integer : undefined;
  }
  return undefined;
}

function decodeUtf8Token(value: Uint8Array): string | undefined {
  const bytes = Buffer.from(value);
  const decoded = bytes.toString("utf8");
  return Buffer.from(decoded, "utf8").equals(bytes) ? decoded : undefined;
}

function amqp10OutcomeName(value: Amqp10Value | undefined): "accepted" | "released" | "rejected" | "modified" {
  if (value === undefined || value.type === "null") return "accepted";
  if (value.type !== "described" || value.descriptor.type !== "ulong") return "rejected";
  switch (value.descriptor.value) {
    case 0x24n: return "accepted";
    case 0x26n: return "released";
    case 0x27n: return "modified";
    case 0x25n: return "rejected";
    default: return "rejected";
  }
}

function amqp10ConditionForError(error: unknown): string {
  const replyCode = error instanceof BrokerOperationError || error instanceof ChannelFault
    ? error.replyCode
    : undefined;
  if (replyCode === 403 || replyCode === 530) return "amqp:unauthorized-access";
  if (replyCode === 404) return "amqp:not-found";
  if (replyCode === 405) return "amqp:resource-locked";
  if (replyCode === 406) return "amqp:precondition-failed";
  if (replyCode === 540) return "amqp:not-implemented";
  if (replyCode === 541) return "amqp:resource-limit-exceeded";
  if (error instanceof RangeError || error instanceof TypeError) return "amqp:invalid-field";
  return "amqp:internal-error";
}

function amqp10ManagementLinkKind(
  remoteRole: boolean,
  sourceAddress: string | null | undefined,
  targetAddress: string | null | undefined,
): "request" | "response" | undefined {
  if (!remoteRole && targetAddress === "/management") return "request";
  if (remoteRole && sourceAddress === "/management") return "response";
  return undefined;
}

function hasAmqp10PairedLinkProperty(value: Amqp10Value | undefined): boolean {
  return value?.type === "map" && value.value.some(([key, propertyValue]) => (
    key.type === "symbol"
    && key.value === "paired"
    && propertyValue.type === "boolean"
    && propertyValue.value
  ));
}

function amqp10LinkUsesQueue(link: Amqp10LinkState, queueName: string): boolean {
  return (link.source?.kind === "queue" && link.source.queue === queueName)
    || (link.target?.kind === "queue" && link.target.queue === queueName);
}

function findAmqp10UnsettledDelivery(
  session: Amqp10SessionState,
  deliveryId: number,
): { readonly link: Amqp10LinkState; readonly delivery: Amqp10LinkDelivery } | undefined {
  for (const link of session.links.values()) {
    const delivery = link.unsettled.get(deliveryId);
    if (delivery !== undefined) return { link, delivery };
  }
  return undefined;
}

function findAmqp10PendingInboundOutcome(
  session: Amqp10SessionState,
  deliveryId: number,
): { readonly link: Amqp10LinkState; readonly outcome: Amqp10Value } | undefined {
  for (const link of session.links.values()) {
    const outcome = link.pendingInboundOutcomes.get(deliveryId);
    if (outcome !== undefined) return { link, outcome };
  }
  return undefined;
}

function readAmqplainCredentials(response: Buffer): { username: string; password: string } | undefined {
  try {
    const tableBuffer = Buffer.allocUnsafe(response.byteLength + 4);
    tableBuffer.writeUInt32BE(response.byteLength, 0);
    response.copy(tableBuffer, 4);
    const decoded = decodeFieldTable(tableBuffer);
    if (decoded.bytesRead !== tableBuffer.byteLength) {
      return undefined;
    }
    const login = decoded.entries.find(([name]) => name === "LOGIN")?.[1];
    const password = decoded.entries.find(([name]) => name === "PASSWORD")?.[1];
    if (login?.type !== "longstr" || password?.type !== "longstr") {
      return undefined;
    }
    return {
      username: typeof login.value === "string" ? login.value : Buffer.from(login.value).toString("utf8"),
      password: typeof password.value === "string"
        ? password.value
        : Buffer.from(password.value).toString("utf8"),
    };
  } catch {
    return undefined;
  }
}

function readCertificateSubjectAltName(
  subjectAltName: string | undefined,
  type: "dns" | "ip" | "email" | "uri",
  index: number,
): string | undefined {
  if (subjectAltName === undefined) {
    return undefined;
  }
  const labelByType = {
    dns: "dns",
    ip: "ip address",
    email: "email",
    uri: "uri",
  } as const;
  const wantedLabel = labelByType[type];
  const matchingValues: string[] = [];
  for (const entry of splitSubjectAltNameEntries(subjectAltName)) {
    const separator = entry.indexOf(":");
    if (separator < 0 || entry.slice(0, separator).trim().toLowerCase() !== wantedLabel) {
      continue;
    }
    const rawValue = entry.slice(separator + 1).trim();
    let value = rawValue;
    if (rawValue.startsWith('"')) {
      try {
        const parsed: unknown = JSON.parse(rawValue);
        if (typeof parsed !== "string") {
          continue;
        }
        value = parsed;
      } catch {
        continue;
      }
    }
    if (value.length > 0) {
      matchingValues.push(value);
    }
  }
  return matchingValues[index];
}

function splitSubjectAltNameEntries(subjectAltName: string): string[] {
  const entries: string[] = [];
  let entryStart = 0;
  let quoted = false;
  let escaped = false;
  for (let index = 0; index < subjectAltName.length; index += 1) {
    const character = subjectAltName[index];
    if (character === undefined) {
      continue;
    }
    if (quoted && escaped) {
      escaped = false;
      continue;
    }
    if (quoted && character === "\\") {
      escaped = true;
      continue;
    }
    if (character === '"') {
      quoted = !quoted;
      continue;
    }
    if (character === "," && !quoted) {
      entries.push(subjectAltName.slice(entryStart, index).trim());
      entryStart = index + 1;
    }
  }
  entries.push(subjectAltName.slice(entryStart).trim());
  return entries;
}

function negotiateLimit(serverValue: number, clientValue: number): number {
  if (serverValue === 0) return clientValue;
  if (clientValue === 0) return serverValue;
  return Math.min(serverValue, clientValue);
}

function negotiateHeartbeat(serverValue: number, clientValue: number): number {
  if (serverValue === 0 || clientValue === 0) {
    return Math.max(serverValue, clientValue);
  }
  return Math.min(serverValue, clientValue);
}

function isLoopback(address: string | undefined): boolean {
  if (address === undefined) {
    return false;
  }
  const addressType = isIP(address);
  if (addressType === 0) {
    return false;
  }
  return LOOPBACK_ADDRESSES.check(address, addressType === 4 ? "ipv4" : "ipv6");
}

function formatManagementPeerAddress(address: string, port: number): string {
  return isIP(address) === 6 ? "[" + address + "]:" + String(port) : address + ":" + String(port);
}

function withTimeout<T>(promise: Promise<T>, timeoutMs: number, message: string): Promise<T> {
  if (timeoutMs <= 0) {
    return promise;
  }
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(message)), timeoutMs);
    timer.unref();
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error: unknown) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

function writeSocket(socket: Socket, bytes: Buffer): Promise<void> {
  if (socket.destroyed || !socket.writable) {
    return Promise.reject(new Error("AMQP socket is closed"));
  }
  return new Promise<void>((resolve, reject) => {
    socket.write(bytes, (error) => {
      if (error) {
        reject(error);
      } else {
        resolve();
      }
    });
  });
}
