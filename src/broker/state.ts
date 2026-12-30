import { createHash, randomUUID } from "node:crypto";
import { decodeContentHeader, type AmqpBasicProperties } from "../protocol/amqp091/content.js";
import type { AmqpFieldEntry, AmqpFieldTable, AmqpFieldValue } from "../protocol/amqp091/field-table.js";
import { setAmqp10MessageAnnotations } from "../protocol/amqp10/index.js";
import { erlangPhash2, jumpConsistentHash, type ErlangHashTerm } from "./consistent-hash.js";
import { modulusHashForRoutingKeys } from "./modulus-hash.js";
import {
  decodeQuorumQueueCommand,
  encodeQuorumQueueCommand,
  QuorumQueueStateMachine,
  QuorumQueueStateMachineError,
  type QuorumDelayedRetryOptions,
} from "./quorum-queue.js";
import {
  decodeRabbitMqStreamQueueCommand,
  encodeRabbitMqStreamQueueCommand,
  RabbitMqStreamQueueStateMachine,
  type RabbitMqStreamEntry,
  type RabbitMqStreamOffsetSpec,
  type RabbitMqStreamQueueOptions,
} from "./stream-queue.js";
import {
  createRabbitMqRaftRequestId,
  isTransientRaftError,
  RabbitMqRaftGroupUnavailableError,
  RabbitMqRaftNotLeaderError,
} from "./raft-cluster.js";
import type {
  RabbitMqRaftAppliedValue,
  RabbitMqRaftGroup,
  RabbitMqRaftGroupOptions,
  RabbitMqRaftMember,
  RabbitMqRaftNode,
  RabbitMqRaftProposalResult,
} from "./raft-cluster.js";
import type {
  RabbitMqAmqp10SoleConnectionOwner,
  RabbitMqAmqp10SoleConnectionPolicy,
  RabbitMqAmqp10SoleConnectionProbe,
} from "./amqp10-sole-connection.js";
import {
  applyJournalEvent,
  createEmptySnapshot,
  decodeStoredMessage,
  decodeStoredFieldTable,
  encodeStoredFieldTable,
  encodeStoredMessage,
  restoreExchangeOptions,
  restoreExchangePolicyBaseArguments,
  restoreQueueOptions,
  restoreQueuePolicyBaseArguments,
  storeExchangeOptions,
  storeQueueOptions,
  type DurableBrokerSnapshot,
  type DurableJournal,
  type DurableJournalEvent,
  type DurableJournalMutation,
  type StoredPendingDeadLetter,
  type StoredQueue,
  type StoredExchangeBinding,
  type StoredMessage,
  type StoredStreamEntry,
  type StoredExchange,
  type StoredQueueBinding,
} from "./persistence.js";
import { BrokerOperationError } from '../error-definitions.js';
import {
  matchesRabbitMqAmqp10PropertyFilters,
  type RabbitMqAmqp10PropertyFilter,
} from "./amqp10-stream-filter.js";
import {
  matchesRabbitMqAmqp10SqlFilter,
  type RabbitMqAmqp10SqlFilter,
} from "./amqp10-sql-filter.js";


export const RESET_FAILED_INITIALIZATION = Symbol("resetFailedInitialization");
export const DIRECT_REPLY_TO_QUEUE = "amq.rabbitmq.reply-to";

export function createServerNamedQueueName(prefix = "amq.gen"): string {
  const guid = Buffer.from(randomUUID().replace(/-/g, ""), "hex").toString("base64url");
  return prefix + "-" + guid;
}

export function isDirectReplyToQueueName(name: string): boolean {
  return name === DIRECT_REPLY_TO_QUEUE || isDirectReplyToRoute(name);
}

export function isDirectReplyToRoute(name: string): boolean {
  const prefix = DIRECT_REPLY_TO_QUEUE + ".";
  return name.startsWith(prefix) && name.length > prefix.length;
}

export interface BrokerTraceContext {
  readonly connectionName?: string;
  readonly channelNumber?: number;
  readonly username?: string;
}

export const RABBITMQ_FIREHOSE_EXCHANGE = "amq.rabbitmq.trace";

// Object spreads preserve this key for modified AMQP 1.0 deliveries. It stays
// off the wire and out of the journal, and does not retain a deleted queue.
const queueGeneration = Symbol("queueGeneration");

export interface BrokerMessage {
  [queueGeneration]?: symbol | string;
  readonly id: string;
  readonly body: Buffer;
  readonly properties: AmqpBasicProperties;
  readonly amqp10Message?: Buffer;
  readonly exchange: string;
  readonly routingKey: string;
  redelivered: boolean;
  deliveryAttempted: boolean;
  enqueuedAt?: bigint;
  messageExpiresAt?: bigint;
  queueTtlExpiresAt?: bigint;
  expiresAt?: bigint;
  quorumReadyAt?: bigint;
  quorumDeferralToken?: string;
  streamOffset?: bigint;
  streamTimestampMs?: bigint;
  immediateDeliveryAllowed?: boolean;
  quorumReturned?: boolean;
  quorumDelivery?: { readonly deliveryId: string; readonly consumerId: string };
}

export interface ExchangeOptions {
  readonly type: string;
  readonly durable: boolean;
  readonly autoDelete: boolean;
  readonly internal: boolean;
  readonly arguments: AmqpFieldTable;
}

export interface QueueOptions {
  readonly durable: boolean;
  readonly exclusive: boolean;
  readonly autoDelete: boolean;
  readonly arguments: AmqpFieldTable;
}

export type QueueOverflow = "drop-head" | "reject-publish" | "reject-publish-dlx";

export interface BrokerConsumer {
  readonly tag: string;
  readonly deliveryOwnerId?: string;
  readonly traceContext?: BrokerTraceContext;
  readonly noAck: boolean;
  readonly exclusive: boolean;
  readonly priority: bigint;
  readonly directReplyToRoute?: string;
  readonly streamOffsetSpec?: RabbitMqStreamOffsetSpec;
  readonly streamFilterValues?: readonly string[];
  readonly streamMatchUnfiltered?: boolean;
  readonly streamAmqp10PropertyFilters?: readonly RabbitMqAmqp10PropertyFilter[];
  readonly streamAmqp10SqlFilter?: RabbitMqAmqp10SqlFilter;
  streamNextOffset?: bigint;
  streamAcknowledgedOffset?: bigint;
  streamOutstandingOffsets?: Set<bigint>;
  streamAcknowledgedOffsets?: Set<bigint>;
  streamRedeliveryOffsets?: Set<bigint>;
  isRegistered?(): boolean;
  hasOutstandingDeliveries?(): boolean;
  canReceive(): boolean;
  /** How many more messages the consumer can take while `canReceive` is true. One if absent. */
  availableDeliveries?(): number;
  isConnected(): boolean;
  beginDelivery(): void;
  deliver(queueName: string, message: BrokerMessage): Promise<void>;
  endDelivery(): void;
  cancel(): void;
}

export interface BrokerPublishResult {
  readonly destinations: readonly string[];
  /** Whether a full queue refused the message. Not final before `persisted`, if that is set. */
  readonly rejected: boolean;
  /** For stream publishers. Absent when only the leader of the stream can tell, and has not yet. */
  readonly deduplicated?: boolean;
  /**
   * Set with `deferPersistence` when the message was stored: resolves once it is on disk.
   * The publisher must not be told that the message is safe before that.
   */
  readonly persisted?: Promise<{ readonly rejected: boolean }>;
}

interface ReplicationResult {
  readonly deduplicated: boolean;
  readonly rejected: boolean;
}

/** Beyond this, publishers wait for a majority of the queue members before they send more. */
const MAX_UNCONFIRMED_PUBLISHES = 2_048;
const MAX_UNCONFIRMED_PUBLISH_BYTES = 16 * 1024 * 1024;
/** Messages that one consumer of a replicated queue gets at a time, at most. */
const MAX_MESSAGES_PER_CLAIM = 256;
const MAX_DELIVERIES_PER_SETTLEMENT = 1_024;
const CLUSTER_COMMAND_TIMEOUT_MS = 10_000;

type ClusterCommandMetadata = Parameters<RabbitMqRaftGroupOptions["onApply"]>[1];

export interface BrokerPublishOptions {
  /** Return when the message is routed, and leave waiting for the disk to the caller. */
  readonly deferPersistence?: boolean;
}

export interface BrokerStreamPublisherSequence {
  readonly reference: string;
  readonly stream: string;
  readonly publishingId: bigint;
}

export { BrokerOperationError } from '../error-definitions.js';

interface ExchangeBinding {
  readonly destination: string;
  readonly routingKey: string;
  readonly arguments: AmqpFieldTable;
}

interface QueueBinding {
  readonly queueName: string;
  readonly routingKey: string;
  readonly arguments: AmqpFieldTable;
}

interface ModulusHashDestination {
  readonly kind: "exchange" | "queue";
  readonly name: string;
}

type ConsistentHashSource =
  | { readonly kind: "routing-key" }
  | { readonly kind: "header"; readonly name: string }
  | { readonly kind: "property"; readonly name: "correlation_id" | "message_id" | "timestamp" };

export interface ExchangeRecord {
  readonly name: string;
  options: ExchangeOptions;
  readonly policyBaseArguments: AmqpFieldTable;
  hasHadBinding: boolean;
  readonly queueBindings: QueueBinding[];
  readonly exchangeBindings: ExchangeBinding[];
  readonly consistentHashRing: ModulusHashDestination[];
  readonly consistentHashSource: ConsistentHashSource | undefined;
}

interface PendingSettlements {
  readonly deliveryIds: Map<string, string[]>;
  readonly settled: Promise<void>;
  readonly resolve: (settled: Promise<void>) => void;
}

interface QueueReplicas {
  readonly groupId: string;
  readonly memberIds: readonly string[] | undefined;
  readonly localGroup: RabbitMqRaftGroup | undefined;
}

interface QuorumQueueCounts {
  readonly readyCount: number;
  readonly delayedCount: number;
  readonly unacknowledgedCount: number;
  readonly activeConsumerId: string | null;
}

export interface QueueRecord {
  readonly [queueGeneration]: symbol | string;
  readonly name: string;
  options: QueueOptions;
  readonly policyBaseArguments: AmqpFieldTable;
  readonly queueType: "classic" | "quorum" | "stream";
  stream: RabbitMqStreamQueueOptions | undefined;
  readonly quorumStateMachine: QuorumQueueStateMachine | undefined;
  readonly streamStateMachine: RabbitMqStreamQueueStateMachine | undefined;
  quorumGroupId?: string;
  quorumMemberIds?: readonly string[];
  quorumMembershipIndex?: number;
  quorumLeaderId?: string;
  quorumAppliedIndex?: number;
  quorumActiveConsumerId?: string;
  streamGroupId?: string;
  streamMemberIds?: readonly string[];
  streamLeaderId?: string;
  streamAppliedIndex?: number;
  streamSingleActiveNextOffset?: bigint;
  readonly maxPriority: number | undefined;
  maxLength: bigint | undefined;
  maxLengthBytes: bigint | undefined;
  deliveryLimit: bigint;
  delayedRetry: QuorumDelayedRetryOptions | undefined;
  overflow: QueueOverflow;
  deadLetterStrategy: "at-most-once" | "at-least-once";
  readonly singleActiveConsumer: boolean;
  readonly ownerConnectionId?: string;
  readonly messages: BrokerMessage[];
  readyBytes: bigint;
  readonly persistentMessages: MessageIndex;
  /** No ready or delayed message of a quorum queue expires before this time. Unset when none can expire. */
  quorumNextExpiry?: bigint | undefined;
  /** When the expiration timer fires. */
  expirationTimerAt?: bigint | undefined;
  /** The size of a clustered quorum queue of which this node holds no replica. */
  quorumCounts?: QuorumQueueCounts;
  /** Acknowledgements that go to the queue leader together, by consumer. */
  unsentSettlements?: PendingSettlements | undefined;
  /** Commands for the queue leader that wait until there is one, and the number of commands so far. */
  waitingClusterCommands?: Array<{ readonly order: number; readonly resume: () => void }> | undefined;
  clusterCommandCount?: number;
  /** Published messages that a majority has not confirmed yet, and publishers that wait for room. */
  /** Messages that a full queue dropped and that still have to go to its dead letter exchange. */
  droppedMessages?: BrokerMessage[];
  unconfirmedPublishes?: { count: number; bytes: number; waiters: Array<() => void> };
  /** Whether other nodes are being told about a change, and whether there has been another one since. */
  clusterNotification?: "running" | "again";
  /** Whether the messages here were last updated from the quorum state machine of this node. */
  followsQuorumStateMachine?: boolean;
  readonly pendingDeadLetters: StoredPendingDeadLetter[];
  readonly consumers: BrokerConsumer[];
  activeConsumer: BrokerConsumer | undefined;
  expirationTimer: NodeJS.Timeout | undefined;
  queueExpirationTimer: NodeJS.Timeout | undefined;
  deadLetterWorkerTimer: NodeJS.Timeout | undefined;
  delayedRetryTimer: NodeJS.Timeout | undefined;
  delayedMessages: BrokerMessage[];
  delayedCount: number;
  deadLetterWorkerRunning: boolean;
  queueExpiresAt: bigint | undefined;
  readonly pumpWaiters: Array<() => void>;
  hasHadConsumer: boolean;
  pumping: boolean;
  dispatchPending: boolean;
  nextConsumerIndex: number;
}

export interface BrokerStateClusterOptions {
  readonly node: RabbitMqRaftNode;
  readonly nodeId: string;
  readonly members: readonly RabbitMqRaftMember[];
  readonly virtualHost: string;
  readonly virtualHostGeneration?: string;
}

export interface BrokerStateOptions {
  readonly clustered?: boolean;
  readonly cluster?: BrokerStateClusterOptions;
  readonly getClusterQueuesForLeaderLocator?: () => readonly QueueRecord[];
  readonly allowTransientNonExclusiveQueues?: boolean;
  readonly allowDeprecatedQueueMasterLocator?: boolean;
  readonly durableStorage?: boolean;
  readonly defaultQueueType?: "classic" | "quorum" | "stream";
  readonly virtualHost?: string;
  readonly nodeName?: string;
  readonly queueLeaderLocator?: "client-local" | "balanced";
  readonly quorumMemberPlacementTag?: string;
  readonly resolveQueuePolicyArguments?: (
    queueName: string,
    queueType: QueueRecord["queueType"],
    argumentsTable: AmqpFieldTable,
  ) => AmqpFieldTable;
  readonly resolveExchangePolicyArguments?: (
    exchangeName: string,
    argumentsTable: AmqpFieldTable,
  ) => AmqpFieldTable;
  readonly getVirtualHostQueueLimit?: () => number | undefined;
  readonly isSoleConnectionActive?: (probe: RabbitMqAmqp10SoleConnectionProbe) => boolean;
  readonly onSoleConnectionDisplaced?: (owner: RabbitMqAmqp10SoleConnectionOwner) => void | Promise<void>;
}

interface QueueRuntimeOptions {
  readonly queueType: "classic" | "quorum" | "stream";
  readonly maxPriority: number | undefined;
  readonly maxLength: bigint | undefined;
  readonly maxLengthBytes: bigint | undefined;
  readonly deliveryLimit: bigint;
  readonly delayedRetry: QuorumDelayedRetryOptions | undefined;
  readonly overflow: QueueOverflow;
  readonly deadLetterStrategy: "at-most-once" | "at-least-once";
  readonly singleActiveConsumer: boolean;
  readonly stream: RabbitMqStreamQueueOptions | undefined;
}

interface QueueProjection {
  readonly queue: QueueRecord;
  originalMessageIds: Set<string>;
  readonly removedIds: Set<string>;
  readonly additions: BrokerMessage[];
  readonly enforcesLimits: boolean;
  readonly messages: BrokerMessage[];
  materialized: boolean;
  readyCount: number;
  readyBytes: bigint;
  lengthCount: number;
  lengthBytes: bigint;
}

interface PlannedQueueMessage {
  readonly queueName: string;
  readonly message: BrokerMessage;
  readonly fromClientPublish: boolean;
}

interface Amqp10SoleConnectionClaimResult {
  readonly claimed: boolean;
  readonly owner?: RabbitMqAmqp10SoleConnectionOwner;
  readonly previousOwner?: RabbitMqAmqp10SoleConnectionOwner;
}

export class BrokerState {
  defaultQueueType: QueueRuntimeOptions["queueType"];
  private firehoseEnabled = false;
  private readonly exchanges = new Map<string, ExchangeRecord>();
  private readonly queues = new Map<string, QueueRecord>();
  private readonly directReplyToConsumers = new Map<string, BrokerConsumer>();
  private readonly consumerDeliveryIds = new WeakMap<BrokerConsumer, string>();
  private readonly pendingQuorumRecovery = new Map<string, StoredMessage[]>();
  private readonly quorumGroups = new Map<string, RabbitMqRaftGroup>();
  private readonly streamGroups = new Map<string, RabbitMqRaftGroup>();
  private readonly clusterConsumerRegistrations = new Map<
    string,
    Map<string, { readonly nodeId: string; readonly groupId: string }>
  >();
  private readonly clusterConsumerQueueHistory = new Map<string, Map<string, string>>();
  private readonly clusterDeletingQueues = new Set<string>();
  private readonly amqp10SoleConnections = new Map<string, RabbitMqAmqp10SoleConnectionOwner>();
  private readonly streamOffsets = new Map<string, {
    readonly username: string;
    readonly reference: string;
    readonly stream: string;
    readonly offset: bigint;
  }>();
  private readonly streamPublisherSequences = new Map<string, {
    readonly reference: string;
    readonly stream: string;
    readonly sequence: bigint;
  }>();
  private metadataGroup: RabbitMqRaftGroup | undefined;
  private clusterInitialization: Promise<void> | undefined;
  private clusterConsumerReset: Promise<void> | undefined;
  private clusterConsumerResetComplete = false;
  private readonly pendingClusterConsumerResets = new Set<string>();
  private readonly runningSettlements = new Set<Promise<void>>();
  private readonly clusterConsumerResetAttempts = new Map<string, Promise<void>>();
  private clusterConsumerResetRetryTimer: NodeJS.Timeout | undefined;
  private journal: DurableJournal | undefined;
  private durableMutationTail: Promise<void> = Promise.resolve();
  private stopped = false;

  constructor(
    private readonly onError: (error: Error) => void = () => undefined,
    private readonly options: BrokerStateOptions = {},
  ) {
    this.defaultQueueType = options.defaultQueueType ?? "classic";
    this.addBuiltinExchange("", "direct");
    this.addBuiltinExchange("amq.direct", "direct");
    this.addBuiltinExchange("amq.fanout", "fanout");
    this.addBuiltinExchange("amq.topic", "topic");
    this.addBuiltinExchange("amq.headers", "headers");
    this.addBuiltinExchange("amq.match", "headers");
    this.addBuiltinExchange(RABBITMQ_FIREHOSE_EXCHANGE, "topic");
  }

  isTracingEnabled(): boolean {
    return this.firehoseEnabled;
  }

  setTracingEnabled(enabled: boolean): void {
    this.firehoseEnabled = enabled;
  }

  initializeCluster(): Promise<void> {
    const cluster = this.options.cluster;
    if (cluster === undefined || (this.metadataGroup !== undefined && this.clusterConsumerResetComplete)) {
      return Promise.resolve();
    }
    if (this.clusterInitialization !== undefined) {
      return this.clusterInitialization;
    }
    const operation = (async () => {
      const groupId = clusterMetadataGroupId(cluster.virtualHost, cluster.virtualHostGeneration);
      const existing = cluster.node.getGroup(groupId);
      this.metadataGroup = existing ?? await cluster.node.createGroup({
        groupId,
        members: cluster.members.map((member) => member.id),
        onApply: (command, metadata) => this.applyClusterMetadataCommand(command, metadata.replayed !== true),
      });
    })();
    this.clusterInitialization = operation;
    void operation.then(
      () => {
        if (this.clusterInitialization === operation) {
          this.clusterInitialization = undefined;
        }
      },
      () => {
        if (this.clusterInitialization === operation) {
          this.clusterInitialization = undefined;
        }
      },
    );
    return operation;
  }

  async claimAmqp10SoleConnection(
    containerId: string,
    username: string,
    connectionId: string,
    policy: RabbitMqAmqp10SoleConnectionPolicy,
  ): Promise<boolean> {
    const owner: RabbitMqAmqp10SoleConnectionOwner = {
      connectionId,
      nodeId: this.options.cluster?.nodeId ?? "local",
      username,
    };
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const current = await this.proposeAmqp10SoleConnectionClaim(containerId, owner);
      if (current.claimed) return true;
      const existing = current.owner;
      if (existing === undefined || existing.username !== username) return false;
      if (policy === "refuse-connection" && await this.isSoleConnectionOwnerActive(containerId, existing)) {
        return false;
      }
      const replacement = await this.proposeAmqp10SoleConnectionClaim(containerId, owner, existing);
      if (replacement.claimed) return true;
    }
    return false;
  }

  async releaseAmqp10SoleConnection(containerId: string, connectionId: string): Promise<void> {
    const cluster = this.options.cluster;
    if (cluster === undefined) {
      await this.transact(() => ({
        apply: () => {
          if (this.amqp10SoleConnections.get(containerId)?.connectionId === connectionId) {
            this.amqp10SoleConnections.delete(containerId);
          }
        },
      }));
      return;
    }
    try {
      await this.initializeCluster();
      const metadataGroup = this.metadataGroup;
      if (metadataGroup === undefined) return;
      await this.proposeClusterMetadata(metadataGroup, Buffer.from(JSON.stringify({
        version: 1,
        type: "soleConnection.release",
        containerId,
        connectionId,
      }), "utf8"));
    } catch (error) {
      try {
        this.onError(error instanceof Error ? error : new Error(String(error)));
      } catch {}
    }
  }

  private async proposeAmqp10SoleConnectionClaim(
    containerId: string,
    owner: RabbitMqAmqp10SoleConnectionOwner,
    expectedOwner?: RabbitMqAmqp10SoleConnectionOwner,
  ): Promise<Amqp10SoleConnectionClaimResult> {
    const cluster = this.options.cluster;
    if (cluster === undefined) {
      const result = await this.transact(() => ({
        apply: () => {
          const current = this.amqp10SoleConnections.get(containerId);
          if (expectedOwner === undefined) {
            if (current !== undefined && current.connectionId !== owner.connectionId) {
              return { claimed: false, owner: current };
            }
            this.amqp10SoleConnections.set(containerId, owner);
            return { claimed: true };
          }
          if (current === undefined || !sameAmqp10SoleConnectionOwner(current, expectedOwner)) {
            return { claimed: false, ...(current === undefined ? {} : { owner: current }) };
          }
          this.amqp10SoleConnections.set(containerId, owner);
          return { claimed: true, previousOwner: current };
        },
      }));
      if (result.previousOwner !== undefined) {
        await this.notifyAmqp10SoleConnectionDisplaced(result.previousOwner);
      }
      return result;
    }

    await this.initializeCluster();
    const metadataGroup = this.metadataGroup;
    if (metadataGroup === undefined) {
      throw new BrokerOperationError("Cluster metadata group is not available", 541);
    }
    const proposal = await this.proposeClusterMetadata(metadataGroup, Buffer.from(JSON.stringify({
      version: 1,
      type: "soleConnection.claim",
      containerId,
      owner,
      ...(expectedOwner === undefined ? {} : { expectedOwner }),
    }), "utf8"));
    const result = readAmqp10SoleConnectionClaimResult(proposal.value);
    if (result.previousOwner !== undefined) {
      try {
        await cluster.node.closeSoleConnection(result.previousOwner.nodeId, {
          connectionId: result.previousOwner.connectionId,
          containerId,
          username: result.previousOwner.username,
          virtualHost: cluster.virtualHost,
        });
      } catch (error) {
        try {
          this.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {}
      }
    }
    return result;
  }

  private async isSoleConnectionOwnerActive(
    containerId: string,
    owner: RabbitMqAmqp10SoleConnectionOwner,
  ): Promise<boolean> {
    const probe: RabbitMqAmqp10SoleConnectionProbe = {
      connectionId: owner.connectionId,
      containerId,
      username: owner.username,
      virtualHost: this.options.cluster?.virtualHost ?? "/",
    };
    try {
      return this.options.cluster === undefined
        ? this.options.isSoleConnectionActive?.(probe) ?? false
        : await this.options.cluster.node.probeSoleConnection(owner.nodeId, probe);
    } catch {
      return false;
    }
  }

  private async notifyAmqp10SoleConnectionDisplaced(
    owner: RabbitMqAmqp10SoleConnectionOwner,
  ): Promise<void> {
    try {
      await this.options.onSoleConnectionDisplaced?.(owner);
    } catch (error) {
      try {
        this.onError(error instanceof Error ? error : new Error(String(error)));
      } catch {}
    }
  }

  recoverClusterConsumersAfterStartup(): Promise<void> {
    return this.ensureClusterConsumerState();
  }

  private ensureClusterConsumerState(): Promise<void> {
    const cluster = this.options.cluster;
    if (cluster === undefined || this.clusterConsumerResetComplete) {
      return Promise.resolve();
    }
    if (this.clusterConsumerReset !== undefined) {
      return this.clusterConsumerReset;
    }
    const operation = (async () => {
      await this.initializeCluster();
      const metadataGroup = this.metadataGroup;
      if (metadataGroup === undefined) {
        throw new BrokerOperationError("Cluster metadata group is not available", 541);
      }
      await this.proposeClusterMetadata(
        metadataGroup,
        Buffer.from(JSON.stringify({ version: 1, type: "metadata.barrier" }), "utf8"),
      );
      const staleQueues = new Map<string, string>(this.clusterConsumerQueueHistory.get(cluster.nodeId) ?? []);
      for (const [queueName, registrations] of this.clusterConsumerRegistrations) {
        for (const registration of registrations.values()) {
          if (registration.nodeId === cluster.nodeId) {
            staleQueues.set(queueName, registration.groupId);
          }
        }
      }
      for (const [queueName, groupId] of staleQueues) {
        const queue = this.queues.get(queueName);
        if (queue === undefined || queue.quorumGroupId !== groupId || queue.queueType !== "quorum") {
          await this.clearClusterConsumerQueueHistory(queueName, groupId, cluster.nodeId);
          continue;
        }
        this.pendingClusterConsumerResets.add(queueName);
        try {
          await this.resetClusterConsumerNode(queue);
        } catch {
          this.scheduleClusterConsumerResetRetry();
        }
      }
      this.clusterConsumerResetComplete = true;
      if (this.pendingClusterConsumerResets.size > 0) {
        this.scheduleClusterConsumerResetRetry();
      }
    })();
    this.clusterConsumerReset = operation;
    void operation.then(
      () => {
        if (this.clusterConsumerReset === operation) {
          this.clusterConsumerReset = undefined;
        }
        this.scheduleClusterConsumerResetRetry();
      },
      () => {
        if (this.clusterConsumerReset === operation) {
          this.clusterConsumerReset = undefined;
        }
        this.scheduleClusterConsumerResetRetry();
      },
    );
    return operation;
  }

  private async proposeClusterMetadata(
    group: RabbitMqRaftGroup,
    command: Buffer,
    timeoutMs = 20_000,
  ): Promise<Awaited<ReturnType<RabbitMqRaftGroup["propose"]>>> {
    const deadline = Date.now() + timeoutMs;
    let lastError: unknown;
    while (Date.now() < deadline) {
      const remainingMs = deadline - Date.now();
      try {
        return await group.propose(command, { timeoutMs: Math.min(5_000, remainingMs) });
      } catch (error) {
        if (!isTransientRaftError(error)) {
          throw error;
        }
        lastError = error;
        await new Promise<void>((resolveDelay) => setTimeout(resolveDelay, Math.min(50, remainingMs)));
      }
    }
    if (lastError instanceof Error) {
      throw lastError;
    }
    throw new BrokerOperationError("Cluster metadata command could not reach the Raft group", 541);
  }

  private async proposeClusterTopologyCommand(
    command: Record<string, unknown>,
    fallbackMessage: string,
  ): Promise<void> {
    await this.ensureClusterConsumerState();
    const metadataGroup = this.metadataGroup;
    if (metadataGroup === undefined) {
      throw new BrokerOperationError("Cluster metadata group is not available", 541);
    }
    const proposal = await this.proposeClusterMetadata(
      metadataGroup,
      Buffer.from(JSON.stringify({ version: 1, ...command }), "utf8"),
    );
    const result = readClusterCommandResult(proposal.value, fallbackMessage);
    if (!result.ok) {
      throw new BrokerOperationError(result.message, result.replyCode);
    }
  }

  private async clearClusterConsumerQueueHistory(
    queueName: string,
    groupId: string,
    nodeId: string,
  ): Promise<void> {
    const metadataGroup = this.metadataGroup;
    if (metadataGroup === undefined) {
      throw new BrokerOperationError("Cluster metadata group is not available", 541);
    }
    const proposal = await this.proposeClusterMetadata(metadataGroup, Buffer.from(JSON.stringify({
      version: 1,
      type: "queue.consumers.reset",
      nodeId,
      name: queueName,
      groupId,
    }), "utf8"));
    if (!isRecord(proposal.value) || proposal.value.ok !== true) {
      throw new BrokerOperationError("Cluster consumer state could not be initialized", 541);
    }
  }

  async declareExchange(
    name: string,
    options: ExchangeOptions,
    passive: boolean,
    failIfExists = false,
  ): Promise<ExchangeRecord> {
    const policyBaseArguments = cloneFieldTable(options.arguments);
    const resolvePolicyArguments = this.options.resolveExchangePolicyArguments;
    if (!passive && resolvePolicyArguments !== undefined) {
      const argumentsTable = resolvePolicyArguments(name, options.arguments);
      if (argumentsTable !== options.arguments) options = { ...options, arguments: argumentsTable };
    }
    if (this.options.cluster !== undefined && (options.durable || passive)) {
      if (name.length === 0) {
        throw new BrokerOperationError("The default exchange is predeclared", 403);
      }
      validateEntityName(name, "exchange");
      if (passive) {
        await this.synchronizeClusterMetadata();
        return this.getExchange(name);
      }
      if (name.startsWith("amq.")) {
        throw new BrokerOperationError("Exchange names beginning with amq. are reserved", 403);
      }
      await this.proposeClusterTopologyCommand({
        type: "exchange.declare",
        exchange: storeExchangeOptions(name, options, false, policyBaseArguments),
        failIfExists,
      }, "Cluster exchange declaration failed");
      return this.getExchange(name);
    }
    return this.transact(() => {
      if (name.length === 0) {
        throw new BrokerOperationError("The default exchange is predeclared", 403);
      }
      validateEntityName(name, "exchange");
      const existing = this.exchanges.get(name);
      if (passive) {
        if (existing === undefined) {
          throw new BrokerOperationError("Exchange " + name + " does not exist", 404);
        }
        return { apply: () => existing };
      }
      if (name.startsWith("amq.")) {
        throw new BrokerOperationError("Exchange names beginning with amq. are reserved", 403);
      }
      if (existing !== undefined) {
        if (failIfExists) {
          throw new BrokerOperationError("Exchange " + name + " already exists", 406);
        }
        if (
          existing.options.type !== options.type
          || existing.options.durable !== options.durable
          || existing.options.autoDelete !== options.autoDelete
          || existing.options.internal !== options.internal
          || !sameTable(existing.options.arguments, options.arguments)
        ) {
          throw new BrokerOperationError("Exchange declaration does not match its existing properties", 406);
        }
        return { apply: () => existing };
      }
      if (!["direct", "fanout", "topic", "headers", "x-modulus-hash", "x-consistent-hash"].includes(options.type)) {
        throw new BrokerOperationError("Exchange type " + options.type + " is not implemented", 540);
      }
      readAlternateExchange(options.arguments);
      const consistentHashSource = options.type === "x-consistent-hash"
        ? readConsistentHashSource(options.arguments)
        : undefined;
      const exchange: ExchangeRecord = {
        name,
        options,
        policyBaseArguments,
        hasHadBinding: false,
        queueBindings: [],
        exchangeBindings: [],
        consistentHashRing: [],
        consistentHashSource,
      };
      const event = options.durable && this.journal !== undefined
        ? {
          type: "exchange.declare" as const,
          exchange: storeExchangeOptions(name, options, false, policyBaseArguments),
        }
        : undefined;
      return {
        ...(event === undefined ? {} : { event }),
        apply: () => {
          this.exchanges.set(name, exchange);
          return exchange;
        },
      };
    });
  }

  prepareQueueDeclarationOptions(options: QueueOptions): QueueOptions {
    const argumentsWithQueueType = addDefaultQueueTypeArgument(
      options.arguments,
      options,
      this.defaultQueueType,
    );
    return argumentsWithQueueType === options.arguments
      ? options
      : { ...options, arguments: argumentsWithQueueType };
  }

  private applyQueuePolicyArguments(queueName: string, options: QueueOptions): QueueOptions {
    const resolve = this.options.resolveQueuePolicyArguments;
    if (resolve === undefined) return options;
    const queueType = validateQueueArguments(options.arguments).queueType;
    const argumentsTable = resolve(queueName, queueType, options.arguments);
    return argumentsTable === options.arguments ? options : { ...options, arguments: argumentsTable };
  }

  private applyExchangePolicyArguments(exchangeName: string, options: ExchangeOptions): ExchangeOptions {
    const resolve = this.options.resolveExchangePolicyArguments;
    if (resolve === undefined) return options;
    const argumentsTable = resolve(exchangeName, options.arguments);
    return argumentsTable === options.arguments ? options : { ...options, arguments: argumentsTable };
  }

  async applyPolicyUpdates(): Promise<void> {
    for (const exchange of this.exchanges.values()) {
      const options = this.applyExchangePolicyArguments(exchange.name, {
        ...exchange.options,
        arguments: exchange.policyBaseArguments,
      });
      if (sameTable(options.arguments, exchange.options.arguments)) {
        continue;
      }
      readAlternateExchange(options.arguments);
      await this.transact(() => {
        if (this.exchanges.get(exchange.name) !== exchange) {
          return { apply: () => undefined };
        }
        const event = options.durable && this.journal !== undefined
          ? {
            type: "exchange.policy" as const,
            exchange: storeExchangeOptions(
              exchange.name,
              options,
              exchange.hasHadBinding,
              exchange.policyBaseArguments,
            ),
          }
          : undefined;
        return {
          ...(event === undefined ? {} : { event }),
          apply: () => {
            exchange.options = options;
          },
        };
      });
    }

    for (const queue of this.queues.values()) {
      const options = this.applyQueuePolicyArguments(queue.name, {
        ...queue.options,
        arguments: queue.policyBaseArguments,
      });
      const runtime = validateQueueArguments(options.arguments);
      if (runtime.queueType !== queue.queueType) {
        throw new BrokerOperationError("Queue policy changed the queue type", 406);
      }
      const optionsChanged = !sameTable(options.arguments, queue.options.arguments);
      if (!optionsChanged) {
        continue;
      }
      await this.transact(() => {
        if (this.queues.get(queue.name) !== queue) {
          return { apply: () => undefined };
        }
        const expirationChanged = readQueueExpiration(options.arguments)
          !== readQueueExpiration(queue.options.arguments);
        const messageTtlChanged = readQueueMessageTtl(options.arguments)
          !== readQueueMessageTtl(queue.options.arguments);
        const messageUpdates = messageTtlChanged
          ? this.reapplyQueueMessageTtl(queue, readQueueMessageTtl(options.arguments))
          : [];
        const queueExpiresAt = expirationChanged
          ? nextQueueExpiration(options, queue.consumers.length)
          : queue.queueExpiresAt;
        const event = queue.options.durable
          && !queue.options.exclusive
          && this.options.clustered !== true
          && this.journal !== undefined
          ? {
            type: "queue.policy" as const,
            queue: {
              ...storeQueueOptions(
                queue.name,
                options,
                queueExpiresAt,
                queue.streamStateMachine === undefined
                  ? undefined
                  : {
                    firstOffset: queue.streamStateMachine.firstOffset,
                    nextOffset: queue.streamStateMachine.nextOffset,
                  },
                queue.policyBaseArguments,
                queue.stream?.maxSegmentSizeBytes,
              ),
              ...(messageUpdates.length === 0
                ? {}
                : { messageUpdates: messageUpdates.map(encodeStoredMessage) }),
            },
          }
          : undefined;
        return {
          ...(event === undefined ? {} : { event }),
          apply: () => {
            queue.options = options;
            queue.maxLength = runtime.maxLength;
            queue.maxLengthBytes = runtime.maxLengthBytes;
            queue.deliveryLimit = runtime.deliveryLimit;
            queue.delayedRetry = runtime.delayedRetry;
            queue.overflow = runtime.overflow;
            queue.deadLetterStrategy = runtime.deadLetterStrategy;
            queue.quorumStateMachine?.updatePolicyOptions({
              deliveryLimit: runtime.deliveryLimit,
              delayedRetry: runtime.delayedRetry,
            });
            if (runtime.stream !== undefined) {
              const streamOptions = {
                ...runtime.stream,
                maxSegmentSizeBytes: queue.stream?.maxSegmentSizeBytes ?? runtime.stream.maxSegmentSizeBytes,
              };
              queue.stream = streamOptions;
              queue.streamStateMachine?.updatePolicyOptions(streamOptions);
            }
            if (messageUpdates.length > 0) {
              this.applyQueueMessageTtlUpdates(queue, messageUpdates);
            }
            if (expirationChanged) {
              this.setQueueExpiration(queue, queueExpiresAt);
            }
            this.scheduleExpiration(queue);
            if (queue.deadLetterStrategy === "at-least-once") {
              this.scheduleDeadLetterWorker(queue);
            }
          },
        };
      });
    }
  }

  private reapplyQueueMessageTtl(queue: QueueRecord, ttl: bigint | undefined): BrokerMessage[] {
    const messages = new Map<string, BrokerMessage>();
    for (const message of [...queue.messages, ...queue.delayedMessages, ...queue.persistentMessages]) {
      if (message.enqueuedAt === undefined) continue;
      const queueTtlExpiresAt = ttl === undefined ? undefined : message.enqueuedAt + ttl;
      const expiresAt = minimumTtl(message.messageExpiresAt, queueTtlExpiresAt);
      if (message.queueTtlExpiresAt === queueTtlExpiresAt && message.expiresAt === expiresAt) continue;
      const updated = { ...message };
      if (queueTtlExpiresAt === undefined) delete updated.queueTtlExpiresAt;
      else updated.queueTtlExpiresAt = queueTtlExpiresAt;
      if (expiresAt === undefined) delete updated.expiresAt;
      else updated.expiresAt = expiresAt;
      messages.set(message.id, updated);
    }
    return [...messages.values()];
  }

  private applyQueueMessageTtlUpdates(queue: QueueRecord, updates: readonly BrokerMessage[]): void {
    const messagesById = new Map(updates.map((message) => [message.id, message]));
    for (const update of updates) {
      if (queue.persistentMessages.has(update.id)) queue.persistentMessages.set(update);
    }
    const updateArray = (messages: BrokerMessage[]) => {
      for (let index = 0; index < messages.length; index += 1) {
        const message = messages[index];
        const update = message === undefined ? undefined : messagesById.get(message.id);
        if (update !== undefined) messages[index] = update;
      }
    };
    updateArray(queue.messages);
    updateArray(queue.delayedMessages);
    if (queue.quorumStateMachine !== undefined) {
      queue.quorumStateMachine.updateMessages([...queue.persistentMessages].map(encodeStoredMessage));
      this.applyQuorumSnapshot(queue, queue.quorumStateMachine.snapshot());
    }
  }

  async declareQueue(
    requestedName: string,
    options: QueueOptions,
    connectionId: string,
    passive: boolean,
    generatedName?: string,
    authorizeCreation?: () => void,
    failIfExists = false,
  ): Promise<QueueRecord> {
    const initialDeclarationOptions = passive
      ? options
      : this.prepareQueueDeclarationOptions(options);
    const policyBaseArguments = passive
      ? initialDeclarationOptions.arguments
      : cloneFieldTable(initialDeclarationOptions.arguments);
    const declarationName = requestedName.length === 0
      ? generatedName ?? this.createQueueName()
      : requestedName;
    const declarationOptions = passive
      ? initialDeclarationOptions
      : this.applyQueuePolicyArguments(declarationName, initialDeclarationOptions);
    const effectiveGeneratedName = requestedName.length === 0 ? declarationName : generatedName;
    if (
      this.options.cluster !== undefined
      && passive
      && !this.queues.has(requestedName || generatedName || "")
    ) {
      await this.synchronizeClusterMetadata();
    }
    if (
      this.options.cluster !== undefined
      && !passive
      && validateQueueArguments(declarationOptions.arguments).queueType === "quorum"
    ) {
      return this.declareClusteredQuorumQueue(
        requestedName,
        declarationOptions,
        connectionId,
        effectiveGeneratedName,
        authorizeCreation,
        policyBaseArguments,
      );
    }
    if (
      this.options.cluster !== undefined
      && !passive
      && validateQueueArguments(declarationOptions.arguments).queueType === "stream"
    ) {
      return this.declareClusteredStreamQueue(
        requestedName,
        declarationOptions,
        connectionId,
        effectiveGeneratedName,
        authorizeCreation,
        failIfExists,
        policyBaseArguments,
      );
    }
    return this.transact(() => {
      const queueOptions = declarationOptions.exclusive && declarationOptions.durable
        ? { ...declarationOptions, durable: false }
        : declarationOptions;
      const name = declarationName;
      validateEntityName(name, "queue");
      const existing = this.queues.get(name);
      if (passive) {
        if (existing === undefined) {
          throw new BrokerOperationError("Queue " + name + " does not exist", 404);
        }
        this.ensureQueueOwner(existing, connectionId);
        const expiresAt = nextQueueExpiration(existing.options, existing.consumers.length);
        const event = this.queueExpirationEvent(existing, expiresAt);
        return {
          ...(event === undefined ? {} : { event }),
          apply: () => {
            this.setQueueExpiration(existing, expiresAt);
            return existing;
          },
        };
      }
      if (requestedName.length > 0 && existing === undefined && name.startsWith("amq.")) {
        throw new BrokerOperationError("Queue names beginning with amq. are reserved", 403);
      }
      const queueRuntimeOptions = validateQueueArguments(declarationOptions.arguments);
      if (
        queueRuntimeOptions.queueType === "classic"
        && findTableValue(declarationOptions.arguments, "x-queue-master-locator") !== undefined
        && this.options.allowDeprecatedQueueMasterLocator !== true
      ) {
        throw new BrokerOperationError(
          "x-queue-master-locator requires allowDeprecatedQueueMasterLocator",
          406,
        );
      }
      if (queueRuntimeOptions.queueType === "quorum") {
        const initialGroupSize = readNonNegativeInteger(options.arguments, "x-quorum-initial-group-size");
        if (initialGroupSize !== undefined && initialGroupSize !== 1n) {
          throw new BrokerOperationError("x-quorum-initial-group-size must be 1 in single-node mode", 406);
        }
        if (!queueOptions.durable || queueOptions.exclusive || queueOptions.autoDelete) {
          throw new BrokerOperationError(
            "Quorum queues must be durable, non-exclusive, and not auto-delete",
            406,
          );
        }
      }
      if (queueRuntimeOptions.queueType === "stream") {
        if (!queueOptions.durable || queueOptions.exclusive || queueOptions.autoDelete) {
          throw new BrokerOperationError(
            "Stream queues must be durable, non-exclusive, and not auto-delete",
            406,
          );
        }
        if (this.options.durableStorage !== true) {
          throw new BrokerOperationError("Stream queues require a configured dataDirectory", 406);
        }
        if (this.options.cluster !== undefined) {
          throw new BrokerOperationError("Cluster stream queue declaration was not initialized", 541);
        }
      }
      if (existing !== undefined) {
        if (failIfExists) {
          throw new BrokerOperationError("Queue " + name + " already exists", 406);
        }
        this.ensureQueueOwner(existing, connectionId);
        if (
          existing.options.durable !== queueOptions.durable
          || existing.options.exclusive !== queueOptions.exclusive
          || existing.options.autoDelete !== queueOptions.autoDelete
          || !sameTable(existing.options.arguments, queueOptions.arguments)
        ) {
          throw new BrokerOperationError("Queue declaration does not match its existing properties", 406);
        }
        const expiresAt = nextQueueExpiration(existing.options, existing.consumers.length);
        const event = this.queueExpirationEvent(existing, expiresAt);
        return {
          ...(event === undefined ? {} : { event }),
          apply: () => {
            this.setQueueExpiration(existing, expiresAt);
            return existing;
          },
        };
      }
      if (
        queueRuntimeOptions.queueType === "classic"
        && !queueOptions.durable
        && !queueOptions.exclusive
        && this.options.allowTransientNonExclusiveQueues !== true
      ) {
        throw new BrokerOperationError(
          "Transient non-exclusive classic queues require allowTransientNonExclusiveQueues",
          406,
        );
      }
      const queueLimitError = this.virtualHostQueueLimitError();
      if (queueLimitError !== undefined) throw queueLimitError;
      authorizeCreation?.();
      const ownerConnectionId = queueOptions.exclusive ? connectionId : undefined;
      const queueExpiresAt = nextQueueExpiration(queueOptions, 0);
      const queue: QueueRecord = {
        [queueGeneration]: Symbol(name),
        name,
        options: queueOptions,
        policyBaseArguments,
        ...queueRuntimeOptions,
        quorumStateMachine: queueRuntimeOptions.queueType === "quorum"
          ? new QuorumQueueStateMachine(queueRuntimeOptions.deliveryLimit, queueRuntimeOptions.delayedRetry)
          : undefined,
        streamStateMachine: queueRuntimeOptions.stream === undefined
          ? undefined
          : new RabbitMqStreamQueueStateMachine(queueRuntimeOptions.stream),
        ...(ownerConnectionId === undefined ? {} : { ownerConnectionId }),
        messages: [],
        readyBytes: 0n,
        persistentMessages: new MessageIndex(),
        pendingDeadLetters: [],
        consumers: [],
        activeConsumer: undefined,
        expirationTimer: undefined,
        queueExpirationTimer: undefined,
        deadLetterWorkerTimer: undefined,
        delayedRetryTimer: undefined,
        delayedMessages: [],
        delayedCount: 0,
        deadLetterWorkerRunning: false,
        queueExpiresAt,
        pumpWaiters: [],
        hasHadConsumer: false,
        pumping: false,
        dispatchPending: false,
        nextConsumerIndex: 0,
      };
      const event = queueOptions.durable && !queueOptions.exclusive && this.journal !== undefined
        ? {
          type: "queue.declare" as const,
          queue: storeQueueOptions(
            name,
            queueOptions,
            queueExpiresAt,
            queue.streamStateMachine === undefined
              ? undefined
              : {
                firstOffset: queue.streamStateMachine.firstOffset,
                nextOffset: queue.streamStateMachine.nextOffset,
              },
            queue.policyBaseArguments,
            queue.stream?.maxSegmentSizeBytes,
          ),
        }
        : undefined;
      return {
        ...(event === undefined ? {} : { event }),
        apply: () => {
          this.queues.set(name, queue);
          this.scheduleQueueExpiration(queue);
          return queue;
        },
      };
    });
  }

  private virtualHostQueueLimitError(): BrokerOperationError | undefined {
    const limit = this.options.getVirtualHostQueueLimit?.();
    if (limit === undefined || limit < 0 || this.queues.size < limit) return undefined;
    const virtualHost = this.options.virtualHost ?? "/";
    return new BrokerOperationError(
      "queue limit in vhost '" + virtualHost + "' (" + String(limit) + ") is reached",
      406,
    );
  }

  private async declareClusteredQuorumQueue(
    requestedName: string,
    options: QueueOptions,
    connectionId: string,
    generatedName: string | undefined,
    authorizeCreation: (() => void) | undefined,
    policyBaseArguments: AmqpFieldTable,
  ): Promise<QueueRecord> {
    const cluster = this.options.cluster;
    if (cluster === undefined) {
      throw new Error("Cluster queue declaration requires cluster configuration");
    }
    await this.ensureClusterConsumerState();
    const metadataGroup = this.metadataGroup;
    if (metadataGroup === undefined) {
      throw new Error("Cluster metadata group is not available");
    }
    const queueOptions = options.exclusive && options.durable
      ? { ...options, durable: false }
      : options;
    const name = requestedName.length === 0 ? generatedName ?? this.createQueueName() : requestedName;
    validateEntityName(name, "queue");
    if (requestedName.length > 0 && !this.queues.has(name) && name.startsWith("amq.")) {
      throw new BrokerOperationError("Queue names beginning with amq. are reserved", 403);
    }
    if (validateQueueArguments(options.arguments).queueType !== "quorum") {
      throw new BrokerOperationError("Cluster quorum declaration received a non-quorum queue", 406);
    }
    if (!queueOptions.durable || queueOptions.exclusive || queueOptions.autoDelete) {
      throw new BrokerOperationError(
        "Quorum queues must be durable, non-exclusive, and not auto-delete",
        406,
      );
    }
    const existing = this.queues.get(name);
    if (existing !== undefined) {
      this.ensureQueueOwner(existing, connectionId);
      if (
        existing.queueType !== "quorum"
        || existing.options.durable !== queueOptions.durable
        || existing.options.exclusive !== queueOptions.exclusive
        || existing.options.autoDelete !== queueOptions.autoDelete
        || !sameTable(existing.options.arguments, queueOptions.arguments)
      ) {
        throw new BrokerOperationError("Queue declaration does not match its existing properties", 406);
      }
      return existing;
    }

    const queueRuntimeOptions = validateQueueArguments(options.arguments);
    authorizeCreation?.();
    const queuesForPlacement = this.getQueueRecordsForLeaderLocator();
    const memberIds = selectQuorumQueueMembers(
      cluster.nodeId,
      cluster.members,
      readNonNegativeInteger(options.arguments, "x-quorum-initial-group-size"),
      name,
      cluster.virtualHost,
      readQuorumMemberPlacementTag(options.arguments, this.options.quorumMemberPlacementTag),
      queuesForPlacement,
    );
    const leaderId = await selectClusterQueueLeader(
      readQueueLeaderLocator(options.arguments, this.options.queueLeaderLocator),
      "quorum",
      cluster.nodeId,
      memberIds,
      cluster.node,
      queuesForPlacement,
    );
    const groupId = clusterQuorumQueueGroupId(cluster.virtualHost, name, randomUUID());
    const queueExpiresAt = nextQueueExpiration(queueOptions, 0);
    const storedQueue: StoredQueue = {
      ...storeQueueOptions(name, queueOptions, queueExpiresAt, undefined, policyBaseArguments),
      messages: [],
    };
    const command = Buffer.from(JSON.stringify({
      version: 1,
      type: "queue.declare",
      queue: storedQueue,
      memberIds,
      groupId,
      leaderId,
    }), "utf8");
    const proposal = await this.proposeClusterMetadata(metadataGroup, command);
    const applied = readClusterQueueDeclarationResult(proposal.value);
    if (!applied.ok) {
      throw new BrokerOperationError(applied.message, applied.replyCode);
    }
    const queue = this.queues.get(name);
    if (queue === undefined || queue.queueType !== "quorum") {
      throw new BrokerOperationError("Cluster queue declaration did not create its queue", 541);
    }
    await cluster.node.getGroup(groupId)?.ensureLeader(leaderId, 10_000);
    return queue;
  }

  private async declareClusteredStreamQueue(
    requestedName: string,
    options: QueueOptions,
    connectionId: string,
    generatedName: string | undefined,
    authorizeCreation: (() => void) | undefined,
    failIfExists = false,
    policyBaseArguments: AmqpFieldTable = options.arguments,
  ): Promise<QueueRecord> {
    const cluster = this.options.cluster;
    if (cluster === undefined || this.options.durableStorage !== true) {
      throw new BrokerOperationError("Cluster stream queues require durable storage", 406);
    }
    await this.ensureClusterConsumerState();
    const metadataGroup = this.metadataGroup;
    if (metadataGroup === undefined) {
      throw new BrokerOperationError("Cluster metadata group is not available", 541);
    }
    const name = requestedName.length === 0 ? generatedName ?? this.createQueueName() : requestedName;
    validateEntityName(name, "queue");
    if (requestedName.length > 0 && !this.queues.has(name) && name.startsWith("amq.")) {
      throw new BrokerOperationError("Queue names beginning with amq. are reserved", 403);
    }
    const queueRuntimeOptions = validateQueueArguments(options.arguments);
    if (queueRuntimeOptions.queueType !== "stream" || queueRuntimeOptions.stream === undefined) {
      throw new BrokerOperationError("Cluster stream declaration received a non-stream queue", 406);
    }
    if (!options.durable || options.exclusive || options.autoDelete) {
      throw new BrokerOperationError("Stream queues must be durable, non-exclusive, and not auto-delete", 406);
    }
    const existing = this.queues.get(name);
    if (existing !== undefined) {
      if (failIfExists) {
        throw new BrokerOperationError("Queue " + name + " already exists", 406);
      }
      this.ensureQueueOwner(existing, connectionId);
      if (
        existing.queueType !== "stream"
        || existing.options.durable !== options.durable
        || existing.options.exclusive !== options.exclusive
        || existing.options.autoDelete !== options.autoDelete
        || !sameTable(existing.options.arguments, options.arguments)
      ) {
        throw new BrokerOperationError("Queue declaration does not match its existing properties", 406);
      }
      return existing;
    }

    authorizeCreation?.();
    const memberIds = selectStreamQueueMembers(
      cluster.nodeId,
      cluster.members,
      queueRuntimeOptions.stream.initialClusterSize,
      name,
      cluster.virtualHost,
    );
    const leaderId = await selectClusterQueueLeader(
      readQueueLeaderLocator(options.arguments, this.options.queueLeaderLocator),
      "stream",
      cluster.nodeId,
      memberIds,
      cluster.node,
      this.getQueueRecordsForLeaderLocator(),
    );
    const groupId = clusterQuorumQueueGroupId(cluster.virtualHost, name, randomUUID());
    const queueExpiresAt = nextQueueExpiration(options, 0);
    const storedQueue: StoredQueue = {
      ...storeQueueOptions(name, options, queueExpiresAt, {
        firstOffset: queueRuntimeOptions.stream.initialOffset,
        nextOffset: queueRuntimeOptions.stream.initialOffset,
      }, policyBaseArguments, queueRuntimeOptions.stream.maxSegmentSizeBytes),
      messages: [],
    };
    const proposal = await this.proposeClusterMetadata(metadataGroup, Buffer.from(JSON.stringify({
      version: 1,
      type: "queue.declare",
      queue: storedQueue,
      memberIds,
      groupId,
      leaderId,
    }), "utf8"));
    const applied = readClusterQueueDeclarationResult(proposal.value);
    if (!applied.ok) {
      throw new BrokerOperationError(applied.message, applied.replyCode);
    }
    const queue = this.queues.get(name);
    if (queue === undefined || queue.queueType !== "stream") {
      throw new BrokerOperationError("Cluster stream declaration did not create its queue", 541);
    }
    await cluster.node.getGroup(groupId)?.ensureLeader(leaderId, 10_000);
    return queue;
  }

  private async applyClusterMetadataCommand(
    command: Buffer,
    applyLeaderLocator = true,
  ): Promise<RabbitMqRaftAppliedValue> {
    let value: unknown;
    try {
      value = JSON.parse(command.toString("utf8")) as unknown;
    } catch {
      throw new BrokerOperationError("Cluster metadata command is not valid JSON", 541);
    }
    if (value === null || typeof value !== "object" || (value as { version?: unknown }).version !== 1) {
      throw new BrokerOperationError("Cluster metadata command has an unsupported shape", 541);
    }
    const record = value as {
      type?: unknown;
      containerId?: unknown;
      connectionId?: unknown;
      owner?: unknown;
      expectedOwner?: unknown;
      queue?: unknown;
      memberIds?: unknown;
      groupId?: unknown;
      leaderId?: unknown;
      name?: unknown;
      consumerId?: unknown;
      nodeId?: unknown;
      ifUnused?: unknown;
      ifEmpty?: unknown;
      messageCount?: unknown;
      index?: unknown;
      counts?: unknown;
      exchange?: unknown;
      binding?: unknown;
      failIfExists?: unknown;
    };
    if (record.type === "metadata.barrier") {
      return { ok: true };
    }
    if (record.type === "soleConnection.claim") {
      if (typeof record.containerId !== "string") {
        throw new BrokerOperationError("Cluster sole-connection key is invalid", 541);
      }
      const owner = readAmqp10SoleConnectionOwner(record.owner);
      const expectedOwner = record.expectedOwner === undefined
        ? undefined
        : readAmqp10SoleConnectionOwner(record.expectedOwner);
      const current = this.amqp10SoleConnections.get(record.containerId);
      if (expectedOwner === undefined) {
        if (current !== undefined && current.connectionId !== owner.connectionId) {
          return {
            claimed: false,
            owner: {
              connectionId: current.connectionId,
              nodeId: current.nodeId,
              username: current.username,
            },
          };
        }
        this.amqp10SoleConnections.set(record.containerId, owner);
        return { claimed: true };
      }
      if (current === undefined || !sameAmqp10SoleConnectionOwner(current, expectedOwner)) {
        return {
          claimed: false,
          ...(current === undefined ? {} : {
            owner: {
              connectionId: current.connectionId,
              nodeId: current.nodeId,
              username: current.username,
            },
          }),
        };
      }
      this.amqp10SoleConnections.set(record.containerId, owner);
      if (applyLeaderLocator && current.connectionId !== owner.connectionId) {
        await this.notifyAmqp10SoleConnectionDisplaced(current);
      }
      return {
        claimed: true,
        previousOwner: {
          connectionId: current.connectionId,
          nodeId: current.nodeId,
          username: current.username,
        },
      };
    }
    if (record.type === "soleConnection.release") {
      if (typeof record.containerId !== "string" || typeof record.connectionId !== "string") {
        throw new BrokerOperationError("Cluster sole-connection release is invalid", 541);
      }
      if (this.amqp10SoleConnections.get(record.containerId)?.connectionId === record.connectionId) {
        this.amqp10SoleConnections.delete(record.containerId);
      }
      return { released: true };
    }
    if (record.type === "queue.notify" && typeof record.name === "string") {
      const queue = this.queues.get(record.name);
      // Members with a replica know the queue already. Records without counts are from older versions.
      if (queue !== undefined
        && record.counts !== undefined
        && queue.quorumMemberIds?.includes(this.options.cluster?.nodeId ?? "") === false) {
        if (typeof record.index !== "number" || !Number.isSafeInteger(record.index) || record.index < 0) {
          throw new BrokerOperationError("Cluster queue notification is invalid", 541);
        }
        this.followRemoteQuorumQueue(queue, readQuorumQueueCounts(record.counts), record.index);
        this.scheduleQueueDispatch(queue);
      }
      return { ok: true };
    }
    if (record.type === "stream.notify") {
      return { ok: true };
    }
    if (record.type === "queue.consumers.reset" && typeof record.nodeId === "string") {
      const queueNames = typeof record.name === "string"
        ? [record.name]
        : [...this.clusterConsumerRegistrations.keys()];
      const changedQueues = new Set<string>();
      for (const queueName of queueNames) {
        const registrations = this.clusterConsumerRegistrations.get(queueName);
        if (registrations === undefined) {
          continue;
        }
        for (const [consumerId, registration] of registrations) {
          if (registration.nodeId === record.nodeId
            && (typeof record.groupId !== "string" || registration.groupId === record.groupId)) {
            registrations.delete(consumerId);
            changedQueues.add(queueName);
          }
        }
        if (registrations.size === 0) {
          this.clusterConsumerRegistrations.delete(queueName);
        }
      }
      const queueHistory = this.clusterConsumerQueueHistory.get(record.nodeId);
      if (queueHistory !== undefined) {
        if (typeof record.name === "string") {
          if (typeof record.groupId !== "string" || queueHistory.get(record.name) === record.groupId) {
            queueHistory.delete(record.name);
          }
        } else {
          queueHistory.clear();
        }
        if (queueHistory.size === 0) {
          this.clusterConsumerQueueHistory.delete(record.nodeId);
        }
      }
      for (const queueName of changedQueues) {
        const queue = this.queues.get(queueName);
        const groupId = queue === undefined ? undefined : clusterGroupIdForQueue(queue);
        if (queue !== undefined && groupId !== undefined
          && this.clusterConsumerCount(queueName, groupId) === 0) {
          this.setQueueExpiration(queue, nextQueueExpiration(queue.options, 0));
        }
      }
      return { ok: true };
    }
    if (record.type === "queue.consumer.add") {
      if (typeof record.name !== "string" || typeof record.groupId !== "string"
        || typeof record.consumerId !== "string" || typeof record.nodeId !== "string") {
        throw new BrokerOperationError("Cluster consumer registration is invalid", 541);
      }
      const queue = this.queues.get(record.name);
      if (queue === undefined || clusterGroupIdForQueue(queue) !== record.groupId
        || this.clusterDeletingQueues.has(record.name)) {
        return { ok: false, message: "Queue is unavailable for new consumers", replyCode: 404 };
      }
      const registrations = this.clusterConsumerRegistrations.get(record.name) ?? new Map<
        string,
        { readonly nodeId: string; readonly groupId: string }
      >();
      registrations.set(record.consumerId, { nodeId: record.nodeId, groupId: record.groupId });
      this.clusterConsumerRegistrations.set(record.name, registrations);
      const queueHistory = this.clusterConsumerQueueHistory.get(record.nodeId) ?? new Map<string, string>();
      queueHistory.set(record.name, record.groupId);
      this.clusterConsumerQueueHistory.set(record.nodeId, queueHistory);
      this.setQueueExpiration(queue, undefined);
      return { ok: true };
    }
    if (record.type === "queue.consumer.touch") {
      if (typeof record.name !== "string" || typeof record.groupId !== "string"
        || typeof record.nodeId !== "string") {
        throw new BrokerOperationError("Cluster consumer queue history is invalid", 541);
      }
      const queue = this.queues.get(record.name);
      if (queue === undefined || clusterGroupIdForQueue(queue) !== record.groupId
        || this.clusterDeletingQueues.has(record.name)) {
        return { ok: false, message: "Queue is unavailable for consumers", replyCode: 404 };
      }
      const queueHistory = this.clusterConsumerQueueHistory.get(record.nodeId) ?? new Map<string, string>();
      queueHistory.set(record.name, record.groupId);
      this.clusterConsumerQueueHistory.set(record.nodeId, queueHistory);
      return { ok: true };
    }
    if (record.type === "queue.consumer.remove") {
      if (typeof record.name !== "string" || typeof record.groupId !== "string"
        || typeof record.consumerId !== "string") {
        throw new BrokerOperationError("Cluster consumer removal is invalid", 541);
      }
      const registrations = this.clusterConsumerRegistrations.get(record.name);
      if (registrations?.get(record.consumerId)?.groupId === record.groupId) {
        registrations.delete(record.consumerId);
      }
      if (registrations?.size === 0) {
        this.clusterConsumerRegistrations.delete(record.name);
      }
      const queue = this.queues.get(record.name);
      if (queue !== undefined && clusterGroupIdForQueue(queue) === record.groupId) {
        const consumerCount = this.clusterConsumerCount(record.name, record.groupId);
        this.setQueueExpiration(queue, consumerCount === 0
          ? nextQueueExpiration(queue.options, 0)
          : undefined);
      }
      return { ok: true };
    }
    if (record.type === "queue.delete.begin") {
      if (typeof record.name !== "string" || typeof record.groupId !== "string"
        || typeof record.ifUnused !== "boolean") {
        throw new BrokerOperationError("Cluster queue deletion request is invalid", 541);
      }
      const queue = this.queues.get(record.name);
      if (queue === undefined || clusterGroupIdForQueue(queue) !== record.groupId) {
        return { ok: false, message: "Queue does not exist", replyCode: 404 };
      }
      if (record.ifUnused && this.clusterConsumerCount(record.name, record.groupId) > 0) {
        return { ok: false, message: "Queue has active consumers", replyCode: 406 };
      }
      this.clusterDeletingQueues.add(record.name);
      return { ok: true };
    }
    if (record.type === "queue.delete.abort") {
      if (typeof record.name !== "string" || typeof record.groupId !== "string") {
        throw new BrokerOperationError("Cluster queue deletion rollback is invalid", 541);
      }
      const queue = this.queues.get(record.name);
      if (queue !== undefined && clusterGroupIdForQueue(queue) === record.groupId) {
        this.clusterDeletingQueues.delete(record.name);
      }
      return { ok: true };
    }
    if (record.type === "queue.delete.commit") {
      if (typeof record.name !== "string" || typeof record.groupId !== "string"
        || typeof record.messageCount !== "number") {
        throw new BrokerOperationError("Cluster queue deletion commit is invalid", 541);
      }
      return this.applyClusterQueueDeletion(record.name, record.groupId, record.messageCount);
    }
    if (record.type === "queue.replica.members") {
      if (typeof record.name !== "string" || typeof record.groupId !== "string"
        || !Number.isSafeInteger(record.index) || (record.index as number) < 0
        || !Array.isArray(record.memberIds)
        || record.memberIds.length === 0
        || !record.memberIds.every((memberId) => typeof memberId === "string" && memberId.length > 0)
        || new Set(record.memberIds).size !== record.memberIds.length) {
        throw new BrokerOperationError("Cluster quorum replica membership is invalid", 541);
      }
      const queue = this.queues.get(record.name);
      if (queue?.queueType !== "quorum" || queue.quorumGroupId !== record.groupId) {
        throw new BrokerOperationError("Cluster quorum replica membership targets a missing queue", 541);
      }
      const memberIds = record.memberIds as string[];
      const cluster = this.options.cluster;
      if (cluster === undefined || memberIds.some((memberId) => (
        !cluster.members.some((member) => member.id === memberId)
      ))) {
        throw new BrokerOperationError("Cluster quorum replica membership contains an unknown node", 541);
      }
      const membershipIndex = record.index as number;
      if (membershipIndex < (queue.quorumMembershipIndex ?? 0)) {
        return { ok: true, stale: true };
      }
      if (membershipIndex === queue.quorumMembershipIndex
        && queue.quorumMemberIds !== undefined
        && [...queue.quorumMemberIds].sort().join("\0") !== [...memberIds].sort().join("\0")) {
        throw new BrokerOperationError("Cluster quorum replica membership index conflicts", 541);
      }
      queue.quorumMembershipIndex = membershipIndex;
      queue.quorumMemberIds = [...memberIds];
      if (queue.quorumLeaderId !== undefined && !memberIds.includes(queue.quorumLeaderId)) {
        const nextLeaderId = memberIds[0];
        if (nextLeaderId === undefined) {
          throw new BrokerOperationError("Cluster quorum replica membership has no leader", 541);
        }
        queue.quorumLeaderId = nextLeaderId;
      }
      if (!memberIds.includes(cluster.nodeId)) {
        const group = this.quorumGroups.get(record.groupId);
        this.quorumGroups.delete(record.groupId);
        if (group !== undefined) {
          await group.closeAndDeleteStorage();
        }
      }
      return { ok: true };
    }
    if (record.type === "exchange.declare") {
      if (!isStoredExchange(record.exchange) || (record.failIfExists !== undefined && typeof record.failIfExists !== "boolean")) {
        throw new BrokerOperationError("Cluster exchange declaration metadata is invalid", 541);
      }
      return this.applyClusterExchangeDeclaration(record.exchange, record.failIfExists === true);
    }
    if (record.type === "exchange.delete") {
      if (typeof record.name !== "string" || typeof record.ifUnused !== "boolean") {
        throw new BrokerOperationError("Cluster exchange deletion request is invalid", 541);
      }
      return this.applyClusterExchangeDeletion(record.name, record.ifUnused);
    }
    if (record.type === "queue.bind" || record.type === "queue.unbind") {
      if (!isStoredQueueBinding(record.binding)) {
        throw new BrokerOperationError("Cluster queue binding metadata is invalid", 541);
      }
      return this.applyClusterQueueBinding(record.binding, record.type === "queue.unbind");
    }
    if (record.type === "exchange.bind" || record.type === "exchange.unbind") {
      if (!isStoredExchangeBinding(record.binding)) {
        throw new BrokerOperationError("Cluster exchange binding metadata is invalid", 541);
      }
      return this.applyClusterExchangeBinding(record.binding, record.type === "exchange.unbind");
    }
    if (record.type !== "queue.declare") {
      throw new BrokerOperationError("Cluster metadata command has an unsupported type", 541);
    }
    if (!isStoredClusterQueue(record.queue) || !Array.isArray(record.memberIds)
      || !record.memberIds.every((memberId) => typeof memberId === "string")
      || (record.groupId !== undefined && typeof record.groupId !== "string")
      || (record.leaderId !== undefined && typeof record.leaderId !== "string")) {
      throw new BrokerOperationError("Cluster queue declaration metadata is invalid", 541);
    }
    const cluster = this.options.cluster;
    if (cluster === undefined) {
      throw new BrokerOperationError("Cluster queue declaration requires cluster configuration", 541);
    }
    const groupId = typeof record.groupId === "string"
      ? record.groupId
      : clusterQuorumQueueGroupId(cluster.virtualHost, record.queue.name);
    const memberIds = record.memberIds as string[];
    const leaderId = typeof record.leaderId === "string" ? record.leaderId : memberIds[0];
    if (leaderId === undefined || !memberIds.includes(leaderId)) {
      throw new BrokerOperationError("Cluster queue leader is not a queue member", 541);
    }
    const queueOptions = restoreQueueOptions(record.queue);
    const queueType = validateQueueArguments(queueOptions.arguments).queueType;
    if (!this.queues.has(record.queue.name)) {
      const queueLimitError = this.virtualHostQueueLimitError();
      if (queueLimitError !== undefined) {
        return { ok: false, message: queueLimitError.message, replyCode: queueLimitError.replyCode };
      }
    }
    const queue = queueType === "stream"
      ? await this.applyClusterStreamQueueDeclaration(record.queue, memberIds, groupId, leaderId, applyLeaderLocator)
      : await this.applyClusterQueueDeclaration(record.queue, memberIds, groupId, leaderId, applyLeaderLocator);
    return { ok: true, name: queue.name };
  }

  private applyClusterExchangeDeclaration(
    stored: StoredExchange,
    failIfExists: boolean,
  ): RabbitMqRaftAppliedValue {
    const policyBaseArguments = restoreExchangePolicyBaseArguments(stored);
    const options = this.applyExchangePolicyArguments(stored.name, {
      ...restoreExchangeOptions(stored),
      arguments: policyBaseArguments,
    });
    const existing = this.exchanges.get(stored.name);
    if (stored.name.length === 0 || stored.name.startsWith("amq.")) {
      return { ok: false, message: "Exchange name is reserved", replyCode: 403 };
    }
    try {
      validateEntityName(stored.name, "exchange");
      if (![
        "direct",
        "fanout",
        "topic",
        "headers",
        "x-modulus-hash",
        "x-consistent-hash",
      ].includes(options.type)) {
        return { ok: false, message: "Exchange type " + options.type + " is not implemented", replyCode: 540 };
      }
      readAlternateExchange(options.arguments);
      const consistentHashSource = options.type === "x-consistent-hash"
        ? readConsistentHashSource(options.arguments)
        : undefined;
      if (existing !== undefined) {
        if (failIfExists) {
          return { ok: false, message: "Exchange " + stored.name + " already exists", replyCode: 406 };
        }
        if (
          existing.options.type !== options.type
          || existing.options.durable !== options.durable
          || existing.options.autoDelete !== options.autoDelete
          || existing.options.internal !== options.internal
          || !sameTable(existing.options.arguments, options.arguments)
        ) {
          return { ok: false, message: "Exchange declaration does not match its existing properties", replyCode: 406 };
        }
        return { ok: true, name: stored.name };
      }
      const exchange: ExchangeRecord = {
        name: stored.name,
        options,
        policyBaseArguments,
        hasHadBinding: stored.hasHadBinding ?? false,
        queueBindings: [],
        exchangeBindings: [],
        consistentHashRing: [],
        consistentHashSource,
      };
      this.exchanges.set(stored.name, exchange);
      return { ok: true, name: stored.name };
    } catch (error) {
      return clusterCommandFailure(error, "Cluster exchange declaration failed");
    }
  }

  private applyClusterExchangeDeletion(name: string, ifUnused: boolean): RabbitMqRaftAppliedValue {
    const exchange = this.exchanges.get(name);
    if (exchange === undefined) return { ok: true };
    if (name.startsWith("amq.") || name.length === 0) {
      return { ok: false, message: "Predeclared exchanges cannot be deleted", replyCode: 403 };
    }
    if (ifUnused && this.exchangeHasBindings(exchange)) {
      return { ok: false, message: "Exchange has active bindings", replyCode: 406 };
    }
    const autoDeleteExchanges = this.planAutoDeleteExchanges(new Set(), new Set([exchange.name]));
    this.removeExchange(exchange);
    this.removeAutoDeleteExchanges(autoDeleteExchanges);
    return { ok: true };
  }

  private applyClusterQueueBinding(stored: StoredQueueBinding, remove: boolean): RabbitMqRaftAppliedValue {
    const queue = this.queues.get(stored.queueName);
    const exchange = this.exchanges.get(stored.exchangeName);
    if (remove && (queue === undefined || exchange === undefined)) return { ok: true };
    if (queue === undefined || exchange === undefined) {
      return { ok: false, message: "Queue or exchange does not exist", replyCode: 404 };
    }
    if (exchange.name.length === 0) {
      return { ok: false, message: "The default exchange cannot be bound", replyCode: 403 };
    }
    try {
      const argumentsTable = decodeStoredFieldTable(stored.arguments);
      if (!remove) validateHeaderBinding(exchange, argumentsTable);
      const consistentHashWeight = exchange.options.type === "x-consistent-hash"
        ? parseConsistentHashWeight(stored.routingKey)
        : undefined;
      const index = exchange.queueBindings.findIndex((binding) => (
        binding.queueName === stored.queueName
        && binding.routingKey === stored.routingKey
        && sameTable(binding.arguments, argumentsTable)
      ));
      if (!remove) {
        if (index !== -1) return { ok: true };
        exchange.hasHadBinding = true;
        exchange.queueBindings.push({
          queueName: stored.queueName,
          routingKey: stored.routingKey,
          arguments: argumentsTable,
        });
        if (consistentHashWeight !== undefined) {
          this.addConsistentHashDestination(exchange, { kind: "queue", name: stored.queueName }, consistentHashWeight);
        }
        return { ok: true };
      }
      if (index === -1) return { ok: true };
      const binding = exchange.queueBindings[index]!;
      const autoDeleteExchanges = this.planAutoDeleteExchanges(
        new Set(),
        new Set(),
        new Set([binding]),
        new Set(),
      );
      exchange.queueBindings.splice(index, 1);
      this.removeConsistentHashDestination(exchange, { kind: "queue", name: binding.queueName });
      this.removeAutoDeleteExchanges(autoDeleteExchanges);
      return { ok: true };
    } catch (error) {
      return clusterCommandFailure(error, "Cluster queue binding failed");
    }
  }

  private applyClusterExchangeBinding(stored: StoredExchangeBinding, remove: boolean): RabbitMqRaftAppliedValue {
    const destination = this.exchanges.get(stored.destination);
    const source = this.exchanges.get(stored.source);
    if (remove && (destination === undefined || source === undefined)) {
      return { ok: false, message: "Exchange does not exist", replyCode: 404 };
    }
    if (destination === undefined || source === undefined) {
      return { ok: false, message: "Exchange does not exist", replyCode: 404 };
    }
    if (destination.name.length === 0 || source.name.length === 0) {
      return { ok: false, message: "The default exchange cannot be bound", replyCode: 403 };
    }
    try {
      const argumentsTable = decodeStoredFieldTable(stored.arguments);
      if (!remove) validateHeaderBinding(source, argumentsTable);
      const consistentHashWeight = source.options.type === "x-consistent-hash"
        ? parseConsistentHashWeight(stored.routingKey)
        : undefined;
      const index = source.exchangeBindings.findIndex((binding) => (
        binding.destination === stored.destination
        && binding.routingKey === stored.routingKey
        && sameTable(binding.arguments, argumentsTable)
      ));
      if (!remove) {
        if (index !== -1) return { ok: true };
        source.hasHadBinding = true;
        source.exchangeBindings.push({
          destination: stored.destination,
          routingKey: stored.routingKey,
          arguments: argumentsTable,
        });
        if (consistentHashWeight !== undefined) {
          this.addConsistentHashDestination(source, { kind: "exchange", name: stored.destination }, consistentHashWeight);
        }
        return { ok: true };
      }
      if (index === -1) {
        return { ok: false, message: "Exchange binding does not exist", replyCode: 404 };
      }
      const binding = source.exchangeBindings[index]!;
      const autoDeleteExchanges = this.planAutoDeleteExchanges(
        new Set(),
        new Set(),
        new Set(),
        new Set([binding]),
      );
      source.exchangeBindings.splice(index, 1);
      this.removeConsistentHashDestination(source, { kind: "exchange", name: binding.destination });
      this.removeAutoDeleteExchanges(autoDeleteExchanges);
      return { ok: true };
    } catch (error) {
      return clusterCommandFailure(error, "Cluster exchange binding failed");
    }
  }

  private async applyClusterQueueDeclaration(
    storedQueue: StoredQueue,
    memberIds: readonly string[],
    groupId: string,
    leaderId: string,
    applyLeaderLocator = true,
  ): Promise<QueueRecord> {
    const cluster = this.options.cluster;
    if (cluster === undefined) {
      throw new Error("Cannot apply a cluster queue declaration without cluster configuration");
    }
    const current = this.queues.get(storedQueue.name);
    let queue = current;
    if (queue === undefined) {
      const policyBaseArguments = restoreQueuePolicyBaseArguments(storedQueue);
      const queueOptions = this.applyQueuePolicyArguments(storedQueue.name, {
        ...restoreQueueOptions(storedQueue),
        arguments: policyBaseArguments,
      });
      const queueRuntimeOptions = restoreStoredQueueRuntimeOptions(queueOptions, storedQueue);
      if (queueRuntimeOptions.queueType !== "quorum") {
        throw new BrokerOperationError("Cluster metadata contains a non-quorum queue", 541);
      }
      queue = {
        [queueGeneration]: groupId,
        name: storedQueue.name,
        options: queueOptions,
        policyBaseArguments,
        ...queueRuntimeOptions,
        quorumStateMachine: new QuorumQueueStateMachine(queueRuntimeOptions.deliveryLimit, queueRuntimeOptions.delayedRetry),
        streamStateMachine: undefined,
        quorumGroupId: groupId,
        quorumMemberIds: [...memberIds],
        quorumLeaderId: leaderId,
        messages: [],
        readyBytes: 0n,
        persistentMessages: new MessageIndex(),
        pendingDeadLetters: [],
        consumers: [],
        activeConsumer: undefined,
        expirationTimer: undefined,
        queueExpirationTimer: undefined,
        deadLetterWorkerTimer: undefined,
        delayedRetryTimer: undefined,
        delayedMessages: [],
        delayedCount: 0,
        deadLetterWorkerRunning: false,
        queueExpiresAt: storedQueue.expiresAt === undefined ? undefined : BigInt(storedQueue.expiresAt),
        pumpWaiters: [],
        hasHadConsumer: false,
        pumping: false,
        dispatchPending: false,
        nextConsumerIndex: 0,
      };
      this.queues.set(queue.name, queue);
      this.scheduleQueueExpiration(queue);
    } else if (queue.queueType !== "quorum") {
      throw new BrokerOperationError("Cluster queue declaration conflicts with an existing queue", 406);
    } else if (queue.quorumGroupId !== groupId) {
      throw new BrokerOperationError("Cluster queue generation does not match its declaration", 541);
    } else {
      queue.quorumLeaderId = leaderId;
    }
    if (!memberIds.includes(cluster.nodeId)) {
      return queue;
    }
    const existingGroup = cluster.node.getGroup(groupId);
    const group = existingGroup ?? await cluster.node.createGroup({
      groupId,
      members: memberIds,
      ...(applyLeaderLocator ? { firstCandidate: leaderId } : {}),
      onApply: (groupCommand, metadata) => this.applyClusterQuorumCommand(
        storedQueue.name,
        groupCommand,
        metadata,
      ),
    });
    this.quorumGroups.set(groupId, group);
    this.scheduleExpiration(queue);
    if (applyLeaderLocator) {
      void group.ensureLeader(leaderId, 10_000).catch(() => undefined);
    }
    return queue;
  }

  private async applyClusterStreamQueueDeclaration(
    storedQueue: StoredQueue,
    memberIds: readonly string[],
    groupId: string,
    leaderId: string,
    applyLeaderLocator = true,
  ): Promise<QueueRecord> {
    const cluster = this.options.cluster;
    if (cluster === undefined) {
      throw new BrokerOperationError("Cannot apply a cluster stream declaration without cluster configuration", 541);
    }
    const current = this.queues.get(storedQueue.name);
    let queue = current;
    if (queue === undefined) {
      const policyBaseArguments = restoreQueuePolicyBaseArguments(storedQueue);
      const queueOptions = this.applyQueuePolicyArguments(storedQueue.name, {
        ...restoreQueueOptions(storedQueue),
        arguments: policyBaseArguments,
      });
      const queueRuntimeOptions = restoreStoredQueueRuntimeOptions(queueOptions, storedQueue);
      if (queueRuntimeOptions.queueType !== "stream" || queueRuntimeOptions.stream === undefined) {
        throw new BrokerOperationError("Cluster metadata contains a non-stream queue", 541);
      }
      queue = {
        [queueGeneration]: groupId,
        name: storedQueue.name,
        options: queueOptions,
        policyBaseArguments,
        ...queueRuntimeOptions,
        quorumStateMachine: undefined,
        streamStateMachine: new RabbitMqStreamQueueStateMachine(queueRuntimeOptions.stream),
        streamGroupId: groupId,
        streamMemberIds: [...memberIds],
        streamLeaderId: leaderId,
        messages: [],
        readyBytes: 0n,
        persistentMessages: new MessageIndex(),
        pendingDeadLetters: [],
        consumers: [],
        activeConsumer: undefined,
        expirationTimer: undefined,
        queueExpirationTimer: undefined,
        deadLetterWorkerTimer: undefined,
        delayedRetryTimer: undefined,
        delayedMessages: [],
        delayedCount: 0,
        deadLetterWorkerRunning: false,
        queueExpiresAt: storedQueue.expiresAt === undefined ? undefined : BigInt(storedQueue.expiresAt),
        pumpWaiters: [],
        hasHadConsumer: false,
        pumping: false,
        dispatchPending: false,
        nextConsumerIndex: 0,
      };
      this.queues.set(queue.name, queue);
      this.scheduleQueueExpiration(queue);
    } else if (queue.queueType !== "stream") {
      throw new BrokerOperationError("Cluster queue declaration conflicts with an existing queue", 406);
    } else if (queue.streamGroupId !== groupId) {
      throw new BrokerOperationError("Cluster stream generation does not match its declaration", 541);
    } else {
      queue.streamLeaderId = leaderId;
    }
    if (!memberIds.includes(cluster.nodeId)) {
      return queue;
    }
    const existingGroup = cluster.node.getGroup(groupId);
    const group = existingGroup ?? await cluster.node.createGroup({
      groupId,
      members: memberIds,
      ...(applyLeaderLocator ? { firstCandidate: leaderId } : {}),
      onApply: (groupCommand, metadata) => this.applyClusterStreamCommand(
        storedQueue.name,
        groupCommand,
        metadata,
      ),
    });
    this.streamGroups.set(groupId, group);
    if (applyLeaderLocator) {
      void group.ensureLeader(leaderId, 10_000).catch(() => undefined);
    }
    return queue;
  }

  private async applyClusterQueueDeletion(
    queueName: string,
    groupId: string,
    messageCount: number,
  ): Promise<RabbitMqRaftAppliedValue> {
    if (!Number.isSafeInteger(messageCount) || messageCount < 0) {
      throw new BrokerOperationError("Cluster queue deletion count is invalid", 541);
    }
    const queue = this.queues.get(queueName);
    const group = this.quorumGroups.get(groupId) ?? this.streamGroups.get(groupId);
    if (queue !== undefined && clusterGroupIdForQueue(queue) === groupId) {
      const autoDeleteExchanges = this.planAutoDeleteExchanges(new Set([queue.name]));
      this.removeQueue(queue);
      this.removeAutoDeleteExchanges(autoDeleteExchanges);
    }
    this.clusterConsumerRegistrations.delete(queueName);
    for (const [nodeId, queueHistory] of this.clusterConsumerQueueHistory) {
      queueHistory.delete(queueName);
      if (queueHistory.size === 0) {
        this.clusterConsumerQueueHistory.delete(nodeId);
      }
    }
    this.clusterDeletingQueues.delete(queueName);
    this.quorumGroups.delete(groupId);
    this.streamGroups.delete(groupId);
    if (group !== undefined) {
      try {
        await group.closeAndDeleteStorage();
      } catch (error) {
        try {
          this.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {
          // Error reporting is isolated from queue deletion.
        }
      }
    }
    return { ok: true, messageCount };
  }

  private applyClusterQuorumCommand(
    queueName: string,
    encodedCommand: Buffer,
    { index, awaited = false }: ClusterCommandMetadata,
  ): RabbitMqRaftAppliedValue {
    const queue = this.queues.get(queueName);
    const stateMachine = queue?.quorumStateMachine;
    if (queue === undefined || stateMachine === undefined) {
      throw new BrokerOperationError("Cluster quorum command targets a missing queue", 541);
    }
    const command = decodeQuorumQueueCommand(encodedCommand);
    const reads = isQuorumQueueRead(command.type);
    // Every replica applies the command, but only the one that was asked for the contents copies them.
    let result: RabbitMqRaftAppliedValue;
    try {
      result = reads && !awaited ? null : stateMachine.apply(command);
    } catch (error) {
      // Every replica refuses the command in the same way, also when it replays its log. Only the
      // node that sent it has to know.
      if (!(error instanceof QuorumQueueStateMachineError)) throw error;
      result = { ok: false, message: error.message, replyCode: 541 };
    }
    this.followQuorumStateMachine(queue, stateMachine, index);
    if (result !== null && !reads) {
      this.scheduleQueueDispatch(queue);
    }
    return awaited ? { result: result ?? null, counts: { ...quorumQueueCounts(stateMachine) } } : null;
  }

  private hasQuorumReplica(queue: QueueRecord): boolean {
    return queue.quorumGroupId === undefined || this.quorumGroups.has(queue.quorumGroupId);
  }

  /** Updates a queue that is replicated by other nodes only. */
  private followRemoteQuorumQueue(
    queue: QueueRecord,
    counts: QuorumQueueCounts,
    index: number,
    contents?: ReturnType<QuorumQueueStateMachine["snapshot"]>,
  ): void {
    if (index < (queue.quorumAppliedIndex ?? 0)) return;
    if (contents !== undefined) this.applyQuorumSnapshot(queue, contents, index);
    queue.quorumAppliedIndex = index;
    queue.quorumCounts = counts;
    this.updateQuorumActiveConsumer(queue, counts.activeConsumerId);
  }

  private async applyQuorumQueueCommand(
    queue: QueueRecord,
    command: Parameters<typeof encodeQuorumQueueCommand>[0],
    notify = !isQuorumQueueRead(command.type),
  ): Promise<unknown> {
    if (command.type !== "consumer.resetNode" && this.pendingClusterConsumerResets.has(queue.name)) {
      await this.resetClusterConsumerNode(queue);
    }
    const stateMachine = queue.quorumStateMachine;
    if (stateMachine === undefined) {
      throw new BrokerOperationError("Queue " + queue.name + " is not a quorum queue", 541);
    }
    if (queue.quorumGroupId !== undefined) this.sendSettlements(queue);
    const encoded = encodeQuorumQueueCommand(command);
    if (queue.quorumGroupId === undefined || this.options.cluster === undefined) {
      const result = stateMachine.apply(encoded);
      this.followQuorumStateMachine(queue, stateMachine);
      if (command.type !== "delete") {
        throwQuorumCommandFailure(result);
      }
      return result;
    }
    const localGroup = this.quorumGroups.get(queue.quorumGroupId);
    const proposal = await this.proposeInOrder(
      queue,
      { groupId: queue.quorumGroupId, memberIds: queue.quorumMemberIds, localGroup },
      encoded,
    );
    if (isRepeatedCommand(proposal.value)) {
      const acknowledges = command.type === "settle" && !command.requeue;
      if (!acknowledges && !QUORUM_COMMANDS_WITHOUT_RESULT.has(command.type)) {
        throw new BrokerOperationError("The cluster carried out the queue operation, but its result was lost", 541);
      }
      return null;
    }
    if (!isRecord(proposal.value) || !Object.hasOwn(proposal.value, "result")) {
      throw new BrokerOperationError("Cluster quorum proposal result is invalid", 541);
    }
    const result = proposal.value.result;
    if (localGroup === undefined) {
      this.followRemoteQuorumQueue(
        queue,
        readQuorumQueueCounts(proposal.value.counts),
        proposal.index,
        command.type === "inspect" ? readQuorumQueueSnapshot(result) : undefined,
      );
    }
    if (command.type !== "delete") {
      throwQuorumCommandFailure(result);
    }
    if (notify && !(command.type === "claim" && (result === null || (Array.isArray(result) && result.length === 0)))) {
      this.notifyClusterQueue(queue);
    }
    return result;
  }

  private resetClusterConsumerNode(queue: QueueRecord): Promise<void> {
    const existing = this.clusterConsumerResetAttempts.get(queue.name);
    if (existing !== undefined) {
      return existing;
    }
    const cluster = this.options.cluster;
    if (cluster === undefined || queue.quorumGroupId === undefined) {
      this.pendingClusterConsumerResets.delete(queue.name);
      return Promise.resolve();
    }
    const operation = (async () => {
      await this.applyQuorumQueueCommand(queue, {
        version: 1,
        type: "consumer.resetNode",
        nodeId: cluster.nodeId,
      }, false);
      this.notifyClusterQueue(queue);
      await this.clearClusterConsumerQueueHistory(queue.name, queue.quorumGroupId as string, cluster.nodeId);
      this.pendingClusterConsumerResets.delete(queue.name);
    })();
    this.clusterConsumerResetAttempts.set(queue.name, operation);
    void operation.then(
      () => {
        if (this.clusterConsumerResetAttempts.get(queue.name) === operation) {
          this.clusterConsumerResetAttempts.delete(queue.name);
        }
      },
      () => {
        if (this.clusterConsumerResetAttempts.get(queue.name) === operation) {
          this.clusterConsumerResetAttempts.delete(queue.name);
        }
      },
    );
    return operation;
  }

  private scheduleClusterConsumerResetRetry(): void {
    if (
      this.stopped
      || this.options.cluster === undefined
      || this.clusterConsumerResetRetryTimer !== undefined
      || (this.pendingClusterConsumerResets.size === 0 && this.clusterConsumerResetComplete)
    ) {
      return;
    }
    const timer = setTimeout(() => {
      if (this.clusterConsumerResetRetryTimer !== timer) {
        return;
      }
      this.clusterConsumerResetRetryTimer = undefined;
      void this.retryPendingClusterConsumerResets();
    }, 1000);
    timer.unref();
    this.clusterConsumerResetRetryTimer = timer;
  }

  private async retryPendingClusterConsumerResets(): Promise<void> {
    if (!this.clusterConsumerResetComplete) {
      try {
        await this.ensureClusterConsumerState();
      } catch {
        this.scheduleClusterConsumerResetRetry();
        return;
      }
    }
    for (const queueName of [...this.pendingClusterConsumerResets]) {
      if (this.stopped) {
        return;
      }
      const queue = this.queues.get(queueName);
      if (queue === undefined) {
        this.pendingClusterConsumerResets.delete(queueName);
        continue;
      }
      try {
        await this.resetClusterConsumerNode(queue);
      } catch {
        // The next retry covers queue groups that regain a quorum later.
      }
    }
    this.scheduleClusterConsumerResetRetry();
  }

  private applyClusterStreamCommand(
    queueName: string,
    encodedCommand: Buffer,
    { index, awaited = false }: ClusterCommandMetadata,
  ): RabbitMqRaftAppliedValue {
    const queue = this.queues.get(queueName);
    const stateMachine = queue?.streamStateMachine;
    if (queue === undefined || stateMachine === undefined) {
      throw new BrokerOperationError("Cluster stream command targets a missing stream", 541);
    }
    const command = decodeRabbitMqStreamQueueCommand(encodedCommand);
    const result = command.type !== "append" && !awaited ? null : stateMachine.apply(command);
    queue.streamAppliedIndex = index;
    if (command.type === "append") {
      this.followStreamAppend(queue, stateMachine, result);
      this.scheduleQueueDispatch(queue);
    }
    return awaited ? { result: result ?? null } : null;
  }

  private async applyStreamQueueCommand(
    queue: QueueRecord,
    command: Parameters<typeof encodeRabbitMqStreamQueueCommand>[0],
  ): Promise<unknown> {
    const stateMachine = queue.streamStateMachine;
    if (stateMachine === undefined) {
      throw new BrokerOperationError("Queue " + queue.name + " is not a stream queue", 541);
    }
    if (command.type === "append" && this.clusterDeletingQueues.has(queue.name)) {
      throw new BrokerOperationError("Stream is being deleted", 404);
    }
    const encoded = encodeRabbitMqStreamQueueCommand(command);
    if (queue.streamGroupId === undefined || this.options.cluster === undefined) {
      const result = stateMachine.apply(encoded);
      throwStreamCommandFailure(result);
      if (command.type === "append") this.followStreamAppend(queue, stateMachine, result);
      return result;
    }
    const groupId = queue.streamGroupId;
    const localGroup = this.streamGroups.get(groupId);
    const proposal = await this.proposeInOrder(
      queue,
      { groupId, memberIds: queue.streamMemberIds, localGroup },
      encoded,
    );
    if (isRepeatedCommand(proposal.value)) return null;
    if (!isRecord(proposal.value) || !Object.hasOwn(proposal.value, "result")) {
      throw new BrokerOperationError("Cluster stream proposal result is invalid", 541);
    }
    const result = proposal.value.result;
    throwStreamCommandFailure(result);
    if (localGroup === undefined
      && proposal.index >= (queue.streamAppliedIndex ?? 0)
      && isRecord(result)
      && typeof result.firstOffset === "string"
      && typeof result.nextOffset === "string") {
      stateMachine.followPosition(result as Parameters<typeof stateMachine.followPosition>[0]);
      queue.streamAppliedIndex = proposal.index;
    }
    return result;
  }

  /** Updates the queue after its state machine appended one entry. */
  private followStreamAppend(
    queue: QueueRecord,
    stateMachine: RabbitMqStreamQueueStateMachine,
    result: RabbitMqRaftAppliedValue,
  ): void {
    if (!isRecord(result) || typeof result.offset !== "string") return;
    if (this.usesExternalStreamStorage(queue)) {
      stateMachine.discardLastMessageBody();
      return;
    }
    const entry = stateMachine.lastEntry();
    if (entry !== undefined) {
      const message = decodeStoredMessage(entry.message);
      queue.messages.push(message);
      queue.persistentMessages.set(message);
      queue.readyBytes += BigInt(message.body.byteLength);
    }
    const evictedCount = Array.isArray(result.evictedMessageIds) ? result.evictedMessageIds.length : 0;
    for (const message of queue.messages.splice(0, evictedCount)) {
      queue.persistentMessages.delete(message.id);
      queue.readyBytes -= BigInt(message.body.byteLength);
    }
  }

  private usesExternalStreamStorage(queue: QueueRecord): boolean {
    return queue.queueType === "stream"
      && queue.streamGroupId === undefined
      && queue.options.durable
      && !queue.options.exclusive
      && this.journal?.readStreamEntryMetadata !== undefined
      && this.journal.readStreamEntry !== undefined
      && this.journal.importStreamEntries !== undefined;
  }

  /**
   * Hands a command to the leader of a replicated queue. Callers do not wait for each other, and the
   * leader still gets their commands in the order of the calls, also when it has to be found first.
   */
  private async proposeInOrder(
    queue: QueueRecord,
    replicas: QueueReplicas,
    command: Buffer,
  ): Promise<RabbitMqRaftProposalResult> {
    const order = (queue.clusterCommandCount ?? 0) + 1;
    queue.clusterCommandCount = order;
    const deadline = Date.now() + 12_000;
    const requestId = createRabbitMqRaftRequestId();
    // A member sees in its own log whether the command was accepted, even if the leader fails
    // before it can answer.
    const watch = replicas.localGroup?.watchRequest(requestId);
    let result: RabbitMqRaftProposalResult | undefined;
    const applied = watch?.applied.then((value) => (result = value));
    applied?.catch(() => undefined);
    try {
      for (let attempt = 0; ; attempt += 1) {
        if (queue.waitingClusterCommands !== undefined) {
          const waiting = queue.waitingClusterCommands;
          await new Promise<void>((resume) => waiting.push({ order, resume }));
        }
        if (result !== undefined) return result;
        try {
          const proposal = this.proposeToLeader(replicas, command, attempt > 0, requestId);
          return await (applied === undefined ? proposal : Promise.race([applied, proposal.then(() => applied)]));
        } catch (error) {
          if (result !== undefined) return result;
          if (this.stopped || Date.now() >= deadline || !isTransientRaftError(error)) throw error;
          if (queue.waitingClusterCommands === undefined) {
            queue.waitingClusterCommands = [];
            void this.waitForQueueLeader(queue, replicas);
          }
        }
      }
    } finally {
      watch?.stop();
    }
  }

  private async proposeToLeader(
    { groupId, memberIds, localGroup }: QueueReplicas,
    command: Buffer,
    askOtherMembers: boolean,
    requestId = createRabbitMqRaftRequestId(),
  ): Promise<RabbitMqRaftProposalResult> {
    const options = { timeoutMs: CLUSTER_COMMAND_TIMEOUT_MS, requestId };
    let lastError: unknown;
    if (localGroup !== undefined) {
      try {
        return await localGroup.propose(command, options);
      } catch (error) {
        if (!askOtherMembers || !isSafeToRetryQuorumMember(error)) throw error;
        lastError = error;
      }
    }
    const node = this.options.cluster?.node;
    if (node === undefined || memberIds === undefined || memberIds.length === 0) {
      throw new BrokerOperationError("Cluster queue has no configured members", 541);
    }
    for (const memberId of memberIds) {
      try {
        const proposal = await node.forwardToLeader(groupId, memberId, command, options);
        await localGroup?.waitUntilApplied(proposal.index);
        return proposal;
      } catch (error) {
        if (!isSafeToRetryQuorumMember(error)) throw error;
        lastError = error;
      }
    }
    throw lastError;
  }

  /**
   * Lets the waiting commands of a queue go on, in their order, once it has a leader. By then this
   * node has also applied everything that the previous leader had accepted.
   */
  private async waitForQueueLeader(queue: QueueRecord, replicas: QueueReplicas): Promise<void> {
    const barrier = encodeQuorumQueueCommand({ version: 1, type: "barrier" });
    const deadline = Date.now() + 12_000;
    while (!this.stopped && Date.now() < deadline && this.queues.get(queue.name) === queue) {
      await new Promise<void>((resolve) => setTimeout(resolve, 25));
      try {
        await this.proposeToLeader(replicas, barrier, true);
        break;
      } catch {
        // The commands report the reason themselves if this takes too long.
      }
    }
    const waiting = queue.waitingClusterCommands ?? [];
    queue.waitingClusterCommands = undefined;
    for (const { resume } of waiting.sort((left, right) => left.order - right.order)) resume();
  }

  /** Acknowledges a delivery of a replicated queue, together with others that arrive at the same time. */
  private settleReplicatedDelivery(queue: QueueRecord, consumerId: string, deliveryId: string): Promise<void> {
    let pending = queue.unsentSettlements;
    if (pending === undefined) {
      let resolve: PendingSettlements["resolve"] = () => undefined;
      const settled = new Promise<void>((resolveSettled) => {
        resolve = resolveSettled;
      });
      settled.catch(() => undefined);
      pending = { deliveryIds: new Map(), settled, resolve };
      queue.unsentSettlements = pending;
      setImmediate(() => this.sendSettlements(queue));
    }
    const deliveryIds = pending.deliveryIds.get(consumerId);
    if (deliveryIds === undefined) {
      pending.deliveryIds.set(consumerId, [deliveryId]);
    } else {
      deliveryIds.push(deliveryId);
    }
    return pending.settled;
  }

  /** Sends the collected acknowledgements. Every other command of the queue goes after them. */
  private sendSettlements(queue: QueueRecord): void {
    const pending = queue.unsentSettlements;
    if (pending === undefined) return;
    queue.unsentSettlements = undefined;
    const settlements: Array<Promise<void>> = [];
    for (const [consumerId, deliveryIds] of pending.deliveryIds) {
      for (let start = 0; start < deliveryIds.length; start += MAX_DELIVERIES_PER_SETTLEMENT) {
        settlements.push(this.settleReplicated(
          queue,
          consumerId,
          deliveryIds.slice(start, start + MAX_DELIVERIES_PER_SETTLEMENT),
        ));
      }
    }
    const settled = Promise.all(settlements).then(() => undefined);
    this.runningSettlements.add(settled);
    const finish = (): void => {
      this.runningSettlements.delete(settled);
    };
    settled.then(finish, finish);
    pending.resolve(settled);
  }

  private async settleReplicated(
    queue: QueueRecord,
    consumerId: string,
    deliveryIds: readonly string[],
  ): Promise<void> {
    while (!this.stopped && this.queues.get(queue.name) === queue) {
      try {
        await this.applyQuorumQueueCommand(queue, {
          version: 1,
          type: "settle",
          consumerId,
          deliveryIds,
          requeue: false,
          deliveryFailed: false,
        });
        return;
      } catch (error) {
        if (this.stopped || this.queues.get(queue.name) !== queue) return;
        this.reportError(error);
        if (error instanceof BrokerOperationError) return;
        // Settling twice is harmless, and until it succeeds the messages stay with the consumer.
        await new Promise<void>((resolve) => setTimeout(resolve, 1_000).unref());
      }
    }
  }

  /** Waits for the acknowledgements that are on their way to other nodes, so that a shutdown keeps them. */
  async finishSettlements(timeoutMs: number): Promise<void> {
    for (const queue of this.queues.values()) this.sendSettlements(queue);
    if (this.runningSettlements.size === 0) return;
    let timer: NodeJS.Timeout | undefined;
    await Promise.race([
      Promise.allSettled(this.runningSettlements),
      new Promise<void>((resolve) => {
        timer = setTimeout(resolve, timeoutMs);
      }),
    ]);
    clearTimeout(timer);
  }

  private reportError(error: unknown): void {
    try {
      this.onError(error instanceof Error ? error : new Error(String(error)));
    } catch {
      // Error reporting is isolated from the operation that failed.
    }
  }

  /**
   * Tells the nodes without a replica of this queue that it changed, so that they can serve their
   * consumers. Changes that happen in the meantime are covered by one more notification.
   */
  private notifyClusterQueue(queue: QueueRecord): void {
    const cluster = this.options.cluster;
    const memberIds = queue.quorumMemberIds;
    if (cluster === undefined || queue.quorumGroupId === undefined || memberIds === undefined
      || cluster.node.clusterMemberIds().every((memberId) => memberIds.includes(memberId))) {
      return;
    }
    if (queue.clusterNotification !== undefined) {
      queue.clusterNotification = "again";
      return;
    }
    void this.sendClusterQueueNotifications(queue).finally(() => {
      delete queue.clusterNotification;
    });
  }

  private async sendClusterQueueNotifications(queue: QueueRecord): Promise<void> {
    do {
      queue.clusterNotification = "running";
      try {
        await this.ensureClusterConsumerState();
        if (this.metadataGroup === undefined) return;
        await this.proposeClusterMetadata(this.metadataGroup, Buffer.from(JSON.stringify({
          version: 1,
          type: "queue.notify",
          name: queue.name,
          index: queue.quorumAppliedIndex ?? 0,
          counts: this.hasQuorumReplica(queue) && queue.quorumStateMachine !== undefined
            ? quorumQueueCounts(queue.quorumStateMachine)
            : queue.quorumCounts,
        }), "utf8"));
      } catch (error) {
        if (this.stopped || this.queues.get(queue.name) !== queue) return;
        try {
          this.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {
          // Error reporting is isolated from queue delivery.
        }
        // Without the notification consumers on other nodes would wait for messages that are there.
        await new Promise<void>((resolve) => setTimeout(resolve, 1_000).unref());
        queue.clusterNotification = "again";
      }
    } while (queue.clusterNotification !== "running" && !this.stopped && this.queues.get(queue.name) === queue);
  }

  private async synchronizeClusterMetadata(): Promise<void> {
    if (this.options.cluster === undefined) {
      return;
    }
    await this.ensureClusterConsumerState();
    const metadataGroup = this.metadataGroup;
    if (metadataGroup === undefined) {
      throw new BrokerOperationError("Cluster metadata group is not available", 541);
    }
    await this.proposeClusterMetadata(
      metadataGroup,
      Buffer.from(JSON.stringify({ version: 1, type: "metadata.barrier" }), "utf8"),
    );
  }

  private clusterConsumerCount(queueName: string, groupId: string): number {
    const registrations = this.clusterConsumerRegistrations.get(queueName);
    if (registrations === undefined) {
      return 0;
    }
    let count = 0;
    for (const registration of registrations.values()) {
      if (registration.groupId === groupId) {
        count += 1;
      }
    }
    return count;
  }

  private async registerClusterConsumer(
    queue: QueueRecord,
    consumer: BrokerConsumer,
  ): Promise<string> {
    const cluster = this.options.cluster;
    const groupId = clusterGroupIdForQueue(queue);
    if (cluster === undefined || groupId === undefined) {
      throw new BrokerOperationError("Cluster consumer registration requires a replicated queue", 541);
    }
    await this.ensureClusterConsumerState();
    if (
      this.clusterConsumerQueueHistory.get(cluster.nodeId)?.get(queue.name) === groupId
      || this.pendingClusterConsumerResets.has(queue.name)
    ) {
      this.pendingClusterConsumerResets.add(queue.name);
      try {
        await this.resetClusterConsumerNode(queue);
      } catch (error) {
        this.scheduleClusterConsumerResetRetry();
        throw error;
      }
    }
    const metadataGroup = this.metadataGroup;
    if (metadataGroup === undefined) {
      throw new BrokerOperationError("Cluster metadata group is not available", 541);
    }
    const consumerId = cluster.nodeId + ":" + this.consumerDeliveryId(consumer);
    const proposal = await this.proposeClusterMetadata(metadataGroup, Buffer.from(JSON.stringify({
      version: 1,
      type: "queue.consumer.add",
      name: queue.name,
      groupId,
      consumerId,
      nodeId: cluster.nodeId,
    }), "utf8"));
    const result = readClusterCommandResult(proposal.value, "Cluster consumer registration failed");
    if (!result.ok) {
      throw new BrokerOperationError(result.message, result.replyCode);
    }
    if (queue.singleActiveConsumer && queue.quorumGroupId !== undefined) {
      try {
        await this.applyQuorumQueueCommand(queue, {
          version: 1,
          type: "consumer.register",
          consumerId,
          nodeId: cluster.nodeId,
          priority: consumer.priority.toString(),
        });
      } catch (error) {
        try {
          await this.unregisterClusterConsumer(queue.name, groupId, consumerId);
        } catch {
          // Preserve the registration failure while cleanup remains best effort.
        }
        throw error;
      }
    }
    return consumerId;
  }

  private async touchClusterConsumerQueue(queue: QueueRecord): Promise<void> {
    const cluster = this.options.cluster;
    const groupId = queue.quorumGroupId;
    if (cluster === undefined || groupId === undefined) {
      return;
    }
    await this.ensureClusterConsumerState();
    if (this.clusterConsumerQueueHistory.get(cluster.nodeId)?.get(queue.name) === groupId) {
      return;
    }
    const metadataGroup = this.metadataGroup;
    if (metadataGroup === undefined) {
      throw new BrokerOperationError("Cluster metadata group is not available", 541);
    }
    const proposal = await this.proposeClusterMetadata(metadataGroup, Buffer.from(JSON.stringify({
      version: 1,
      type: "queue.consumer.touch",
      name: queue.name,
      groupId,
      nodeId: cluster.nodeId,
    }), "utf8"));
    const result = readClusterCommandResult(proposal.value, "Cluster consumer queue history update failed");
    if (!result.ok) {
      throw new BrokerOperationError(result.message, result.replyCode);
    }
  }

  private async unregisterClusterConsumer(
    queueName: string,
    groupId: string,
    consumerId: string,
  ): Promise<void> {
    const queue = this.queues.get(queueName);
    if (queue?.quorumGroupId === groupId && queue.singleActiveConsumer) {
      await this.applyQuorumQueueCommand(queue, {
        version: 1,
        type: "consumer.unregister",
        consumerId,
      });
    }
    await this.ensureClusterConsumerState();
    const metadataGroup = this.metadataGroup;
    if (metadataGroup === undefined) {
      throw new BrokerOperationError("Cluster metadata group is not available", 541);
    }
    await this.proposeClusterMetadata(metadataGroup, Buffer.from(JSON.stringify({
      version: 1,
      type: "queue.consumer.remove",
      name: queueName,
      groupId,
      consumerId,
    }), "utf8"));
  }

  private scheduleQueueDispatch(queue: QueueRecord): void {
    if (this.stopped || queue.consumers.length === 0 || this.queues.get(queue.name) !== queue) {
      return;
    }
    setImmediate(() => {
      if (this.stopped || this.queues.get(queue.name) !== queue) {
        return;
      }
      if (queue.pumping) {
        queue.dispatchPending = true;
        return;
      }
      void this.dispatch(queue).catch((error: unknown) => {
        try {
          this.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {
          // Error reporting is isolated from queue delivery.
        }
      });
    });
  }

  private scheduleDeadLetterWorker(queue: QueueRecord, retryDelayMs = 0): void {
    if (
      this.stopped
      || queue.deadLetterStrategy !== "at-least-once"
      || queue.pendingDeadLetters.length === 0
      || queue.deadLetterWorkerTimer !== undefined
      || queue.deadLetterWorkerRunning
    ) {
      return;
    }
    const timer = setTimeout(() => {
      if (queue.deadLetterWorkerTimer !== timer) {
        return;
      }
      queue.deadLetterWorkerTimer = undefined;
      void this.drainPendingDeadLetters(queue).catch((error: unknown) => {
        try {
          this.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {
          // Error reporting is isolated from dead-letter retries.
        }
        this.scheduleDeadLetterWorker(queue, 1000);
      });
    }, retryDelayMs);
    timer.unref();
    queue.deadLetterWorkerTimer = timer;
  }

  private scheduleDelayedRetry(queue: QueueRecord, retryDelayMs?: number): void {
    if (queue.delayedRetryTimer !== undefined) {
      clearTimeout(queue.delayedRetryTimer);
      queue.delayedRetryTimer = undefined;
    }
    if (this.stopped || queue.quorumStateMachine === undefined) {
      return;
    }
    const nextDelayedAt = queue.delayedMessages.reduce<bigint | undefined>((next, message) => (
      message.quorumReadyAt === undefined || (next !== undefined && next <= message.quorumReadyAt)
        ? next
        : message.quorumReadyAt
    ), undefined);
    if (nextDelayedAt === undefined) {
      return;
    }
    const remaining = nextDelayedAt - BigInt(Date.now());
    const delayMs = retryDelayMs ?? (
      remaining <= 0n
        ? 0
        : Number(remaining > 2_147_483_647n ? 2_147_483_647n : remaining)
    );
    const timer = setTimeout(() => {
      if (queue.delayedRetryTimer !== timer) {
        return;
      }
      queue.delayedRetryTimer = undefined;
      void this.promoteDelayedRetries(queue).catch((error: unknown) => {
        try {
          this.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {
          // Error reporting is isolated from queue retry scheduling.
        }
        this.scheduleDelayedRetry(queue, 1000);
      });
    }, delayMs);
    timer.unref();
    queue.delayedRetryTimer = timer;
  }

  private async promoteDelayedRetries(queue: QueueRecord): Promise<void> {
    if (this.stopped || this.queues.get(queue.name) !== queue || queue.quorumStateMachine === undefined) {
      return;
    }
    await this.applyQuorumQueueCommand(queue, {
      version: 1,
      type: "promote",
      nowMs: BigInt(Date.now()).toString(),
    });
    await this.dispatch(queue);
  }

  private async drainPendingDeadLetters(queue: QueueRecord): Promise<void> {
    if (
      this.stopped
      || queue.deadLetterWorkerRunning
      || queue.deadLetterStrategy !== "at-least-once"
      || this.queues.get(queue.name) !== queue
    ) {
      return;
    }
    queue.deadLetterWorkerRunning = true;
    try {
      if (!(await this.isQuorumQueueLeader(queue))) {
        return;
      }
      if (queue.quorumGroupId !== undefined && this.options.cluster !== undefined) {
        await this.refreshClusteredQuorumQueue(queue);
      }
      for (const pending of [...queue.pendingDeadLetters]) {
        if (this.stopped || this.queues.get(queue.name) !== queue) {
          break;
        }
        if (!(await this.isQuorumQueueLeader(queue))) {
          break;
        }
        try {
          const message = {
            ...decodeStoredMessage(pending.message),
            id: randomUUID(),
          };
          const result = await this.publish(message.exchange, message.routingKey, message);
          const routedQueues = result.destinations.filter((name) => this.queues.has(name));
          if (routedQueues.length === 0 || result.rejected) {
            continue;
          }
          await this.confirmPendingDeadLetter(queue, pending.sourceMessageId);
        } catch {
          continue;
        }
      }
    } finally {
      queue.deadLetterWorkerRunning = false;
      if (queue.pendingDeadLetters.length > 0 && this.queues.get(queue.name) === queue) {
        this.scheduleDeadLetterWorker(queue, 1000);
      }
    }
  }

  private async isQuorumQueueLeader(queue: QueueRecord): Promise<boolean> {
    if (queue.quorumGroupId === undefined || this.options.cluster === undefined) {
      return true;
    }
    const group = this.options.cluster.node.getGroup(queue.quorumGroupId);
    return (await group?.status())?.role === "leader";
  }

  private async confirmPendingDeadLetter(queue: QueueRecord, sourceMessageId: string): Promise<void> {
    await this.transact(() => {
      if (this.queues.get(queue.name) !== queue) {
        return { apply: () => undefined };
      }
      const pending = queue.pendingDeadLetters.some((item) => item.sourceMessageId === sourceMessageId);
      if (!pending) {
        return { apply: () => undefined };
      }
      const journalEvent = queue.quorumGroupId === undefined && this.journal !== undefined
        ? { type: "messages.settle" as const, queues: [{ queueName: queue.name, messageIds: [sourceMessageId] }] }
        : undefined;
      return {
        ...(journalEvent === undefined ? {} : { event: journalEvent }),
        apply: async () => this.applyQuorumQueueCommand(queue, {
          version: 1,
          type: "dead-letter.confirm",
          messageId: sourceMessageId,
        }),
      };
    }, { waitForDisk: false });
  }

  /**
   * Makes this node see everything that was accepted before. A node without a replica learns
   * the size of the queue, and its messages only when asked to.
   */
  private async refreshClusteredQuorumQueue(queue: QueueRecord, withMessages = false): Promise<void> {
    if (queue.quorumGroupId === undefined || this.options.cluster === undefined) {
      return;
    }
    await this.applyQuorumQueueCommand(queue, {
      version: 1,
      type: withMessages && !this.hasQuorumReplica(queue) ? "inspect" : "barrier",
    });
  }

  private async refreshClusteredStreamQueue(queue: QueueRecord): Promise<void> {
    if (queue.streamGroupId === undefined || this.options.cluster === undefined) {
      return;
    }
    await this.applyStreamQueueCommand(queue, { version: 1, type: "barrier" });
  }

  /** Updates the queue after its state machine on this node applied a command. */
  private followQuorumStateMachine(
    queue: QueueRecord,
    stateMachine: QuorumQueueStateMachine,
    appliedIndex?: number,
  ): void {
    const changes = stateMachine.takeChanges();
    const outdated = appliedIndex !== undefined && appliedIndex < (queue.quorumAppliedIndex ?? 0);
    if (outdated || changes === undefined || queue.followsQuorumStateMachine !== true) {
      this.applyQuorumSnapshot(queue, stateMachine.snapshot(), appliedIndex);
      queue.followsQuorumStateMachine = !outdated;
      return;
    }
    if (appliedIndex !== undefined) queue.quorumAppliedIndex = appliedIndex;
    delete queue.quorumCounts;
    for (const change of changes) {
      if (change.type === "removed") {
        queue.persistentMessages.delete(change.messageId);
        continue;
      }
      const message = decodeStoredMessage(change.message);
      queue.persistentMessages.set(message);
      if (change.type === "ready") {
        if (message.expiresAt !== undefined
          && (queue.quorumNextExpiry === undefined || message.expiresAt < queue.quorumNextExpiry)) {
          queue.quorumNextExpiry = message.expiresAt;
        }
        queue.messages.splice(change.index, 0, message);
        queue.readyBytes += BigInt(message.body.byteLength);
      } else {
        queue.messages.shift();
        queue.readyBytes -= BigInt(message.body.byteLength);
        if (change.type === "dropped") queue.persistentMessages.delete(message.id);
      }
    }
    this.updateQuorumActiveConsumer(queue, stateMachine.activeConsumer ?? null);
    this.scheduleExpiration(queue);
  }

  private updateQuorumActiveConsumer(queue: QueueRecord, activeConsumerId: string | null | undefined): void {
    if (queue.quorumGroupId === undefined || !queue.singleActiveConsumer || activeConsumerId === undefined) return;
    if (activeConsumerId === null) {
      delete queue.quorumActiveConsumerId;
      queue.activeConsumer = undefined;
      return;
    }
    queue.quorumActiveConsumerId = activeConsumerId;
    queue.activeConsumer = queue.consumers.find((consumer) => (
      this.options.cluster?.nodeId + ":" + this.consumerDeliveryId(consumer)
    ) === activeConsumerId);
  }

  private applyQuorumSnapshot(
    queue: QueueRecord,
    snapshot: ReturnType<QuorumQueueStateMachine["snapshot"]>,
    appliedIndex?: number,
  ): void {
    if (appliedIndex !== undefined) {
      if (appliedIndex < (queue.quorumAppliedIndex ?? 0)) {
        return;
      }
      queue.quorumAppliedIndex = appliedIndex;
    }
    const readyMessages = snapshot.readyMessages.map(decodeStoredMessage);
    const delayedMessages = snapshot.delayedMessages.map(decodeStoredMessage);
    const messages = snapshot.messages.map(decodeStoredMessage);
    replaceContents(queue.messages, readyMessages);
    replaceContents(queue.delayedMessages, delayedMessages);
    queue.delayedCount = snapshot.delayedCount;
    queue.readyBytes = readyMessages.reduce((bytes, message) => bytes + BigInt(message.body.byteLength), 0n);
    queue.persistentMessages.replace(messages);
    replaceContents(queue.pendingDeadLetters, snapshot.pendingDeadLetters.map((pending) => ({
        sourceMessageId: pending.sourceMessageId,
        message: { ...pending.message },
      })));
    queue.followsQuorumStateMachine = false;
    delete queue.quorumCounts;
    queue.quorumNextExpiry = earliestExpiry(queue);
    this.updateQuorumActiveConsumer(queue, snapshot.activeConsumerId);
    this.scheduleExpiration(queue);
    this.scheduleDelayedRetry(queue);
    this.scheduleDeadLetterWorker(queue);
  }

  getQueue(name: string, connectionId: string): QueueRecord {
    const queue = this.queues.get(name);
    if (queue === undefined) {
      throw new BrokerOperationError("Queue " + name + " does not exist", 404);
    }
    this.ensureQueueOwner(queue, connectionId);
    return queue;
  }

  findQueue(name: string): QueueRecord | undefined {
    return this.queues.get(name);
  }

  // A delivery may outlive its queue. Cluster members share the same Raft group ID.
  findDeliveryQueue(name: string, message: BrokerMessage): QueueRecord | undefined {
    const queue = this.queues.get(name);
    const generation = message[queueGeneration];
    return generation === undefined || generation === queue?.[queueGeneration] ? queue : undefined;
  }

  async prepareQuorumQueueReplica(
    queueName: string,
    groupId: string,
    currentMemberIds: readonly string[],
  ): Promise<boolean> {
    const cluster = this.options.cluster;
    if (cluster === undefined) return false;
    await this.synchronizeClusterMetadata();
    const queue = this.queues.get(queueName);
    if (queue?.queueType !== "quorum" || queue.quorumGroupId !== groupId) return false;
    const recordedMemberIds = [...(queue.quorumMemberIds ?? [])].sort();
    const requestedMemberIds = [...currentMemberIds].sort();
    if (recordedMemberIds.join("\0") !== requestedMemberIds.join("\0")) return false;

    const existing = cluster.node.getGroup(groupId);
    if (existing !== undefined) {
      const existingVoters = existing.memberIds
        .filter((memberId) => !existing.learnerIds.includes(memberId))
        .sort();
      return existingVoters.join("\0") === requestedMemberIds.join("\0");
    }

    const group = await cluster.node.createGroup({
      groupId,
      members: requestedMemberIds,
      allowJoiningNode: true,
      onApply: (command, metadata) => this.applyClusterQuorumCommand(queueName, command, metadata),
    });
    this.quorumGroups.set(groupId, group);
    this.scheduleExpiration(queue);
    return true;
  }

  async changeQuorumQueueReplicaMembership(
    queueName: string,
    memberId: string,
    add: boolean,
    membership: "voter" | "promotable" = "promotable",
  ): Promise<void> {
    const cluster = this.options.cluster;
    if (cluster === undefined) {
      throw new BrokerOperationError("Quorum replica changes require a clustered broker", 541);
    }
    await this.synchronizeClusterMetadata();
    const queue = this.queues.get(queueName);
    if (queue?.queueType !== "quorum" || queue.quorumGroupId === undefined) {
      throw new BrokerOperationError("Quorum queue does not exist", 404);
    }
    const groupId = queue.quorumGroupId;
    const currentMemberIds = [...(queue.quorumMemberIds ?? [])].sort();
    if (currentMemberIds.length === 0) {
      throw new BrokerOperationError("Quorum queue has no replicas", 541);
    }
    if (add && currentMemberIds.includes(memberId)) return;
    if (!add && !currentMemberIds.includes(memberId)) return;
    if (!add && currentMemberIds.length === 1) {
      throw new BrokerOperationError("A quorum queue must retain at least one replica", 406);
    }

    if (add) {
      for (const currentMemberId of currentMemberIds) {
        const snapshot = await cluster.node.queryManagementSnapshot(currentMemberId, {
          collection: "raft-group-status",
          groupId,
          offset: 0,
          limit: 1,
        });
        if (snapshot === null || typeof snapshot !== "object" || Array.isArray(snapshot)) {
          throw new BrokerOperationError("Quorum queue replica membership is not stable", 541);
        }
        const status = snapshot as Record<string, unknown>;
        const actualMemberIds = status.memberIds;
        const learnerIds = status.learnerIds;
        if (!Array.isArray(actualMemberIds)
          || !actualMemberIds.every((id) => typeof id === "string")
          || !Array.isArray(learnerIds)
          || !learnerIds.every((id) => typeof id === "string")
          || learnerIds.length > 0
          || [...actualMemberIds].sort().join("\0") !== currentMemberIds.join("\0")) {
          throw new BrokerOperationError("Quorum queue replica membership is not stable", 541);
        }
      }
      const prepared = await cluster.node.prepareQuorumQueueReplica(
        memberId,
        cluster.virtualHost,
        queueName,
        groupId,
        currentMemberIds,
      );
      if (!prepared) {
        throw new BrokerOperationError("Target node could not prepare the quorum queue replica", 541);
      }
    }

    const entryMemberId = queue.quorumLeaderId !== undefined && currentMemberIds.includes(queue.quorumLeaderId)
      ? queue.quorumLeaderId
      : currentMemberIds[0]!;
    const changed = await cluster.node.changeGroupMembership(
      groupId,
      entryMemberId,
      memberId,
      add,
      { membership },
    );
    const resultingMemberIds = [...changed.memberIds].sort();
    if (resultingMemberIds.length === 0
      || resultingMemberIds.some((id) => !cluster.members.some((candidate) => candidate.id === id))
      || resultingMemberIds.includes(memberId) !== add) {
      throw new BrokerOperationError("Raft returned an invalid quorum replica membership", 541);
    }
    const metadataGroup = this.metadataGroup;
    if (metadataGroup === undefined) {
      throw new BrokerOperationError("Cluster metadata group is not available", 541);
    }
    await this.proposeClusterMetadata(metadataGroup, Buffer.from(JSON.stringify({
      version: 1,
      type: "queue.replica.members",
      name: queueName,
      groupId,
      memberIds: resultingMemberIds,
      index: changed.index,
    }), "utf8"));
  }

  getQueueLeaderLocatorRecords(): readonly QueueRecord[] {
    return [...this.queues.values()];
  }

  private getQueueRecordsForLeaderLocator(): readonly QueueRecord[] {
    return this.options.getClusterQueuesForLeaderLocator?.()
      ?? this.getQueueLeaderLocatorRecords();
  }

  async listQueues(): Promise<readonly QueueRecord[]> {
    if (this.options.cluster !== undefined) {
      await this.synchronizeClusterMetadata();
    }
    return [...this.queues.values()];
  }

  hasQueue(name: string): boolean {
    return this.queues.has(name);
  }

  async setQueueExpirationDeadline(name: string, expiresAt: bigint | undefined): Promise<boolean> {
    return this.transact(() => {
      const queue = this.queues.get(name);
      if (queue === undefined) {
        return { apply: () => false };
      }
      if (readQueueExpiration(queue.options.arguments) === undefined
        && !name.startsWith("mqtt_session_")
        && !name.startsWith("mqtt-subscription-")) {
        throw new BrokerOperationError("Queue does not support an explicit expiration deadline", 406);
      }
      if (expiresAt === undefined
        && queue.queueExpiresAt !== undefined
        && queue.queueExpiresAt <= BigInt(Date.now())) {
        return { apply: () => false };
      }
      const event = this.queueExpirationEvent(queue, expiresAt);
      return {
        ...(event === undefined ? {} : { event }),
        apply: () => {
          this.setQueueExpiration(queue, expiresAt);
          return true;
        },
      };
    });
  }

  async storeStreamOffset(username: string, reference: string, stream: string, offset: bigint): Promise<void> {
    if (offset < 0n || offset > (1n << 64n) - 1n) {
      throw new BrokerOperationError("Stored stream offset is outside the uint64 range", 406);
    }
    const record = { username, reference, stream, offset };
    const key = streamOffsetKey(username, reference, stream);
    await this.transact(() => ({
      ...(this.journal === undefined
        ? {}
        : {
          event: {
            type: "stream.offset.store" as const,
            username,
            reference,
            stream,
            offset: offset.toString(),
          },
        }),
      apply: () => {
        this.streamOffsets.set(key, record);
      },
    }), { waitForDisk: false });
  }

  queryStreamOffset(username: string, reference: string, stream: string): bigint | undefined {
    return this.streamOffsets.get(streamOffsetKey(username, reference, stream))?.offset;
  }

  async queryStreamPublisherSequence(reference: string, stream: string): Promise<bigint | undefined> {
    const queue = this.queues.get(stream);
    if (queue?.queueType === "stream" && queue.streamGroupId !== undefined) {
      await this.refreshClusteredStreamQueue(queue);
      return queue.streamStateMachine?.queryPublisherSequence(reference);
    }
    return this.streamPublisherSequences.get(streamPublisherSequenceKey(reference, stream))?.sequence;
  }

  getExchange(name: string): ExchangeRecord {
    const exchange = this.exchanges.get(name);
    if (exchange === undefined) {
      throw new BrokerOperationError("Exchange " + name + " does not exist", 404);
    }
    return exchange;
  }

  async listExchanges(): Promise<readonly ExchangeRecord[]> {
    if (this.options.cluster !== undefined) {
      await this.synchronizeClusterMetadata();
    }
    return [...this.exchanges.values()];
  }

  hasExchange(name: string): boolean {
    return this.exchanges.has(name);
  }

  async routeStreamPartitions(exchangeName: string, routingKey: string): Promise<string[]> {
    if (this.options.cluster !== undefined) {
      await this.synchronizeClusterMetadata();
    }
    const message: BrokerMessage = {
      id: "stream-route",
      body: Buffer.alloc(0),
      properties: {},
      exchange: exchangeName,
      routingKey,
      redelivered: false,
      deliveryAttempted: false,
    };
    return this.resolveQueues(exchangeName, message, [routingKey])
      .filter((queueName) => this.queues.get(queueName)?.queueType === "stream");
  }

  async streamPartitionsForExchange(exchangeName: string): Promise<string[]> {
    if (this.options.cluster !== undefined) {
      await this.synchronizeClusterMetadata();
    }
    const exchange = this.getExchange(exchangeName);
    return exchange.queueBindings
      .map((binding, index) => ({
        queueName: binding.queueName,
        order: readStreamPartitionOrder(binding.arguments),
        index,
      }))
      .filter(({ queueName }) => this.queues.get(queueName)?.queueType === "stream")
      .sort((left, right) => {
        if (left.order === undefined && right.order !== undefined) return 1;
        if (left.order !== undefined && right.order === undefined) return -1;
        if (left.order === undefined || right.order === undefined || left.order === right.order) {
          return left.index - right.index;
        }
        return left.order < right.order ? -1 : 1;
      })
      .map(({ queueName }) => queueName);
  }

  addDirectReplyToConsumer(consumer: BrokerConsumer): void {
    const route = consumer.directReplyToRoute;
    if (route === undefined || !isDirectReplyToRoute(route)) {
      throw new RangeError("Direct Reply-To consumer requires a generated route");
    }
    if (this.directReplyToConsumers.has(route)) {
      throw new BrokerOperationError("Direct Reply-To route is already in use", 530);
    }
    this.directReplyToConsumers.set(route, consumer);
  }

  directReplyToQueueStats(name: string): { messageCount: number; consumerCount: number } {
    const consumer = this.directReplyToConsumers.get(name);
    if (consumer === undefined || !consumer.isConnected()) {
      this.directReplyToConsumers.delete(name);
      throw new BrokerOperationError("Queue " + name + " does not exist", 404);
    }
    return { messageCount: 0, consumerCount: 1 };
  }

  async bindQueue(
    queueName: string,
    exchangeName: string,
    routingKey: string,
    argumentsTable: AmqpFieldTable,
    connectionId: string,
  ): Promise<void> {
    if (this.options.cluster !== undefined) {
      await this.synchronizeClusterMetadata();
      const queue = this.queues.get(queueName);
      const exchange = this.exchanges.get(exchangeName);
      if (clusterGroupIdForQueue(queue) !== undefined && exchange?.options.durable === true) {
        await this.proposeClusterTopologyCommand({
          type: "queue.bind",
          binding: {
            queueName,
            exchangeName,
            routingKey,
            arguments: encodeStoredFieldTable(argumentsTable),
          } satisfies StoredQueueBinding,
        }, "Cluster queue binding failed");
        return;
      }
    }
    await this.transact(() => {
      const queue = this.getQueue(queueName, connectionId);
      const exchange = this.getExchange(exchangeName);
      validateHeaderBinding(exchange, argumentsTable);
      const consistentHashWeight = exchange.options.type === "x-consistent-hash"
        ? parseConsistentHashWeight(routingKey)
        : undefined;
      if (exchange.name.length === 0) {
        throw new BrokerOperationError("The default exchange cannot be bound", 403);
      }
      if (exchange.queueBindings.some((binding) => (
        binding.queueName === queue.name
        && binding.routingKey === routingKey
        && sameTable(binding.arguments, argumentsTable)
      ))) {
        return { apply: () => undefined };
      }
      const binding = { queueName: queue.name, exchangeName, routingKey, arguments: argumentsTable };
      const storedBinding: StoredQueueBinding = {
        queueName: queue.name,
        exchangeName,
        routingKey,
        arguments: encodeStoredFieldTable(argumentsTable),
      };
      const event = queue.options.durable
        && !queue.options.exclusive
        && exchange.options.durable
        && this.journal !== undefined
        ? { type: "queue.bind" as const, binding: storedBinding }
        : undefined;
      return {
        ...(event === undefined ? {} : { event }),
        apply: () => {
          exchange.hasHadBinding = true;
          exchange.queueBindings.push({
            queueName: binding.queueName,
            routingKey: binding.routingKey,
            arguments: binding.arguments,
          });
          if (consistentHashWeight !== undefined) {
            this.addConsistentHashDestination(exchange, { kind: "queue", name: queue.name }, consistentHashWeight);
          }
        },
      };
    });
  }

  async bindExchange(
    destinationName: string,
    sourceName: string,
    routingKey: string,
    argumentsTable: AmqpFieldTable,
  ): Promise<void> {
    if (this.options.cluster !== undefined) {
      await this.synchronizeClusterMetadata();
      const destination = this.exchanges.get(destinationName);
      const source = this.exchanges.get(sourceName);
      if (destination?.options.durable === true && source?.options.durable === true) {
        await this.proposeClusterTopologyCommand({
          type: "exchange.bind",
          binding: {
            destination: destinationName,
            source: sourceName,
            routingKey,
            arguments: encodeStoredFieldTable(argumentsTable),
          } satisfies StoredExchangeBinding,
        }, "Cluster exchange binding failed");
        return;
      }
    }
    await this.transact(() => {
      const destination = this.getExchange(destinationName);
      const source = this.getExchange(sourceName);
      validateHeaderBinding(source, argumentsTable);
      const consistentHashWeight = source.options.type === "x-consistent-hash"
        ? parseConsistentHashWeight(routingKey)
        : undefined;
      if (destination.name.length === 0 || source.name.length === 0) {
        throw new BrokerOperationError("The default exchange cannot be bound", 403);
      }
      if (source.exchangeBindings.some((binding) => (
        binding.destination === destinationName
        && binding.routingKey === routingKey
        && sameTable(binding.arguments, argumentsTable)
      ))) {
        return { apply: () => undefined };
      }
      const storedBinding: StoredExchangeBinding = {
        destination: destinationName,
        source: sourceName,
        routingKey,
        arguments: encodeStoredFieldTable(argumentsTable),
      };
      const event = source.options.durable
        && destination.options.durable
        && this.journal !== undefined
        ? { type: "exchange.bind" as const, binding: storedBinding }
        : undefined;
      return {
        ...(event === undefined ? {} : { event }),
        apply: () => {
          source.hasHadBinding = true;
          source.exchangeBindings.push({
            destination: destinationName,
            routingKey,
            arguments: argumentsTable,
          });
          if (consistentHashWeight !== undefined) {
            this.addConsistentHashDestination(source, { kind: "exchange", name: destinationName }, consistentHashWeight);
          }
        },
      };
    });
  }

  async unbindExchange(
    destinationName: string,
    sourceName: string,
    routingKey: string,
    argumentsTable: AmqpFieldTable,
  ): Promise<void> {
    if (this.options.cluster !== undefined) {
      await this.synchronizeClusterMetadata();
      const destination = this.exchanges.get(destinationName);
      const source = this.exchanges.get(sourceName);
      if (destination?.options.durable === true && source?.options.durable === true) {
        await this.proposeClusterTopologyCommand({
          type: "exchange.unbind",
          binding: {
            destination: destinationName,
            source: sourceName,
            routingKey,
            arguments: encodeStoredFieldTable(argumentsTable),
          } satisfies StoredExchangeBinding,
        }, "Cluster exchange unbinding failed");
        return;
      }
    }
    await this.transact(() => {
      const destination = this.getExchange(destinationName);
      const source = this.getExchange(sourceName);
      const index = source.exchangeBindings.findIndex((binding) => (
        binding.destination === destinationName
        && binding.routingKey === routingKey
        && sameTable(binding.arguments, argumentsTable)
      ));
      if (index === -1) {
        throw new BrokerOperationError("Exchange binding does not exist", 404);
      }
      const binding = source.exchangeBindings[index]!;
      const autoDeleteExchanges = this.planAutoDeleteExchanges(
        new Set<string>(),
        new Set<string>(),
        new Set<QueueBinding>(),
        new Set([binding]),
      );
      const storedBinding: StoredExchangeBinding = {
        destination: destinationName,
        source: sourceName,
        routingKey,
        // Journal replay identifies the binding by its original wire bytes.
        arguments: encodeStoredFieldTable(binding.arguments),
      };
      const event = source.options.durable
        && destination.options.durable
        && this.journal !== undefined
        ? { type: "exchange.unbind" as const, binding: storedBinding }
        : undefined;
      const journalEvent = this.combineJournalEvents([
        event,
        ...this.exchangeDeletionEvents(autoDeleteExchanges),
      ]);
      return {
        ...(journalEvent === undefined ? {} : { event: journalEvent }),
        apply: () => {
          source.exchangeBindings.splice(index, 1);
          this.removeConsistentHashDestination(source, { kind: "exchange", name: binding.destination });
          this.removeAutoDeleteExchanges(autoDeleteExchanges);
        },
      };
    });
  }

  async unbindQueue(
    queueName: string,
    exchangeName: string,
    routingKey: string,
    argumentsTable: AmqpFieldTable,
    connectionId: string,
  ): Promise<void> {
    if (exchangeName.length === 0) {
      throw new BrokerOperationError("The default exchange cannot be unbound", 403);
    }
    if (this.options.cluster !== undefined) {
      await this.synchronizeClusterMetadata();
      const queue = this.queues.get(queueName);
      const exchange = this.exchanges.get(exchangeName);
      if (clusterGroupIdForQueue(queue) !== undefined && exchange?.options.durable === true) {
        await this.proposeClusterTopologyCommand({
          type: "queue.unbind",
          binding: {
            queueName,
            exchangeName,
            routingKey,
            arguments: encodeStoredFieldTable(argumentsTable),
          } satisfies StoredQueueBinding,
        }, "Cluster queue unbinding failed");
        return;
      }
    }
    await this.transact(() => {
      if (exchangeName.length === 0) {
        throw new BrokerOperationError("The default exchange cannot be unbound", 403);
      }
      const queue = this.queues.get(queueName);
      if (queue === undefined) {
        return { apply: () => undefined };
      }
      this.ensureQueueOwner(queue, connectionId);
      const exchange = this.exchanges.get(exchangeName);
      if (exchange === undefined) {
        return { apply: () => undefined };
      }
      const index = exchange.queueBindings.findIndex((binding) => (
        binding.queueName === queue.name
        && binding.routingKey === routingKey
        && sameTable(binding.arguments, argumentsTable)
      ));
      if (index === -1) {
        return { apply: () => undefined };
      }
      const binding = exchange.queueBindings[index]!;
      const autoDeleteExchanges = this.planAutoDeleteExchanges(
        new Set<string>(),
        new Set<string>(),
        new Set([binding]),
        new Set<ExchangeBinding>(),
      );
      const storedBinding: StoredQueueBinding = {
        queueName: queue.name,
        exchangeName,
        routingKey,
        // The client can supply the same fields in a different order.
        arguments: encodeStoredFieldTable(binding.arguments),
      };
      const event = queue.options.durable
        && !queue.options.exclusive
        && exchange.options.durable
        && this.journal !== undefined
        ? { type: "queue.unbind" as const, binding: storedBinding }
        : undefined;
      const journalEvent = this.combineJournalEvents([
        event,
        ...this.exchangeDeletionEvents(autoDeleteExchanges),
      ]);
      return {
        ...(journalEvent === undefined ? {} : { event: journalEvent }),
        apply: () => {
          exchange.queueBindings.splice(index, 1);
          this.removeConsistentHashDestination(exchange, { kind: "queue", name: binding.queueName });
          this.removeAutoDeleteExchanges(autoDeleteExchanges);
        },
      };
    });
  }

  async deleteQueue(
    name: string,
    connectionId: string,
    ifUnused: boolean,
    ifEmpty: boolean,
  ): Promise<number> {
    if (this.options.cluster !== undefined && !this.queues.has(name)) {
      await this.synchronizeClusterMetadata();
    }
    const clusteredQueue = this.queues.get(name);
    if (clusteredQueue?.quorumGroupId !== undefined && this.options.cluster !== undefined) {
      return this.deleteClusteredQuorumQueue(clusteredQueue, connectionId, ifUnused, ifEmpty);
    }
    if (clusteredQueue?.streamGroupId !== undefined && this.options.cluster !== undefined) {
      return this.deleteClusteredStreamQueue(clusteredQueue, connectionId);
    }
    return this.transact(() => {
      const queue = this.queues.get(name);
      if (queue === undefined) {
        return { apply: () => 0 };
      }
      this.ensureQueueOwner(queue, connectionId);
      if (queue.queueType !== "stream" && ifUnused && queue.consumers.length > 0) {
        throw new BrokerOperationError("Queue has active consumers", 406);
      }
      if (queue.queueType !== "stream" && ifEmpty && queueMessageCount(queue) > 0) {
        throw new BrokerOperationError("Queue contains messages", 406);
      }
      const autoDeleteExchanges = this.planAutoDeleteExchanges(
        new Set([queue.name]),
      );
      const queueDeleteEvent = queue.options.durable && !queue.options.exclusive && this.journal !== undefined
        ? { type: "queue.delete" as const, name }
        : undefined;
      const event = this.combineJournalEvents([
        queueDeleteEvent,
        ...this.exchangeDeletionEvents(autoDeleteExchanges),
      ]);
      return {
        ...(event === undefined ? {} : { event }),
        apply: () => {
          const count = this.removeQueue(queue);
          this.removeAutoDeleteExchanges(autoDeleteExchanges);
          return count;
        },
      };
    });
  }

  private async deleteClusteredQuorumQueue(
    queue: QueueRecord,
    connectionId: string,
    ifUnused: boolean,
    ifEmpty: boolean,
  ): Promise<number> {
    this.ensureQueueOwner(queue, connectionId);
    const cluster = this.options.cluster;
    const groupId = queue.quorumGroupId;
    if (cluster === undefined || groupId === undefined) {
      throw new BrokerOperationError("Cluster queue deletion requires a clustered quorum queue", 541);
    }
    await this.refreshClusteredQuorumQueue(queue);
    await this.ensureClusterConsumerState();
    const metadataGroup = this.metadataGroup;
    if (metadataGroup === undefined) {
      throw new BrokerOperationError("Cluster metadata group is not available", 541);
    }
    const begin = await this.proposeClusterMetadata(metadataGroup, Buffer.from(JSON.stringify({
      version: 1,
      type: "queue.delete.begin",
      name: queue.name,
      groupId,
      ifUnused,
    }), "utf8"));
    const beginResult = readClusterCommandResult(begin.value, "Cluster queue deletion failed");
    if (!beginResult.ok) {
      throw new BrokerOperationError(beginResult.message, beginResult.replyCode);
    }

    const deletion = readQuorumQueueDeleteResult(await this.applyQuorumQueueCommand(queue, {
      version: 1,
      type: "delete",
      ifEmpty,
    }, false));
    if (!deletion.ok) {
      try {
        await this.proposeClusterMetadata(metadataGroup, Buffer.from(JSON.stringify({
          version: 1,
          type: "queue.delete.abort",
          name: queue.name,
          groupId,
        }), "utf8"));
      } catch (error) {
        try {
          this.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {
          // Error reporting is isolated from queue deletion.
        }
      }
      throw new BrokerOperationError(deletion.message, 406);
    }

    const commit = await this.proposeClusterMetadata(metadataGroup, Buffer.from(JSON.stringify({
      version: 1,
      type: "queue.delete.commit",
      name: queue.name,
      groupId,
      messageCount: deletion.messageCount,
    }), "utf8"));
    const commitResult = readClusterCommandResult(commit.value, "Cluster queue deletion failed");
    if (!commitResult.ok) {
      throw new BrokerOperationError(commitResult.message, commitResult.replyCode);
    }
    return deletion.messageCount;
  }

  private async deleteClusteredStreamQueue(queue: QueueRecord, connectionId: string): Promise<number> {
    this.ensureQueueOwner(queue, connectionId);
    const cluster = this.options.cluster;
    const groupId = queue.streamGroupId;
    if (cluster === undefined || groupId === undefined) {
      throw new BrokerOperationError("Cluster queue deletion requires a clustered stream", 541);
    }
    await this.refreshClusteredStreamQueue(queue);
    await this.ensureClusterConsumerState();
    const metadataGroup = this.metadataGroup;
    if (metadataGroup === undefined) {
      throw new BrokerOperationError("Cluster metadata group is not available", 541);
    }
    const begin = await this.proposeClusterMetadata(metadataGroup, Buffer.from(JSON.stringify({
      version: 1,
      type: "queue.delete.begin",
      name: queue.name,
      groupId,
      ifUnused: false,
    }), "utf8"));
    const beginResult = readClusterCommandResult(begin.value, "Cluster stream deletion failed");
    if (!beginResult.ok) {
      throw new BrokerOperationError(beginResult.message, beginResult.replyCode);
    }
    const commit = await this.proposeClusterMetadata(metadataGroup, Buffer.from(JSON.stringify({
      version: 1,
      type: "queue.delete.commit",
      name: queue.name,
      groupId,
      messageCount: queueMessageCount(queue),
    }), "utf8"));
    const commitResult = readClusterCommandResult(commit.value, "Cluster stream deletion failed");
    if (!commitResult.ok) {
      throw new BrokerOperationError(commitResult.message, commitResult.replyCode);
    }
    return queueMessageCount(queue);
  }

  async purgeQueue(name: string, connectionId: string): Promise<number> {
    if (this.options.cluster !== undefined && !this.queues.has(name)) {
      await this.synchronizeClusterMetadata();
    }
    const current = this.getQueue(name, connectionId);
    if (current.queueType === "stream") {
      throw new BrokerOperationError("Purge is not supported on stream queues", 540);
    }
    await this.refreshClusteredQuorumQueue(current);
    return this.transact(() => {
      const queue = this.getQueue(name, connectionId);
      const count = queueMessageCount(queue);
      const readyIds = new Set([
        ...queue.messages.map((message) => message.id),
        ...queue.delayedMessages.map((message) => message.id),
      ]);
      const event = queue.options.durable
        && !queue.options.exclusive
        && queue.quorumGroupId === undefined
        && this.journal !== undefined
        ? { type: "queue.purge" as const, name, messageIds: [...readyIds] }
        : undefined;
      return {
        ...(event === undefined ? {} : { event }),
        apply: async () => {
          if (queue.quorumStateMachine !== undefined) {
            await this.applyQuorumQueueCommand(queue, { version: 1, type: "purge" });
            return count;
          }
          queue.messages.length = 0;
          queue.readyBytes = 0n;
          queue.persistentMessages.deleteAll(readyIds);
          this.scheduleExpiration(queue);
          return count;
        },
      };
    });
  }

  async deleteExchange(name: string, ifUnused: boolean): Promise<void> {
    if (this.options.cluster !== undefined) {
      await this.synchronizeClusterMetadata();
      const exchange = this.exchanges.get(name);
      if (exchange?.options.durable === true) {
        await this.proposeClusterTopologyCommand({
          type: "exchange.delete",
          name,
          ifUnused,
        }, "Cluster exchange deletion failed");
        return;
      }
    }
    await this.transact(() => {
      const exchange = this.exchanges.get(name);
      if (exchange === undefined) {
        return { apply: () => undefined };
      }
      if (name.startsWith("amq.") || name.length === 0) {
        throw new BrokerOperationError("Predeclared exchanges cannot be deleted", 403);
      }
      if (ifUnused && this.exchangeHasBindings(exchange)) {
        throw new BrokerOperationError("Exchange has active bindings", 406);
      }
      const autoDeleteExchanges = this.planAutoDeleteExchanges(
        new Set<string>(),
        new Set([exchange.name]),
      );
      const exchangeDeleteEvent = exchange.options.durable && this.journal !== undefined
        ? { type: "exchange.delete" as const, name }
        : undefined;
      const event = this.combineJournalEvents([
        exchangeDeleteEvent,
        ...this.exchangeDeletionEvents(autoDeleteExchanges),
      ]);
      return {
        ...(event === undefined ? {} : { event }),
        apply: () => {
          this.removeExchange(exchange);
          this.removeAutoDeleteExchanges(autoDeleteExchanges);
        },
      };
    });
  }

  async addConsumer(
    queueName: string,
    connectionId: string,
    consumer: BrokerConsumer,
  ): Promise<QueueRecord> {
    if (this.options.cluster !== undefined && !this.queues.has(queueName)) {
      await this.synchronizeClusterMetadata();
    }
    const currentQueue = this.queues.get(queueName);
    if (currentQueue?.streamGroupId !== undefined && this.options.cluster !== undefined) {
      if (!currentQueue.streamMemberIds?.includes(this.options.cluster.nodeId)) {
        throw new BrokerOperationError("Stream does not have a running replica on this node", 406);
      }
      await this.refreshClusteredStreamQueue(currentQueue);
    }
    return this.transact(() => {
      const queue = this.getQueue(queueName, connectionId);
      if (queue.streamGroupId !== undefined
        && !queue.streamMemberIds?.includes(this.options.cluster?.nodeId ?? "")) {
        throw new BrokerOperationError("Stream does not have a running replica on this node", 406);
      }
      if (queue.singleActiveConsumer && consumer.exclusive) {
        throw new BrokerOperationError(
          "Exclusive consumers cannot be used with single active consumer",
          403,
        );
      }
      if (
        (consumer.exclusive && queue.consumers.length > 0)
        || queue.consumers.some((candidate) => candidate.exclusive)
      ) {
        throw new BrokerOperationError(
          consumer.exclusive ? "Queue already has a consumer" : "Queue has an exclusive consumer",
          403,
        );
      }
      if (queue.consumers.some((candidate) => candidate.tag === consumer.tag)) {
        throw new BrokerOperationError("Consumer tag is already in use", 530);
      }
      const clusterGroupId = clusterGroupIdForQueue(queue);
      const clusteredQueue = clusterGroupId !== undefined && this.options.cluster !== undefined;
      const event = clusteredQueue ? undefined : this.queueExpirationEvent(queue, undefined);
      return {
        ...(event === undefined ? {} : { event }),
        apply: async () => {
          let clusterConsumerId: string | undefined;
          if (clusterGroupId !== undefined && this.options.cluster !== undefined) {
            clusterConsumerId = await this.registerClusterConsumer(queue, consumer);
            const registration = this.clusterConsumerRegistrations.get(queue.name)?.get(clusterConsumerId);
            if (this.queues.get(queue.name) !== queue
              || registration?.groupId !== clusterGroupId) {
              consumer.cancel();
              throw new BrokerOperationError("Queue is unavailable for new consumers", 404);
            }
          }
          if (queue.streamStateMachine !== undefined) {
            consumer.streamNextOffset = queue.singleActiveConsumer
              && queue.streamSingleActiveNextOffset !== undefined
              && consumer.streamOffsetSpec === undefined
              ? queue.streamSingleActiveNextOffset
              : queue.streamStateMachine.resolveOffset(consumer.streamOffsetSpec ?? { type: "next" });
            consumer.streamAcknowledgedOffset = consumer.streamNextOffset;
            consumer.streamOutstandingOffsets ??= new Set<bigint>();
            consumer.streamAcknowledgedOffsets ??= new Set<bigint>();
            consumer.streamRedeliveryOffsets ??= new Set<bigint>();
          }
          queue.consumers.push(consumer);
          if (queue.singleActiveConsumer) {
            if (clusterConsumerId !== undefined && queue.quorumGroupId !== undefined) {
              queue.activeConsumer = queue.quorumActiveConsumerId === clusterConsumerId ? consumer : undefined;
            } else if (queue.activeConsumer === undefined) {
              queue.activeConsumer = consumer;
            }
          }
          queue.hasHadConsumer = true;
          this.setQueueExpiration(queue, undefined);
          return queue;
        },
      };
    });
  }

  async removeConsumer(queueName: string, consumer: BrokerConsumer): Promise<void> {
    if (consumer.directReplyToRoute !== undefined) {
      if (this.directReplyToConsumers.get(consumer.directReplyToRoute) === consumer) {
        this.directReplyToConsumers.delete(consumer.directReplyToRoute);
      }
      return;
    }
    const cluster = this.options.cluster;
    const queueBeforeRemoval = this.queues.get(queueName);
    const clusterGroupId = cluster === undefined ? undefined : clusterGroupIdForQueue(queueBeforeRemoval);
    const clusterConsumerId = clusterGroupId === undefined || cluster === undefined
      ? undefined
      : cluster.nodeId + ":" + this.consumerDeliveryId(consumer);
    const deleted = await this.transact(() => {
      const queue = this.queues.get(queueName);
      if (queue === undefined) {
        return { apply: () => false };
      }
      const remainingConsumerCount = queue.consumers.filter((candidate) => candidate !== consumer).length;
      const deleteAfterLastConsumer = queue.options.autoDelete
        && queue.hasHadConsumer
        && remainingConsumerCount === 0;
      const autoDeleteExchanges = deleteAfterLastConsumer
        ? this.planAutoDeleteExchanges(new Set([queue.name]))
        : [];
      const expiresAt = deleteAfterLastConsumer || remainingConsumerCount > 0
        ? undefined
        : nextQueueExpiration(queue.options, remainingConsumerCount);
      const queueDeleteEvent = deleteAfterLastConsumer
        && queue.options.durable
        && !queue.options.exclusive
        && this.journal !== undefined
        ? { type: "queue.delete" as const, name: queue.name }
        : undefined;
      const clusteredQueue = clusterGroupIdForQueue(queue) !== undefined && this.options.cluster !== undefined;
      const event = clusteredQueue
        ? undefined
        : deleteAfterLastConsumer
        ? this.combineJournalEvents([
          queueDeleteEvent,
          ...this.exchangeDeletionEvents(autoDeleteExchanges),
        ])
        : this.queueExpirationEvent(queue, expiresAt);
      return {
        ...(event === undefined ? {} : { event }),
        apply: () => {
          const index = queue.consumers.indexOf(consumer);
          if (queue.streamStateMachine !== undefined
            && queue.singleActiveConsumer
            && queue.activeConsumer === consumer
            && consumer.streamAcknowledgedOffset !== undefined) {
            queue.streamSingleActiveNextOffset = consumer.streamAcknowledgedOffset;
          }
          if (index !== -1) {
            queue.consumers.splice(index, 1);
            if (queue.activeConsumer === consumer) {
              queue.activeConsumer = queue.singleActiveConsumer
                && queue.quorumGroupId !== undefined
                && this.options.cluster !== undefined
                ? undefined
                : queue.singleActiveConsumer
                ? highestPriorityConsumer(queue.consumers)
                : undefined;
              const nextActiveConsumer = queue.activeConsumer;
              if (queue.streamStateMachine !== undefined
                && nextActiveConsumer !== undefined
                && nextActiveConsumer.streamOffsetSpec === undefined
                && queue.streamSingleActiveNextOffset !== undefined) {
                nextActiveConsumer.streamNextOffset = queue.streamSingleActiveNextOffset;
                nextActiveConsumer.streamAcknowledgedOffset = queue.streamSingleActiveNextOffset;
              }
            }
            if (queue.nextConsumerIndex >= queue.consumers.length) {
              queue.nextConsumerIndex = 0;
            }
          }
          if (deleteAfterLastConsumer && queue.consumers.length === 0) {
            this.removeQueue(queue);
            this.removeAutoDeleteExchanges(autoDeleteExchanges);
            return true;
          }
          this.setQueueExpiration(queue, clusteredQueue ? undefined : expiresAt);
          return false;
        },
      };
    });
    if (clusterGroupId !== undefined && clusterConsumerId !== undefined) {
      try {
        await this.unregisterClusterConsumer(queueName, clusterGroupId, clusterConsumerId);
      } catch (error) {
        try {
          this.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {
          // Error reporting is isolated from consumer removal.
        }
      }
    }
    if (!deleted) {
      const queue = this.queues.get(queueName);
      if (queue !== undefined) {
        if (queue.quorumStateMachine !== undefined) {
          try {
            await this.applyQuorumQueueCommand(queue, {
              version: 1,
              type: "defer.release",
              consumerId: this.quorumConsumerId(queue, consumer),
            });
          } catch (error) {
            try {
              this.onError(error instanceof Error ? error : new Error(String(error)));
            } catch {
              // Error reporting is isolated from queue delivery.
            }
          }
        }
        await this.dispatch(queue);
      }
    }
  }

  async closeConnection(connectionId: string): Promise<void> {
    await this.transact(() => {
      const exclusiveQueues = [...this.queues.values()].filter(
        (queue) => queue.ownerConnectionId === connectionId,
      );
      const autoDeleteExchanges = this.planAutoDeleteExchanges(
        new Set(exclusiveQueues.map((queue) => queue.name)),
      );
      const event = this.combineJournalEvents(this.exchangeDeletionEvents(autoDeleteExchanges));
      return {
        ...(event === undefined ? {} : { event }),
        apply: () => {
          for (const queue of exclusiveQueues) {
            if (this.queues.get(queue.name) === queue) {
              this.removeQueue(queue);
            }
          }
          this.removeAutoDeleteExchanges(autoDeleteExchanges);
        },
      };
    });
  }

  async publish(
    exchangeName: string,
    routingKey: string,
    message: BrokerMessage,
    streamPublisherSequence?: BrokerStreamPublisherSequence,
    traceContext?: BrokerTraceContext,
    options: BrokerPublishOptions = {},
  ): Promise<BrokerPublishResult> {
    if (streamPublisherSequence !== undefined) {
      const streamQueue = this.queues.get(routingKey);
      if (
        exchangeName !== ""
        || streamPublisherSequence.stream !== routingKey
        || streamQueue?.queueType !== "stream"
        || Buffer.byteLength(streamPublisherSequence.reference, "utf8") > 256
        || streamPublisherSequence.publishingId < 0n
        || streamPublisherSequence.publishingId > 0xffff_ffff_ffff_ffffn
      ) {
        throw new BrokerOperationError("Stream publisher reference or publishing ID is invalid", 406);
      }
    }
    if (
      this.options.cluster !== undefined
      && exchangeName === ""
      && messageRoutingKeys(message, true).some((key) => !this.queues.has(key))
    ) {
      await this.synchronizeClusterMetadata();
    }
    const directReplyToRoutes = exchangeName === ""
      ? messageRoutingKeys(message, true).filter(isDirectReplyToRoute)
      : [];
    let stored = false;
    const replications: Array<Promise<ReplicationResult>> = [];
    const result = await this.transact(() => {
      const streamQueue = streamPublisherSequence === undefined ? undefined : this.queues.get(routingKey);
      const clusterStreamPublisher = streamPublisherSequence !== undefined
        && streamQueue?.streamGroupId !== undefined;
      if (streamPublisherSequence !== undefined && !clusterStreamPublisher) {
        const previousSequence = this.streamPublisherSequences.get(
          streamPublisherSequenceKey(streamPublisherSequence.reference, routingKey),
        )?.sequence;
        if (previousSequence !== undefined && streamPublisherSequence.publishingId <= previousSequence) {
          // The first copy may still be on its way to the disk.
          stored = true;
          return {
            apply: () => ({
              destinations: [routingKey],
              rejected: false,
              queueNames: [],
              directReplyToRoutes: [],
              deduplicated: true,
            }),
          };
        }
      }
      const perMessageTtl = this.validatePublish(exchangeName, message);
      const destinations = new Set(this.resolveQueues(exchangeName, message));
      for (const route of directReplyToRoutes) {
        destinations.add(route);
      }
      const enqueuedAt = BigInt(Date.now());
      const publications: PlannedQueueMessage[] = [];
      for (const queueName of destinations) {
        const queue = this.queues.get(queueName);
        if (queue === undefined) {
          continue;
        }
        const queueTtl = queue.queueType === "stream"
          ? undefined
          : readQueueMessageTtl(queue.options.arguments);
        const ttl = queue.queueType === "stream" ? undefined : minimumTtl(perMessageTtl, queueTtl);
        const deliveryTime = queue.queueType === "quorum"
          ? readQuorumDeliveryTime(message)
          : undefined;
        const quorumReadyAt = deliveryTime !== undefined && deliveryTime > enqueuedAt
          ? deliveryTime
          : undefined;
        const immediateDeliveryAllowed = queue.queueType !== "stream"
          && ttl === 0n
          && quorumReadyAt === undefined
          && queue.consumers.some((consumer) => consumer.canReceive());
        const copy = queue.queueType === "stream"
          ? {
          ...message,
          body: Buffer.from(message.body),
          }
          : withQueueMessageTtl(message, enqueuedAt, queueTtl, perMessageTtl);
        const queuedCopy: BrokerMessage = {
          ...copy,
          body: Buffer.from(copy.body),
          ...(immediateDeliveryAllowed ? { immediateDeliveryAllowed: true } : {}),
        };
        delete queuedCopy[queueGeneration];
        delete queuedCopy.quorumReadyAt;
        if (quorumReadyAt !== undefined) {
          queuedCopy.quorumReadyAt = quorumReadyAt;
        }
        publications.push({ queueName, message: queuedCopy, fromClientPublish: true });
      }
      const plan = this.planQueuePublications(publications);
      const acceptedPublisherSequence = streamPublisherSequence !== undefined
        && !plan.rejected
        && destinations.has(routingKey)
        ? streamPublisherSequence
        : undefined;
      const event = this.queueProjectionEvent(plan.projections, new Map(), acceptedPublisherSequence);
      stored = event !== undefined;
      return {
        ...(event === undefined ? {} : { event }),
        apply: async () => {
          const applied = await this.applyQueueProjections(
            plan.projections,
            new Map(),
            acceptedPublisherSequence,
            replications,
          );
          if (
            acceptedPublisherSequence !== undefined
            && !clusterStreamPublisher
            && !applied.deduplicated
          ) {
            this.streamPublisherSequences.set(
              streamPublisherSequenceKey(acceptedPublisherSequence.reference, routingKey),
              {
                reference: acceptedPublisherSequence.reference,
                stream: routingKey,
                sequence: acceptedPublisherSequence.publishingId,
              },
            );
          }
          return {
            destinations: [...destinations],
            rejected: plan.rejected,
            queueNames: [...plan.projections.keys()],
            directReplyToRoutes,
            deduplicated: applied.deduplicated,
          };
        },
      };
    }, { waitForDisk: false });
    const synced = stored ? this.journal?.sync() : undefined;
    let { deduplicated, rejected } = result;
    const persisted = replications.length === 0 && synced === undefined
      ? undefined
      : Promise.all([Promise.all(replications), synced]).then(([outcomes]) => {
        deduplicated ||= outcomes.some((outcome) => outcome.deduplicated);
        rejected ||= outcomes.some((outcome) => outcome.rejected);
        return { rejected };
      });
    // Consumers may be served before the message is on disk. Whoever awaits this sees the failure.
    persisted?.catch(() => undefined);
    if (exchangeName !== RABBITMQ_FIREHOSE_EXCHANGE) {
      await this.publishFirehoseEvent("publish", exchangeName, undefined, message, traceContext, result.queueNames);
    }
    for (const queueName of result.queueNames) {
      const queue = this.queues.get(queueName);
      if (queue !== undefined) {
        // Replicated queues are served when this node applies the message.
        if (isReplicated(queue)) await this.waitForPublishingRoom(queue);
        else await this.dispatch(queue);
      }
    }
    for (const route of result.directReplyToRoutes) {
      const consumer = this.directReplyToConsumers.get(route);
      if (consumer === undefined || !consumer.canReceive()) {
        continue;
      }
      consumer.beginDelivery();
      try {
        await consumer.deliver(DIRECT_REPLY_TO_QUEUE, {
          ...message,
          body: Buffer.from(message.body),
        });
      } finally {
        consumer.endDelivery();
      }
    }
    if (options.deferPersistence !== true) await persisted;
    return {
      destinations: result.destinations,
      rejected,
      ...(streamPublisherSequence === undefined || (options.deferPersistence === true && replications.length > 0)
        ? {}
        : { deduplicated }),
      ...(options.deferPersistence === true && persisted !== undefined ? { persisted } : {}),
    };
  }

  private async publishFirehoseEvent(
    kind: "publish" | "deliver",
    exchangeName: string,
    queueName: string | undefined,
    message: BrokerMessage,
    context: BrokerTraceContext | undefined,
    routedQueues: readonly string[] = [],
  ): Promise<void> {
    if (!this.firehoseEnabled || exchangeName === RABBITMQ_FIREHOSE_EXCHANGE) return;
    const traceExchange = this.exchanges.get(RABBITMQ_FIREHOSE_EXCHANGE);
    if (traceExchange === undefined
      || (traceExchange.queueBindings.length === 0 && traceExchange.exchangeBindings.length === 0)) {
      return;
    }
    const headers: AmqpFieldTable = [
      ["exchange_name", { type: "longstr", value: exchangeName }],
      ["routing_keys", {
        type: "array",
        value: messageRoutingKeys(message, true).map((key) => ({ type: "longstr" as const, value: key })),
      }],
      ["properties", { type: "table", value: firehoseMessageProperties(message.properties) }],
      ["node", {
        type: "longstr",
        value: this.options.nodeName ?? this.options.cluster?.nodeId ?? "rabbit@localhost",
      }],
      ["vhost", { type: "longstr", value: this.options.virtualHost ?? this.options.cluster?.virtualHost ?? "/" }],
      ["connection", { type: "longstr", value: context?.connectionName ?? "" }],
      ["channel", { type: "signedInt", value: context?.channelNumber ?? 0 }],
      ["user", { type: "longstr", value: context?.username ?? "" }],
      ...(kind === "publish"
        ? [["routed_queues", {
          type: "array" as const,
          value: routedQueues.map((name) => ({ type: "longstr" as const, value: name })),
        }] as const]
        : [["redelivered", { type: "signedInt" as const, value: message.redelivered ? 1 : 0 }] as const]),
    ];
    const traceMessage: BrokerMessage = {
      id: randomUUID(),
      body: Buffer.from(message.body),
      properties: { ...message.properties, headers },
      exchange: RABBITMQ_FIREHOSE_EXCHANGE,
      routingKey: kind === "publish" ? "publish." + exchangeName : "deliver." + (queueName ?? ""),
      redelivered: false,
      deliveryAttempted: false,
    };
    try {
      await this.publish(RABBITMQ_FIREHOSE_EXCHANGE, traceMessage.routingKey, traceMessage);
    } catch (error) {
      try {
        this.onError(error instanceof Error ? error : new Error(String(error)));
      } catch {
        // Firehose delivery is isolated from the source message operation.
      }
    }
  }

  private planQueuePublications(
    publications: readonly PlannedQueueMessage[],
    initialReadyRemovals: ReadonlyMap<string, ReadonlySet<string>> = new Map(),
  ): { readonly projections: Map<string, QueueProjection>; readonly rejected: boolean } {
    const projections = new Map<string, QueueProjection>();
    const pending = [...publications];
    const enqueuedAt = BigInt(Date.now());
    let rejected = false;
    const projectionFor = (queueName: string): QueueProjection | undefined => {
      const existingProjection = projections.get(queueName);
      if (existingProjection !== undefined) {
        return existingProjection;
      }
      const queue = this.queues.get(queueName);
      if (queue === undefined) {
        return undefined;
      }
      const removedIds = new Set(initialReadyRemovals.get(queueName) ?? []);
      const enforcesLimits = !isReplicated(queue)
        && (queue.maxLength !== undefined || queue.maxLengthBytes !== undefined);
      const hasInitialRemovals = removedIds.size > 0;
      const materialized = hasInitialRemovals;
      const messages = materialized
        ? queue.messages.filter((message) => !removedIds.has(message.id))
        : [];
      const removedState = hasInitialRemovals
        ? queue.messages.reduce((state, message) => (
          removedIds.has(message.id)
            ? { count: state.count + 1, bytes: state.bytes + BigInt(message.body.byteLength) }
            : state
        ), { count: 0, bytes: 0n })
        : { count: 0, bytes: 0n };
      const removedDelayedState = queue.delayedMessages.reduce((state, message) => (
        removedIds.has(message.id)
          ? { count: state.count + 1, bytes: state.bytes + BigInt(message.body.byteLength) }
          : state
      ), { count: 0, bytes: 0n });
      const projection: QueueProjection = {
        queue,
        originalMessageIds: materialized ? new Set(queue.messages.map((message) => message.id)) : new Set(),
        removedIds,
        additions: [],
        enforcesLimits,
        messages,
        materialized,
        readyCount: queue.messages.length - removedState.count,
        readyBytes: queue.readyBytes - removedState.bytes,
        lengthCount: queue.messages.length - removedState.count + queue.delayedCount - removedDelayedState.count
          + queue.pendingDeadLetters.length,
        lengthBytes: queue.readyBytes - removedState.bytes + delayedQueueMessageBytes(queue) - removedDelayedState.bytes
          + pendingDeadLetterBytes(queue),
      };
      projections.set(queueName, projection);
      return projection;
    };
    for (const queueName of initialReadyRemovals.keys()) {
      projectionFor(queueName);
    }
    const materializeProjection = (projection: QueueProjection): void => {
      if (projection.materialized) {
        return;
      }
      projection.originalMessageIds = new Set(projection.queue.messages.map((message) => message.id));
      replaceContents(projection.messages, projection.queue.messages);
      for (const message of projection.additions) {
        if (projection.queue.queueType === "quorum") {
          insertQuorumMessage(projection.messages, projection.queue.maxPriority, message, false);
        } else {
          insertMessageInList(projection.messages, projection.queue.maxPriority, message);
        }
      }
      projection.additions.length = 0;
      projection.materialized = true;
    };
    const addDeadLetterCandidates = (queue: QueueRecord, message: BrokerMessage): void => {
      const deadLetterExchange = findTableString(queue.options.arguments, "x-dead-letter-exchange");
      if (
        deadLetterExchange === undefined
        || (deadLetterExchange.length > 0 && !this.exchanges.has(deadLetterExchange))
        || hasDeadLetterCycle(message, queue.name, "maxlen")
      ) {
        return;
      }
      const routingKeyOverride = findTableString(queue.options.arguments, "x-dead-letter-routing-key");
      const deadLetterMessage = makeDeadLetterMessage(
        queue.name,
        message,
        deadLetterExchange,
        routingKeyOverride,
        "maxlen",
      );
      const routingKeys = routingKeyOverride === undefined
        ? messageRoutingKeys(message, true)
        : [routingKeyOverride];
      for (const targetName of this.resolveQueues(
        deadLetterExchange,
        deadLetterMessage,
        routingKeys,
      )) {
        const target = this.queues.get(targetName);
        if (target === undefined) {
          continue;
        }
        const ttl = target.queueType === "stream"
          ? undefined
          : readQueueMessageTtl(target.options.arguments);
        const immediateDeliveryAllowed = target.queueType !== "stream"
          && ttl === 0n
          && target.consumers.some((consumer) => consumer.canReceive());
        const copy: BrokerMessage = target.queueType === "stream"
          ? {
            ...deadLetterMessage,
            body: Buffer.from(deadLetterMessage.body),
            streamTimestampMs: enqueuedAt,
          }
          : withQueueMessageTtl(deadLetterMessage, enqueuedAt, ttl);
        const queuedCopy: BrokerMessage = {
          ...copy,
          ...(immediateDeliveryAllowed ? { immediateDeliveryAllowed: true } : {}),
        };
        pending.push({ queueName: targetName, message: queuedCopy, fromClientPublish: false });
      }
    };

    for (let cursor = 0; cursor < pending.length; cursor += 1) {
      const publication = pending[cursor];
      if (publication === undefined) {
        continue;
      }
      const projection = projectionFor(publication.queueName);
      if (projection === undefined) {
        continue;
      }
      const queue = projection.queue;
      const publicationMessage = queue.queueType === "stream"
        && publication.message.streamTimestampMs === undefined
        ? { ...publication.message, streamTimestampMs: enqueuedAt }
        : publication.message;
      if (!projection.enforcesLimits && !projection.materialized) {
        projection.additions.push(publicationMessage);
        projection.readyCount += 1;
        projection.readyBytes += BigInt(publicationMessage.body.byteLength);
        projection.lengthCount += 1;
        projection.lengthBytes += BigInt(publicationMessage.body.byteLength);
        continue;
      }
      const exceedsAfterInsert = () => projection.enforcesLimits && (
        (queue.maxLength !== undefined && BigInt(projection.lengthCount) > queue.maxLength)
        || (
          queue.maxLengthBytes !== undefined
          && projection.lengthBytes > queue.maxLengthBytes
        )
      );
      const exceedsIfInserted = projection.enforcesLimits && (
        (queue.maxLength !== undefined && BigInt(projection.lengthCount + 1) > queue.maxLength)
        || (
          queue.maxLengthBytes !== undefined
          && projection.lengthBytes + BigInt(publicationMessage.body.byteLength) > queue.maxLengthBytes
        )
      );
      if (exceedsIfInserted && queue.overflow !== "drop-head") {
        if (publication.fromClientPublish) {
          rejected = true;
        }
        if (queue.overflow === "reject-publish-dlx") {
          addDeadLetterCandidates(queue, publicationMessage);
        }
        continue;
      }
      // FIFO queues evict a prefix. Keep only its IDs while planning so a full
      // queue can accept the next publication without copying the backlog.
      if (exceedsIfInserted && (queue.queueType !== "classic" || queue.maxPriority !== undefined)) {
        materializeProjection(projection);
      }
      if (!projection.materialized) {
        projection.additions.push(publicationMessage);
      } else if (queue.queueType === "quorum") {
        insertQuorumMessage(projection.messages, queue.maxPriority, publicationMessage, false);
      } else {
        insertMessageInList(projection.messages, queue.maxPriority, publicationMessage);
      }
      projection.readyCount += 1;
      projection.readyBytes += BigInt(publicationMessage.body.byteLength);
      projection.lengthCount += 1;
      projection.lengthBytes += BigInt(publicationMessage.body.byteLength);
      while (exceedsAfterInsert()) {
        let dropped: BrokerMessage | undefined;
        let dropDelayed = false;
        if (!projection.materialized) {
          const original = queue.messages[projection.removedIds.size];
          dropped = original ?? projection.additions.shift();
          if (original !== undefined) projection.removedIds.add(original.id);
        } else {
          const head = projection.messages[0];
          const delayedIds = new Set(queue.delayedMessages.map((message) => message.id));
          const delayedHead = delayedIds.size === 0 ? undefined : [...queue.persistentMessages].find((message) => (
            delayedIds.has(message.id) && !projection.removedIds.has(message.id)
          ));
          dropDelayed = delayedHead !== undefined
            && (head === undefined || !projection.originalMessageIds.has(head.id));
          dropped = dropDelayed ? delayedHead : projection.messages.shift();
          if (dropped !== undefined && (dropDelayed || projection.originalMessageIds.has(dropped.id))) {
            projection.removedIds.add(dropped.id);
          }
        }
        if (dropped === undefined) break;
        projection.lengthCount -= 1;
        projection.lengthBytes -= BigInt(dropped.body.byteLength);
        if (!dropDelayed) {
          projection.readyCount -= 1;
          projection.readyBytes -= BigInt(dropped.body.byteLength);
        }
        addDeadLetterCandidates(queue, dropped);
      }
    }
    return { projections, rejected };
  }

  private queueProjectionEvent(
    projections: ReadonlyMap<string, QueueProjection>,
    additionalSettlements: ReadonlyMap<string, ReadonlySet<string>> = new Map(),
    publisherSequence?: BrokerStreamPublisherSequence,
  ): DurableJournalEvent | undefined {
    const settlements = new Map<string, Set<string>>();
    for (const [queueName, ids] of additionalSettlements) {
      settlements.set(queueName, new Set(ids));
    }
    const events: DurableJournalMutation[] = [];
    const published = [...projections].map(([queueName, projection]) => {
      const queue = projection.queue;
      const newMessages = projection.materialized
        ? projection.messages.filter((message) => !projection.originalMessageIds.has(message.id))
        : projection.additions;
      if (queue.queueType === "stream") {
        if (queue.streamStateMachine === undefined) {
          throw new BrokerOperationError("Stream queue has no stream state machine", 541);
        }
        if (clusterGroupIdForQueue(queue) === undefined && this.journal !== undefined) {
          const preview = queue.streamStateMachine.previewAppend(newMessages.map((message) => ({
            message: encodeStoredMessage(message),
            timestampMs: message.streamTimestampMs ?? BigInt(Date.now()),
          })));
          for (let index = 0; index < preview.length; index += 1) {
            const step = preview[index]!;
            events.push({
              type: "stream.append",
              queueName,
              message: step.entry.message,
              segmentStartOffset: step.entry.segmentStartOffset.toString(),
              firstOffset: step.firstOffset.toString(),
              nextOffset: step.nextOffset.toString(),
              evictedMessageIds: [...step.evictedMessageIds],
              evictedSegmentStartOffsets: step.evictedSegmentStartOffsets.map(String),
            });
          }
        }
        if (
          publisherSequence !== undefined
          && publisherSequence.stream === queue.name
          && newMessages.length > 0
          && queue.streamGroupId === undefined
          && this.journal !== undefined
        ) {
          events.push({
            type: "stream.publisher.sequence.store",
            reference: publisherSequence.reference,
            stream: queue.name,
            sequence: publisherSequence.publishingId.toString(),
          });
        }
        return { queueName, messages: [] };
      }
      const removedPersistentIds = projection.removedIds.size > 0
        ? [...projection.removedIds].filter((id) => queue.persistentMessages.has(id))
        : [];
      if (removedPersistentIds.length > 0) {
        const queueSettlements = settlements.get(queueName) ?? new Set<string>();
        for (const id of removedPersistentIds) {
          queueSettlements.add(id);
        }
        settlements.set(queueName, queueSettlements);
      }
      const messages = projection.queue.quorumGroupId !== undefined
        ? []
        : newMessages
        .filter((message) => (
          queue.options.durable
          && !queue.options.exclusive
          && (queue.queueType === "quorum" || message.properties.deliveryMode === 2)
        ))
        .map(encodeStoredMessage);
      return { queueName, messages };
    }).filter((item) => item.messages.length > 0);
    if (published.length > 0) {
      events.push({ type: "messages.publish", queues: published });
    }
    const settledQueues = [...settlements]
      .map(([queueName, ids]) => ({ queueName, messageIds: [...ids] }))
      .filter((item) => (
        item.messageIds.length > 0
        && this.queues.get(item.queueName)?.queueType !== "stream"
        && clusterGroupIdForQueue(this.queues.get(item.queueName)!) === undefined
      ));
    if (settledQueues.length > 0) {
      events.push({ type: "messages.settle", queues: settledQueues });
    }
    return events.length === 0
      ? undefined
      : events.length === 1
        ? events[0]
        : { type: "batch", events };
  }

  private pendingDeadLetterJournalEvent(
    pendingByQueue: ReadonlyMap<QueueRecord, readonly StoredPendingDeadLetter[]>,
  ): DurableJournalMutation | undefined {
    const queues = [...pendingByQueue]
      .filter(([queue]) => queue.quorumGroupId === undefined)
      .map(([queue, pending]) => {
        const combinedPending = new Map(queue.pendingDeadLetters.map((item) => [item.sourceMessageId, item]));
        for (const item of pending) {
          combinedPending.set(item.sourceMessageId, item);
        }
        const messages = pending.map((item) => {
          const sourceMessage = queue.persistentMessages.get(item.sourceMessageId);
          if (sourceMessage === undefined) {
            throw new BrokerOperationError("Quorum dead-letter source message is missing", 541);
          }
          return encodeStoredMessage(sourceMessage);
        });
        return {
          queueName: queue.name,
          messages,
          pendingDeadLetters: [...combinedPending.values()],
        };
      });
    return queues.length === 0 ? undefined : { type: "messages.update", queues };
  }

  private async applyQueueProjections(
    projections: ReadonlyMap<string, QueueProjection>,
    additionalSettlements: ReadonlyMap<string, ReadonlySet<string>> = new Map(),
    publisherSequence?: BrokerStreamPublisherSequence,
    replications?: Array<Promise<ReplicationResult>>,
  ): Promise<{ readonly deduplicated: boolean }> {
    let deduplicated = false;
    for (const projection of projections.values()) {
      const queue = projection.queue;
      // Appending depends on nothing that is still on its way to the other nodes, so the next change
      // need not wait for it.
      if (replications !== undefined && isReplicated(queue) && !projection.materialized
        && projection.removedIds.size === 0) {
        const replication = queue.queueType === "stream"
          ? this.applyStreamProjection(
            projection,
            publisherSequence?.stream === queue.name ? publisherSequence : undefined,
          ).then((duplicate) => ({ deduplicated: duplicate, rejected: false }))
          : this.applyQuorumProjection(projection).then((rejected) => ({ deduplicated: false, rejected }));
        replications.push(this.trackPublish(queue, projection.additions, replication));
        continue;
      }
      if (queue.queueType === "stream") {
        if (publisherSequence?.stream === queue.name) {
          deduplicated = await this.applyStreamProjection(projection, publisherSequence) || deduplicated;
        } else {
          await this.applyStreamProjection(projection);
        }
        continue;
      }
      await this.applyQuorumProjection(projection);
      if (queue.quorumStateMachine !== undefined) {
        // The queue follows its state machine, which has applied the changes already.
        this.notifyClusterQueue(queue);
        continue;
      }
      if (!projection.materialized) {
        if (projection.removedIds.size > 0) removeReadyPrefix(queue, projection.removedIds);
        for (const message of projection.additions) {
          insertQueueMessage(queue, message);
          if (
            queue.options.durable
            && !queue.options.exclusive
            && message.properties.deliveryMode === 2
          ) {
            queue.persistentMessages.set(message);
          }
        }
        continue;
      }
      const finalIds = projection.materialized
        ? new Set(projection.messages.map((message) => message.id))
        : new Set<string>();
      replaceContents(queue.messages, projection.messages);
      queue.readyBytes = projection.readyBytes;
      const removedPersistentIds = projection.materialized
        ? new Set([...projection.originalMessageIds].filter((id) => !finalIds.has(id)))
        : new Set<string>();
      queue.persistentMessages.deleteAll(removedPersistentIds);
      const newMessages = projection.messages.filter((message) => !projection.originalMessageIds.has(message.id));
      for (const message of newMessages) {
        if (
          queue.options.durable
          && !queue.options.exclusive
          && message.properties.deliveryMode === 2
          && !queue.persistentMessages.has(message.id)
        ) {
          queue.persistentMessages.set(message);
        }
      }
    }
    for (const [queueName, ids] of additionalSettlements) {
      const queue = this.queues.get(queueName);
      if (queue !== undefined && queue.queueType !== "stream" && ids.size > 0) {
        queue.persistentMessages.deleteAll(ids);
      }
    }
    return { deduplicated };
  }

  private async applyStreamProjection(
    projection: QueueProjection,
    publisherSequence?: BrokerStreamPublisherSequence,
  ): Promise<boolean> {
    const queue = projection.queue;
    if (queue.streamStateMachine === undefined) {
      throw new BrokerOperationError("Stream queue has no stream state machine", 541);
    }
    const newMessages = projection.materialized
      ? projection.messages.filter((message) => !projection.originalMessageIds.has(message.id))
      : projection.additions;
    const results = await inOrder(isReplicated(queue), newMessages, (message) => {
      const timestampMs = message.streamTimestampMs ?? BigInt(Date.now());
      return this.applyStreamQueueCommand(queue, {
        version: 1,
        type: "append",
        timestampMs: timestampMs.toString(),
        ...(publisherSequence === undefined
          ? {}
          : {
            publisher: {
              reference: publisherSequence.reference,
              publishingId: publisherSequence.publishingId.toString(),
            },
          }),
        message: encodeStoredMessage(message),
      });
    });
    return results.some((result) => isRecord(result) && result.deduplicated === true);
  }

  /** Returns whether the queue was full and refused a message. */
  private async applyQuorumProjection(projection: QueueProjection): Promise<boolean> {
    const stateMachine = projection.queue.quorumStateMachine;
    if (stateMachine === undefined) {
      return false;
    }
    const originalDelayedMessageIds = new Set(projection.queue.delayedMessages.map((message) => message.id));
    const removedIds = [...projection.removedIds].filter((messageId) => (
      projection.originalMessageIds.has(messageId) || originalDelayedMessageIds.has(messageId)
    ));
    if (removedIds.length > 0) {
      await this.applyQuorumQueueCommand(projection.queue, {
        version: 1,
        type: "discard",
        messageIds: removedIds,
      }, false);
    }
    const newMessages = projection.materialized
      ? projection.messages.filter((message) => !projection.originalMessageIds.has(message.id))
      : projection.additions;
    const refusals = await inOrder(isReplicated(projection.queue), newMessages, (message) => (
      this.publishToQuorumQueue(projection.queue, message)
    ));
    return refusals.includes(true);
  }

  /** Returns whether the queue was full and refused the message. */
  private async publishToQuorumQueue(queue: QueueRecord, message: BrokerMessage): Promise<boolean> {
    // The queue on this node may lag behind the others, so the members apply the limits.
    const limited = isReplicated(queue)
      && (queue.maxLength !== undefined || queue.maxLengthBytes !== undefined);
    const deadLetters = findTableString(queue.options.arguments, "x-dead-letter-exchange") !== undefined;
    const result = await this.applyQuorumQueueCommand(queue, {
      version: 1,
      type: "publish",
      message: encodeStoredMessage(message),
      ...(limited
        ? {
          limit: {
            ...(queue.maxLength === undefined ? {} : { count: queue.maxLength.toString() }),
            ...(queue.maxLengthBytes === undefined ? {} : { bytes: queue.maxLengthBytes.toString() }),
            overflow: queue.overflow === "drop-head" ? "drop-head" as const : "reject-publish" as const,
            ...(deadLetters && queue.overflow === "drop-head" ? { returnDropped: true } : {}),
          },
        }
        : {}),
    }, false);
    if (!limited) return false;
    if (result === null && queue.overflow !== "drop-head") {
      throw new BrokerOperationError("The cluster received the message, but not whether the queue had room", 541);
    }
    if (!isRecord(result)) return false;
    if (result.rejected === true) {
      if (deadLetters && queue.overflow === "reject-publish-dlx") this.deadLetterDropped(queue, [message]);
      return true;
    }
    if (Array.isArray(result.dropped)) {
      this.deadLetterDropped(queue, result.dropped.map((dropped) => decodeStoredMessage(dropped as StoredMessage)));
    }
    return false;
  }

  /** One batch at a time: what is dropped meanwhile goes together in the next one. */
  private deadLetterDropped(queue: QueueRecord, messages: readonly BrokerMessage[]): void {
    if (queue.droppedMessages !== undefined) {
      queue.droppedMessages.push(...messages);
      return;
    }
    const waiting = [...messages];
    queue.droppedMessages = waiting;
    const operation = (async () => {
      try {
        while (waiting.length > 0) {
          const batch = waiting.splice(0).map((message) => ({ queueName: queue.name, message }));
          for (const destination of await this.deadLetter(batch, "maxlen")) {
            if (destination !== queue.name) await this.dispatchQueue(destination);
          }
        }
      } catch (error) {
        if (!this.stopped) this.reportError(error);
      } finally {
        delete queue.droppedMessages;
      }
    })();
    this.runningSettlements.add(operation);
    void operation.finally(() => this.runningSettlements.delete(operation));
  }

  /** Counts messages that a majority has not confirmed yet, so that publishers cannot run far ahead. */
  private async trackPublish(
    queue: QueueRecord,
    messages: readonly BrokerMessage[],
    replication: Promise<ReplicationResult>,
  ): Promise<ReplicationResult> {
    const unconfirmed = queue.unconfirmedPublishes ??= { count: 0, bytes: 0, waiters: [] };
    const bytes = messages.reduce((total, message) => total + message.body.byteLength, 0);
    unconfirmed.count += messages.length;
    unconfirmed.bytes += bytes;
    try {
      const result = await replication;
      this.notifyClusterQueue(queue);
      if (!this.hasQuorumReplica(queue)) this.scheduleQueueDispatch(queue);
      return result;
    } catch (error) {
      if (!this.stopped) this.reportError(error);
      throw error;
    } finally {
      unconfirmed.count -= messages.length;
      unconfirmed.bytes -= bytes;
      if (unconfirmed.count <= MAX_UNCONFIRMED_PUBLISHES / 2
        && unconfirmed.bytes <= MAX_UNCONFIRMED_PUBLISH_BYTES / 2) {
        for (const resume of unconfirmed.waiters.splice(0)) resume();
      }
    }
  }

  private async waitForPublishingRoom(queue: QueueRecord): Promise<void> {
    const unconfirmed = queue.unconfirmedPublishes;
    if (unconfirmed === undefined || (
      unconfirmed.count < MAX_UNCONFIRMED_PUBLISHES && unconfirmed.bytes < MAX_UNCONFIRMED_PUBLISH_BYTES
    )) {
      return;
    }
    await new Promise<void>((resume) => unconfirmed.waiters.push(resume));
  }

  validatePublish(exchangeName: string, message: BrokerMessage): bigint | undefined {
    const exchange = this.getExchange(exchangeName);
    if (exchange.options.internal) {
      throw new BrokerOperationError("Cannot publish directly to an internal exchange", 403);
    }
    return parseMessageExpiration(message.properties.expiration);
  }

  async acknowledge(
    deliveries: readonly {
      queueName: string;
      message: BrokerMessage;
      consumer?: BrokerConsumer | undefined;
    }[],
    { waitForReplication = false }: { readonly waitForReplication?: boolean } = {},
  ): Promise<void> {
    const local: Array<(typeof deliveries)[number]> = [];
    const settlements = new Set<Promise<void>>();
    for (const delivery of deliveries) {
      const queue = this.findDeliveryQueue(delivery.queueName, delivery.message);
      if (queue === undefined) continue;
      if (queue.quorumGroupId === undefined) {
        local.push(delivery);
        continue;
      }
      const { quorumDelivery } = delivery.message;
      if (quorumDelivery === undefined) {
        throw new BrokerOperationError("Quorum queue delivery is missing its settlement identifier", 541);
      }
      settlements.add(this.settleReplicatedDelivery(queue, quorumDelivery.consumerId, quorumDelivery.deliveryId));
      delete delivery.message.quorumDelivery;
    }
    if (waitForReplication) await Promise.all(settlements);
    if (local.length === 0) return;
    await this.transact(() => {
      const messagesByQueue = new Map<string, Set<string>>();
      const quorumDeliveries: Array<{ queueName: string; message: BrokerMessage }> = [];
      const streamDeliveries: Array<{
        readonly queue: QueueRecord;
        readonly consumer: BrokerConsumer;
        readonly offset: bigint;
      }> = [];
      for (const delivery of local) {
        const queue = this.findDeliveryQueue(delivery.queueName, delivery.message);
        if (queue?.queueType === "stream") {
          if (delivery.consumer !== undefined && delivery.message.streamOffset !== undefined) {
            streamDeliveries.push({ queue, consumer: delivery.consumer, offset: delivery.message.streamOffset });
          }
          continue;
        }
        if (queue?.quorumStateMachine !== undefined) {
          quorumDeliveries.push(delivery);
        }
        if (queue?.persistentMessages.has(delivery.message.id) === true) {
          const ids = messagesByQueue.get(delivery.queueName) ?? new Set<string>();
          ids.add(delivery.message.id);
          messagesByQueue.set(delivery.queueName, ids);
        }
      }
      const queues = [...messagesByQueue].map(([queueName, ids]) => ({
        queueName,
        messageIds: [...ids],
      }));
      const event = queues.length > 0 && this.journal !== undefined
        ? { type: "messages.settle" as const, queues }
        : undefined;
      return {
        ...(event === undefined ? {} : { event }),
        apply: async () => {
          await this.settleQuorumDeliveries(quorumDeliveries, false);
          for (const delivery of streamDeliveries) {
            this.acknowledgeStreamDelivery(delivery.queue, delivery.consumer, delivery.offset);
          }
          for (const [queueName, ids] of messagesByQueue) {
            const queue = this.queues.get(queueName);
            if (queue !== undefined) {
              queue.persistentMessages.deleteAll(ids);
            }
          }
        },
      };
    }, { waitForDisk: false });
  }

  private acknowledgeStreamDelivery(queue: QueueRecord, consumer: BrokerConsumer, offset: bigint): void {
    consumer.streamOutstandingOffsets?.delete(offset);
    const acknowledgedOffsets = consumer.streamAcknowledgedOffsets ?? new Set<bigint>();
    acknowledgedOffsets.add(offset);
    let acknowledgedOffset = consumer.streamAcknowledgedOffset ?? offset;
    while (acknowledgedOffsets.delete(acknowledgedOffset)) {
      acknowledgedOffset += 1n;
    }
    consumer.streamAcknowledgedOffsets = acknowledgedOffsets;
    consumer.streamAcknowledgedOffset = acknowledgedOffset;
    if (queue.singleActiveConsumer && queue.activeConsumer === consumer) {
      queue.streamSingleActiveNextOffset = acknowledgedOffset;
    }
  }

  private async settleQuorumDeliveries(
    deliveries: readonly { queueName: string; message: BrokerMessage }[],
    requeue: boolean,
    deliveryFailed = false,
    allowReadyMessages = false,
    nowMs = BigInt(Date.now()),
    persistMessageUpdates = false,
    deferredToken?: string,
    messageUpdatesById?: ReadonlyMap<string, BrokerMessage>,
  ): Promise<{ readonly returned: BrokerMessage[]; readonly discarded: BrokerMessage[] }> {
    const grouped = new Map<QueueRecord, Map<string, Set<string>>>();
    const messagesByDelivery = new Map<QueueRecord, Map<string, {
      readonly queueName: string;
      readonly message: BrokerMessage;
    }>>();
    for (const delivery of deliveries) {
      const queue = this.findDeliveryQueue(delivery.queueName, delivery.message);
      if (queue?.quorumStateMachine === undefined) {
        continue;
      }
      const quorumDelivery = delivery.message.quorumDelivery;
      if (quorumDelivery === undefined) {
        if (allowReadyMessages) {
          continue;
        }
        throw new BrokerOperationError("Quorum queue delivery is missing its settlement identifier", 541);
      }
      const consumers = grouped.get(queue) ?? new Map<string, Set<string>>();
      const deliveryIds = consumers.get(quorumDelivery.consumerId) ?? new Set<string>();
      deliveryIds.add(quorumDelivery.deliveryId);
      consumers.set(quorumDelivery.consumerId, deliveryIds);
      grouped.set(queue, consumers);
      const messages = messagesByDelivery.get(queue) ?? new Map();
      messages.set(quorumDelivery.deliveryId, delivery);
      messagesByDelivery.set(queue, messages);
    }
    const returned: BrokerMessage[] = [];
    const discarded: BrokerMessage[] = [];
    for (const [queue, consumers] of grouped) {
      for (const [consumerId, deliveryIds] of consumers) {
        const originalMessages = messagesByDelivery.get(queue);
        if (originalMessages === undefined) {
          throw new BrokerOperationError("Quorum queue settlement has no local delivery records", 541);
        }
        const result = readQuorumQueueSettlement(await this.applyQuorumQueueCommand(queue, {
          version: 1,
          type: "settle",
          consumerId,
          deliveryIds: [...deliveryIds],
          requeue,
          deliveryFailed,
          ...(deferredToken === undefined ? {} : { deferredToken }),
          ...(persistMessageUpdates
            ? {
              messageUpdates: [...deliveryIds].map((deliveryId) => {
                const delivery = originalMessages.get(deliveryId);
                if (delivery === undefined) {
                  throw new BrokerOperationError("Quorum queue settlement message update has no matching delivery", 541);
                }
                const updated = messageUpdatesById?.get(delivery.message.id) ?? delivery.message;
                return { deliveryId, message: encodeStoredMessage(updated) };
              }),
            }
            : {}),
          nowMs: nowMs.toString(),
        }));
        for (const item of result.returnedMessages) {
          returned.push(this.updateSettledQuorumMessage(queue, originalMessages, item));
        }
        for (const item of result.discardedMessages) {
          discarded.push(this.updateSettledQuorumMessage(queue, originalMessages, item));
        }
      }
    }
    for (const messages of messagesByDelivery.values()) {
      for (const { message } of messages.values()) {
        delete message.quorumDelivery;
      }
    }
    return { returned, discarded };
  }

  private updateSettledQuorumMessage(
    queue: QueueRecord,
    originalMessages: ReadonlyMap<string, { readonly queueName: string; readonly message: BrokerMessage }>,
    item: { readonly deliveryId: string; readonly message: StoredMessage },
  ): BrokerMessage {
    const original = originalMessages.get(item.deliveryId);
    if (original === undefined) {
      throw new BrokerOperationError("Quorum queue settlement result has no matching delivery", 541);
    }
    const decoded = decodeStoredMessage(item.message);
    const updated: BrokerMessage = {
      ...original.message,
      properties: decoded.properties,
      ...(decoded.amqp10Message === undefined ? {} : { amqp10Message: decoded.amqp10Message }),
      redelivered: item.message.redelivered,
      deliveryAttempted: item.message.deliveryAttempted,
      quorumReturned: item.message.quorumReturned === true,
      ...(item.message.quorumReadyAt === undefined
        ? {}
        : { quorumReadyAt: BigInt(item.message.quorumReadyAt) }),
      ...(item.message.quorumDeferralToken === undefined
        ? {}
        : { quorumDeferralToken: item.message.quorumDeferralToken }),
    };
    if (item.message.quorumReadyAt === undefined) delete updated.quorumReadyAt;
    if (item.message.quorumDeferralToken === undefined) delete updated.quorumDeferralToken;
    delete updated.quorumDelivery;
    if (queue.persistentMessages.has(updated.id)) queue.persistentMessages.set(updated);
    return updated;
  }

  async deadLetter(
    deliveries: readonly { queueName: string; message: BrokerMessage }[],
    reason: "rejected" | "expired" | "maxlen" | "delivery_limit",
    deliveryFailed = false,
  ): Promise<string[]> {
    const destinations = await this.transact(() => {
      const settlements = new Map<string, Set<string>>();
      const removedFromReady = new Map<string, Set<string>>();
      const publications: PlannedQueueMessage[] = [];
      const quorumDeadLetters: Array<{
        readonly queue: QueueRecord;
        readonly sourceMessageId: string;
        readonly message: StoredMessage;
      }> = [];
      const quorumDeliveriesToSettle: Array<{ queueName: string; message: BrokerMessage }> = [];
      const enqueuedAt = BigInt(Date.now());
      for (const delivery of deliveries) {
        const source = this.findDeliveryQueue(delivery.queueName, delivery.message);
        if (source === undefined || source.queueType === "stream") {
          continue;
        }
        const sourceMessage = source.quorumStateMachine !== undefined
          && deliveryFailed
          && delivery.message.quorumDelivery !== undefined
          ? incrementBrokerMessageHeader(delivery.message, "x-delivery-count")
          : delivery.message;
        const deadLetterExchange = findTableString(source.options.arguments, "x-dead-letter-exchange");
        const atLeastOnce = source.queueType === "quorum" && source.deadLetterStrategy === "at-least-once";
        if (deadLetterExchange !== undefined && !hasDeadLetterCycle(sourceMessage, source.name, reason) && atLeastOnce) {
          const routingKeyOverride = findTableString(source.options.arguments, "x-dead-letter-routing-key");
          const message = applyMqttWillMessageExpiry(makeDeadLetterMessage(
            source.name,
            sourceMessage,
            deadLetterExchange,
            routingKeyOverride,
            reason,
          ), enqueuedAt);
          quorumDeadLetters.push({
            queue: source,
            sourceMessageId: sourceMessage.id,
            message: encodeStoredMessage(message),
          });
          continue;
        }

        const removed = removedFromReady.get(source.name) ?? new Set<string>();
        removed.add(sourceMessage.id);
        removedFromReady.set(source.name, removed);
        if (source.persistentMessages.has(sourceMessage.id)) {
          const ids = settlements.get(source.name) ?? new Set<string>();
          ids.add(sourceMessage.id);
          settlements.set(source.name, ids);
        }
        if (source.quorumStateMachine !== undefined) {
          quorumDeliveriesToSettle.push(delivery);
        }
        if (
          deadLetterExchange === undefined
          || (deadLetterExchange.length > 0 && !this.exchanges.has(deadLetterExchange))
        ) {
          continue;
        }
        if (hasDeadLetterCycle(sourceMessage, source.name, reason)) {
          continue;
        }
        const routingKeyOverride = findTableString(source.options.arguments, "x-dead-letter-routing-key");
        const message = applyMqttWillMessageExpiry(makeDeadLetterMessage(
          source.name,
          sourceMessage,
          deadLetterExchange,
          routingKeyOverride,
          reason,
        ), enqueuedAt);
        const deadLetterRoutingKeys = routingKeyOverride === undefined
          ? messageRoutingKeys(sourceMessage, true)
          : [routingKeyOverride];
        for (const queueName of this.resolveQueues(
          deadLetterExchange,
          message,
          deadLetterRoutingKeys,
        )) {
          const target = this.queues.get(queueName);
          if (target !== undefined) {
            const ttl = readQueueMessageTtl(target.options.arguments);
            const queuedMessage = withQueueMessageTtl(message, enqueuedAt, ttl);
            const expiresAt = queuedMessage.expiresAt;
            const immediateDeliveryAllowed = expiresAt !== undefined
              && expiresAt <= enqueuedAt
              && target.consumers.some((consumer) => consumer.canReceive());
            publications.push({
              queueName,
              fromClientPublish: false,
              message: {
                ...queuedMessage,
                body: Buffer.from(queuedMessage.body),
                ...(immediateDeliveryAllowed ? { immediateDeliveryAllowed: true } : {}),
              },
            });
          }
        }
      }
      const plan = this.planQueuePublications(publications, removedFromReady);
      const projectionEvent = this.queueProjectionEvent(plan.projections, settlements);
      const pendingByQueue = new Map<QueueRecord, StoredPendingDeadLetter[]>();
      for (const pending of quorumDeadLetters) {
        const items = pendingByQueue.get(pending.queue) ?? [];
        items.push({ sourceMessageId: pending.sourceMessageId, message: pending.message });
        pendingByQueue.set(pending.queue, items);
      }
      const pendingJournalEvent = this.journal === undefined
        ? undefined
        : this.pendingDeadLetterJournalEvent(pendingByQueue);
      const event = combineDurableJournalEvents(projectionEvent, pendingJournalEvent);
      const routedQueues = [...new Set([
        ...deliveries.map(({ queueName }) => queueName),
        ...publications.map(({ queueName }) => queueName),
        ...plan.projections.keys(),
      ])];

      return {
        ...(event === undefined ? {} : { event }),
        apply: async () => {
          if (quorumDeadLetters.length > 0) {
            for (const pending of quorumDeadLetters) {
              await this.applyQuorumQueueCommand(pending.queue, {
                version: 1,
                type: "dead-letter.begin",
                messageId: pending.sourceMessageId,
                message: pending.message,
              });
            }
          }
          if (quorumDeliveriesToSettle.length > 0) {
            await this.settleQuorumDeliveries(quorumDeliveriesToSettle, false, deliveryFailed, true);
          }
          await this.applyQueueProjections(plan.projections, settlements);
          return routedQueues;
        },
      };
    }, { waitForDisk: false });
    return destinations;
  }

  async deadLetterQueueMessagesImmediately(queueName: string): Promise<string[]> {
    let queue = this.queues.get(queueName);
    if (queue === undefined || queue.queueType !== "classic") return [];
    while (queue.pumping) {
      if (this.stopped || this.queues.get(queueName) !== queue) return [];
      await new Promise<void>((resolve) => setTimeout(resolve, 1));
      queue = this.queues.get(queueName);
      if (queue === undefined || queue.queueType !== "classic") return [];
    }
    queue.pumping = true;
    try {
      const deliveries = queue.messages.map((message) => ({ queueName, message }));
      if (deliveries.length === 0) return [];
      return await this.deadLetter(deliveries, "expired");
    } finally {
      queue.pumping = false;
      this.wakeQueuePump(queue);
      this.scheduleExpiration(queue);
    }
  }

  async markDelivered(queueName: string, message: BrokerMessage): Promise<void> {
    if (this.findDeliveryQueue(queueName, message)?.quorumGroupId !== undefined) {
      // The members recorded this with the claim.
      message.immediateDeliveryAllowed = false;
      return;
    }
    await this.transact(() => {
      const queue = this.findDeliveryQueue(queueName, message);
      const isPersistent = queue?.queueType !== "stream"
        && (queue?.persistentMessages.has(message.id) ?? false);
      const storedMessage = isPersistent && queue?.quorumStateMachine !== undefined
        ? encodeStoredMessage(message)
        : undefined;
      const event = isPersistent && queue?.quorumGroupId === undefined && this.journal !== undefined
        ? {
          type: "messages.deliver" as const,
          queues: [{
            queueName,
            messageIds: [message.id],
            ...(storedMessage === undefined ? {} : { messages: [storedMessage] }),
          }],
        }
        : undefined;
      return {
        ...(event === undefined ? {} : { event }),
        apply: () => {
          message.immediateDeliveryAllowed = false;
          if (isPersistent) {
            message.deliveryAttempted = true;
          }
        },
      };
    }, { waitForDisk: false });
  }

  async requeue(
    queueName: string,
    deliveries: readonly BrokerMessage[],
    deliveryFailed = true,
    persistMessageUpdates = false,
    deferredToken?: string,
  ): Promise<void> {
    const queue = this.queues.get(queueName);
    if (queue === undefined) {
      return;
    }
    if (queue.queueType === "stream") {
      return;
    }
    // A bulk nack or channel close can include several generations of one name.
    const messages = deliveries.filter((message) => this.findDeliveryQueue(queueName, message) === queue);
    if (messages.length === 0) return;
    if (queue.quorumStateMachine !== undefined) {
      const limitDeadLetters = queue.deadLetterStrategy === "at-least-once"
        && deliveryFailed
        && queue.deliveryLimit !== -1n
        ? messages.filter((message) => (
          brokerMessageHeaderCount(message, "x-delivery-count") + 1n > queue.deliveryLimit
        ))
        : [];
      if (limitDeadLetters.length > 0) {
        await this.deadLetter(
          limitDeadLetters.map((message) => ({ queueName, message })),
          "delivery_limit",
          true,
        );
      }
      const requeueMessages = limitDeadLetters.length === 0
        ? messages
        : messages.filter((message) => !limitDeadLetters.includes(message));
      const discarded = requeueMessages.length === 0
        ? []
        : await this.transact(() => {
          if (this.queues.get(queueName) !== queue) return { apply: () => [] };
          const nowMs = BigInt(Date.now());
          const returnedMessages = requeueMessages.flatMap((message) => {
            if (message.quorumDelivery === undefined) {
              return [];
            }
            const returned = makeQuorumReturnedMessage(
              message,
              deliveryFailed,
              queue.deliveryLimit,
              queue.delayedRetry,
              nowMs,
            );
            return returned === undefined ? [] : [returned];
          });
          const persistentMessages = queue.quorumGroupId === undefined
            ? returnedMessages.filter((message) => (
              queue.persistentMessages.has(message.id)
            ))
            : [];
          const event = persistentMessages.length > 0 && this.journal !== undefined
            ? {
              type: "messages.update" as const,
              queues: [{
                queueName,
                messages: persistentMessages.map(encodeStoredMessage),
              }],
            }
            : undefined;
          return {
            ...(event === undefined ? {} : { event }),
            apply: async () => {
              const settlement = await this.settleQuorumDeliveries(
                requeueMessages.map((message) => ({ queueName, message })),
                true,
                deliveryFailed,
                false,
                nowMs,
                persistMessageUpdates,
                deferredToken,
                persistMessageUpdates
                  ? new Map(messages.map((message) => [message.id, message]))
                  : undefined,
              );
              return settlement.discarded;
            },
          };
        }, { waitForDisk: false });
      if (discarded.length > 0) {
        const destinations = await this.deadLetter(
          discarded.map((message) => ({ queueName, message })),
          "delivery_limit",
        );
        for (const destination of destinations) {
          if (destination !== queueName) {
            await this.dispatchQueue(destination);
          }
        }
      }
      this.notifyClusterQueue(queue);
      await this.dispatch(queue);
      return;
    }
    for (const message of messages.reverse()) {
      message.redelivered = true;
      insertQueueMessage(queue, message, true);
    }
    await this.dispatch(queue);
  }

  async queueStats(name: string, connectionId: string): Promise<{ messageCount: number; consumerCount: number }> {
    const existingQueue = this.queues.get(name);
    if (this.options.cluster !== undefined
      && (existingQueue === undefined || clusterGroupIdForQueue(existingQueue) !== undefined)) {
      await this.synchronizeClusterMetadata();
    }
    const queue = this.getQueue(name, connectionId);
    await this.refreshClusteredQuorumQueue(queue);
    await this.refreshClusteredStreamQueue(queue);
    const groupId = clusterGroupIdForQueue(queue);
    const consumerCount = groupId !== undefined && this.options.cluster !== undefined
      ? this.clusterConsumerCount(queue.name, groupId)
      : queue.consumers.length;
    return { messageCount: queueMessageCount(queue), consumerCount };
  }

  async takeMessage(
    name: string,
    connectionId: string,
    traceContext?: BrokerTraceContext,
  ): Promise<{
    message?: BrokerMessage;
    messageCount: number;
    queueType: QueueRecord["queueType"];
    consumerTimeoutMs: bigint | undefined;
  }> {
    if (this.options.cluster !== undefined && !this.queues.has(name)) {
      await this.synchronizeClusterMetadata();
    }
    const queue = this.getQueue(name, connectionId);
    if (queue.queueType === "stream") {
      throw new BrokerOperationError("basic.get is not supported on stream queues", 540);
    }
    if (queue.singleActiveConsumer) {
      throw new BrokerOperationError(
        "basic.get operations are not supported on queues with single active consumer",
        405,
      );
    }
    await this.refreshQueueExpiration(queue);
    if (readQueueMessageTtl(queue.options.arguments) !== undefined) {
      await this.refreshClusteredQuorumQueue(queue);
    }
    while (queue.pumping) {
      await new Promise<void>((resolve) => queue.pumpWaiters.push(resolve));
      if (this.queues.get(name) !== queue) {
        throw new BrokerOperationError("Queue " + name + " does not exist", 404);
      }
    }
    if (queue.quorumGroupId !== undefined) {
      await this.touchClusterConsumerQueue(queue);
    }
    queue.pumping = true;
    try {
      const expiryDeadline = Date.now() + 1_000;
      while (true) {
        const expired = this.hasQuorumReplica(queue) ? expiredQueueMessages(queue) : [];
        if (expired.length === 0) {
          break;
        }
        if (!(await this.isQuorumQueueLeader(queue))) {
          // The leader is about to remove them.
          if (Date.now() >= expiryDeadline) break;
          await new Promise<void>((resolve) => setTimeout(resolve, 10));
          continue;
        }
        const destinations = await this.deadLetter(
          expired.map((message) => ({ queueName: name, message })),
          "expired",
        );
        for (const destination of destinations) {
          if (destination !== name) {
            await this.dispatchQueue(destination);
          }
        }
      }
      const message = queue.quorumStateMachine === undefined
        ? takeQueueHead(queue)
        : await this.claimQueueHead(
          queue,
          "basic.get:" + randomUUID(),
          queue.quorumGroupId === undefined ? undefined : this.options.cluster?.nodeId,
        );
      if (message?.immediateDeliveryAllowed === true) {
        message.immediateDeliveryAllowed = false;
      }
      const consumerTimeoutMs = queue.queueType === "quorum"
        ? readQueueConsumerTimeout(queue.options.arguments)
        : undefined;
      if (message !== undefined) {
        message[queueGeneration] = queue[queueGeneration];
        await this.publishFirehoseEvent("deliver", message.exchange, queue.name, message, traceContext);
      }
      return message === undefined
        ? {
          messageCount: queueMessageCount(queue),
          queueType: queue.queueType,
          consumerTimeoutMs,
        }
        : {
          message,
          messageCount: queueMessageCount(queue),
          queueType: queue.queueType,
          consumerTimeoutMs,
        };
    } finally {
      queue.pumping = false;
      this.wakeQueuePump(queue);
      this.scheduleExpiration(queue);
      if (queue.dispatchPending && !this.stopped && this.queues.get(queue.name) === queue) {
        queue.dispatchPending = false;
        this.scheduleQueueDispatch(queue);
      } else {
        queue.dispatchPending = false;
      }
    }
  }

  listQueueConsumers(name: string, connectionId: string): readonly BrokerConsumer[] {
    return this.getQueue(name, connectionId).consumers;
  }

  async dispatchQueue(name: string): Promise<void> {
    const queue = this.queues.get(name);
    if (queue === undefined) return;
    // The next messages of a replicated queue come from its leader. The caller goes on meanwhile.
    if (queue.quorumGroupId === undefined) await this.dispatch(queue);
    else this.scheduleQueueDispatch(queue);
  }

  async claimQuorumDeferredMessages(
    queueName: string,
    consumer: BrokerConsumer,
    tokens: readonly string[],
  ): Promise<void> {
    const queue = this.queues.get(queueName);
    if (queue?.quorumStateMachine === undefined || !queue.consumers.includes(consumer)) return;
    await this.applyQuorumQueueCommand(queue, {
      version: 1,
      type: "defer.claim",
      consumerId: this.quorumConsumerId(queue, consumer),
      ...(this.options.cluster === undefined ? {} : { nodeId: this.options.cluster.nodeId }),
      tokens,
    });
    await this.dispatchQueueAndWaitForIdle(queueName);
  }

  async dispatchQueueAndWaitForIdle(name: string): Promise<void> {
    let queue = this.queues.get(name);
    while (queue !== undefined) {
      if (queue.pumping) {
        const pumpingQueue = queue;
        await new Promise<void>((resolve) => pumpingQueue.pumpWaiters.push(resolve));
        queue = this.queues.get(name);
        continue;
      }
      await this.dispatch(queue);
      return;
    }
  }

  private claimQueueHead(
    queue: QueueRecord,
    consumerId: string,
    nodeId?: string,
  ): Promise<BrokerMessage | undefined> {
    const stateMachine = queue.quorumStateMachine;
    if (stateMachine === undefined) {
      return Promise.resolve(takeQueueHead(queue));
    }
    if (queue.quorumGroupId !== undefined) {
      return this.claimReplicatedMessages(queue, consumerId, 1).then(([message]) => message);
    }
    return this.transact(() => {
      const head = queue.messages[0];
      if (head === undefined && queue.delayedCount === 0) {
        return { apply: () => undefined };
      }
      if (head !== undefined && stateMachine.peekReadyMessageId() !== head.id) {
        throw new BrokerOperationError("Quorum queue state does not match its ready message projection", 541);
      }
      return {
        apply: async () => {
          const result = readQuorumQueueClaim(await this.applyQuorumQueueCommand(queue, {
            version: 1,
            type: "claim",
            consumerId,
            nowMs: BigInt(Date.now()).toString(),
          }));
          if (result === undefined) {
            return undefined;
          }
          if (head !== undefined
            && result.deferred !== true
            && result.messageId !== head.id) {
            throw new BrokerOperationError("Quorum queue state did not claim its ready message", 541);
          }
          return claimedQuorumMessage(result, consumerId);
        },
      };
    }, { waitForDisk: false });
  }

  /** Takes up to `count` messages of a replicated queue for one consumer. */
  private async claimReplicatedMessages(
    queue: QueueRecord,
    consumerId: string,
    count: number,
  ): Promise<BrokerMessage[]> {
    // A replica may lag behind the leader. A consumer is served once the message arrives here too,
    // but basic.get has to ask the leader, as does the single active consumer to take over.
    if (queue.messages.length === 0
      && queue.delayedCount === 0
      && this.hasQuorumReplica(queue)
      && !queue.singleActiveConsumer
      && !consumerId.startsWith("basic.get:")) {
      return [];
    }
    const nodeId = this.options.cluster?.nodeId;
    const claims = await this.applyQuorumQueueCommand(queue, {
      version: 1,
      type: "claim",
      consumerId,
      ...(nodeId === undefined ? {} : { nodeId }),
      nowMs: BigInt(Date.now()).toString(),
      count,
    });
    if (!Array.isArray(claims)) {
      throw new BrokerOperationError("Quorum queue claim result is invalid", 541);
    }
    return claims.map((claim: unknown) => {
      const result = readQuorumQueueClaim(claim);
      if (result === undefined) throw new BrokerOperationError("Quorum queue claim result is invalid", 541);
      return claimedQuorumMessage(result, consumerId);
    });
  }

  /** The ready messages are shared among the consumers that can take some. */
  private messagesToClaim(queue: QueueRecord, consumer: BrokerConsumer): number {
    const consumers = queue.singleActiveConsumer ? 1 : queue.consumers.filter((candidate) => (
      candidate.priority === consumer.priority && candidate.canReceive()
    )).length;
    const share = Math.ceil(readyMessageCount(queue) / Math.max(1, consumers));
    return Math.max(1, Math.min(share, consumer.availableDeliveries?.() ?? 1, MAX_MESSAGES_PER_CLAIM));
  }

  private consumerDeliveryId(consumer: BrokerConsumer): string {
    if (consumer.deliveryOwnerId !== undefined) {
      return consumer.deliveryOwnerId;
    }
    let id = this.consumerDeliveryIds.get(consumer);
    if (id === undefined) {
      id = "consumer:" + randomUUID();
      this.consumerDeliveryIds.set(consumer, id);
    }
    return id;
  }

  private quorumConsumerId(queue: QueueRecord, consumer: BrokerConsumer): string {
    const deliveryOwnerId = this.consumerDeliveryId(consumer);
    return queue.singleActiveConsumer
      && queue.quorumGroupId !== undefined
      && this.options.cluster !== undefined
      ? this.options.cluster.nodeId + ":" + deliveryOwnerId
      : deliveryOwnerId;
  }

  restorePersistentState(snapshot: DurableBrokerSnapshot): void {
    this.pendingQuorumRecovery.clear();
    const checked = applyJournalEvent(createEmptySnapshot(), { type: "checkpoint", state: snapshot });
    this.streamOffsets.clear();
    for (const stored of checked.streamOffsets ?? []) {
      this.streamOffsets.set(streamOffsetKey(stored.username, stored.reference, stored.stream), {
        username: stored.username,
        reference: stored.reference,
        stream: stored.stream,
        offset: BigInt(stored.offset),
      });
    }
    this.streamPublisherSequences.clear();
    for (const stored of checked.streamPublisherSequences ?? []) {
      this.streamPublisherSequences.set(streamPublisherSequenceKey(stored.reference, stored.stream), {
        reference: stored.reference,
        stream: stored.stream,
        sequence: BigInt(stored.sequence),
      });
    }
    for (const stored of checked.exchanges) {
      const policyBaseArguments = restoreExchangePolicyBaseArguments(stored);
      const options = this.applyExchangePolicyArguments(stored.name, {
        ...restoreExchangeOptions(stored),
        arguments: policyBaseArguments,
      });
      this.exchanges.set(stored.name, {
        name: stored.name,
        options,
        policyBaseArguments,
        hasHadBinding: stored.hasHadBinding === true,
        queueBindings: [],
        exchangeBindings: [],
        consistentHashRing: [],
        consistentHashSource: options.type === "x-consistent-hash"
          ? readConsistentHashSource(options.arguments)
          : undefined,
      });
    }
    for (const stored of checked.queues) {
      const policyBaseArguments = restoreQueuePolicyBaseArguments(stored);
      const options = this.applyQueuePolicyArguments(stored.name, {
        ...restoreQueueOptions(stored),
        arguments: policyBaseArguments,
      });
      const queueRuntimeOptions = restoreStoredQueueRuntimeOptions(options, stored);
      if (queueRuntimeOptions.queueType === "stream" && this.options.clustered === true) {
        continue;
      }
      if (queueRuntimeOptions.queueType === "quorum" && this.options.clustered === true) {
        throw new BrokerOperationError(
          "Clustered quorum queues are not available until queue groups are connected to broker topology",
          540,
        );
      }
      const initialGroupSize = readNonNegativeInteger(options.arguments, "x-quorum-initial-group-size");
      if (queueRuntimeOptions.queueType === "quorum" && initialGroupSize !== undefined && initialGroupSize !== 1n) {
        throw new BrokerOperationError("x-quorum-initial-group-size must be 1 in single-node mode", 406);
      }
      if (queueRuntimeOptions.queueType === "quorum" && options.autoDelete) {
        throw new BrokerOperationError("Quorum queues cannot be auto-delete", 406);
      }
      const queue: QueueRecord = {
        [queueGeneration]: Symbol(stored.name),
        name: stored.name,
        options,
        policyBaseArguments,
        ...queueRuntimeOptions,
        quorumStateMachine: queueRuntimeOptions.queueType === "quorum"
          ? new QuorumQueueStateMachine(queueRuntimeOptions.deliveryLimit, queueRuntimeOptions.delayedRetry)
          : undefined,
        streamStateMachine: queueRuntimeOptions.stream === undefined
          ? undefined
          : new RabbitMqStreamQueueStateMachine(queueRuntimeOptions.stream),
        messages: [],
        readyBytes: 0n,
        persistentMessages: new MessageIndex(),
        pendingDeadLetters: [],
        consumers: [],
        activeConsumer: undefined,
        expirationTimer: undefined,
        queueExpirationTimer: undefined,
        deadLetterWorkerTimer: undefined,
        delayedRetryTimer: undefined,
        delayedMessages: [],
        delayedCount: 0,
        deadLetterWorkerRunning: false,
        queueExpiresAt: stored.expiresAt === undefined ? undefined : BigInt(stored.expiresAt),
        pumpWaiters: [],
        hasHadConsumer: false,
        pumping: false,
        dispatchPending: false,
        nextConsumerIndex: 0,
      };
      const storedPendingDeadLetters = stored.pendingDeadLetters ?? [];
      const pendingSourceIds = new Set(storedPendingDeadLetters.map((pending) => pending.sourceMessageId));
      queue.pendingDeadLetters.push(...storedPendingDeadLetters.map((pending) => ({
        sourceMessageId: pending.sourceMessageId,
        message: { ...pending.message },
      })));
      for (const originalStoredMessage of stored.messages) {
        let storedMessage = originalStoredMessage;
        let message = decodeStoredMessage(storedMessage);
        if (
          queue.quorumStateMachine !== undefined
          && message.deliveryAttempted
          && !pendingSourceIds.has(message.id)
        ) {
          const recoveredMessage = incrementBrokerMessageHeader(message, "x-delivery-count");
          const retryReadyAt = delayedRetryReadyAt(
            queueRuntimeOptions.delayedRetry,
            true,
            brokerMessageHeaderCount(recoveredMessage, "x-delivery-count"),
            BigInt(Date.now()),
          );
          message = {
            ...recoveredMessage,
            redelivered: true,
            deliveryAttempted: false,
            quorumReturned: true,
            ...(retryReadyAt === undefined ? {} : { quorumReadyAt: retryReadyAt }),
          };
          storedMessage = encodeStoredMessage(message);
          const recoveryMessages = this.pendingQuorumRecovery.get(queue.name) ?? [];
          recoveryMessages.push(storedMessage);
          this.pendingQuorumRecovery.set(queue.name, recoveryMessages);
        }
        insertQueueMessage(queue, message);
        queue.persistentMessages.set(message);
        if (queue.quorumStateMachine !== undefined) {
          queue.quorumStateMachine.apply(encodeQuorumQueueCommand({
            version: 1,
            type: "publish",
            message: storedMessage,
          }));
          const pending = storedPendingDeadLetters.find((item) => item.sourceMessageId === storedMessage.id);
          if (pending !== undefined) {
            queue.quorumStateMachine.apply(encodeQuorumQueueCommand({
              version: 1,
              type: "dead-letter.begin",
              messageId: pending.sourceMessageId,
              message: pending.message,
            }));
          }
        }
      }
      if (queue.streamStateMachine !== undefined) {
        const streamOptions = queueRuntimeOptions.stream;
        if (streamOptions === undefined) {
          throw new BrokerOperationError("Restored stream queue has no stream options", 541);
        }
        const entries = [...queue.persistentMessages].map((message) => {
          if (message.streamOffset === undefined || message.streamTimestampMs === undefined) {
            throw new BrokerOperationError("Stored stream message is missing its offset metadata", 541);
          }
          return {
            offset: message.streamOffset.toString(),
            timestampMs: message.streamTimestampMs.toString(),
            message: encodeStoredMessage(message),
          };
        });
        const lastEntry = entries.at(-1);
        const firstOffset = stored.streamFirstOffset
          ?? entries[0]?.offset
          ?? streamOptions.initialOffset.toString();
        const nextOffset = stored.streamNextOffset
          ?? (lastEntry === undefined
            ? streamOptions.initialOffset.toString()
            : (BigInt(lastEntry.offset) + 1n).toString());
        if (entries.length === 0 && firstOffset !== nextOffset) {
          queue.streamStateMachine.restoreOffsets(firstOffset, nextOffset);
        } else {
          queue.streamStateMachine.restore({ firstOffset, nextOffset, entries });
        }
      }
      this.queues.set(queue.name, queue);
      if (queue.quorumStateMachine !== undefined) {
        this.applyQuorumSnapshot(queue, queue.quorumStateMachine.snapshot());
      }
    }
    for (const binding of checked.exchangeBindings ?? []) {
      const source = this.exchanges.get(binding.source);
      const destination = this.exchanges.get(binding.destination);
      if (source === undefined || destination === undefined) {
        throw new Error("RabbitMQ journal contains an exchange binding with a missing exchange");
      }
      source.exchangeBindings.push({
        destination: binding.destination,
        routingKey: binding.routingKey,
        arguments: decodeStoredFieldTable(binding.arguments),
      });
      if (source.options.type === "x-consistent-hash") {
        this.addConsistentHashDestination(
          source,
          { kind: "exchange", name: binding.destination },
          parseConsistentHashWeight(binding.routingKey),
        );
      }
      source.hasHadBinding = true;
    }
    for (const binding of checked.bindings) {
      const queue = this.queues.get(binding.queueName);
      const exchange = this.exchanges.get(binding.exchangeName);
      if (queue === undefined || exchange === undefined) {
        throw new Error("RabbitMQ journal contains a binding with a missing queue or exchange");
      }
      exchange.queueBindings.push({
        queueName: binding.queueName,
        routingKey: binding.routingKey,
        arguments: decodeStoredFieldTable(binding.arguments),
      });
      if (exchange.options.type === "x-consistent-hash") {
        this.addConsistentHashDestination(
          exchange,
          { kind: "queue", name: binding.queueName },
          parseConsistentHashWeight(binding.routingKey),
        );
      }
      exchange.hasHadBinding = true;
    }
    this.removeRestoredAutoDeleteExchanges();
  }

  async attachJournal(journal: DurableJournal): Promise<void> {
    if (this.journal !== undefined) {
      throw new Error("RabbitMQ journal is already attached");
    }
    this.journal = journal;
    await this.restoreStreamEntriesFromJournal(journal);
    if (this.pendingQuorumRecovery.size > 0) {
      const queues = [...this.pendingQuorumRecovery].map(([queueName, messages]) => ({
        queueName,
        messages,
      }));
      await journal.append({ type: "messages.update", queues });
      await journal.sync();
      this.pendingQuorumRecovery.clear();
    }
    const deliveryLimitExceeded = [...this.queues.values()].flatMap((queue) => (
      queue.quorumStateMachine === undefined || queue.deliveryLimit === -1n
        ? []
        : [...queue.messages, ...queue.delayedMessages]
          .filter((message) => brokerMessageHeaderCount(message, "x-delivery-count") > queue.deliveryLimit)
          .map((message) => ({ queueName: queue.name, message }))
    ));
    if (deliveryLimitExceeded.length > 0) {
      await this.deadLetter(deliveryLimitExceeded, "delivery_limit");
    }
    for (const queue of this.queues.values()) {
      this.scheduleExpiration(queue);
      this.scheduleDeadLetterWorker(queue);
      if (queue.queueExpiresAt === undefined && readQueueExpiration(queue.options.arguments) !== undefined) {
        await this.refreshQueueExpiration(queue);
      } else if (
        queue.queueExpiresAt !== undefined
        && queue.queueExpiresAt <= BigInt(Date.now())
        && queue.consumers.length === 0
        && clusterGroupIdForQueue(queue) === undefined
      ) {
        // The queue ran out while the broker was down. Remove it before any client can use it.
        await this.expireQueue(queue, queue.queueExpiresAt);
      } else {
        this.scheduleQueueExpiration(queue);
      }
    }
  }

  private async restoreStreamEntriesFromJournal(journal: DurableJournal): Promise<void> {
    const readEntries = journal.readStreamEntryMetadata ?? journal.readStreamEntries;
    if (readEntries === undefined || journal.importStreamEntries === undefined) {
      return;
    }
    for (const queue of this.queues.values()) {
      const stateMachine = queue.streamStateMachine;
      if (queue.queueType !== "stream" || stateMachine === undefined || queue.streamGroupId !== undefined) {
        continue;
      }
      const firstOffset = stateMachine.firstOffset.toString();
      const nextOffset = stateMachine.nextOffset.toString();
      let storedEntries = await readEntries.call(journal, queue.name, firstOffset, nextOffset);
      const storedOffsets = new Set(storedEntries.map((entry) => entry.offset));
      const inMemoryEntries: StoredStreamEntry[] = stateMachine.snapshot().entries.map((entry) => ({
        offset: entry.offset,
        timestampMs: entry.timestampMs,
        segmentStartOffset: entry.segmentStartOffset ?? entry.offset,
        ...(entry.messageSizeBytes === undefined ? {} : { messageSizeBytes: entry.messageSizeBytes }),
        message: entry.message,
      }));
      const missingEntries = inMemoryEntries.filter((entry) => !storedOffsets.has(entry.offset));
      if (missingEntries.length > 0) {
        await journal.importStreamEntries(queue.name, missingEntries);
        storedEntries = await readEntries.call(journal, queue.name, firstOffset, nextOffset);
      }
      stateMachine.restore({
        firstOffset,
        nextOffset,
        entries: storedEntries.map((entry) => ({
          offset: entry.offset,
          timestampMs: entry.timestampMs,
          segmentStartOffset: entry.segmentStartOffset,
          ...(entry.messageSizeBytes === undefined ? {} : { messageSizeBytes: entry.messageSizeBytes }),
          message: entry.message,
        })),
      });
      if (journal.readStreamEntryMetadata !== undefined && journal.readStreamEntry !== undefined) {
        stateMachine.discardMessageBodies();
        queue.messages.length = 0;
        queue.persistentMessages.clear();
        queue.readyBytes = 0n;
      }
      await journal.retainStreamSegments?.(
        queue.name,
        [...new Set(storedEntries.map((entry) => entry.segmentStartOffset))],
      );
    }
  }

  stop(): void {
    this.stopped = true;
    if (this.clusterConsumerResetRetryTimer !== undefined) {
      clearTimeout(this.clusterConsumerResetRetryTimer);
      this.clusterConsumerResetRetryTimer = undefined;
    }
    for (const queue of this.queues.values()) {
      if (queue.expirationTimer !== undefined) {
        clearTimeout(queue.expirationTimer);
        queue.expirationTimer = undefined;
      }
      if (queue.queueExpirationTimer !== undefined) {
        clearTimeout(queue.queueExpirationTimer);
        queue.queueExpirationTimer = undefined;
      }
      if (queue.deadLetterWorkerTimer !== undefined) {
        clearTimeout(queue.deadLetterWorkerTimer);
        queue.deadLetterWorkerTimer = undefined;
      }
      if (queue.delayedRetryTimer !== undefined) {
        clearTimeout(queue.delayedRetryTimer);
        queue.delayedRetryTimer = undefined;
      }
      for (const resolve of queue.pumpWaiters.splice(0)) {
        resolve();
      }
    }
  }

  async closeCluster(): Promise<void> {
    const groups = new Set<RabbitMqRaftGroup>([
      ...this.quorumGroups.values(),
      ...this.streamGroups.values(),
      ...(this.metadataGroup === undefined ? [] : [this.metadataGroup]),
    ]);
    this.quorumGroups.clear();
    this.streamGroups.clear();
    this.metadataGroup = undefined;
    await Promise.all([...groups].map((group) => group.closeAndDeleteStorage()));
  }

  async [RESET_FAILED_INITIALIZATION](): Promise<void> {
    this.stop();
    await this.durableMutationTail;
    this.journal = undefined;
    this.firehoseEnabled = false;
    this.exchanges.clear();
    this.queues.clear();
    this.pendingQuorumRecovery.clear();
    this.amqp10SoleConnections.clear();
    this.stopped = false;
    this.addBuiltinExchange("", "direct");
    this.addBuiltinExchange("amq.direct", "direct");
    this.addBuiltinExchange("amq.fanout", "fanout");
    this.addBuiltinExchange("amq.topic", "topic");
    this.addBuiltinExchange("amq.headers", "headers");
    this.addBuiltinExchange("amq.match", "headers");
    this.addBuiltinExchange(RABBITMQ_FIREHOSE_EXCHANGE, "topic");
  }

  async persistentSnapshot(): Promise<DurableBrokerSnapshot> {
    await this.durableMutationTail;
    return this.createPersistentSnapshot();
  }

  /**
   * Runs a change after every change before it. The returned promise resolves once the
   * change is on disk, or with `waitForDisk: false` as soon as it is applied.
   */
  private async transact<T>(
    prepare: () => { readonly event?: DurableJournalEvent; readonly apply: () => T | Promise<T> },
    { waitForDisk = true }: { readonly waitForDisk?: boolean } = {},
  ): Promise<T> {
    const operation = this.durableMutationTail.then(async () => {
      await this.checkpointJournalIfNeeded();
      const transaction = prepare();
      if (transaction.event !== undefined && this.journal !== undefined) {
        await this.journal.append(transaction.event);
      }
      return transaction.apply();
    });
    this.durableMutationTail = operation.then(() => undefined, () => undefined);
    const result = await operation;
    if (waitForDisk) await this.journal?.sync();
    return result;
  }

  /** Runs between changes, when the state in memory holds exactly the events in the journal. */
  private async checkpointJournalIfNeeded(): Promise<void> {
    if (this.journal?.needsCheckpoint() !== true) return;
    try {
      await this.journal.checkpoint(await this.createPersistentSnapshot());
    } catch (error) {
      // The journal in use is untouched. If it can no longer be written, the change
      // that follows is refused.
      try {
        this.onError(error instanceof Error ? error : new Error(String(error)));
      } catch {
        // Error reporting is isolated from journal maintenance.
      }
    }
  }

  /** Resolves when every change applied so far is on disk. */
  async waitForPersistence(): Promise<void> {
    await this.journal?.sync();
  }

  private scheduleExpiration(queue: QueueRecord, retryDelayMs?: number): void {
    const expiresAt = queue.queueType === "quorum" ? queue.quorumNextExpiry : queue.messages[0]?.expiresAt;
    if (queue.expirationTimer !== undefined) {
      if (retryDelayMs === undefined && queue.expirationTimerAt === expiresAt && !this.stopped) return;
      clearTimeout(queue.expirationTimer);
      queue.expirationTimer = undefined;
    }
    if (this.stopped || !this.hasQuorumReplica(queue)) {
      return;
    }
    if (expiresAt === undefined) {
      return;
    }
    const remaining = expiresAt - BigInt(Date.now());
    const delayMs = retryDelayMs ?? (
      remaining <= 0n
        ? 0
        : Number(remaining > 2_147_483_647n ? 2_147_483_647n : remaining)
    );
    const timer = setTimeout(() => {
      if (queue.expirationTimer !== timer) {
        return;
      }
      queue.expirationTimer = undefined;
      void this.expireQueueHead(queue.name).catch((error: unknown) => {
        try {
          this.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {
          // Error reporting is isolated from queue recovery.
        }
        this.scheduleExpiration(queue, 1000);
      });
    }, delayMs);
    timer.unref();
    queue.expirationTimer = timer;
    queue.expirationTimerAt = expiresAt;
  }

  private async expireQueueHead(queueName: string): Promise<void> {
    const queue = this.queues.get(queueName);
    if (queue === undefined || this.stopped) {
      return;
    }
    if (queue.pumping) {
      this.scheduleExpiration(queue, 10);
      return;
    }
    if (!(await this.isQuorumQueueLeader(queue))) {
      // Otherwise every replica would dead-letter the message. The next leader takes over if this one fails.
      if (this.queues.get(queueName) === queue) this.scheduleExpiration(queue, 1_000);
      return;
    }
    if (queue.pumping || this.queues.get(queueName) !== queue) {
      this.scheduleExpiration(queue, 10);
      return;
    }
    queue.pumping = true;
    try {
      while (true) {
        const expired = expiredQueueMessages(queue);
        if (expired.length === 0) {
          break;
        }
        const destinations = await this.deadLetter(
          expired.map((message) => ({ queueName, message })),
          "expired",
        );
        for (const destination of destinations) {
          if (destination !== queueName) {
            await this.dispatchQueue(destination);
          }
        }
      }
    } finally {
      queue.pumping = false;
      this.wakeQueuePump(queue);
      this.scheduleExpiration(queue);
    }
    if (queue.consumers.length > 0) {
      await this.dispatch(queue);
    }
  }

  private wakeQueuePump(queue: QueueRecord): void {
    queue.pumpWaiters.shift()?.();
  }

  private async createPersistentSnapshot(): Promise<DurableBrokerSnapshot> {
    const builtins = new Set(["", "amq.direct", "amq.fanout", "amq.topic", "amq.headers", "amq.match"]);
    const exchanges = [...this.exchanges.values()]
      .filter((exchange) => exchange.options.durable && !builtins.has(exchange.name))
      .map((exchange) => storeExchangeOptions(
        exchange.name,
        exchange.options,
        exchange.hasHadBinding,
        exchange.policyBaseArguments,
      ));
    const queues = [...this.queues.values()]
      .filter((queue) => (
        queue.options.durable
        && !queue.options.exclusive
        && !(this.options.clustered === true && clusterGroupIdForQueue(queue) !== undefined)
      ))
      .map((queue) => ({
        ...storeQueueOptions(queue.name, queue.options, queue.queueExpiresAt,
          queue.streamStateMachine === undefined
            ? undefined
            : {
              firstOffset: queue.streamStateMachine.firstOffset,
              nextOffset: queue.streamStateMachine.nextOffset,
          },
          queue.policyBaseArguments,
          queue.stream?.maxSegmentSizeBytes),
        messages: queue.queueType === "stream"
          && this.journal?.readStreamEntries !== undefined
          && this.journal.importStreamEntries !== undefined
          ? []
          : [...queue.persistentMessages].map(encodeStoredMessage),
        ...(queue.pendingDeadLetters.length === 0
          ? {}
          : {
            pendingDeadLetters: queue.pendingDeadLetters.map((pending) => ({
              sourceMessageId: pending.sourceMessageId,
              message: { ...pending.message },
            })),
          }),
      }));
    const durableQueues = new Set(queues.map((queue) => queue.name));
    const durableExchanges = new Set([...builtins, ...exchanges.map((exchange) => exchange.name)]);
    const bindings: StoredQueueBinding[] = [];
    for (const exchange of this.exchanges.values()) {
      if (!durableExchanges.has(exchange.name)) {
        continue;
      }
      for (const binding of exchange.queueBindings) {
        if (durableQueues.has(binding.queueName)) {
          bindings.push({
            queueName: binding.queueName,
            exchangeName: exchange.name,
            routingKey: binding.routingKey,
            arguments: encodeStoredFieldTable(binding.arguments),
          });
        }
      }
    }
    const exchangeBindings: StoredExchangeBinding[] = [];
    for (const source of this.exchanges.values()) {
      if (!durableExchanges.has(source.name)) {
        continue;
      }
      for (const binding of source.exchangeBindings) {
        if (durableExchanges.has(binding.destination)) {
          exchangeBindings.push({
            source: source.name,
            destination: binding.destination,
            routingKey: binding.routingKey,
            arguments: encodeStoredFieldTable(binding.arguments),
          });
        }
      }
    }
    const streamOffsets = [...this.streamOffsets.values()].map((stored) => ({
      username: stored.username,
      reference: stored.reference,
      stream: stored.stream,
      offset: stored.offset.toString(),
    }));
    const streamPublisherSequences = [...this.streamPublisherSequences.values()].map((stored) => ({
      reference: stored.reference,
      stream: stored.stream,
      sequence: stored.sequence.toString(),
    }));
    return {
      version: 1,
      exchanges,
      queues,
      bindings,
      exchangeBindings,
      ...(streamOffsets.length === 0 ? {} : { streamOffsets }),
      ...(streamPublisherSequences.length === 0 ? {} : { streamPublisherSequences }),
    };
  }

  private queueExpirationEvent(
    queue: QueueRecord,
    expiresAt: bigint | undefined,
  ): DurableJournalMutation | undefined {
    if (
      (readQueueExpiration(queue.options.arguments) === undefined
        && !queue.name.startsWith("mqtt_session_")
        && !queue.name.startsWith("mqtt-subscription-"))
      || !queue.options.durable
      || queue.options.exclusive
      || this.journal === undefined
    ) {
      return undefined;
    }
    return {
      type: "queue.expiration",
      name: queue.name,
      expiresAt: expiresAt?.toString() ?? null,
    };
  }

  private setQueueExpiration(queue: QueueRecord, expiresAt: bigint | undefined): void {
    queue.queueExpiresAt = expiresAt;
    this.scheduleQueueExpiration(queue);
  }

  private async refreshQueueExpiration(queue: QueueRecord): Promise<void> {
    if (readQueueExpiration(queue.options.arguments) === undefined) {
      return;
    }
    await this.transact(() => {
      if (this.queues.get(queue.name) !== queue) {
        throw new BrokerOperationError("Queue " + queue.name + " does not exist", 404);
      }
      const expiresAt = nextQueueExpiration(queue.options, queue.consumers.length);
      const event = this.queueExpirationEvent(queue, expiresAt);
      return {
        ...(event === undefined ? {} : { event }),
        apply: () => {
          this.setQueueExpiration(queue, expiresAt);
        },
      };
    }, { waitForDisk: false });
  }

  private scheduleQueueExpiration(queue: QueueRecord, retryDelayMs?: number): void {
    if (queue.queueExpirationTimer !== undefined) {
      clearTimeout(queue.queueExpirationTimer);
      queue.queueExpirationTimer = undefined;
    }
    if (this.stopped || queue.consumers.length > 0 || queue.queueExpiresAt === undefined) {
      return;
    }
    const remaining = queue.queueExpiresAt - BigInt(Date.now());
    const delayMs = retryDelayMs ?? (
      remaining <= 0n
        ? 0
        : Number(remaining > 2_147_483_647n ? 2_147_483_647n : remaining)
    );
    const timer = setTimeout(() => {
      if (queue.queueExpirationTimer !== timer) {
        return;
      }
      queue.queueExpirationTimer = undefined;
      void this.expireQueue(queue, queue.queueExpiresAt!).catch((error: unknown) => {
        try {
          this.onError(error instanceof Error ? error : new Error(String(error)));
        } catch {
          // Error reporting is isolated from queue recovery.
        }
        this.scheduleQueueExpiration(queue, 1000);
      });
    }, delayMs);
    timer.unref();
    queue.queueExpirationTimer = timer;
  }

  private async expireQueue(queue: QueueRecord, expiresAt: bigint): Promise<void> {
    if (this.stopped) {
      return;
    }
    const removed = await this.transact(() => {
      if (
        this.queues.get(queue.name) !== queue
        || queue.consumers.length > 0
        || queue.queueExpiresAt !== expiresAt
        || expiresAt > BigInt(Date.now())
      ) {
        return { apply: () => false };
      }
      const autoDeleteExchanges = this.planAutoDeleteExchanges(
        new Set([queue.name]),
      );
      const queueDeleteEvent = queue.options.durable && !queue.options.exclusive && this.journal !== undefined
        ? { type: "queue.delete" as const, name: queue.name }
        : undefined;
      const event = this.combineJournalEvents([
        queueDeleteEvent,
        ...this.exchangeDeletionEvents(autoDeleteExchanges),
      ]);
      return {
        ...(event === undefined ? {} : { event }),
        apply: () => {
          this.removeQueue(queue);
          this.removeAutoDeleteExchanges(autoDeleteExchanges);
          return true;
        },
      };
    });
    if (!removed && this.queues.get(queue.name) === queue) {
      this.scheduleQueueExpiration(queue);
    }
  }

  private addBuiltinExchange(name: string, type: string): void {
    this.exchanges.set(name, {
      name,
      options: {
        type,
        durable: true,
        autoDelete: false,
        internal: false,
        arguments: [],
      },
      policyBaseArguments: [],
      hasHadBinding: false,
      queueBindings: [],
      exchangeBindings: [],
      consistentHashRing: [],
      consistentHashSource: undefined,
    });
  }

  private planAutoDeleteExchanges(
    removedQueueNames: ReadonlySet<string>,
    removedExchangeNames: ReadonlySet<string> = new Set<string>(),
    removedQueueBindings: ReadonlySet<QueueBinding> = new Set<QueueBinding>(),
    removedExchangeBindings: ReadonlySet<ExchangeBinding> = new Set<ExchangeBinding>(),
  ): ExchangeRecord[] {
    const candidates = new Set<string>();
    for (const exchange of this.exchanges.values()) {
      if (exchange.queueBindings.some((binding) => (
        removedQueueNames.has(binding.queueName) || removedQueueBindings.has(binding)
      ))) {
        candidates.add(exchange.name);
      }
      if (exchange.exchangeBindings.some((binding) => (
        removedExchangeNames.has(binding.destination) || removedExchangeBindings.has(binding)
      ))) {
        candidates.add(exchange.name);
      }
    }

    const removed = new Set(removedExchangeNames);
    const result: ExchangeRecord[] = [];
    let changed = true;
    while (changed) {
      changed = false;
      for (const name of candidates) {
        const exchange = this.exchanges.get(name);
        if (
          exchange === undefined
          || removed.has(name)
          || !exchange.options.autoDelete
          || !exchange.hasHadBinding
        ) {
          continue;
        }
        const hasRemainingQueueBinding = exchange.queueBindings.some((binding) => (
          !removedQueueNames.has(binding.queueName) && !removedQueueBindings.has(binding)
        ));
        const hasRemainingExchangeBinding = exchange.exchangeBindings.some((binding) => (
          !removed.has(binding.destination) && !removedExchangeBindings.has(binding)
        ));
        if (hasRemainingQueueBinding || hasRemainingExchangeBinding) {
          continue;
        }
        removed.add(name);
        result.push(exchange);
        changed = true;
        for (const source of this.exchanges.values()) {
          if (source.exchangeBindings.some((binding) => binding.destination === name)) {
            candidates.add(source.name);
          }
        }
      }
    }
    return result;
  }

  private removeAutoDeleteExchanges(exchanges: readonly ExchangeRecord[]): void {
    for (const exchange of exchanges) {
      if (this.exchanges.get(exchange.name) === exchange) {
        this.removeExchange(exchange);
      }
    }
  }

  private removeRestoredAutoDeleteExchanges(): void {
    let removed = true;
    while (removed) {
      removed = false;
      for (const exchange of [...this.exchanges.values()]) {
        if (
          exchange.options.autoDelete
          && exchange.hasHadBinding
          && exchange.queueBindings.length === 0
          && exchange.exchangeBindings.length === 0
        ) {
          this.removeExchange(exchange);
          removed = true;
        }
      }
    }
  }

  private exchangeDeletionEvents(exchanges: readonly ExchangeRecord[]): DurableJournalMutation[] {
    if (this.journal === undefined) {
      return [];
    }
    return exchanges
      .filter((exchange) => exchange.options.durable)
      .map((exchange) => ({ type: "exchange.delete", name: exchange.name }));
  }

  private combineJournalEvents(
    events: readonly (DurableJournalMutation | undefined)[],
  ): DurableJournalEvent | undefined {
    const recorded = events.filter(
      (event): event is DurableJournalMutation => event !== undefined,
    );
    if (recorded.length === 0) {
      return undefined;
    }
    return recorded.length === 1 ? recorded[0] : { type: "batch", events: recorded };
  }

  private addConsistentHashDestination(
    exchange: ExchangeRecord,
    destination: ModulusHashDestination,
    weight: number,
  ): void {
    if (exchange.options.type !== "x-consistent-hash" || exchange.consistentHashRing.some((entry) => (
      entry.kind === destination.kind && entry.name === destination.name
    ))) {
      return;
    }
    for (let index = 0; index < weight; index += 1) {
      exchange.consistentHashRing.push(destination);
    }
  }

  private removeConsistentHashDestination(
    exchange: ExchangeRecord,
    destination: ModulusHashDestination,
  ): void {
    if (exchange.options.type !== "x-consistent-hash") {
      return;
    }
    let writeIndex = 0;
    for (const entry of exchange.consistentHashRing) {
      if (entry.kind !== destination.kind || entry.name !== destination.name) {
        exchange.consistentHashRing[writeIndex] = entry;
        writeIndex += 1;
      }
    }
    exchange.consistentHashRing.length = writeIndex;
  }

  private exchangeHasBindings(exchange: ExchangeRecord): boolean {
    return exchange.queueBindings.length > 0
      || exchange.exchangeBindings.length > 0
      || [...this.exchanges.values()].some((source) => (
        source.exchangeBindings.some((binding) => binding.destination === exchange.name)
      ));
  }

  private removeExchange(exchange: ExchangeRecord): void {
    this.exchanges.delete(exchange.name);
    for (const source of this.exchanges.values()) {
      for (let index = source.exchangeBindings.length - 1; index >= 0; index -= 1) {
        if (source.exchangeBindings[index]?.destination === exchange.name) {
          this.removeConsistentHashDestination(source, { kind: "exchange", name: exchange.name });
          source.exchangeBindings.splice(index, 1);
        }
      }
    }
  }

  private createQueueName(): string {
    return createServerNamedQueueName();
  }

  private ensureQueueOwner(queue: QueueRecord, connectionId: string): void {
    if (queue.ownerConnectionId !== undefined && queue.ownerConnectionId !== connectionId) {
      throw new BrokerOperationError("Queue is exclusive to another connection", 405);
    }
  }

  private resolveQueues(
    exchangeName: string,
    message: BrokerMessage,
    routingKeys: readonly string[] = messageRoutingKeys(message, true),
  ): string[] {
    // Each exchange sees the whole publication, including CC and BCC. Adding
    // destinations to the set during iteration also visits cycles just once.
    const exchanges = new Set([exchangeName]);
    const queues = new Set<string>();
    for (const name of exchanges) {
      if (name === "") {
        for (const key of routingKeys) {
          if (this.queues.has(key)) queues.add(key);
        }
        continue;
      }
      const exchange = this.getExchange(name);
      let matched = false;
      if (exchange.options.type === "x-modulus-hash" || exchange.options.type === "x-consistent-hash") {
        const destination = hashDestination(exchange, message, routingKeys);
        if (destination !== undefined) {
          matched = true;
          if (destination.kind === "queue") queues.add(destination.name);
          else exchanges.add(destination.name);
        }
      } else {
        for (const binding of exchange.queueBindings) {
          if (matchesBinding(exchange, binding, message, routingKeys)) {
            matched = true;
            queues.add(binding.queueName);
          }
        }
        for (const binding of exchange.exchangeBindings) {
          if (matchesBinding(exchange, binding, message, routingKeys)) {
            matched = true;
            exchanges.add(binding.destination);
          }
        }
      }
      // A matching binding counts even if another path already reached it.
      if (!matched) {
        const alternate = readAlternateExchange(exchange.options.arguments);
        if (alternate !== undefined && this.exchanges.has(alternate)) exchanges.add(alternate);
      }
    }
    return [...queues];
  }

  private async dispatch(queue: QueueRecord): Promise<void> {
    if (this.stopped || this.queues.get(queue.name) !== queue) {
      return;
    }
    if (queue.pumping) {
      queue.dispatchPending = true;
      return;
    }
    queue.pumping = true;
    try {
      while (
        (queue.queueType === "quorum" || queue.queueType === "stream" || queue.messages.length > 0)
        && queue.consumers.length > 0
      ) {
        let consumer: BrokerConsumer | undefined;
        let consumerIndex = -1;
        let streamEntry: RabbitMqStreamEntry | undefined;
        if (queue.singleActiveConsumer) {
          const globallyCoordinated = queue.queueType === "quorum"
            && queue.quorumGroupId !== undefined
            && this.options.cluster !== undefined;
          if (globallyCoordinated) {
            const activeConsumerId = this.quorumGroups.has(queue.quorumGroupId as string)
              ? queue.quorumStateMachine?.activeConsumer ?? undefined
              : queue.quorumActiveConsumerId;
            consumer = activeConsumerId === undefined
              ? undefined
              : queue.consumers.find((candidate) => (
                this.options.cluster!.nodeId + ":" + this.consumerDeliveryId(candidate)
              ) === activeConsumerId);
            if (consumer === undefined || !consumer.canReceive()) {
              break;
            }
          } else {
            if (queue.activeConsumer === undefined || !queue.consumers.includes(queue.activeConsumer)) {
              queue.activeConsumer = highestPriorityConsumer(queue.consumers);
            }
            if (queue.queueType === "quorum" && queue.activeConsumer !== undefined) {
              const preferredConsumer = highestPriorityConsumer(
                queue.consumers.filter((candidate) => candidate.isRegistered?.() ?? true),
              );
              if (
                preferredConsumer !== undefined
                && preferredConsumer.priority > queue.activeConsumer.priority
              ) {
                if (queue.activeConsumer.hasOutstandingDeliveries?.() ?? true) {
                  break;
                }
                queue.activeConsumer = preferredConsumer;
              }
            }
            consumer = queue.activeConsumer;
            if (consumer === undefined || !consumer.canReceive()) {
              break;
            }
            if (queue.queueType === "stream") {
              streamEntry = await this.nextStreamEntry(queue, consumer);
              if (streamEntry === undefined) {
                break;
              }
            }
          }
          consumerIndex = queue.consumers.indexOf(consumer);
        } else {
          let consumerPriority: bigint | undefined;
          const firstIndex = queue.nextConsumerIndex % queue.consumers.length;
          for (let inspected = 0; inspected < queue.consumers.length; inspected += 1) {
            const index = (firstIndex + inspected) % queue.consumers.length;
            const candidate = queue.consumers[index];
            if (candidate === undefined || !candidate.canReceive()) {
              continue;
            }
            const candidateStreamEntry = queue.queueType === "stream"
              ? await this.nextStreamEntry(queue, candidate)
              : undefined;
            if (queue.queueType === "stream" && candidateStreamEntry === undefined) {
              continue;
            }
            if (consumerPriority === undefined || candidate.priority > consumerPriority) {
              consumer = candidate;
              consumerPriority = candidate.priority;
              consumerIndex = index;
              streamEntry = candidateStreamEntry;
            }
          }
        }
        if (consumer === undefined) {
          break;
        }
        if (!queue.singleActiveConsumer) {
          queue.nextConsumerIndex = (consumerIndex + 1) % queue.consumers.length;
        }
        if (queue.queueType === "quorum") {
          const expired = this.hasQuorumReplica(queue) ? expiredQueueMessages(queue) : [];
          if (expired.length > 0) {
            // The leader removes them, and this queue is served again when that has happened.
            if (!(await this.isQuorumQueueLeader(queue))) break;
            const destinations = await this.deadLetter(
              expired.map((message) => ({ queueName: queue.name, message })),
              "expired",
            );
            for (const destination of destinations) {
              if (destination !== queue.name) {
                await this.dispatchQueue(destination);
              }
            }
            continue;
          }
        }
        const nextMessage = queue.messages[0];
        if (queue.queueType === "classic"
          && nextMessage?.expiresAt !== undefined
          && nextMessage.expiresAt <= BigInt(Date.now())
          && !(nextMessage.immediateDeliveryAllowed === true && consumer.canReceive())) {
          const destinations = await this.deadLetter(
            [{ queueName: queue.name, message: nextMessage }],
            "expired",
          );
          for (const destination of destinations) {
            if (destination !== queue.name) {
              await this.dispatchQueue(destination);
            }
          }
          continue;
        }
        if (queue.quorumGroupId !== undefined) {
          const messages = await this.claimReplicatedMessages(
            queue,
            this.quorumConsumerId(queue, consumer),
            this.messagesToClaim(queue, consumer),
          );
          if (messages.length === 0) {
            break;
          }
          await this.deliverReplicatedMessages(queue, consumer, messages);
          continue;
        }
        const message = queue.queueType === "stream"
          ? this.streamDeliveryMessage(queue, consumer, streamEntry)
          : queue.quorumStateMachine === undefined
            ? takeQueueHead(queue)
            : await this.claimQueueHead(queue, this.quorumConsumerId(queue, consumer));
        if (message === undefined) {
          break;
        }
        message[queueGeneration] = queue[queueGeneration];
        message.immediateDeliveryAllowed = false;
        consumer.beginDelivery();
        try {
          await this.publishFirehoseEvent(
            "deliver",
            message.exchange,
            queue.name,
            message,
            consumer.traceContext,
          );
          if (!consumer.noAck) {
            await this.markDelivered(queue.name, message);
          }
          // A channel can close while the broker records the claim. Only hand
          // the message off if the consumer can still track its settlement.
          if (consumer.isConnected()) {
            await consumer.deliver(queue.name, message);
            continue;
          }
        } catch (error) {
          if (this.queues.get(queue.name) === queue) {
            if (queue.quorumStateMachine !== undefined) {
              await this.requeue(queue.name, [message]);
            } else if (queue.queueType !== "stream") {
              insertQueueMessage(queue, message, true);
            }
          }
          throw error;
        } finally {
          consumer.endDelivery();
        }
        await this.requeue(queue.name, [message], false);
      }
    } finally {
      queue.pumping = false;
      this.wakeQueuePump(queue);
      this.scheduleExpiration(queue);
      if (queue.dispatchPending && !this.stopped && this.queues.get(queue.name) === queue) {
        queue.dispatchPending = false;
        this.scheduleQueueDispatch(queue);
      } else {
        queue.dispatchPending = false;
      }
    }
  }

  private async deliverReplicatedMessages(
    queue: QueueRecord,
    consumer: BrokerConsumer,
    messages: readonly BrokerMessage[],
  ): Promise<void> {
    let delivered = 0;
    try {
      for (const message of messages) {
        // The consumer may have gone while the messages were on their way.
        if (!queue.consumers.includes(consumer) || !consumer.isConnected()) break;
        message[queueGeneration] = queue[queueGeneration];
        message.immediateDeliveryAllowed = false;
        consumer.beginDelivery();
        try {
          await this.publishFirehoseEvent("deliver", message.exchange, queue.name, message, consumer.traceContext);
          if (!consumer.isConnected()) break;
          await consumer.deliver(queue.name, message);
          delivered += 1;
        } finally {
          consumer.endDelivery();
        }
      }
    } finally {
      if (delivered < messages.length && this.queues.get(queue.name) === queue) {
        await this.requeue(queue.name, messages.slice(delivered), false);
      }
    }
  }

  private async nextStreamEntry(
    queue: QueueRecord,
    consumer: BrokerConsumer,
  ): Promise<RabbitMqStreamEntry | undefined> {
    const stateMachine = queue.streamStateMachine;
    if (stateMachine === undefined) {
      return undefined;
    }
    let offset = consumer.streamNextOffset ?? stateMachine.nextOffset;
    while (true) {
      const entry = stateMachine.readAtOrAfter(offset);
      if (entry === undefined) {
        return undefined;
      }
      if (streamMessageMatchesConsumer(entry.message, consumer)) {
        if (!this.usesExternalStreamStorage(queue)) {
          return entry;
        }
        let stored: StoredStreamEntry | undefined;
        try {
          stored = await this.journal!.readStreamEntry!(queue.name, entry.offset.toString());
        } catch (error) {
          if (this.queues.get(queue.name) !== queue) {
            return undefined;
          }
          if (entry.offset < stateMachine.firstOffset) {
            offset = stateMachine.firstOffset;
            continue;
          }
          throw error;
        }
        if (this.queues.get(queue.name) !== queue) {
          return undefined;
        }
        if (stored === undefined) {
          if (entry.offset < stateMachine.firstOffset) {
            offset = stateMachine.firstOffset;
            continue;
          }
          throw new BrokerOperationError("Retained stream entry is missing from segment storage", 541);
        }
        if (stored.timestampMs !== entry.timestampMs.toString()) {
          throw new BrokerOperationError("Stream segment metadata does not match the retained stream offset", 541);
        }
        return { ...entry, message: stored.message };
      }
      consumer.streamNextOffset = entry.offset + 1n;
      this.acknowledgeStreamDelivery(queue, consumer, entry.offset);
      offset = entry.offset + 1n;
    }
  }

  private streamDeliveryMessage(
    queue: QueueRecord,
    consumer: BrokerConsumer,
    entry: RabbitMqStreamEntry | undefined,
  ): BrokerMessage {
    if (entry === undefined) {
      throw new BrokerOperationError("Stream consumer has no next message", 541);
    }
    const nextOffset = entry.offset + 1n;
    consumer.streamNextOffset = nextOffset;
    if (queue.singleActiveConsumer && queue.activeConsumer === consumer) {
      queue.streamSingleActiveNextOffset = consumer.streamAcknowledgedOffset ?? nextOffset;
    }
    const message = decodeStoredMessage(entry.message);
    const wasRedelivered = consumer.streamRedeliveryOffsets?.delete(entry.offset) ?? false;
    consumer.streamOutstandingOffsets?.add(entry.offset);
    const headers = (message.properties.headers ?? [])
      .filter(([name]) => name !== "x-stream-offset");
    return {
      ...message,
      redelivered: message.redelivered || wasRedelivered,
      streamOffset: entry.offset,
      streamTimestampMs: entry.timestampMs,
      properties: {
        ...message.properties,
        headers: [...headers, ["x-stream-offset", { type: "long", value: entry.offset }]],
      },
    };
  }

  private removeQueue(queue: QueueRecord): number {
    this.queues.delete(queue.name);
    for (const [key, stored] of this.streamOffsets) {
      if (stored.stream === queue.name) this.streamOffsets.delete(key);
    }
    for (const [key, stored] of this.streamPublisherSequences) {
      if (stored.stream === queue.name) this.streamPublisherSequences.delete(key);
    }
    for (const consumer of queue.consumers) {
      consumer.cancel();
    }
    queue.consumers.length = 0;
    if (queue.expirationTimer !== undefined) {
      clearTimeout(queue.expirationTimer);
      queue.expirationTimer = undefined;
    }
    if (queue.queueExpirationTimer !== undefined) {
      clearTimeout(queue.queueExpirationTimer);
      queue.queueExpirationTimer = undefined;
    }
    if (queue.deadLetterWorkerTimer !== undefined) {
      clearTimeout(queue.deadLetterWorkerTimer);
      queue.deadLetterWorkerTimer = undefined;
    }
    if (queue.delayedRetryTimer !== undefined) {
      clearTimeout(queue.delayedRetryTimer);
      queue.delayedRetryTimer = undefined;
    }
    for (const resolve of queue.pumpWaiters.splice(0)) {
      resolve();
    }
    for (const exchange of this.exchanges.values()) {
      for (let index = exchange.queueBindings.length - 1; index >= 0; index -= 1) {
        if (exchange.queueBindings[index]?.queueName === queue.name) {
          this.removeConsistentHashDestination(exchange, { kind: "queue", name: queue.name });
          exchange.queueBindings.splice(index, 1);
        }
      }
    }
    return queueMessageCount(queue);
  }
}

function queueMessageCount(queue: QueueRecord): number {
  if (queue.queueType === "stream" && queue.streamStateMachine !== undefined) {
    const count = queue.streamStateMachine.nextOffset - queue.streamStateMachine.firstOffset;
    return Number(count > BigInt(Number.MAX_SAFE_INTEGER) ? BigInt(Number.MAX_SAFE_INTEGER) : count);
  }
  return queue.quorumCounts?.readyCount ?? queue.messages.length + queue.delayedCount;
}

/** How many messages of a classic or quorum queue can be delivered now. */
export function readyMessageCount(queue: QueueRecord): number {
  return queue.quorumCounts === undefined
    ? queue.messages.length
    : queue.quorumCounts.readyCount - queue.quorumCounts.delayedCount;
}

/** Whether other nodes of the cluster keep copies of the queue. */
function isReplicated(queue: QueueRecord): boolean {
  return queue.quorumGroupId !== undefined || queue.streamGroupId !== undefined;
}

/** Runs one operation per item, all at once or one after the other. They always start in order. */
async function inOrder<Item, Result>(
  atOnce: boolean,
  items: readonly Item[],
  operation: (item: Item) => Promise<Result>,
): Promise<Result[]> {
  if (atOnce) return Promise.all(items.map(operation));
  const results: Result[] = [];
  for (const item of items) results.push(await operation(item));
  return results;
}

function claimedQuorumMessage(
  claim: Exclude<ReturnType<typeof readQuorumQueueClaim>, undefined>,
  consumerId: string,
): BrokerMessage {
  return {
    ...decodeStoredMessage(claim.message),
    redelivered: claim.redelivered,
    deliveryAttempted: true,
    quorumReturned: false,
    quorumDelivery: { deliveryId: claim.deliveryId, consumerId },
  };
}

/** Commands of which only the success matters to the caller. */
const QUORUM_COMMANDS_WITHOUT_RESULT: ReadonlySet<string> = new Set([
  "publish", "barrier", "consumer.register", "consumer.unregister", "consumer.resetNode", "defer.claim",
  "defer.release", "promote", "recover", "discard", "dead-letter.begin", "dead-letter.confirm",
]);

function isRepeatedCommand(value: RabbitMqRaftAppliedValue | undefined): boolean {
  return isRecord(value) && value.repeated === true;
}

function isQuorumQueueRead(type: Parameters<typeof encodeQuorumQueueCommand>[0]["type"]): boolean {
  return type === "inspect" || type === "barrier";
}

function quorumQueueCounts(stateMachine: QuorumQueueStateMachine): QuorumQueueCounts {
  return {
    readyCount: stateMachine.readyCount,
    delayedCount: stateMachine.delayedCount,
    unacknowledgedCount: stateMachine.unacknowledgedCount,
    activeConsumerId: stateMachine.activeConsumer ?? null,
  };
}

function readQuorumQueueCounts(value: unknown): QuorumQueueCounts {
  if (!isRecord(value)
    || ![value.readyCount, value.delayedCount, value.unacknowledgedCount].every((count) => (
      Number.isSafeInteger(count) && (count as number) >= 0
    ))
    || (value.activeConsumerId !== null && typeof value.activeConsumerId !== "string")) {
    throw new BrokerOperationError("Cluster quorum queue counts are invalid", 541);
  }
  return value as unknown as QuorumQueueCounts;
}

function highestPriorityConsumer(consumers: readonly BrokerConsumer[]): BrokerConsumer | undefined {
  let selected: BrokerConsumer | undefined;
  for (const consumer of consumers) {
    if (selected === undefined || consumer.priority > selected.priority) {
      selected = consumer;
    }
  }
  return selected;
}

function clusterMetadataGroupId(virtualHost: string, generation = "initial"): string {
  const hash = createHash("sha256").update(virtualHost, "utf8");
  if (generation !== "initial") hash.update("\u0000", "utf8").update(generation, "utf8");
  const suffix = hash.digest("hex").slice(0, 32);
  return "rabbitmq-vhost-" + suffix;
}

function clusterQuorumQueueGroupId(virtualHost: string, queueName: string, generation = ""): string {
  const hash = createHash("sha256")
    .update(virtualHost, "utf8")
    .update("\u0000", "utf8")
    .update(queueName, "utf8");
  if (generation.length > 0) {
    hash.update("\u0000", "utf8").update(generation, "utf8");
  }
  const suffix = hash.digest("hex").slice(0, 32);
  return "rabbitmq-queue-" + suffix;
}

function selectQuorumQueueMembers(
  nodeId: string,
  members: readonly RabbitMqRaftMember[],
  requestedGroupSize: bigint | undefined,
  queueName: string,
  virtualHost: string,
  placementTag: string | undefined,
  queues: Iterable<QueueRecord>,
): string[] {
  const defaultGroupSize = Math.min(3, members.length);
  return selectClusterQueueMembers(
    nodeId,
    members,
    requestedGroupSize ?? BigInt(defaultGroupSize),
    queueName,
    virtualHost,
    "x-quorum-initial-group-size",
    placementTag,
    queues,
  );
}

async function selectClusterQueueLeader(
  locator: "client-local" | "balanced",
  queueType: "quorum" | "stream",
  clientNodeId: string,
  memberIds: readonly string[],
  clusterNode: RabbitMqRaftNode,
  queues: Iterable<QueueRecord>,
): Promise<string> {
  if (locator === "client-local" && memberIds.includes(clientNodeId)) {
    return clientNodeId;
  }
  const queueRecords = [...queues];
  if (queueRecords.length >= 1000) {
    return memberIds[Math.floor(Math.random() * memberIds.length)] ?? clientNodeId;
  }
  const leaderCounts = new Map<string, number>(
    memberIds.map((memberId): [string, number] => [memberId, 0]),
  );
  const currentLeaders = await Promise.all(queueRecords.map(async (queue) => {
    if (queue.queueType !== queueType) {
      return undefined;
    }
    const groupId = clusterGroupIdForQueue(queue);
    if (groupId !== undefined) {
      const group = clusterNode.getGroup(groupId);
      const status = await group?.status();
      const leaderRaftId = status?.lead
        ?? (status?.role === "leader" ? clusterNode.raftIdForMember(clusterNode.nodeId) : undefined);
      const observedLeaderId = leaderRaftId === null || leaderRaftId === undefined
        ? undefined
        : clusterNode.memberForRaftId(leaderRaftId);
      if (observedLeaderId !== undefined) {
        if (queue.queueType === "quorum") {
          queue.quorumLeaderId = observedLeaderId;
        } else if (queue.queueType === "stream") {
          queue.streamLeaderId = observedLeaderId;
        }
        return observedLeaderId;
      }
    }
    if (queue.queueType === "quorum") {
      return queue.quorumLeaderId ?? queue.quorumMemberIds?.[0];
    }
    if (queue.queueType === "stream") {
      return queue.streamLeaderId ?? queue.streamMemberIds?.[0];
    }
    return undefined;
  }));
  for (const leaderId of currentLeaders) {
    if (leaderId !== undefined && leaderCounts.has(leaderId)) {
      leaderCounts.set(leaderId, (leaderCounts.get(leaderId) ?? 0) + 1);
    }
  }
  return [...leaderCounts]
    .sort(([leftId, leftCount], [rightId, rightCount]) => {
      const countOrder = leftCount - rightCount;
      if (countOrder !== 0) {
        return countOrder;
      }
      return leftId < rightId ? -1 : leftId > rightId ? 1 : 0;
    })[0]?.[0]
    ?? clientNodeId;
}

function selectStreamQueueMembers(
  nodeId: string,
  members: readonly RabbitMqRaftMember[],
  requestedGroupSize: bigint | undefined,
  queueName: string,
  virtualHost: string,
): string[] {
  return selectClusterQueueMembers(
    nodeId,
    members,
    requestedGroupSize ?? BigInt(members.length),
    queueName,
    virtualHost,
    "x-initial-cluster-size",
  );
}

function selectClusterQueueMembers(
  nodeId: string,
  members: readonly RabbitMqRaftMember[],
  groupSize: bigint,
  queueName: string,
  virtualHost: string,
  argumentName: string,
  placementTag?: string,
  queues: Iterable<QueueRecord> = [],
): string[] {
  if (groupSize < 1n || groupSize > BigInt(members.length)) {
    throw new BrokerOperationError(
      argumentName + " must be between 1 and the number of cluster members",
      406,
    );
  }
  if (placementTag !== undefined) {
    const membersWithTag = members.some((member) => readClusterMemberTag(member, placementTag) !== undefined);
    if (membersWithTag) {
      const queueRecords = [...queues];
      const balanceWithinGroups = queueRecords.length < 1000;
      const groups = new Map<string, RabbitMqRaftMember[]>();
      for (const member of members) {
        const tag = readClusterMemberTag(member, placementTag);
        const key = tag === undefined ? "untagged" : "tagged:" + tag;
        const groupMembers = groups.get(key);
        if (groupMembers === undefined) {
          groups.set(key, [member]);
        } else {
          groupMembers.push(member);
        }
      }
      const memberCounts = new Map<string, number>(members.map((member) => [member.id, 0]));
      if (balanceWithinGroups) {
        for (const queue of queueRecords) {
          if (queue.queueType !== "quorum") continue;
          for (const memberId of queue.quorumMemberIds ?? []) {
            if (memberCounts.has(memberId)) {
              memberCounts.set(memberId, (memberCounts.get(memberId) ?? 0) + 1);
            }
          }
        }
      }
      const rankedGroups = [...groups.entries()]
        .map(([key, groupMembers]) => ({
          members: groupMembers,
          key,
          selected: 0,
          memberCount: groupMembers.length,
          totalMemberCount: groupMembers.reduce((total, member) => total + (memberCounts.get(member.id) ?? 0), 0),
          rank: balanceWithinGroups
            ? createHash("sha256")
              .update(virtualHost, "utf8")
              .update("\u0000", "utf8")
              .update(queueName, "utf8")
              .update("\u0000", "utf8")
              .update(placementTag, "utf8")
              .update("\u0000", "utf8")
              .update(key, "utf8")
              .digest("hex")
            : Math.random(),
        }))
        .sort((left, right) => comparePlacementRank(left.rank, right.rank) || left.key.localeCompare(right.key));
      for (const group of rankedGroups) {
        const memberRanks = new Map<string, string | number>(group.members.map((member) => [
          member.id,
          balanceWithinGroups
            ? createHash("sha256")
              .update(virtualHost, "utf8")
              .update("\u0000", "utf8")
              .update(queueName, "utf8")
              .update("\u0000", "utf8")
              .update(member.id, "utf8")
              .digest("hex")
            : Math.random(),
        ]));
        group.members.sort((left, right) => {
          if (balanceWithinGroups) {
            const memberCountOrder = (memberCounts.get(left.id) ?? 0) - (memberCounts.get(right.id) ?? 0);
            if (memberCountOrder !== 0) return memberCountOrder;
          }
          const leftRank = memberRanks.get(left.id)!;
          const rightRank = memberRanks.get(right.id)!;
          return comparePlacementRank(leftRank, rightRank) || left.id.localeCompare(right.id);
        });
      }
      const selected: string[] = [];
      for (let round = 0; selected.length < Number(groupSize); round += 1) {
        const roundGroups = rankedGroups
          .filter((candidate) => candidate.selected === round)
          .sort((left, right) => {
            const leftLoad = (left.totalMemberCount + left.selected) / left.memberCount;
            const rightLoad = (right.totalMemberCount + right.selected) / right.memberCount;
            const loadOrder = balanceWithinGroups ? leftLoad - rightLoad : 0;
            if (loadOrder !== 0) return loadOrder;
            return comparePlacementRank(left.rank, right.rank) || left.key.localeCompare(right.key);
          });
        if (roundGroups.length === 0) break;
        for (const group of roundGroups) {
          const member = group.members[group.selected];
          if (member === undefined) continue;
          selected.push(member.id);
          group.selected += 1;
          if (selected.length === Number(groupSize)) break;
        }
      }
      return selected;
    }
  }
  const otherMembers = members
    .filter((member) => member.id !== nodeId)
    .map((member) => ({
      id: member.id,
      rank: createHash("sha256")
        .update(virtualHost, "utf8")
        .update("\u0000", "utf8")
        .update(queueName, "utf8")
        .update("\u0000", "utf8")
        .update(member.id, "utf8")
        .digest("hex"),
    }))
    .sort((left, right) => right.rank.localeCompare(left.rank) || left.id.localeCompare(right.id));
  return [nodeId, ...otherMembers.slice(0, Number(groupSize) - 1).map(({ id }) => id)];
}

function comparePlacementRank(left: string | number, right: string | number): number {
  if (typeof left === "number" && typeof right === "number") {
    return left - right;
  }
  if (typeof left === "string" && typeof right === "string") {
    return right.localeCompare(left);
  }
  return 0;
}

function readClusterMemberTag(member: RabbitMqRaftMember, tag: string): string | undefined {
  const tags = member.tags;
  return tags !== undefined && Object.hasOwn(tags, tag) ? tags[tag] : undefined;
}

function clusterGroupIdForQueue(queue: QueueRecord | undefined): string | undefined {
  return queue?.quorumGroupId ?? queue?.streamGroupId;
}

function isStoredExchange(value: unknown): value is StoredExchange {
  return isRecord(value)
    && typeof value.name === "string"
    && typeof value.type === "string"
    && value.durable === true
    && typeof value.autoDelete === "boolean"
    && (value.hasHadBinding === undefined || typeof value.hasHadBinding === "boolean")
    && typeof value.internal === "boolean"
    && typeof value.arguments === "string"
    && (value.policyBaseArguments === undefined || typeof value.policyBaseArguments === "string");
}

function isStoredQueueBinding(value: unknown): value is StoredQueueBinding {
  return isRecord(value)
    && typeof value.queueName === "string"
    && typeof value.exchangeName === "string"
    && typeof value.routingKey === "string"
    && typeof value.arguments === "string";
}

function isStoredExchangeBinding(value: unknown): value is StoredExchangeBinding {
  return isRecord(value)
    && typeof value.destination === "string"
    && typeof value.source === "string"
    && typeof value.routingKey === "string"
    && typeof value.arguments === "string";
}

function clusterCommandFailure(error: unknown, fallbackMessage: string): RabbitMqRaftAppliedValue {
  return error instanceof BrokerOperationError
    ? { ok: false, message: error.message, replyCode: error.replyCode }
    : { ok: false, message: fallbackMessage, replyCode: 541 };
}

function isStoredClusterQueue(value: unknown): value is StoredQueue {
  return isRecord(value)
    && typeof value.name === "string"
    && value.durable === true
    && typeof value.autoDelete === "boolean"
    && typeof value.arguments === "string"
    && (value.policyBaseArguments === undefined || typeof value.policyBaseArguments === "string")
    && (value.expiresAt === undefined || (typeof value.expiresAt === "string" && /^\d+$/.test(value.expiresAt)))
    && (value.streamMaxSegmentSizeBytes === undefined
      || (typeof value.streamMaxSegmentSizeBytes === "string" && /^\d+$/.test(value.streamMaxSegmentSizeBytes)))
    && Array.isArray(value.messages)
    && value.messages.length === 0;
}

function readClusterQueueDeclarationResult(value: RabbitMqRaftAppliedValue | undefined): {
  readonly ok: boolean;
  readonly message: string;
  readonly replyCode: number;
} {
  return readClusterCommandResult(value, "Cluster queue declaration failed");
}

function readClusterCommandResult(
  value: RabbitMqRaftAppliedValue | undefined,
  fallbackMessage: string,
): { readonly ok: boolean; readonly message: string; readonly replyCode: number } {
  if (!isRecord(value) || typeof value.ok !== "boolean") {
    throw new BrokerOperationError("Cluster operation result is invalid", 541);
  }
  if (value.ok) {
    return { ok: true, message: "", replyCode: 0 };
  }
  return {
    ok: false,
    message: typeof value.message === "string" ? value.message : fallbackMessage,
    replyCode: typeof value.replyCode === "number" ? value.replyCode : 406,
  };
}

function validateEntityName(name: string, kind: string): void {
  if (Buffer.byteLength(name, "utf8") > 255) {
    throw new BrokerOperationError(kind + " name exceeds 255 UTF-8 bytes", 406);
  }
}

function combineDurableJournalEvents(
  left: DurableJournalEvent | undefined,
  right: DurableJournalMutation | undefined,
): DurableJournalEvent | undefined {
  const mutations: DurableJournalMutation[] = [];
  for (const event of [left, right]) {
    if (event === undefined) {
      continue;
    }
    if (event.type === "batch") {
      mutations.push(...event.events);
    } else if (event.type === "checkpoint") {
      return event;
    } else {
      mutations.push(event);
    }
  }
  return mutations.length === 0
    ? undefined
    : mutations.length === 1
      ? mutations[0]
      : { type: "batch", events: mutations };
}

function applyMqttWillMessageExpiry(message: BrokerMessage, enqueuedAt: bigint): BrokerMessage {
  const headers = message.properties.headers ?? [];
  const expirySeconds = readNonNegativeInteger(headers, "x-mqtt-will-message-expiry-interval");
  if (expirySeconds === undefined) return message;
  const expiryMs = expirySeconds * 1_000n;
  return {
    ...message,
    properties: {
      ...message.properties,
      expiration: expiryMs.toString(),
      headers: headers.filter(([name]) => name !== "x-mqtt-will-message-expiry-interval"),
    },
    expiresAt: enqueuedAt + expiryMs,
  };
}

function makeDeadLetterMessage(
  queueName: string,
  message: BrokerMessage,
  exchange: string,
  routingKeyOverride: string | undefined,
  reason: "rejected" | "expired" | "maxlen" | "delivery_limit",
): BrokerMessage {
  const originalHeaders = message.properties.headers ?? [];
  const xDeathValue = findTableValue(originalHeaders, "x-death");
  const priorDeaths = xDeathValue?.type === "array"
    ? xDeathValue.value.filter((value): value is Extract<AmqpFieldValue, { type: "table" }> => value.type === "table")
    : [];
  const matchingDeathIndex = priorDeaths.findIndex(({ value }) => (
    findTableString(value, "queue") === queueName
    && findTableString(value, "reason") === reason
  ));
  const previousDeath = matchingDeathIndex < 0 ? undefined : priorDeaths[matchingDeathIndex];
  const now = BigInt(Math.floor(Date.now() / 1000));
  let deathEntry: AmqpFieldTable;
  if (previousDeath !== undefined) {
    const previousCount = findTableValue(previousDeath.value, "count");
    const count = previousCount?.type === "long" ? previousCount.value + 1n : 2n;
    deathEntry = [
      ...previousDeath.value.filter(([key]) => key !== "count"),
      ["count", { type: "long", value: count }],
    ];
  } else {
    const entries: Array<readonly [string, AmqpFieldValue]> = [
      ["count", { type: "long", value: 1n }],
      ["exchange", { type: "longstr", value: message.exchange }],
      ["queue", { type: "longstr", value: queueName }],
      ["reason", { type: "longstr", value: reason }],
      ["routing-keys", {
        type: "array",
        value: messageRoutingKeys(message, false).map((routingKey) => ({
          type: "longstr",
          value: routingKey,
        })),
      }],
      ["time", { type: "timestamp", value: now }],
    ];
    if (message.properties.expiration !== undefined) {
      entries.push(["original-expiration", { type: "longstr", value: message.properties.expiration }]);
    }
    deathEntry = entries;
  }
  const newDeaths = priorDeaths.filter((_, index) => index !== matchingDeathIndex);
  const deadLetterHeaders: Array<readonly [string, AmqpFieldValue]> = [
    ["x-death", { type: "array", value: [{ type: "table", value: deathEntry }, ...newDeaths] }],
  ];
  for (const [key, value] of [
    ["queue", queueName],
    ["reason", reason],
    ["exchange", message.exchange],
  ] as const) {
    const firstHeader = "x-first-death-" + key;
    const lastHeader = "x-last-death-" + key;
    deadLetterHeaders.push([
      firstHeader,
      { type: "longstr", value: findTableString(originalHeaders, firstHeader) ?? value },
    ]);
    deadLetterHeaders.push([lastHeader, { type: "longstr", value }]);
  }
  const rewrittenHeaders = originalHeaders.filter(([key]) => (
    key !== "x-death"
    && key !== "x-first-death-queue"
    && key !== "x-first-death-reason"
    && key !== "x-first-death-exchange"
    && key !== "x-last-death-queue"
    && key !== "x-last-death-reason"
    && key !== "x-last-death-exchange"
    && key !== "BCC"
    && !(routingKeyOverride !== undefined && key === "CC")
  ));
  const { expiration, headers: _headers, ...stableProperties } = message.properties;
  void expiration;
  void _headers;
  const targetRoutingKey = routingKeyOverride ?? message.routingKey;
  return {
    id: randomUUID(),
    body: Buffer.from(message.body),
    properties: {
      ...stableProperties,
      headers: [...rewrittenHeaders, ...deadLetterHeaders],
    },
    exchange,
    routingKey: targetRoutingKey,
    redelivered: false,
    deliveryAttempted: false,
  };
}

function messageRoutingKeys(message: BrokerMessage, includeBcc: boolean): string[] {
  const headers = message.properties.headers ?? [];
  const routingKeys = [
    message.routingKey,
    ...readLongStringArray(headers, "CC"),
    ...(includeBcc ? readLongStringArray(headers, "BCC") : []),
  ];
  return routingKeys;
}

function firehoseMessageProperties(properties: AmqpBasicProperties): AmqpFieldTable {
  const result: AmqpFieldEntry[] = [];
  if (properties.contentType !== undefined) result.push(["content_type", { type: "longstr", value: properties.contentType }]);
  if (properties.contentEncoding !== undefined) {
    result.push(["content_encoding", { type: "longstr", value: properties.contentEncoding }]);
  }
  if (properties.headers !== undefined) result.push(["headers", { type: "table", value: properties.headers }]);
  if (properties.deliveryMode !== undefined) result.push(["delivery_mode", { type: "byte", value: properties.deliveryMode }]);
  if (properties.priority !== undefined) result.push(["priority", { type: "byte", value: properties.priority }]);
  if (properties.correlationId !== undefined) {
    result.push(["correlation_id", { type: "longstr", value: properties.correlationId }]);
  }
  if (properties.replyTo !== undefined) result.push(["reply_to", { type: "longstr", value: properties.replyTo }]);
  if (properties.expiration !== undefined) result.push(["expiration", { type: "longstr", value: properties.expiration }]);
  if (properties.messageId !== undefined) result.push(["message_id", { type: "longstr", value: properties.messageId }]);
  if (properties.timestamp !== undefined) result.push(["timestamp", { type: "timestamp", value: properties.timestamp }]);
  if (properties.type !== undefined) result.push(["type", { type: "longstr", value: properties.type }]);
  if (properties.userId !== undefined) result.push(["user_id", { type: "longstr", value: properties.userId }]);
  if (properties.appId !== undefined) result.push(["app_id", { type: "longstr", value: properties.appId }]);
  if (properties.clusterId !== undefined) result.push(["cluster_id", { type: "longstr", value: properties.clusterId }]);
  return result;
}

function compareModulusHashDestinations(
  left: ModulusHashDestination,
  right: ModulusHashDestination,
): number {
  if (left.kind !== right.kind) {
    return left.kind === "exchange" ? -1 : 1;
  }
  return Buffer.compare(Buffer.from(left.name, "utf8"), Buffer.from(right.name, "utf8"));
}

function hasDeadLetterCycle(
  message: BrokerMessage,
  queueName: string,
  reason: "rejected" | "expired" | "maxlen" | "delivery_limit",
): boolean {
  if (reason === "rejected") {
    return false;
  }
  const xDeath = findTableValue(message.properties.headers ?? [], "x-death");
  if (xDeath?.type !== "array") {
    return false;
  }
  for (const value of xDeath.value) {
    if (value.type !== "table") {
      continue;
    }
    if (findTableString(value.value, "reason") === "rejected") {
      return false;
    }
    if (findTableString(value.value, "queue") === queueName) {
      return true;
    }
  }
  return false;
}

function readLongStringArray(table: AmqpFieldTable, name: string): string[] {
  const value = findTableValue(table, name);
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

function findTableValue(table: AmqpFieldTable, name: string): AmqpFieldValue | undefined {
  return table.find(([key]) => key === name)?.[1];
}

function readStreamPartitionOrder(table: AmqpFieldTable): bigint | undefined {
  const value = findTableValue(table, "x-stream-partition-order");
  if (value === undefined) return undefined;
  if (value.type === "long") return value.value;
  if (
    value.type === "byte"
    || value.type === "unsignedByte"
    || value.type === "short"
    || value.type === "unsignedShort"
    || value.type === "signedInt"
    || value.type === "unsignedInt"
  ) {
    return BigInt(value.value);
  }
  if (value.type === "longstr") {
    const text = typeof value.value === "string" ? value.value : Buffer.from(value.value).toString("utf8");
    return /^-?\d+$/.test(text) ? BigInt(text) : undefined;
  }
  return undefined;
}

function incrementBrokerMessageHeader(message: BrokerMessage, name: string): BrokerMessage {
  const count = brokerMessageHeaderCount(message, name);
  if (count >= 0x7fff_ffff_ffff_ffffn) {
    throw new BrokerOperationError("Message count exceeded the AMQP long range", 541);
  }
  const headers = (message.properties.headers ?? []).filter(([key]) => key !== name);
  let amqp10Message = message.amqp10Message;
  if (amqp10Message !== undefined) {
    try {
      amqp10Message = setAmqp10MessageAnnotations(amqp10Message, [[
        { type: "symbol", value: name },
        { type: "long", value: count + 1n },
      ]]);
    } catch {}
  }
  return {
    ...message,
    ...(amqp10Message === undefined ? {} : { amqp10Message }),
    properties: {
      ...message.properties,
      headers: [...headers, [name, { type: "long", value: count + 1n }]],
    },
  };
}

function brokerMessageHeaderCount(message: BrokerMessage, name: string): bigint {
  const value = findTableValue(message.properties.headers ?? [], name);
  if (value?.type === "long") {
    return value.value > 0n ? value.value : 0n;
  }
  if (
    value?.type === "byte"
    || value?.type === "unsignedByte"
    || value?.type === "short"
    || value?.type === "unsignedShort"
    || value?.type === "signedInt"
    || value?.type === "unsignedInt"
  ) {
    return Number.isSafeInteger(value.value) && value.value > 0 ? BigInt(value.value) : 0n;
  }
  return 0n;
}

function makeQuorumReturnedMessage(
  message: BrokerMessage,
  deliveryFailed: boolean,
  deliveryLimit: bigint,
  delayedRetry: QuorumDelayedRetryOptions | undefined,
  nowMs: bigint,
): BrokerMessage | undefined {
  const counted = deliveryFailed
    ? incrementBrokerMessageHeader(message, "x-delivery-count")
    : message;
  if (
    deliveryFailed
    && deliveryLimit !== -1n
    && brokerMessageHeaderCount(counted, "x-delivery-count") > deliveryLimit
  ) {
    return undefined;
  }
  const deliveryCount = brokerMessageHeaderCount(counted, "x-delivery-count");
  const existingDeliveryAt = counted.quorumReadyAt;
  const explicitDeliveryAt = existingDeliveryAt !== undefined && existingDeliveryAt > nowMs
    ? existingDeliveryAt
    : undefined;
  const retryReadyAt = explicitDeliveryAt
    ?? delayedRetryReadyAt(delayedRetry, deliveryFailed, deliveryCount, nowMs);
  const returned: BrokerMessage = {
    ...counted,
    redelivered: true,
    deliveryAttempted: false,
    quorumReturned: true,
    ...(retryReadyAt === undefined ? {} : { quorumReadyAt: retryReadyAt }),
    ...(explicitDeliveryAt === undefined || counted.quorumDeferralToken === undefined
      ? {}
      : { quorumDeferralToken: counted.quorumDeferralToken }),
  };
  if (retryReadyAt === undefined) delete returned.quorumReadyAt;
  if (explicitDeliveryAt === undefined || counted.quorumDeferralToken === undefined) {
    delete returned.quorumDeferralToken;
  }
  return returned;
}

function delayedRetryReadyAt(
  delayedRetry: QuorumDelayedRetryOptions | undefined,
  deliveryFailed: boolean,
  deliveryCount: bigint,
  nowMs: bigint,
): bigint | undefined {
  const delayApplies = delayedRetry !== undefined
    && (delayedRetry.type === "all"
      || (delayedRetry.type === "failed" && deliveryFailed)
      || (delayedRetry.type === "returned" && !deliveryFailed));
  if (!delayApplies || delayedRetry === undefined) {
    return undefined;
  }
  const delay = delayedRetry.minMs * (deliveryCount > 1n ? deliveryCount : 1n);
  return nowMs + (delay < delayedRetry.maxMs ? delay : delayedRetry.maxMs);
}

function readQueueMessageTtl(table: AmqpFieldTable): bigint | undefined {
  return readNonNegativeInteger(table, "x-message-ttl");
}

function readQuorumDeliveryTime(message: BrokerMessage): bigint | undefined {
  const value = findTableValue(message.properties.headers ?? [], "x-opt-delivery-time");
  return value?.type === "long" ? value.value : undefined;
}

function readQueueConsumerTimeout(table: AmqpFieldTable): bigint | undefined {
  return readNonNegativeInteger(table, "x-consumer-timeout");
}

function readQuorumDelayedRetry(table: AmqpFieldTable): QuorumDelayedRetryOptions | undefined {
  const typeValue = findTableValue(table, "x-delayed-retry-type");
  const retryType = typeValue?.type === "longstr"
    ? typeof typeValue.value === "string"
      ? typeValue.value
      : Buffer.from(typeValue.value).toString("utf8")
    : undefined;
  if (retryType !== "all" && retryType !== "failed" && retryType !== "returned") {
    return undefined;
  }
  const minMs = readQuorumDelayedRetryInteger(table, "x-delayed-retry-min");
  if (minMs === undefined || minMs <= 0n) {
    return undefined;
  }
  const maxMs = readQuorumDelayedRetryInteger(table, "x-delayed-retry-max");
  return {
    type: retryType,
    minMs,
    maxMs: maxMs !== undefined && maxMs > 0n ? maxMs : minMs,
  };
}

function readQuorumDelayedRetryInteger(table: AmqpFieldTable, name: string): bigint | undefined {
  const value = findTableValue(table, name);
  if (value === undefined) {
    return undefined;
  }
  if (value.type === "long") {
    return value.value;
  }
  switch (value.type) {
    case "byte":
    case "unsignedByte":
    case "short":
    case "unsignedShort":
    case "signedInt":
    case "unsignedInt":
      return Number.isSafeInteger(value.value) ? BigInt(value.value) : undefined;
    default:
      return undefined;
  }
}

function readQueueMaxPriority(table: AmqpFieldTable): number | undefined {
  const value = readNonNegativeInteger(table, "x-max-priority");
  if (value === undefined) {
    return undefined;
  }
  if (value > 255n) {
    throw new BrokerOperationError("x-max-priority must be an integer from 0 to 255", 406);
  }
  return Number(value);
}

function validateClassicQueueVersion(table: AmqpFieldTable): void {
  const version = readNonNegativeInteger(table, "x-queue-version");
  if (version !== undefined && version !== 2n) {
    throw new BrokerOperationError("x-queue-version must be 2", 406);
  }
}

function readQueueLeaderLocator(
  table: AmqpFieldTable,
  defaultLocator: "client-local" | "balanced" = "client-local",
): "client-local" | "balanced" {
  const value = findTableValue(table, "x-queue-leader-locator");
  if (value === undefined) {
    return defaultLocator;
  }
  if (value.type !== "longstr") {
    throw new BrokerOperationError("x-queue-leader-locator must be an AMQP long string", 406);
  }
  const locator = typeof value.value === "string" ? value.value : Buffer.from(value.value).toString("utf8");
  if (locator === "client-local") {
    return "client-local";
  }
  if (["balanced", "random", "least-leaders", "min-masters"].includes(locator)) {
    return "balanced";
  }
  throw new BrokerOperationError("x-queue-leader-locator is not supported", 406);
}

function readQuorumMemberPlacementTag(table: AmqpFieldTable, defaultTag?: string): string | undefined {
  const value = findTableValue(table, "x-member-placement-tag");
  if (value === undefined) {
    return defaultTag;
  }
  if (value.type !== "longstr") {
    throw new BrokerOperationError("x-member-placement-tag must be an AMQP long string", 406);
  }
  const tag = typeof value.value === "string" ? value.value : Buffer.from(value.value).toString("utf8");
  if (tag.length === 0) {
    throw new BrokerOperationError("x-member-placement-tag must not be empty", 406);
  }
  return tag;
}

function validateQueueLeaderLocator(table: AmqpFieldTable): void {
  readQueueLeaderLocator(table);
}

function validateQuorumMemberPlacementTag(table: AmqpFieldTable): void {
  readQuorumMemberPlacementTag(table);
}

function readQueueExpiration(table: AmqpFieldTable): bigint | undefined {
  const expiration = readNonNegativeInteger(table, "x-expires");
  if (expiration === 0n) {
    throw new BrokerOperationError("x-expires must be a positive integer", 406);
  }
  return expiration;
}

function nextQueueExpiration(options: QueueOptions, consumerCount: number): bigint | undefined {
  const expiration = readQueueExpiration(options.arguments);
  return expiration === undefined || consumerCount > 0
    ? undefined
    : BigInt(Date.now()) + expiration;
}

function withQueueMessageTtl(
  message: BrokerMessage,
  enqueuedAt: bigint,
  queueTtl: bigint | undefined,
  messageTtl?: bigint,
): BrokerMessage {
  const messageExpiresAt = messageTtl === undefined
    ? message.messageExpiresAt ?? message.expiresAt
    : enqueuedAt + messageTtl;
  const queueTtlExpiresAt = queueTtl === undefined ? undefined : enqueuedAt + queueTtl;
  const expiresAt = minimumTtl(messageExpiresAt, queueTtlExpiresAt);
  const queuedMessage: BrokerMessage = { ...message, enqueuedAt };
  if (messageExpiresAt === undefined) delete queuedMessage.messageExpiresAt;
  else queuedMessage.messageExpiresAt = messageExpiresAt;
  if (queueTtlExpiresAt === undefined) delete queuedMessage.queueTtlExpiresAt;
  else queuedMessage.queueTtlExpiresAt = queueTtlExpiresAt;
  if (expiresAt === undefined) delete queuedMessage.expiresAt;
  else queuedMessage.expiresAt = expiresAt;
  return queuedMessage;
}

function minimumTtl(left: bigint | undefined, right: bigint | undefined): bigint | undefined {
  if (left === undefined) {
    return right;
  }
  if (right === undefined || left <= right) {
    return left;
  }
  return right;
}

function readNonNegativeInteger(table: AmqpFieldTable, name: string): bigint | undefined {
  const value = findTableValue(table, name);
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
      if (!Number.isSafeInteger(value.value)) {
        throw new BrokerOperationError(name + " must be a non-negative integer", 406);
      }
      integer = BigInt(value.value);
      break;
    default:
      throw new BrokerOperationError(name + " must use an integer AMQP field type", 406);
  }
  if (integer < 0n) {
    throw new BrokerOperationError(name + " must be a non-negative integer", 406);
  }
  return integer;
}

function parseMessageExpiration(expiration: string | undefined): bigint | undefined {
  if (expiration === undefined) {
    return undefined;
  }
  if (!/^[0-9]+$/.test(expiration)) {
    throw new BrokerOperationError("Message expiration must be a non-negative integer string", 406);
  }
  return BigInt(expiration);
}

function readQueueOverflow(table: AmqpFieldTable): QueueOverflow {
  const value = findTableValue(table, "x-overflow");
  if (value === undefined) {
    return "drop-head";
  }
  if (value.type !== "longstr") {
    throw new BrokerOperationError("x-overflow must be an AMQP long string", 406);
  }
  const overflow = typeof value.value === "string"
    ? value.value
    : Buffer.from(value.value).toString("utf8");
  if (overflow !== "drop-head" && overflow !== "reject-publish" && overflow !== "reject-publish-dlx") {
    throw new BrokerOperationError("x-overflow must be drop-head, reject-publish, or reject-publish-dlx", 406);
  }
  return overflow;
}

const RABBITMQ_442_QUEUE_ARGUMENTS_BY_TYPE: Readonly<Record<QueueRuntimeOptions["queueType"], ReadonlySet<string>>> = {
  classic: new Set([
    "x-expires",
    "x-message-ttl",
    "x-dead-letter-exchange",
    "x-dead-letter-routing-key",
    "x-max-length",
    "x-max-length-bytes",
    "x-max-priority",
    "x-overflow",
    "x-queue-mode",
    "x-queue-version",
    "x-single-active-consumer",
    "x-queue-type",
    "x-queue-master-locator",
    "x-queue-leader-locator",
  ]),
  quorum: new Set([
    "x-dead-letter-exchange",
    "x-dead-letter-routing-key",
    "x-dead-letter-strategy",
    "x-expires",
    "x-max-length",
    "x-max-length-bytes",
    "x-max-in-memory-length",
    "x-max-in-memory-bytes",
    "x-overflow",
    "x-single-active-consumer",
    "x-queue-type",
    "x-quorum-initial-group-size",
    "x-member-placement-tag",
    "x-delivery-limit",
    "x-message-ttl",
    "x-queue-leader-locator",
    "x-consumer-disconnected-timeout",
    "x-consumer-timeout",
    "x-delayed-retry-type",
    "x-delayed-retry-min",
    "x-delayed-retry-max",
  ]),
  stream: new Set([
    "x-max-length-bytes",
    "x-queue-type",
    "x-max-age",
    "x-stream-max-segment-size-bytes",
    "x-stream-filter-size-bytes",
    "x-stream-initial-offset",
    "x-initial-cluster-size",
    "x-queue-leader-locator",
  ]),
};

const RABBITMQ_442_QUEUE_ARGUMENT_NAMES = new Set(
  Object.values(RABBITMQ_442_QUEUE_ARGUMENTS_BY_TYPE).flatMap((argumentsForType) => [...argumentsForType]),
);

function validateQueueArgumentSupport(table: AmqpFieldTable, queueType: QueueRuntimeOptions["queueType"]): void {
  const supportedArguments = RABBITMQ_442_QUEUE_ARGUMENTS_BY_TYPE[queueType];
  for (const [name] of table) {
    if (RABBITMQ_442_QUEUE_ARGUMENT_NAMES.has(name) && !supportedArguments.has(name)) {
      throw new BrokerOperationError(name + " is not supported for " + queueType + " queues", 406);
    }
  }
}

function addDefaultQueueTypeArgument(
  table: AmqpFieldTable,
  options: QueueOptions,
  defaultQueueType: QueueRuntimeOptions["queueType"],
): AmqpFieldTable {
  const value = findTableValue(table, "x-queue-type");
  if (value !== undefined) {
    if (value.type !== "longstr") {
      return table;
    }
    const requestedType = typeof value.value === "string"
      ? value.value
      : Buffer.from(value.value).toString("utf8");
    if (requestedType !== "" && requestedType !== "undefined") {
      return table;
    }
  }

  const isCompatible = defaultQueueType === "classic"
    || (options.durable && !options.exclusive && !options.autoDelete);
  const queueType = isCompatible ? defaultQueueType : "classic";
  const queueTypeEntry = ["x-queue-type", { type: "longstr", value: queueType }] as const;
  if (value === undefined) {
    return [...table, queueTypeEntry];
  }
  const index = table.findIndex(([name]) => name === "x-queue-type");
  return [...table.slice(0, index), queueTypeEntry, ...table.slice(index + 1)];
}

function validateQueueArguments(table: AmqpFieldTable): QueueRuntimeOptions {
  const queueTypeValue = findTableValue(table, "x-queue-type");
  if (queueTypeValue !== undefined && queueTypeValue.type !== "longstr") {
    throw new BrokerOperationError("x-queue-type must be an AMQP long string", 406);
  }
  const queueType = findTableString(table, "x-queue-type") ?? "classic";
  if (queueType !== "classic" && queueType !== "quorum" && queueType !== "stream") {
    throw new BrokerOperationError("x-queue-type must be classic, quorum, or stream", 406);
  }
  validateQueueArgumentSupport(table, queueType);
  validateQueueLeaderLocator(table);
  if (queueType === "classic") {
    validateClassicQueueVersion(table);
  }
  if (queueType === "stream" && findTableValue(table, "x-single-active-consumer") !== undefined) {
    throw new BrokerOperationError("x-single-active-consumer is not supported for stream queues", 406);
  }
  if (queueType !== "stream") {
    readQueueMessageTtl(table);
  }
  readQueueExpiration(table);
  if (queueType === "quorum") {
    readQueueConsumerTimeout(table);
    readNonNegativeInteger(table, "x-consumer-disconnected-timeout");
    validateQuorumMemberPlacementTag(table);
  }
  const delayedRetry = queueType === "quorum" ? readQuorumDelayedRetry(table) : undefined;
  const maxPriority = queueType === "quorum"
    ? 31
    : queueType === "stream"
      ? undefined
      : readQueueMaxPriority(table);
  const maxLength = queueType === "stream" ? undefined : readNonNegativeInteger(table, "x-max-length");
  const maxLengthBytes = queueType === "stream" ? undefined : readNonNegativeInteger(table, "x-max-length-bytes");
  const deliveryLimit = queueType === "quorum" ? readQuorumDeliveryLimit(table) : -1n;
  const overflow = readQueueOverflow(table);
  const requestedDeadLetterStrategy = readQueueDeadLetterStrategy(table);
  const deadLetterStrategy = queueType === "quorum"
    && requestedDeadLetterStrategy === "at-least-once"
    && overflow === "reject-publish"
    && findTableValue(table, "x-dead-letter-exchange") !== undefined
    ? "at-least-once"
    : "at-most-once";
  const singleActiveConsumer = readQueueSingleActiveConsumer(table);
  const initialGroupSize = readNonNegativeInteger(table, "x-quorum-initial-group-size");
  if (queueType === "quorum" && initialGroupSize !== undefined && initialGroupSize < 1n) {
    throw new BrokerOperationError("x-quorum-initial-group-size must be a positive integer", 406);
  }
  for (const name of ["x-dead-letter-exchange", "x-dead-letter-routing-key"]) {
    const value = findTableValue(table, name);
    if (value !== undefined && value.type !== "longstr") {
      throw new BrokerOperationError(name + " must be an AMQP long string", 406);
    }
  }
  if (
    findTableValue(table, "x-dead-letter-routing-key") !== undefined
    && findTableValue(table, "x-dead-letter-exchange") === undefined
  ) {
    throw new BrokerOperationError("x-dead-letter-routing-key requires x-dead-letter-exchange", 406);
  }
  const stream = queueType === "stream"
    ? readStreamQueueOptions(table)
    : undefined;
  return {
    queueType,
    maxPriority,
    maxLength,
    maxLengthBytes,
    deliveryLimit,
    delayedRetry,
    overflow,
    deadLetterStrategy,
    singleActiveConsumer,
    stream,
  };
}

function restoreStoredQueueRuntimeOptions(options: QueueOptions, stored: StoredQueue): QueueRuntimeOptions {
  const runtime = validateQueueArguments(options.arguments);
  if (runtime.stream === undefined || stored.streamMaxSegmentSizeBytes === undefined) {
    return runtime;
  }
  return {
    ...runtime,
    stream: {
      ...runtime.stream,
      maxSegmentSizeBytes: BigInt(stored.streamMaxSegmentSizeBytes),
    },
  };
}

function readStreamQueueOptions(table: AmqpFieldTable): RabbitMqStreamQueueOptions {
  const maxLengthBytes = readNonNegativeInteger(table, "x-max-length-bytes");
  const maxAgeMs = readQueueMaxAge(table, "x-max-age");
  const requestedSegmentSize = readNonNegativeInteger(table, "x-stream-max-segment-size-bytes");
  const filterSizeBytes = readNonNegativeInteger(table, "x-stream-filter-size-bytes");
  const maxSegmentSizeBytes = requestedSegmentSize ?? 500_000_000n;
  if (maxSegmentSizeBytes < 4_096n || maxSegmentSizeBytes > 3_000_000_000n) {
    throw new BrokerOperationError(
      "x-stream-max-segment-size-bytes must be between 4,096 and 3,000,000,000",
      406,
    );
  }
  if (filterSizeBytes !== undefined && (filterSizeBytes < 16n || filterSizeBytes > 255n)) {
    throw new BrokerOperationError("x-stream-filter-size-bytes must be between 16 and 255", 406);
  }
  const initialOffset = readNonNegativeInteger(table, "x-stream-initial-offset") ?? 0n;
  if (initialOffset > (1n << 62n) - 1n) {
    throw new BrokerOperationError("x-stream-initial-offset exceeds the supported maximum", 406);
  }
  const initialClusterSize = readNonNegativeInteger(table, "x-initial-cluster-size");
  if (initialClusterSize !== undefined && initialClusterSize < 1n) {
    throw new BrokerOperationError("x-initial-cluster-size must be a positive integer", 406);
  }
  return {
    initialOffset,
    maxLengthBytes,
    maxAgeMs,
    maxSegmentSizeBytes,
    ...(initialClusterSize === undefined ? {} : { initialClusterSize }),
  };
}

function readQueueMaxAge(table: AmqpFieldTable, name = "x-max-age"): bigint | undefined {
  const value = findTableValue(table, name);
  if (value === undefined) {
    return undefined;
  }
  if (value.type !== "longstr") {
    throw new BrokerOperationError(name + " must be an AMQP long string", 406);
  }
  const text = typeof value.value === "string" ? value.value : Buffer.from(value.value).toString("utf8");
  return parseQueueMaxAgeText(text, name);
}

function parseQueueMaxAgeText(text: string, name: string): bigint {
  const units: Readonly<Record<string, bigint>> = {
    Y: 31_536_000_000n,
    M: 2_592_000_000n,
    D: 86_400_000n,
    h: 3_600_000n,
    m: 60_000n,
    s: 1_000n,
  };
  const match = /^([0-9]+)([YMDhms])$/.exec(text);
  if (match === null || BigInt(match[1]!) === 0n) {
    throw new BrokerOperationError(name + " must be a positive time value using Y, M, D, h, m, or s", 406);
  }
  return BigInt(match[1]!) * units[match[2]!]!;
}

export function parseRabbitMqStreamOffsetSpec(
  value: AmqpFieldValue | undefined,
  nowMs = BigInt(Date.now()),
): RabbitMqStreamOffsetSpec {
  if (value === undefined) {
    return { type: "next" };
  }
  if (value.type === "timestamp") {
    return { type: "timestamp", value: value.value * 1_000n };
  }
  if (value.type === "longstr") {
    const text = typeof value.value === "string" ? value.value : Buffer.from(value.value).toString("utf8");
    if (text === "first" || text === "last" || text === "next") {
      return { type: text };
    }
    const ageMs = parseQueueMaxAgeText(text, "x-stream-offset");
    return { type: "timestamp", value: ageMs > nowMs ? 0n : nowMs - ageMs };
  }
  let offset: bigint | undefined;
  switch (value.type) {
    case "long":
      offset = value.value;
      break;
    case "signedInt":
    case "unsignedInt":
    case "short":
    case "unsignedShort":
    case "byte":
    case "unsignedByte":
      offset = BigInt(value.value);
      break;
    default:
      break;
  }
  if (offset !== undefined) {
    if (offset < 0n) {
      throw new BrokerOperationError("x-stream-offset must be a non-negative integer", 406);
    }
    return { type: "offset", value: offset };
  }
  throw new BrokerOperationError("x-stream-offset must be first, last, next, a non-negative integer, timestamp, or age interval", 406);
}

export function parseRabbitMqStreamFilterSpec(table: AmqpFieldTable): {
  readonly filterValues?: readonly string[];
  readonly matchUnfiltered?: boolean;
} {
  const value = findTableValue(table, "x-stream-filter");
  let filterValues: string[] | undefined;
  if (value?.type === "longstr") {
    filterValues = [typeof value.value === "string" ? value.value : Buffer.from(value.value).toString("utf8")];
  } else if (value?.type === "array") {
    filterValues = value.value.flatMap((item) => {
      if (item.type !== "longstr") {
        return [];
      }
      return [typeof item.value === "string" ? item.value : Buffer.from(item.value).toString("utf8")];
    });
  }
  if (filterValues === undefined) {
    return {};
  }
  const matchUnfilteredValue = findTableValue(table, "x-stream-match-unfiltered");
  return {
    filterValues,
    matchUnfiltered: matchUnfilteredValue?.type === "bool" ? matchUnfilteredValue.value : false,
  };
}

function streamMessageMatchesConsumer(message: StoredMessage, consumer: BrokerConsumer): boolean {
  const filterValues = consumer.streamFilterValues;
  if (filterValues !== undefined) {
    const headers = decodeContentHeader(Buffer.from(message.contentHeader, "base64")).properties.headers ?? [];
    const filterValue = findTableString(headers, "x-stream-filter-value");
    const matchesStreamValue = filterValue === undefined
      ? consumer.streamMatchUnfiltered === true
      : filterValues.includes(filterValue);
    if (!matchesStreamValue) return false;
  }
  if (consumer.streamAmqp10SqlFilter !== undefined) {
    return matchesRabbitMqAmqp10SqlFilter(message, consumer.streamAmqp10SqlFilter);
  }
  const propertyMatch = matchesRabbitMqAmqp10PropertyFilters(
    message,
    consumer.streamAmqp10PropertyFilters ?? [],
  );
  return propertyMatch;
}

function readQueueDeadLetterStrategy(table: AmqpFieldTable): "at-most-once" | "at-least-once" {
  const value = findTableValue(table, "x-dead-letter-strategy");
  if (value === undefined) {
    return "at-most-once";
  }
  if (value.type !== "longstr") {
    throw new BrokerOperationError("x-dead-letter-strategy must be an AMQP long string", 406);
  }
  const strategy = typeof value.value === "string" ? value.value : Buffer.from(value.value).toString("utf8");
  if (strategy !== "at-most-once" && strategy !== "at-least-once") {
    throw new BrokerOperationError("x-dead-letter-strategy must be at-most-once or at-least-once", 406);
  }
  return strategy;
}

function pendingDeadLetterBytes(queue: QueueRecord): bigint {
  return queue.pendingDeadLetters.reduce(
    (bytes, pending) => bytes + BigInt(Buffer.from(pending.message.body, "base64").byteLength),
    0n,
  );
}

function delayedQueueMessageBytes(queue: QueueRecord): bigint {
  return queue.delayedMessages.reduce((bytes, message) => bytes + BigInt(message.body.byteLength), 0n);
}

function readQuorumDeliveryLimit(table: AmqpFieldTable): bigint {
  const value = findTableValue(table, "x-delivery-limit");
  if (value === undefined) {
    return 20n;
  }
  let limit: bigint;
  if (value.type === "long") {
    limit = value.value;
  } else if (
    value.type === "byte"
    || value.type === "unsignedByte"
    || value.type === "short"
    || value.type === "unsignedShort"
    || value.type === "signedInt"
    || value.type === "unsignedInt"
  ) {
    if (!Number.isSafeInteger(value.value)) {
      throw new BrokerOperationError("x-delivery-limit must be an integer", 406);
    }
    limit = BigInt(value.value);
  } else {
    throw new BrokerOperationError("x-delivery-limit must use an integer AMQP field type", 406);
  }
  if (limit < -1n) {
    throw new BrokerOperationError("x-delivery-limit must be -1 or a non-negative integer", 406);
  }
  return limit;
}

function readQueueSingleActiveConsumer(table: AmqpFieldTable): boolean {
  const value = findTableValue(table, "x-single-active-consumer");
  if (value === undefined) {
    return false;
  }
  if (value.type !== "bool") {
    throw new BrokerOperationError("x-single-active-consumer must be an AMQP boolean", 406);
  }
  return value.value;
}

function insertQueueMessage(queue: QueueRecord, message: BrokerMessage, atFront = false): void {
  if (queue.queueType === "quorum") {
    insertQuorumMessage(queue.messages, queue.maxPriority, message, atFront);
  } else {
    insertMessageInList(queue.messages, queue.maxPriority, message, atFront);
  }
  queue.readyBytes += BigInt(message.body.byteLength);
}

function insertQuorumMessage(
  messages: BrokerMessage[],
  maxPriority: number | undefined,
  message: BrokerMessage,
  atFront: boolean,
): void {
  const returnedCount = messages.findIndex((candidate) => candidate.quorumReturned !== true);
  const firstReadyIndex = returnedCount === -1 ? messages.length : returnedCount;
  if (message.quorumReturned === true) {
    messages.splice(atFront ? 0 : firstReadyIndex, 0, message);
    return;
  }
  insertMessageInList(messages, maxPriority, message, atFront, 4, firstReadyIndex);
}

function insertMessageInList(
  messages: BrokerMessage[],
  maxPriority: number | undefined,
  message: BrokerMessage,
  atFront = false,
  defaultPriority = 0,
  firstIndex = 0,
): void {
  if (maxPriority === undefined) {
    if (atFront) {
      messages.splice(firstIndex, 0, message);
    } else {
      messages.push(message);
    }
    return;
  }

  const priority = effectiveMessagePriority(message, maxPriority, defaultPriority);
  let lower = firstIndex;
  let upper = messages.length;
  while (lower < upper) {
    const index = Math.floor((lower + upper) / 2);
    const existing = messages[index];
    if (existing === undefined) {
      upper = index;
      continue;
    }
    const existingPriority = effectiveMessagePriority(existing, maxPriority, defaultPriority);
    if (priority > existingPriority || (atFront && priority === existingPriority)) {
      upper = index;
    } else {
      lower = index + 1;
    }
  }
  messages.splice(lower, 0, message);
}

function removeReadyPrefix(queue: QueueRecord, ids: ReadonlySet<string>): void {
  // A consumer can claim or return a message while the journal append is in
  // flight. Match by ID and remove each contiguous run in a single splice.
  let remaining = ids.size;
  for (let i = 0; i < queue.messages.length && remaining > 0;) {
    if (!ids.has(queue.messages[i]!.id)) {
      i += 1;
      continue;
    }
    let end = i + 1;
    while (end < queue.messages.length && ids.has(queue.messages[end]!.id)) end += 1;
    for (const message of queue.messages.splice(i, end - i)) {
      queue.readyBytes -= BigInt(message.body.byteLength);
      remaining -= 1;
    }
  }
  queue.persistentMessages.deleteAll(ids);
}

function takeQueueHead(queue: QueueRecord): BrokerMessage | undefined {
  const message = queue.messages.shift();
  if (message !== undefined) {
    queue.readyBytes -= BigInt(message.body.byteLength);
  }
  return message;
}

function effectiveMessagePriority(message: BrokerMessage, maxPriority: number, defaultPriority = 0): number {
  return Math.min(message.properties.priority ?? defaultPriority, maxPriority);
}

function earliestExpiry(queue: QueueRecord): bigint | undefined {
  let earliest: bigint | undefined;
  for (const messages of [queue.messages, queue.delayedMessages]) {
    for (const { expiresAt } of messages) {
      if (expiresAt !== undefined && (earliest === undefined || expiresAt < earliest)) earliest = expiresAt;
    }
  }
  return earliest;
}

function expiredQueueMessages(queue: QueueRecord, now = BigInt(Date.now())): BrokerMessage[] {
  if (queue.queueType === "quorum") {
    if (queue.quorumNextExpiry === undefined || queue.quorumNextExpiry > now) return [];
    queue.quorumNextExpiry = earliestExpiry(queue);
  }
  const candidates = queue.queueType === "quorum"
    ? [...queue.messages, ...queue.delayedMessages]
    : queue.messages.slice(0, 1);
  const consumerCanReceive = queue.consumers.some((consumer) => consumer.canReceive());
  return candidates.filter((message) => (
    message.expiresAt !== undefined
    && message.expiresAt <= now
    && !(message.immediateDeliveryAllowed === true && consumerCanReceive)
  ));
}

function sameTable(left: AmqpFieldTable, right: AmqpFieldTable): boolean {
  if (left.length !== right.length) return false;
  if (left.length === 0 || left === right) return true;
  const byName = ([a]: AmqpFieldEntry, [b]: AmqpFieldEntry) => a < b ? -1 : a > b ? 1 : 0;
  return JSON.stringify(normalizeTable([...left].sort(byName)))
    === JSON.stringify(normalizeTable([...right].sort(byName)));
}

function cloneFieldTable(table: AmqpFieldTable): AmqpFieldTable {
  return decodeStoredFieldTable(encodeStoredFieldTable(table));
}

function normalizeTable(table: AmqpFieldTable): unknown {
  return table.map(([key, value]) => {
    if (value.type === "table") {
      return [key, value.type, normalizeTable(value.value)];
    }
    if (value.type === "array") {
      return [key, value.type, value.value.map(normalizeValue)];
    }
    return [key, normalizeValue(value)];
  });
}

function normalizeValue(value: { readonly type: string; readonly value?: unknown }): unknown {
  if (value.type === "longstr" || value.type === "binary") {
    const bytes = value.value;
    return [
      value.type,
      bytes instanceof Uint8Array
        ? Buffer.from(bytes).toString("hex")
        : typeof bytes === "string"
          ? Buffer.from(bytes, "utf8").toString("hex")
          : bytes,
    ];
  }
  if ("scale" in value) {
    return [value.type, value.scale, value.value];
  }
  if (value.type === "table" && Array.isArray(value.value)) {
    return [value.type, normalizeTable(value.value as AmqpFieldTable)];
  }
  if (value.type === "array" && Array.isArray(value.value)) {
    return [
      value.type,
      value.value.map((item) => normalizeValue(item as { readonly type: string; readonly value?: unknown })),
    ];
  }
  if (typeof value.value === "bigint") {
    return [value.type, value.value.toString()];
  }
  return [value.type, value.value];
}

function findTableString(table: AmqpFieldTable, name: string): string | undefined {
  const value = findTableValue(table, name);
  if (value === undefined || value.type !== "longstr") {
    return undefined;
  }
  return typeof value.value === "string"
    ? value.value
    : Buffer.from(value.value).toString("utf8");
}

function readQuorumQueueClaim(value: unknown): {
  readonly deliveryId: string;
  readonly messageId: string;
  readonly message: StoredMessage;
  readonly redelivered: boolean;
  readonly deferred: boolean;
} | undefined {
  if (value === null) {
    return undefined;
  }
  if (!isRecord(value) || typeof value.deliveryId !== "string" || !isRecord(value.message)) {
    throw new BrokerOperationError("Quorum queue claim result is invalid", 541);
  }
  if (typeof value.message.id !== "string" || typeof value.message.redelivered !== "boolean") {
    throw new BrokerOperationError("Quorum queue claim message is invalid", 541);
  }
  const message = readStoredMessageResult(value.message);
  return {
    deliveryId: value.deliveryId,
    messageId: message.id,
    message,
    redelivered: value.message.redelivered,
    deferred: value.deferred === true,
  };
}

function readQuorumQueueDeleteResult(value: unknown): {
  readonly ok: boolean;
  readonly message: string;
  readonly messageCount: number;
} {
  if (!isRecord(value) || typeof value.ok !== "boolean"
    || typeof value.messageCount !== "number"
    || !Number.isSafeInteger(value.messageCount) || value.messageCount < 0) {
    throw new BrokerOperationError("Quorum queue deletion result is invalid", 541);
  }
  return {
    ok: value.ok,
    message: typeof value.message === "string" ? value.message : "Queue contains messages",
    messageCount: value.messageCount,
  };
}

function throwQuorumCommandFailure(value: unknown): void {
  if (isRecord(value) && value.ok === false) {
    throw new BrokerOperationError(
      typeof value.message === "string" ? value.message : "Quorum queue operation failed",
      typeof value.replyCode === "number" ? value.replyCode : 404,
    );
  }
}

function throwStreamCommandFailure(value: unknown): void {
  if (isRecord(value) && value.ok === false) {
    throw new BrokerOperationError(
      typeof value.message === "string" ? value.message : "Stream queue operation failed",
      typeof value.replyCode === "number" ? value.replyCode : 406,
    );
  }
  if (!isRecord(value) || value.ok !== true) {
    throw new BrokerOperationError("Stream queue operation result is invalid", 541);
  }
}

function readQuorumQueueSettlement(value: unknown): {
  readonly returnedMessages: readonly { readonly deliveryId: string; readonly message: StoredMessage }[];
  readonly discardedMessages: readonly { readonly deliveryId: string; readonly message: StoredMessage }[];
} {
  if (!isRecord(value)) {
    throw new BrokerOperationError("Quorum queue settlement result is invalid", 541);
  }
  const readMessages = (field: "returnedMessages" | "discardedMessages") => {
    const messages = value[field];
    if (!Array.isArray(messages)) {
      throw new BrokerOperationError("Quorum queue settlement messages are invalid", 541);
    }
    return messages.map((item) => {
      if (!isRecord(item) || typeof item.deliveryId !== "string" || !isRecord(item.message)) {
        throw new BrokerOperationError("Quorum queue settlement message is invalid", 541);
      }
      return { deliveryId: item.deliveryId, message: readStoredMessageResult(item.message) };
    });
  };
  return {
    returnedMessages: readMessages("returnedMessages"),
    discardedMessages: readMessages("discardedMessages"),
  };
}

function readStoredMessageResult(value: Record<string, unknown>): StoredMessage {
  if (
    typeof value.id !== "string"
    || typeof value.exchange !== "string"
    || typeof value.routingKey !== "string"
    || typeof value.body !== "string"
    || typeof value.contentHeader !== "string"
    || typeof value.redelivered !== "boolean"
    || typeof value.deliveryAttempted !== "boolean"
    || (value.enqueuedAt !== undefined && (typeof value.enqueuedAt !== "string" || !/^\d+$/.test(value.enqueuedAt)))
    || (value.messageExpiresAt !== undefined
      && (typeof value.messageExpiresAt !== "string" || !/^\d+$/.test(value.messageExpiresAt)))
    || (value.queueTtlExpiresAt !== undefined
      && (typeof value.queueTtlExpiresAt !== "string" || !/^\d+$/.test(value.queueTtlExpiresAt)))
    || (value.quorumReturned !== undefined && typeof value.quorumReturned !== "boolean")
    || (value.expiresAt !== undefined && (typeof value.expiresAt !== "string" || !/^\d+$/.test(value.expiresAt)))
    || (value.quorumReadyAt !== undefined
      && (typeof value.quorumReadyAt !== "string" || !/^\d+$/.test(value.quorumReadyAt)))
    || (value.quorumDeferralToken !== undefined && typeof value.quorumDeferralToken !== "string")
    || (value.quorumDeferralToken !== undefined && value.quorumReadyAt === undefined)
    || (value.streamOffset !== undefined
      && (typeof value.streamOffset !== "string" || !/^\d+$/.test(value.streamOffset)))
    || (value.streamTimestampMs !== undefined
      && (typeof value.streamTimestampMs !== "string" || !/^\d+$/.test(value.streamTimestampMs)))
  ) {
    throw new BrokerOperationError("Quorum queue message result is invalid", 541);
  }
  const message = value as unknown as StoredMessage;
  try {
    decodeStoredMessage(message);
  } catch {
    throw new BrokerOperationError("Quorum queue message result cannot be decoded", 541);
  }
  return message;
}

function readQuorumQueueSnapshot(value: unknown): ReturnType<QuorumQueueStateMachine["snapshot"]> {
  if (
    !isRecord(value)
    || !Array.isArray(value.readyMessages)
    || (value.delayedMessages !== undefined && !Array.isArray(value.delayedMessages))
    || !Array.isArray(value.messages)
    || (value.pendingDeadLetters !== undefined && !Array.isArray(value.pendingDeadLetters))
    || typeof value.readyCount !== "number"
    || !Number.isSafeInteger(value.readyCount)
    || typeof value.unacknowledgedCount !== "number"
    || !Number.isSafeInteger(value.unacknowledgedCount)
    || (value.delayedCount !== undefined && typeof value.delayedCount !== "number")
    || (value.activeConsumerId !== undefined
      && value.activeConsumerId !== null
      && typeof value.activeConsumerId !== "string")
    || (value.nextDelayedAt !== undefined
      && (typeof value.nextDelayedAt !== "string" || !/^\d+$/.test(value.nextDelayedAt)))
  ) {
    throw new BrokerOperationError("Cluster quorum snapshot is invalid", 541);
  }
  const readyMessages = value.readyMessages.map((message) => {
    if (!isRecord(message)) {
      throw new BrokerOperationError("Cluster quorum snapshot contains an invalid ready message", 541);
    }
    return readStoredMessageResult(message);
  });
  const delayedMessages = (value.delayedMessages ?? []).map((message) => {
    if (!isRecord(message)) {
      throw new BrokerOperationError("Cluster quorum snapshot contains an invalid delayed message", 541);
    }
    return readStoredMessageResult(message);
  });
  const messages = value.messages.map((message) => {
    if (!isRecord(message)) {
      throw new BrokerOperationError("Cluster quorum snapshot contains an invalid message", 541);
    }
    return readStoredMessageResult(message);
  });
  const pendingDeadLetters = (value.pendingDeadLetters ?? []).map((pending) => {
    if (!isRecord(pending) || typeof pending.sourceMessageId !== "string" || !isRecord(pending.message)) {
      throw new BrokerOperationError("Cluster quorum snapshot contains an invalid pending dead letter", 541);
    }
    return {
      sourceMessageId: pending.sourceMessageId,
      message: readStoredMessageResult(pending.message),
    };
  });
  if (delayedMessages.some((message) => message.quorumReadyAt === undefined)) {
    throw new BrokerOperationError("Cluster quorum snapshot contains a delayed message without a ready time", 541);
  }
  if (
    value.readyCount !== readyMessages.length + delayedMessages.length
    || (value.delayedCount !== undefined && value.delayedCount !== delayedMessages.length)
    || value.unacknowledgedCount !== messages.length - readyMessages.length - delayedMessages.length - pendingDeadLetters.length
  ) {
    throw new BrokerOperationError("Cluster quorum snapshot counts do not match its messages", 541);
  }
  const nextDelayedAt = value.nextDelayedAt === undefined
    ? delayedMessages.reduce<bigint | undefined>((next, message) => {
      const readyAt = BigInt(message.quorumReadyAt as string);
      return next === undefined || readyAt < next ? readyAt : next;
    }, undefined)
    : BigInt(value.nextDelayedAt);
  return {
    readyMessages,
    delayedMessages,
    messages,
    pendingDeadLetters,
    readyCount: value.readyCount,
    delayedCount: delayedMessages.length,
    unacknowledgedCount: value.unacknowledgedCount,
    ...(value.activeConsumerId === null || typeof value.activeConsumerId === "string"
      ? { activeConsumerId: value.activeConsumerId }
      : {}),
    ...(nextDelayedAt === undefined ? {} : { nextDelayedAt: nextDelayedAt.toString() }),
  };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function readAmqp10SoleConnectionOwner(value: unknown): RabbitMqAmqp10SoleConnectionOwner {
  if (!isRecord(value)
    || typeof value.connectionId !== "string"
    || typeof value.nodeId !== "string"
    || typeof value.username !== "string") {
    throw new BrokerOperationError("Cluster sole-connection owner is invalid", 541);
  }
  return {
    connectionId: value.connectionId,
    nodeId: value.nodeId,
    username: value.username,
  };
}

function sameAmqp10SoleConnectionOwner(
  left: RabbitMqAmqp10SoleConnectionOwner,
  right: RabbitMqAmqp10SoleConnectionOwner,
): boolean {
  return left.connectionId === right.connectionId
    && left.nodeId === right.nodeId
    && left.username === right.username;
}

function readAmqp10SoleConnectionClaimResult(
  value: RabbitMqRaftAppliedValue | undefined,
): Amqp10SoleConnectionClaimResult {
  if (!isRecord(value) || typeof value.claimed !== "boolean") {
    throw new BrokerOperationError("Cluster sole-connection claim result is invalid", 541);
  }
  const owner = value.owner === undefined ? undefined : readAmqp10SoleConnectionOwner(value.owner);
  const previousOwner = value.previousOwner === undefined
    ? undefined
    : readAmqp10SoleConnectionOwner(value.previousOwner);
  return {
    claimed: value.claimed,
    ...(owner === undefined ? {} : { owner }),
    ...(previousOwner === undefined ? {} : { previousOwner }),
  };
}

function isSafeToRetryQuorumMember(error: unknown): boolean {
  if (error instanceof RabbitMqRaftNotLeaderError || error instanceof RabbitMqRaftGroupUnavailableError) {
    return true;
  }
  return error instanceof Error && "code" in error && typeof error.code === "string"
    && ["ECONNREFUSED", "ENETUNREACH", "EHOSTUNREACH"].includes(error.code);
}

function readAlternateExchange(table: AmqpFieldTable): string | undefined {
  const value = findTableValue(table, "alternate-exchange");
  if (value === undefined) {
    return undefined;
  }
  if (value.type !== "longstr") {
    throw new BrokerOperationError("alternate-exchange must be a string", 406);
  }
  return typeof value.value === "string"
    ? value.value
    : Buffer.from(value.value).toString("utf8");
}

function readConsistentHashSource(table: AmqpFieldTable): ConsistentHashSource {
  const hashHeaderValue = findTableValue(table, "hash-header");
  const hashPropertyValue = findTableValue(table, "hash-property");
  if (hashHeaderValue !== undefined && hashPropertyValue !== undefined) {
    throw new BrokerOperationError("hash-header and hash-property are mutually exclusive", 406);
  }
  if (hashHeaderValue !== undefined) {
    if (hashHeaderValue.type !== "longstr") {
      throw new BrokerOperationError("hash-header must be a string", 406);
    }
    return {
      kind: "header",
      name: typeof hashHeaderValue.value === "string"
        ? hashHeaderValue.value
        : Buffer.from(hashHeaderValue.value).toString("utf8"),
    };
  }
  if (hashPropertyValue !== undefined) {
    if (hashPropertyValue.type !== "longstr") {
      throw new BrokerOperationError("hash-property must be a string", 406);
    }
    const name = typeof hashPropertyValue.value === "string"
      ? hashPropertyValue.value
      : Buffer.from(hashPropertyValue.value).toString("utf8");
    if (name !== "correlation_id" && name !== "message_id" && name !== "timestamp") {
      throw new BrokerOperationError("Unsupported hash-property " + name, 406);
    }
    return { kind: "property", name };
  }
  return { kind: "routing-key" };
}

function parseConsistentHashWeight(routingKey: string): number {
  if (!/^[+-]?[0-9]+$/.test(routingKey)) {
    throw new BrokerOperationError("The binding key must be an integer", 406);
  }
  let weight: bigint;
  try {
    weight = BigInt(routingKey);
  } catch {
    throw new BrokerOperationError("The binding key must be an integer", 406);
  }
  if (weight < 1n) {
    throw new BrokerOperationError("The binding key must be greater than 0", 406);
  }
  if (weight > 10_000n) {
    throw new BrokerOperationError("The binding key must not exceed 10000", 406);
  }
  return Number(weight);
}

function consistentHashInput(
  source: ConsistentHashSource,
  message: BrokerMessage,
  routingKeys: readonly string[],
): ErlangHashTerm {
  switch (source.kind) {
    case "routing-key":
      return { kind: "binary", value: Buffer.from(routingKeys[0] ?? message.routingKey, "utf8") };
    case "header": {
      const value = findTableValue(message.properties.headers ?? [], source.name);
      return value === undefined
        ? { kind: "atom", name: "undefined" }
        : fieldValueToErlangTerm(value, true);
    }
    case "property": {
      const value = source.name === "correlation_id"
        ? message.properties.correlationId
        : source.name === "message_id"
          ? message.properties.messageId
          : message.properties.timestamp?.toString();
      return value === undefined
        ? { kind: "atom", name: "undefined" }
        : { kind: "binary", value: Buffer.from(value, "utf8") };
    }
  }
}

function fieldValueToErlangTerm(value: AmqpFieldValue, routingHeader: boolean): ErlangHashTerm {
  switch (value.type) {
    case "longstr":
    case "binary":
      return { kind: "binary", value: typeof value.value === "string" ? Buffer.from(value.value, "utf8") : value.value };
    case "bool":
      return value.value;
    case "byte":
    case "short":
    case "signedInt":
    case "unsignedByte":
    case "unsignedShort":
    case "unsignedInt":
    case "long":
      return value.value;
    case "timestamp":
      return routingHeader ? value.value * 1000n : value.value;
    case "float":
    case "double":
      return { kind: "float", value: value.value };
    case "decimal":
      return { kind: "tuple", value: [value.scale, value.value] };
    case "table":
      return {
        kind: "list",
        value: value.value.map(([name, nested]) => ({
          kind: "tuple",
          value: [
            { kind: "binary", value: Buffer.from(name, "utf8") },
            { kind: "atom", name: fieldValueTypeAtom(nested) },
            fieldValueToErlangTerm(nested, false),
          ],
        })),
      };
    case "array":
      return {
        kind: "list",
        value: value.value.map((nested) => ({
          kind: "tuple",
          value: [
            { kind: "atom", name: fieldValueTypeAtom(nested) },
            fieldValueToErlangTerm(nested, false),
          ],
        })),
      };
    case "void":
      return { kind: "atom", name: "undefined" };
  }
}

function fieldValueTypeAtom(value: AmqpFieldValue): string {
  switch (value.type) {
    case "signedInt":
      return "signedint";
    case "unsignedByte":
      return "unsignedbyte";
    case "unsignedShort":
      return "unsignedshort";
    case "unsignedInt":
      return "unsignedint";
    default:
      return value.type;
  }
}

function streamOffsetKey(username: string, reference: string, stream: string): string {
  return JSON.stringify([username, reference, stream]);
}

function streamPublisherSequenceKey(reference: string, stream: string): string {
  return JSON.stringify([reference, stream]);
}

function hashDestination(
  exchange: ExchangeRecord,
  message: BrokerMessage,
  routingKeys: readonly string[],
): ModulusHashDestination | undefined {
  if (exchange.options.type === "x-modulus-hash") {
    const destinations: ModulusHashDestination[] = [
      ...exchange.exchangeBindings.map((binding) => ({ kind: "exchange" as const, name: binding.destination })),
      ...exchange.queueBindings.map((binding) => ({ kind: "queue" as const, name: binding.queueName })),
    ].sort(compareModulusHashDestinations);
    if (destinations.length === 0) return undefined;
    return destinations[modulusHashForRoutingKeys(routingKeys) % destinations.length];
  }
  const ring = exchange.consistentHashRing;
  if (ring.length === 0) return undefined;
  const source = exchange.consistentHashSource ?? { kind: "routing-key" as const };
  const hash = erlangPhash2(consistentHashInput(source, message, routingKeys));
  return ring[jumpConsistentHash(hash, ring.length)];
}

function matchesBinding(
  exchange: ExchangeRecord,
  binding: ExchangeBinding | QueueBinding,
  message: BrokerMessage,
  routingKeys: readonly string[],
): boolean {
  switch (exchange.options.type) {
    case "fanout":
      return true;
    case "topic":
      return routingKeys.some((key) => matchesTopic(binding.routingKey, key));
    case "headers":
      return matchesHeaders(binding.arguments, message.properties.headers ?? []);
    default:
      return routingKeys.includes(binding.routingKey);
  }
}

function matchesTopic(pattern: string, key: string): boolean {
  const patternParts = pattern === "" ? [] : pattern.split(".");
  const keyParts = key === "" ? [] : key.split(".");
  const memo = new Map<string, boolean>();
  const match = (patternIndex: number, keyIndex: number): boolean => {
    const memoKey = String(patternIndex) + ":" + String(keyIndex);
    const previous = memo.get(memoKey);
    if (previous !== undefined) {
      return previous;
    }
    let result: boolean;
    if (patternIndex === patternParts.length) {
      result = keyIndex === keyParts.length;
    } else if (patternParts[patternIndex] === "#") {
      result = match(patternIndex + 1, keyIndex)
        || (keyIndex < keyParts.length && match(patternIndex, keyIndex + 1));
    } else {
      result = keyIndex < keyParts.length
        && (patternParts[patternIndex] === "*" || patternParts[patternIndex] === keyParts[keyIndex])
        && match(patternIndex + 1, keyIndex + 1);
    }
    memo.set(memoKey, result);
    return result;
  };
  return match(0, 0);
}

function validateHeaderBinding(exchange: ExchangeRecord, binding: AmqpFieldTable): void {
  if (exchange.options.type !== "headers" || findTableValue(binding, "x-match") === undefined) return;
  const mode = findTableString(binding, "x-match");
  if (mode !== "all" && mode !== "any" && mode !== "all-with-x" && mode !== "any-with-x") {
    throw new BrokerOperationError("x-match must be all, any, all-with-x, or any-with-x", 406);
  }
}

// Compare the scalar header values across wire widths while keeping integral
// and floating-point values distinct. Nested values retain their AMQP types.
function headerValue(field: AmqpFieldValue): bigint | number | boolean | string {
  switch (field.type) {
    case "byte": case "unsignedByte": case "short": case "unsignedShort":
    case "signedInt": case "unsignedInt": case "long": case "timestamp":
      return BigInt(field.value);
    case "float": case "double": case "bool":
      return field.value;
    case "longstr": case "binary":
      return Buffer.from(field.value).toString("hex");
    default:
      return JSON.stringify(normalizeValue(field));
  }
}

function matchesHeaders(binding: AmqpFieldTable, messageHeaders: AmqpFieldTable): boolean {
  const mode = findTableString(binding, "x-match") ?? "all";
  const any = mode === "any" || mode === "any-with-x";
  const includeX = mode === "all-with-x" || mode === "any-with-x";
  for (const [name, expected] of binding) {
    if (name === "x-match" || (!includeX && name.startsWith("x-"))) continue;
    const value = findTableValue(messageHeaders, name);
    const matched = value !== undefined && (expected.type === "void" || headerValue(value) === headerValue(expected));
    if (matched === any) return any;
  }
  return !any;
}

/** Replaces the elements of an array. Unlike `splice` with a spread it has no length limit. */
function replaceContents<T>(target: T[], source: readonly T[]): void {
  const values = [...source];
  target.length = values.length;
  for (let index = 0; index < values.length; index += 1) target[index] = values[index]!;
}

/** Messages in the order they were added, with direct access by message ID. */
class MessageIndex implements Iterable<BrokerMessage> {
  private readonly messages = new Map<string, BrokerMessage>();

  get length(): number {
    return this.messages.size;
  }

  has(id: string): boolean {
    return this.messages.has(id);
  }

  get(id: string): BrokerMessage | undefined {
    return this.messages.get(id);
  }

  /** Adds a message at the end, or replaces the message with the same ID in its place. */
  set(message: BrokerMessage): void {
    this.messages.set(message.id, message);
  }

  delete(id: string): void {
    this.messages.delete(id);
  }

  deleteAll(ids: Iterable<string>): void {
    for (const id of ids) this.messages.delete(id);
  }

  clear(): void {
    this.messages.clear();
  }

  replace(messages: Iterable<BrokerMessage>): void {
    this.messages.clear();
    for (const message of messages) this.messages.set(message.id, message);
  }

  [Symbol.iterator](): IterableIterator<BrokerMessage> {
    return this.messages.values();
  }
}
