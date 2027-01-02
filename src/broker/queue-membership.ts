import { createHash } from "node:crypto";
import type { AmqpBasicProperties } from "../protocol/amqp091/content.js";
import type { AmqpFieldTable } from "../protocol/amqp091/field-table.js";
import { QuorumQueueStateMachine, type QuorumDelayedRetryOptions } from "./quorum-queue.js";
import {
  RabbitMqStreamQueueStateMachine,
  type RabbitMqStreamOffsetSpec,
  type RabbitMqStreamQueueOptions,
} from "./stream-queue.js";
import type { RabbitMqRaftMember, RabbitMqRaftNode } from "./raft-cluster.js";
import type { StoredPendingDeadLetter } from "./persistence.js";
import { BrokerOperationError } from '../error-definitions.js';
import type { RabbitMqAmqp10PropertyFilter } from "./amqp10-stream-filter.js";
import type { RabbitMqAmqp10SqlFilter } from "./amqp10-sql-filter.js";

export interface BrokerTraceContext {
  readonly connectionName?: string;
  readonly channelNumber?: number;
  readonly username?: string;
}

// Object spreads preserve this key for modified AMQP 1.0 deliveries. It stays
// off the wire and out of the journal, and does not retain a deleted queue.
export const queueGeneration = Symbol("queueGeneration");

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

export interface PendingSettlements {
  readonly deliveryIds: Map<string, string[]>;
  readonly settled: Promise<void>;
  readonly resolve: (settled: Promise<void>) => void;
}

export interface QuorumQueueCounts {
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

export async function selectClusterQueueLeader(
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

export function selectClusterQueueMembers(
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

export function clusterGroupIdForQueue(queue: QueueRecord | undefined): string | undefined {
  return queue?.quorumGroupId ?? queue?.streamGroupId;
}

/** Messages in the order they were added, with direct access by message ID. */
export class MessageIndex implements Iterable<BrokerMessage> {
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
