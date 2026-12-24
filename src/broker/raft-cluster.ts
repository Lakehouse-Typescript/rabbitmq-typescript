import { createHash, createHmac, randomUUID, timingSafeEqual } from "node:crypto";
import { mkdir, rm } from "node:fs/promises";
import { isIP, type Socket } from "node:net";
import { join, resolve } from "node:path";
import type { DatabaseSync } from "node:sqlite";
import {
  connect as createTlsConnection,
  createServer as createTlsServer,
  type TLSSocket,
  type TlsOptions,
} from "node:tls";
import {
  RaftNode,
  SqliteStorage,
  type ProposalData,
  type ProposalResult,
  type RaftEntry,
  type RaftSnapshot,
  type RaftStatus,
  type RaftTransport,
} from "@distributed-cordis/raft-logic";
import { RabbitMqRaftGroupError } from '../error-definitions.js';
import type { RabbitMqAmqp10SoleConnectionProbe } from "./amqp10-sole-connection.js";
import { RaftFrameReader, RaftPeerConnection, acknowledgeRaftFrames, encodeRaftFrame } from "./raft-peer-connection.js";


const RAFT_PROTOCOL_VERSION = 2;
const DEFAULT_MAX_FRAME_BYTES = 64 * 1024 * 1024;
const SIGNATURE_BYTES = 32;
const MAX_PROPOSALS_PER_WRITE = 1_024;
const MAX_EARLY_CANDIDACIES = 40;
/** How many of the latest request IDs every member remembers to recognize repeated commands. */
const REMEMBERED_REQUESTS = 4_096;
const LEADERSHIP_LOST_MESSAGE = "Raft leadership was lost before the command was applied";
const MAX_PROPOSAL_BYTES_PER_WRITE = 1024 * 1024;
const DEFAULT_ELECTION_TICK = 10;
const DEFAULT_HEARTBEAT_TICK = 1;
const DEFAULT_TICK_INTERVAL_MS = 100;
const DEFAULT_PROPOSAL_TIMEOUT_MS = 5000;
const MAX_ACTIVE_SOCKETS = 256;
const MAX_PENDING_MESSAGES_PER_GROUP = 10_000;
const PROPOSAL_COMMAND_MARKER = Buffer.from("RMQ-RAFT-PROPOSAL\u0001", "utf8");

export type RabbitMqRaftAppliedValue =
  | null
  | boolean
  | number
  | string
  | readonly RabbitMqRaftAppliedValue[]
  | { readonly [key: string]: RabbitMqRaftAppliedValue };

export interface RabbitMqRaftProposalResult extends ProposalResult {
  readonly value?: RabbitMqRaftAppliedValue;
}

export interface RabbitMqRaftMembershipChangeResult {
  readonly index: number;
  readonly memberIds: readonly string[];
}

export interface RabbitMqRaftMember {
  readonly id: string;
  readonly host: string;
  readonly port: number;
  readonly tags?: Readonly<Record<string, string>>;
}

export interface RabbitMqRaftTlsOptions {
  readonly key: NonNullable<TlsOptions["key"]>;
  readonly cert: NonNullable<TlsOptions["cert"]>;
  readonly ca: NonNullable<TlsOptions["ca"]>;
}

export interface RabbitMqRaftNodeOptions {
  readonly nodeId: string;
  readonly members: readonly RabbitMqRaftMember[];
  readonly dataDirectory: string;
  readonly secret: string;
  readonly tls: RabbitMqRaftTlsOptions;
  readonly onError?: (error: Error) => void;
  readonly onSoleConnectionProbe?: (probe: RabbitMqAmqp10SoleConnectionProbe) => boolean;
  readonly onSoleConnectionClose?: (probe: RabbitMqAmqp10SoleConnectionProbe) => boolean | Promise<boolean>;
  readonly onManagementSnapshot?: (query: RabbitMqRaftManagementSnapshotQuery) => unknown | Promise<unknown>;
  readonly onQuorumQueueReplicaPrepare?: (request: {
    readonly virtualHost: string;
    readonly queueName: string;
    readonly groupId: string;
    readonly memberIds: readonly string[];
  }) => boolean | Promise<boolean>;
  readonly onStreamConnectionClose?: (virtualHost: string, connectionName: string) => boolean | Promise<boolean>;
  readonly maxFrameBytes?: number;
}

export type RabbitMqRaftManagementSnapshotQuery = {
  readonly collection: "connections" | "publishers" | "consumers";
  readonly offset: number;
  readonly limit: number;
} | {
  readonly collection: "node-status";
  readonly offset: number;
  readonly limit: number;
  readonly telemetry?: boolean;
} | {
  readonly collection: "raft-group-status";
  readonly groupId: string;
  readonly offset: number;
  readonly limit: number;
} | {
  readonly collection: "quorum-queue-status";
  readonly vhost: string;
  readonly queueName: string;
  readonly groupId: string;
  readonly offset: number;
  readonly limit: number;
} | {
  readonly collection: "vhost-connection-leases";
  readonly vhost: string;
  readonly transitionId: string;
  readonly offset: number;
  readonly limit: number;
} | {
  readonly collection: "user-limit-leases";
  readonly username: string;
  readonly leaseKind: "connection" | "channel";
  readonly transitionId: string;
  readonly offset: number;
  readonly limit: number;
};

export interface RabbitMqRaftGroupOptions {
  readonly groupId: string;
  readonly members?: readonly string[];
  readonly allowJoiningNode?: boolean;
  /** The member that stands for election as soon as the group starts. The first one by default. */
  readonly firstCandidate?: string;
  readonly onApply: (
    command: Buffer,
    metadata: {
      readonly index: number;
      readonly term: number;
      readonly replayed?: boolean;
      /** Set when a caller on this node, or one it answers for, waits for the returned value. */
      readonly awaited?: boolean;
    },
  ) => void | RabbitMqRaftAppliedValue | Promise<void | RabbitMqRaftAppliedValue>;
  readonly electionTick?: number;
  readonly heartbeatTick?: number;
  readonly tickIntervalMs?: number;
}

export interface RabbitMqRaftProposalOptions {
  /**
   * Identifies the command (see `createRabbitMqRaftRequestId`). The members apply it once, even if
   * it is proposed again because the answer got lost.
   */
  readonly requestId?: string;
  readonly timeoutMs?: number;
  readonly abortSignal?: AbortSignal;
  readonly membership?: "voter" | "promotable";
}

interface RaftEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly groupId: string;
  readonly from: string;
  readonly kind: "raft";
  readonly messages: unknown[];
}

interface ClientEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly groupId: string;
  readonly from: string;
  readonly kind: "client";
  readonly requestId: string;
  readonly command: { readonly encoding: "utf8" | "base64"; readonly data: string };
  readonly timeoutMs: number;
  readonly proposalId?: string;
  /** The sender takes the value from its own replica. */
  readonly omitValue?: boolean;
}

interface SoleConnectionProbeEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly from: string;
  readonly kind: "sole-connection-probe";
  readonly requestId: string;
  readonly probe: RabbitMqAmqp10SoleConnectionProbe;
}

interface SoleConnectionProbeResponseEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly from: string;
  readonly kind: "sole-connection-probe-response";
  readonly requestId: string;
  readonly active: boolean;
}

interface SoleConnectionCloseEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly from: string;
  readonly kind: "sole-connection-close";
  readonly requestId: string;
  readonly probe: RabbitMqAmqp10SoleConnectionProbe;
}

interface SoleConnectionCloseResponseEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly from: string;
  readonly kind: "sole-connection-close-response";
  readonly requestId: string;
  readonly closed: boolean;
}

interface ManagementSnapshotRequestEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly from: string;
  readonly kind: "management-snapshot-request";
  readonly requestId: string;
  readonly query: RabbitMqRaftManagementSnapshotQuery;
}

interface ManagementSnapshotResponseEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly from: string;
  readonly kind: "management-snapshot-response";
  readonly requestId: string;
  readonly snapshot: RabbitMqRaftAppliedValue;
}

interface QuorumReplicaPrepareRequestEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly from: string;
  readonly kind: "quorum-replica-prepare-request";
  readonly requestId: string;
  readonly virtualHost: string;
  readonly queueName: string;
  readonly groupId: string;
  readonly memberIds: readonly string[];
}

interface QuorumReplicaPrepareResponseEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly from: string;
  readonly kind: "quorum-replica-prepare-response";
  readonly requestId: string;
  readonly prepared: boolean;
  readonly message?: string;
}

interface MembershipChangeRequestEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly from: string;
  readonly kind: "membership-change-request";
  readonly requestId: string;
  readonly groupId: string;
  readonly memberId: string;
  readonly add: boolean;
  readonly membership: "voter" | "promotable";
  readonly timeoutMs: number;
}

interface MembershipChangeResponseEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly from: string;
  readonly kind: "membership-change-response";
  readonly requestId: string;
  readonly ok: boolean;
  readonly index?: number;
  readonly memberIds?: readonly string[];
  readonly reason?: "not-leader" | "unavailable" | "error";
  readonly leaderId?: string;
  readonly message?: string;
}

interface StreamConnectionCloseRequestEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly from: string;
  readonly kind: "stream-connection-close";
  readonly requestId: string;
  readonly virtualHost: string;
  readonly connectionName: string;
}

interface StreamConnectionCloseResponseEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly from: string;
  readonly kind: "stream-connection-close-response";
  readonly requestId: string;
  readonly closed: boolean;
}

interface SuccessEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly groupId: string;
  readonly from: string;
  readonly kind: "response";
  readonly requestId: string;
  readonly ok: true;
  readonly result: RabbitMqRaftProposalResult;
}

interface FailureEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly groupId: string;
  readonly from: string;
  readonly kind: "response";
  readonly requestId: string;
  readonly ok: false;
  readonly reason: "not-leader" | "unavailable" | "error";
  readonly message: string;
  readonly leaderId?: string;
}

interface RequestFailedEnvelope {
  readonly version: typeof RAFT_PROTOCOL_VERSION;
  readonly clusterId: string;
  readonly from: string;
  readonly kind: "request-failed";
  readonly requestId: string;
  readonly message: string;
}

type RequestEnvelope =
  | ClientEnvelope
  | SoleConnectionProbeEnvelope
  | SoleConnectionCloseEnvelope
  | ManagementSnapshotRequestEnvelope
  | QuorumReplicaPrepareRequestEnvelope
  | MembershipChangeRequestEnvelope
  | StreamConnectionCloseRequestEnvelope;

type ClusterEnvelope =
  | RaftEnvelope
  | ClientEnvelope
  | SuccessEnvelope
  | FailureEnvelope
  | SoleConnectionProbeEnvelope
  | SoleConnectionProbeResponseEnvelope
  | SoleConnectionCloseEnvelope
  | SoleConnectionCloseResponseEnvelope
  | ManagementSnapshotRequestEnvelope
  | ManagementSnapshotResponseEnvelope
  | QuorumReplicaPrepareRequestEnvelope
  | QuorumReplicaPrepareResponseEnvelope
  | MembershipChangeRequestEnvelope
  | MembershipChangeResponseEnvelope
  | StreamConnectionCloseRequestEnvelope
  | StreamConnectionCloseResponseEnvelope
  | RequestFailedEnvelope;

interface PendingProposal {
  readonly requestId: string;
  readonly promise: Promise<RabbitMqRaftProposalResult>;
  /** Whether the caller can propose the command again when this member stops being the leader. */
  readonly repeatable: boolean;
  readonly command: Buffer;
  readonly resolve: (result: RabbitMqRaftProposalResult) => void;
  readonly reject: (error: Error) => void;
}

export { RabbitMqRaftGroupError } from '../error-definitions.js';

/** What `propose` returns for a command that the group had applied before under the same request ID. */
export const RABBITMQ_RAFT_REPEATED_COMMAND = { repeated: true } as const;

export function createRabbitMqRaftRequestId(): string {
  return randomUUID().replaceAll("-", "");
}

/** The leader changed. The command may still be applied, or not. */
export class RabbitMqRaftLeadershipLostError extends RabbitMqRaftGroupError {
  constructor() {
    super(LEADERSHIP_LOST_MESSAGE);
    this.name = "RabbitMqRaftLeadershipLostError";
  }
}

export class RabbitMqRaftNotLeaderError extends RabbitMqRaftGroupError {
  constructor(readonly leaderId: string | undefined) {
    super(leaderId === undefined
      ? "The Raft group does not currently have a leader"
      : "Raft proposals must be sent to the group leader");
    this.name = "RabbitMqRaftNotLeaderError";
  }
}

export class RabbitMqRaftGroupUnavailableError extends RabbitMqRaftGroupError {
  constructor(message: string) {
    super(message);
    this.name = "RabbitMqRaftGroupUnavailableError";
  }
}

export class RabbitMqRaftNode {
  readonly nodeId: string;
  private readonly options: RabbitMqRaftNodeOptions;
  private readonly membersById: Map<string, RabbitMqRaftMember>;
  private readonly raftIdByMemberId: Map<string, string>;
  private readonly memberIdByRaftId: Map<string, string>;
  private readonly clusterId: string;
  private readonly dataDirectory: string;
  private readonly maxFrameBytes: number;
  private readonly onError: (error: Error) => void;
  private readonly groups = new Map<string, RabbitMqRaftGroup>();
  private readonly groupStarts = new Set<Promise<void>>();
  private readonly sockets = new Set<TLSSocket>();
  private readonly peerConnections = new Map<string, RaftPeerConnection<ClusterEnvelope>>();
  private readonly pendingConnections = new Set<Socket>();
  private listener: ReturnType<typeof createTlsServer> | undefined;
  private started = false;
  private closing = false;
  private closed = false;
  private startOperation: Promise<void> | undefined;
  private closeOperation: Promise<void> | undefined;

  constructor(options: RabbitMqRaftNodeOptions) {
    validateNodeOptions(options);
    this.options = options;
    this.nodeId = options.nodeId;
    this.dataDirectory = resolve(options.dataDirectory);
    this.maxFrameBytes = options.maxFrameBytes ?? DEFAULT_MAX_FRAME_BYTES;
    this.onError = options.onError ?? (() => undefined);
    this.membersById = new Map(options.members.map((member) => [member.id, member]));
    this.raftIdByMemberId = new Map();
    this.memberIdByRaftId = new Map();
    for (const member of options.members) {
      const raftId = toRaftNodeId(member.id);
      if (this.memberIdByRaftId.has(raftId)) {
        throw new RangeError("Raft node ID hash collision in cluster members");
      }
      this.raftIdByMemberId.set(member.id, raftId);
      this.memberIdByRaftId.set(raftId, member.id);
    }
    const memberIds = options.members
      .map((member) => member.id)
      .sort(compareStrings);
    this.clusterId = createHash("sha256")
      .update(JSON.stringify(memberIds))
      .digest("hex");
  }

  start(): Promise<void> {
    if (this.closed || this.closing) {
      return Promise.reject(new RabbitMqRaftGroupError("Raft node is closed"));
    }
    if (this.started) {
      return Promise.resolve();
    }
    if (this.startOperation !== undefined) {
      return this.startOperation;
    }
    const operation = this.startResources();
    this.startOperation = operation;
    void operation.then(
      () => {
        if (this.startOperation === operation) {
          this.startOperation = undefined;
        }
      },
      () => {
        if (this.startOperation === operation) {
          this.startOperation = undefined;
        }
      },
    );
    return operation;
  }

  async createGroup(options: RabbitMqRaftGroupOptions): Promise<RabbitMqRaftGroup> {
    validateGroupOptions(options);
    if (this.closing || this.closed) {
      throw new RabbitMqRaftGroupError("Raft node is closing");
    }
    const group = new RabbitMqRaftGroup(this, options);
    await this.start();
    if (this.closing || this.closed) {
      throw new RabbitMqRaftGroupError("Raft node is closing");
    }
    if (this.groups.has(options.groupId)) {
      throw new RangeError("Raft group " + options.groupId + " already exists on this node");
    }
    this.groups.set(group.groupId, group);
    const operation = group.start();
    this.groupStarts.add(operation);
    try {
      await operation;
      return group;
    } catch (error) {
      if (this.groups.get(group.groupId) === group) {
        this.groups.delete(group.groupId);
      }
      throw error;
    } finally {
      this.groupStarts.delete(operation);
    }
  }

  getGroup(groupId: string): RabbitMqRaftGroup | undefined {
    return this.groups.get(groupId);
  }

  close(): Promise<void> {
    if (this.closed) {
      return Promise.resolve();
    }
    if (this.closeOperation !== undefined) {
      return this.closeOperation;
    }
    this.closing = true;
    const operation = this.closeResources();
    this.closeOperation = operation;
    const finalize = (): void => {
      this.closed = true;
      if (this.closeOperation === operation) {
        this.closeOperation = undefined;
      }
    };
    void operation.then(finalize, finalize);
    return operation;
  }

  raftIdForMember(memberId: string): string | undefined {
    return this.raftIdByMemberId.get(memberId);
  }

  raftMemberIds(): string[] {
    return [...this.memberIdByRaftId.keys()].sort();
  }

  clusterMemberIds(): string[] {
    return [...this.membersById.keys()].sort(compareStrings);
  }

  groupDataDirectory(): string {
    return this.dataDirectory;
  }

  groupClusterId(): string {
    return this.clusterId;
  }

  memberForRaftId(raftId: string): string | undefined {
    return this.memberIdByRaftId.get(raftId);
  }

  report(error: Error): void {
    this.reportError(error);
  }

  createTransport(group: RabbitMqRaftGroup): RaftTransport {
    return {
      register: (node) => {
        if (node instanceof RaftNode) {
          group.registerNode(node);
        }
      },
      send: async (_fromId, messages) => this.sendRaftMessages(group.groupId, messages),
      sendClientRequest: async (leaderRaftId, data, requestOptions) => {
        const leaderId = this.memberForRaftId(leaderRaftId);
        if (leaderId === undefined) {
          throw new RabbitMqRaftNotLeaderError(undefined);
        }
        const options = requestOptions ?? {};
        return this.forwardToLeader(group.groupId, leaderId, data, {
          ...(options.timeout === undefined ? {} : { timeoutMs: options.timeout }),
          ...(options.abortSignal === undefined ? {} : { abortSignal: options.abortSignal }),
        });
      },
    };
  }

  /**
   * Hands messages to the connections of their receivers without waiting for delivery: Raft
   * repeats what gets lost, and one unreachable member must not hold up the others.
   */
  sendRaftMessages(groupId: string, messages: unknown[]): void {
    if (this.closing || this.closed) {
      return;
    }
    if (!this.groups.has(groupId)) {
      throw new RabbitMqRaftGroupError("Raft group is not available on the local node");
    }
    for (const message of messages) {
      const destination = readMessageDestination(message);
      if (destination === undefined || destination === this.raftIdForMember(this.nodeId)) {
        continue;
      }
      const memberId = this.memberForRaftId(destination);
      const member = memberId === undefined ? undefined : this.membersById.get(memberId);
      if (member === undefined) {
        throw new RabbitMqRaftGroupError("Raft message refers to an unknown cluster member");
      }
      try {
        this.peerConnection(member).send(this.encodeEnvelope({
          version: RAFT_PROTOCOL_VERSION,
          clusterId: this.clusterId,
          groupId,
          from: this.nodeId,
          kind: "raft",
          messages: [message],
        }));
      } catch (error) {
        this.reportError(toError(error));
      }
    }
  }

  async forwardToLeader(
    groupId: string,
    leaderId: string,
    data: ProposalData,
    options: RabbitMqRaftProposalOptions,
    redirects = 0,
  ): Promise<RabbitMqRaftProposalResult> {
    if (this.closing || this.closed) {
      throw new RabbitMqRaftGroupError("Raft node is closing");
    }
    if (leaderId === this.nodeId) {
      const group = this.groups.get(groupId);
      if (group === undefined) {
        throw new RabbitMqRaftGroupError("Raft group is not available on the local node");
      }
      return group.handleClientRequest(data, options.timeoutMs ?? DEFAULT_PROPOSAL_TIMEOUT_MS, options.requestId);
    }
    const group = this.groups.get(groupId);
    if (group !== undefined && !group.memberIds.includes(leaderId)) {
      throw new RabbitMqRaftNotLeaderError(undefined);
    }
    const member = this.membersById.get(leaderId);
    if (member === undefined) {
      throw new RabbitMqRaftNotLeaderError(undefined);
    }
    const requestId = randomUUID();
    const timeoutMs = options.timeoutMs ?? DEFAULT_PROPOSAL_TIMEOUT_MS;
    const envelope: ClientEnvelope = {
      version: RAFT_PROTOCOL_VERSION,
      clusterId: this.clusterId,
      groupId,
      from: this.nodeId,
      kind: "client",
      requestId,
      command: encodeProposalData(data),
      timeoutMs,
      ...(options.requestId === undefined ? {} : { proposalId: options.requestId }),
      ...(options.requestId !== undefined && group !== undefined ? { omitValue: true } : {}),
    };
    const reply = await this.requestMember(member, envelope, timeoutMs + 1000, options.abortSignal);
    if (reply.kind !== "response" || reply.requestId !== requestId || reply.from !== leaderId) {
      throw new RabbitMqRaftGroupError("Raft leader returned an invalid response");
    }
    if (!reply.ok) {
      if (reply.reason === "not-leader") {
        if (reply.leaderId !== undefined && reply.leaderId !== leaderId && redirects < 2) {
          return this.forwardToLeader(groupId, reply.leaderId, data, options, redirects + 1);
        }
        throw new RabbitMqRaftNotLeaderError(reply.leaderId);
      }
      if (reply.reason === "unavailable") {
        throw new RabbitMqRaftGroupUnavailableError(reply.message);
      }
      throw new RabbitMqRaftGroupError(reply.message);
    }
    if (!isRabbitMqRaftProposalResult(reply.result)) {
      throw new RabbitMqRaftGroupError("Raft leader returned an invalid proposal result");
    }
    return reply.result;
  }

  async probeSoleConnection(
    memberId: string,
    probe: RabbitMqAmqp10SoleConnectionProbe,
  ): Promise<boolean> {
    if (memberId === this.nodeId) {
      return this.options.onSoleConnectionProbe?.(probe) ?? false;
    }
    const member = this.membersById.get(memberId);
    if (member === undefined) {
      return false;
    }
    const requestId = randomUUID();
    const response = await this.requestMember(member, {
      version: RAFT_PROTOCOL_VERSION,
      clusterId: this.clusterId,
      from: this.nodeId,
      kind: "sole-connection-probe",
      requestId,
      probe,
    }, 1_000);
    return response.kind === "sole-connection-probe-response"
      && response.requestId === requestId
      && response.from === memberId
      && response.active;
  }

  async closeSoleConnection(
    memberId: string,
    probe: RabbitMqAmqp10SoleConnectionProbe,
  ): Promise<boolean> {
    if (memberId === this.nodeId) {
      return await this.options.onSoleConnectionClose?.(probe) ?? false;
    }
    const member = this.membersById.get(memberId);
    if (member === undefined) {
      return false;
    }
    const requestId = randomUUID();
    const response = await this.requestMember(member, {
      version: RAFT_PROTOCOL_VERSION,
      clusterId: this.clusterId,
      from: this.nodeId,
      kind: "sole-connection-close",
      requestId,
      probe,
    }, 1_000);
    return response.kind === "sole-connection-close-response"
      && response.requestId === requestId
      && response.from === memberId
      && response.closed;
  }

  async queryManagementSnapshot(
    memberId: string,
    query: RabbitMqRaftManagementSnapshotQuery,
  ): Promise<RabbitMqRaftAppliedValue> {
    if (memberId === this.nodeId) {
      const snapshot = query.collection === "raft-group-status"
        ? await this.groups.get(query.groupId)?.managementStatus() ?? null
        : await this.options.onManagementSnapshot?.(query) ?? null;
      if (!isRabbitMqRaftAppliedValue(snapshot)) {
        throw new RabbitMqRaftGroupError("Local management snapshot is not JSON-compatible");
      }
      return snapshot;
    }
    const member = this.membersById.get(memberId);
    if (member === undefined) {
      throw new RabbitMqRaftGroupError("Management snapshot member is not configured");
    }
    const requestId = randomUUID();
    const response = await this.requestMember(member, {
      version: RAFT_PROTOCOL_VERSION,
      clusterId: this.clusterId,
      from: this.nodeId,
      kind: "management-snapshot-request",
      requestId,
      query,
    }, 2_000);
    if (response.kind !== "management-snapshot-response"
      || response.requestId !== requestId
      || response.from !== memberId) {
      throw new RabbitMqRaftGroupError("Cluster member returned an invalid management snapshot");
    }
    return response.snapshot;
  }

  async prepareQuorumQueueReplica(
    memberId: string,
    virtualHost: string,
    queueName: string,
    groupId: string,
    currentMemberIds: readonly string[],
  ): Promise<boolean> {
    if (memberId === this.nodeId) {
      return await this.options.onQuorumQueueReplicaPrepare?.({
        virtualHost,
        queueName,
        groupId,
        memberIds: currentMemberIds,
      }) ?? false;
    }
    const member = this.membersById.get(memberId);
    if (member === undefined) {
      throw new RabbitMqRaftGroupError("Quorum replica target is not a configured cluster member");
    }
    const requestId = randomUUID();
    const response = await this.requestMember(member, {
      version: RAFT_PROTOCOL_VERSION,
      clusterId: this.clusterId,
      from: this.nodeId,
      kind: "quorum-replica-prepare-request",
      requestId,
      virtualHost,
      queueName,
      groupId,
      memberIds: [...currentMemberIds],
    }, 30_000);
    if (response.kind !== "quorum-replica-prepare-response"
      || response.requestId !== requestId
      || response.from !== memberId) {
      throw new RabbitMqRaftGroupError("Cluster member returned an invalid quorum replica response");
    }
    if (!response.prepared && response.message !== undefined) {
      throw new RabbitMqRaftGroupError(response.message);
    }
    return response.prepared;
  }

  async changeGroupMembership(
    groupId: string,
    entryMemberId: string,
    memberId: string,
    add: boolean,
    options: RabbitMqRaftProposalOptions = {},
  ): Promise<RabbitMqRaftMembershipChangeResult> {
    const timeoutMs = options.timeoutMs ?? DEFAULT_PROPOSAL_TIMEOUT_MS;
    let leaderId = entryMemberId;
    for (let redirects = 0; redirects <= 2; redirects += 1) {
      if (leaderId === this.nodeId) {
        const group = this.groups.get(groupId);
        if (group === undefined) {
          throw new RabbitMqRaftGroupUnavailableError("Raft group is not available on the local node");
        }
        if (add) {
          return await group.addMember(memberId, options);
        } else {
          return await group.removeMember(memberId, options);
        }
      }
      const member = this.membersById.get(leaderId);
      if (member === undefined) {
        throw new RabbitMqRaftNotLeaderError(undefined);
      }
      const requestId = randomUUID();
      const response = await this.requestMember(member, {
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        from: this.nodeId,
        kind: "membership-change-request",
        requestId,
        groupId,
        memberId,
        add,
        membership: options.membership ?? "voter",
        timeoutMs,
      }, timeoutMs + 1_000, options.abortSignal);
      if (response.kind !== "membership-change-response"
        || response.requestId !== requestId
        || response.from !== leaderId) {
        throw new RabbitMqRaftGroupError("Cluster member returned an invalid membership response");
      }
      if (response.ok) {
        if (!Number.isSafeInteger(response.index) || response.index! < 0
          || !Array.isArray(response.memberIds)
          || !response.memberIds.every((id) => typeof id === "string")) {
          throw new RabbitMqRaftGroupError("Cluster member returned an incomplete membership result");
        }
        return { index: response.index!, memberIds: response.memberIds };
      }
      if (response.reason === "not-leader" && response.leaderId !== undefined && redirects < 2) {
        leaderId = response.leaderId;
        continue;
      }
      if (response.reason === "unavailable") {
        throw new RabbitMqRaftGroupUnavailableError(response.message ?? "Raft group is unavailable");
      }
      if (response.reason === "not-leader") {
        throw new RabbitMqRaftNotLeaderError(response.leaderId);
      }
      throw new RabbitMqRaftGroupError(response.message ?? "Raft membership change failed");
    }
    throw new RabbitMqRaftNotLeaderError(leaderId);
  }

  async closeStreamConnection(memberId: string, virtualHost: string, connectionName: string): Promise<boolean> {
    if (memberId === this.nodeId) {
      return await this.options.onStreamConnectionClose?.(virtualHost, connectionName) ?? false;
    }
    const member = this.membersById.get(memberId);
    if (member === undefined) return false;
    const requestId = randomUUID();
    const response = await this.requestMember(member, {
      version: RAFT_PROTOCOL_VERSION,
      clusterId: this.clusterId,
      from: this.nodeId,
      kind: "stream-connection-close",
      requestId,
      virtualHost,
      connectionName,
    }, 1_000);
    return response.kind === "stream-connection-close-response"
      && response.requestId === requestId
      && response.from === memberId
      && response.closed;
  }

  unregisterGroup(groupId: string, group: RabbitMqRaftGroup): void {
    if (this.groups.get(groupId) === group) {
      this.groups.delete(groupId);
    }
  }

  private async startResources(): Promise<void> {
    const localMember = this.membersById.get(this.nodeId);
    if (localMember === undefined) {
      throw new RangeError("Raft members must include the local node");
    }
    const listener = createTlsServer({
      ...this.options.tls,
      requestCert: true,
      rejectUnauthorized: true,
      minVersion: "TLSv1.2",
    }, (socket) => this.accept(socket));
    listener.on("connection", this.trackPendingConnection);
    listener.on("error", this.reportError);
    listener.on("tlsClientError", this.reportTlsClientError);
    this.listener = listener;
    try {
      await listenTls(listener, localMember.port, localMember.host);
      this.started = true;
    } catch (error) {
      await this.closeListener().catch(() => undefined);
      throw error;
    }
  }

  private async closeResources(): Promise<void> {
    if (this.startOperation !== undefined) {
      await this.startOperation.catch(() => undefined);
    }
    await Promise.allSettled([...this.groupStarts]);
    const closingGroups = Promise.allSettled([...this.groups.values()].map((group) => group.close()));
    let listenerFailure: Error | undefined;
    try {
      await this.closeListener();
    } catch (error) {
      listenerFailure = toError(error);
    }
    const groupResults = await closingGroups;
    this.groups.clear();
    this.started = false;
    const failures = groupResults
      .filter((result): result is PromiseRejectedResult => result.status === "rejected")
      .map((result) => toError(result.reason));
    if (listenerFailure !== undefined) {
      failures.unshift(listenerFailure);
    }
    if (failures.length > 0) {
      throw new AggregateError(failures, "Raft node shutdown failed");
    }
  }

  private async closeListener(): Promise<void> {
    const listener = this.listener;
    this.listener = undefined;
    const closePromise = listener !== undefined && listener.listening
      ? new Promise<void>((resolveClose, rejectClose) => {
        listener.close((error) => error === undefined ? resolveClose() : rejectClose(error));
      })
      : undefined;
    for (const connection of this.peerConnections.values()) {
      connection.close();
    }
    this.peerConnections.clear();
    for (const socket of this.sockets) {
      socket.destroy();
    }
    this.sockets.clear();
    for (const socket of this.pendingConnections) {
      socket.destroy();
    }
    this.pendingConnections.clear();
    await closePromise;
  }

  private readonly trackPendingConnection = (socket: Socket): void => {
    if (this.closing || this.closed || this.pendingConnections.size >= MAX_ACTIVE_SOCKETS) {
      socket.destroy();
      return;
    }
    this.pendingConnections.add(socket);
    socket.once("close", () => this.pendingConnections.delete(socket));
  };

  private accept(socket: TLSSocket): void {
    if (this.closing || !socket.authorized || !this.trackSocket(socket)) {
      socket.destroy();
      return;
    }
    const reader = new RaftFrameReader(this.maxFrameBytes);
    const acknowledge = acknowledgeRaftFrames(socket);
    socket.on("data", (chunk: Buffer) => {
      try {
        for (const frame of reader.read(chunk)) {
          if (frame.byteLength > 0) this.receiveFrame(socket, frame);
        }
        acknowledge();
      } catch (error) {
        // What follows cannot be trusted either once a frame is malformed or not signed.
        this.reportError(toError(error));
        socket.destroy();
      }
    });
    socket.setTimeout(60_000, () => socket.destroy());
  }

  /**
   * Starts to handle a frame. Frames are taken in the order in which they arrive, but one
   * that waits, such as a proposal, does not hold up those behind it.
   */
  private receiveFrame(socket: TLSSocket, bytes: Buffer): void {
    if (this.closing || this.closed) {
      socket.destroy();
      return;
    }
    const envelope = this.decodeEnvelope(bytes);
    if (envelope.kind === "raft") {
      for (const message of envelope.messages) {
        const origin = readMessageOrigin(message);
        if (origin !== undefined && this.memberForRaftId(origin) !== envelope.from) {
          throw new RabbitMqRaftGroupError("Raft message origin does not match its authenticated peer");
        }
      }
    }
    void this.handleEnvelope(socket, envelope).catch((error: unknown) => {
      if (this.closing || this.closed) return;
      this.reportError(toError(error));
      if ("requestId" in envelope) {
        this.answer(socket, {
          version: RAFT_PROTOCOL_VERSION,
          clusterId: this.clusterId,
          from: this.nodeId,
          kind: "request-failed",
          requestId: envelope.requestId,
          message: toError(error).message,
        });
      }
    });
  }

  private answer(socket: TLSSocket, envelope: ClusterEnvelope): void {
    if (!socket.destroyed) socket.write(this.encodeEnvelope(envelope));
  }

  private async handleEnvelope(socket: TLSSocket, envelope: ClusterEnvelope): Promise<void> {
    if (envelope.kind === "sole-connection-probe") {
      const active = this.options.onSoleConnectionProbe?.(envelope.probe) ?? false;
      this.answer(socket, {
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        from: this.nodeId,
        kind: "sole-connection-probe-response",
        requestId: envelope.requestId,
        active,
      });
      return;
    }
    if (envelope.kind === "sole-connection-close") {
      const closed = await this.options.onSoleConnectionClose?.(envelope.probe) ?? false;
      this.answer(socket, {
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        from: this.nodeId,
        kind: "sole-connection-close-response",
        requestId: envelope.requestId,
        closed,
      });
      return;
    }
    if (envelope.kind === "management-snapshot-request") {
      const snapshot = envelope.query.collection === "raft-group-status"
        ? await this.groups.get(envelope.query.groupId)?.managementStatus() ?? null
        : await this.options.onManagementSnapshot?.(envelope.query) ?? null;
      if (!isRabbitMqRaftAppliedValue(snapshot)) {
        throw new RabbitMqRaftGroupError("Local management snapshot is not JSON-compatible");
      }
      this.answer(socket, {
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        from: this.nodeId,
        kind: "management-snapshot-response",
        requestId: envelope.requestId,
        snapshot,
      });
      return;
    }
    if (envelope.kind === "quorum-replica-prepare-request") {
      let prepared = false;
      let message: string | undefined;
      try {
        prepared = await this.options.onQuorumQueueReplicaPrepare?.({
          virtualHost: envelope.virtualHost,
          queueName: envelope.queueName,
          groupId: envelope.groupId,
          memberIds: envelope.memberIds,
        }) ?? false;
      } catch (error) {
        message = error instanceof Error ? error.message : String(error);
      }
      this.answer(socket, {
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        from: this.nodeId,
        kind: "quorum-replica-prepare-response",
        requestId: envelope.requestId,
        prepared,
        ...(message === undefined ? {} : { message }),
      });
      return;
    }
    if (envelope.kind === "membership-change-request") {
      const group = this.groups.get(envelope.groupId);
      let response: MembershipChangeResponseEnvelope;
      try {
        if (group === undefined) {
          throw new RabbitMqRaftGroupUnavailableError("Raft group is not available on the requested node");
        }
        const result = envelope.add
          ? await group.addMember(envelope.memberId, {
            timeoutMs: envelope.timeoutMs,
            membership: envelope.membership,
          })
          : await group.removeMember(envelope.memberId, { timeoutMs: envelope.timeoutMs });
        response = {
          version: RAFT_PROTOCOL_VERSION,
          clusterId: this.clusterId,
          from: this.nodeId,
          kind: "membership-change-response",
          requestId: envelope.requestId,
          ok: true,
          index: result.index,
          memberIds: result.memberIds,
        };
      } catch (error) {
        const notLeader = error instanceof RabbitMqRaftNotLeaderError;
        const leaderMemberId = notLeader && error.leaderId !== undefined
          ? this.memberForRaftId(error.leaderId)
          : undefined;
        response = {
          version: RAFT_PROTOCOL_VERSION,
          clusterId: this.clusterId,
          from: this.nodeId,
          kind: "membership-change-response",
          requestId: envelope.requestId,
          ok: false,
          reason: notLeader
            ? "not-leader"
            : error instanceof RabbitMqRaftGroupUnavailableError || group === undefined
              ? "unavailable"
              : "error",
          ...(leaderMemberId === undefined
            ? {}
            : { leaderId: leaderMemberId }
          ),
          message: error instanceof Error ? error.message : String(error),
        };
      }
      this.answer(socket, response);
      return;
    }
    if (envelope.kind === "stream-connection-close") {
      const closed = await this.options.onStreamConnectionClose?.(envelope.virtualHost, envelope.connectionName) ?? false;
      this.answer(socket, {
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        from: this.nodeId,
        kind: "stream-connection-close-response",
        requestId: envelope.requestId,
        closed,
      });
      return;
    }
    if (envelope.kind === "raft") {
      const group = this.groups.get(envelope.groupId);
      await group?.receiveRaft(envelope.messages);
      return;
    }
    if (envelope.kind !== "client") {
      socket.destroy();
      return;
    }
    const group = this.groups.get(envelope.groupId);
    try {
      if (group === undefined) {
        throw new RabbitMqRaftGroupError("Raft group is not available on the requested node");
      }
      const command = decodeProposalData(envelope.command);
      const { index, term, value } = await group.handleClientRequest(
        command,
        envelope.timeoutMs,
        envelope.proposalId,
      );
      const result = { index, term, ...(value === undefined || envelope.omitValue === true ? {} : { value }) };
      this.answer(socket, {
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        groupId: envelope.groupId,
        from: this.nodeId,
        kind: "response",
        requestId: envelope.requestId,
        ok: true,
        result,
      });
    } catch (error) {
      const leaderId = error instanceof RabbitMqRaftNotLeaderError ? error.leaderId : undefined;
      this.answer(socket, {
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        groupId: envelope.groupId,
        from: this.nodeId,
        kind: "response",
        requestId: envelope.requestId,
        ok: false,
        reason: error instanceof RabbitMqRaftNotLeaderError
          ? "not-leader"
          : group === undefined
            ? "unavailable"
            : "error",
        message: error instanceof Error ? error.message : String(error),
        ...(leaderId === undefined ? {} : { leaderId }),
      });
      if (!(error instanceof RabbitMqRaftNotLeaderError) && leaderId === undefined) {
        this.reportError(toError(error));
      }
    }
  }

  private async requestMember(
    member: RabbitMqRaftMember,
    envelope: RequestEnvelope,
    timeoutMs: number,
    abortSignal?: AbortSignal,
  ): Promise<ClusterEnvelope> {
    const response = await this.peerConnection(member).request(
      envelope.requestId,
      this.encodeEnvelope(envelope),
      timeoutMs,
      abortSignal,
    );
    if (response.kind === "request-failed") {
      throw new RabbitMqRaftGroupError(response.message);
    }
    return response;
  }

  private peerConnection(member: RabbitMqRaftMember): RaftPeerConnection<ClusterEnvelope> {
    let connection = this.peerConnections.get(member.id);
    if (connection === undefined) {
      connection = new RaftPeerConnection<ClusterEnvelope>({
        connect: () => {
          const socket = this.connectToMember(member);
          if (!this.trackSocket(socket)) {
            throw new RabbitMqRaftGroupError("Raft node exceeded its active socket limit");
          }
          return socket;
        },
        decode: (frame) => {
          const envelope = this.decodeEnvelope(frame);
          return { envelope, requestId: "requestId" in envelope ? envelope.requestId : undefined };
        },
        maxFrameBytes: this.maxFrameBytes,
        onError: (error) => {
          if (!this.closing && isNonTransientNetworkError(error)) this.reportError(error);
        },
      });
      this.peerConnections.set(member.id, connection);
    }
    return connection;
  }

  private connectToMember(member: RabbitMqRaftMember): TLSSocket {
    return createTlsConnection({
      ...this.options.tls,
      host: member.host,
      port: member.port,
      ...(isIP(member.host) === 0 ? { servername: member.host } : {}),
      rejectUnauthorized: true,
      minVersion: "TLSv1.2",
    });
  }

  private encodeEnvelope(envelope: ClusterEnvelope): Buffer {
    const payload = Buffer.from(JSON.stringify(envelope));
    const size = SIGNATURE_BYTES + payload.byteLength;
    if (size > this.maxFrameBytes) {
      throw new RabbitMqRaftGroupError("Raft message exceeded the configured frame limit");
    }
    return encodeRaftFrame([this.sign(payload), payload]);
  }

  private sign(payload: Buffer): Buffer {
    return createHmac("sha256", this.options.secret).update(payload).digest();
  }

  private decodeEnvelope(bytes: Buffer): ClusterEnvelope {
    const signature = bytes.subarray(0, SIGNATURE_BYTES);
    const signed = bytes.subarray(SIGNATURE_BYTES);
    if (signature.byteLength !== SIGNATURE_BYTES || !timingSafeEqual(signature, this.sign(signed))) {
      throw new RabbitMqRaftGroupError("Raft peer message authentication failed");
    }
    let payload: ClusterEnvelope;
    try {
      payload = JSON.parse(signed.toString("utf8")) as ClusterEnvelope;
    } catch {
      throw new RabbitMqRaftGroupError("Raft peer sent malformed JSON");
    }
    if (payload === null || typeof payload !== "object") {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid payload");
    }
    if (
      payload.version !== RAFT_PROTOCOL_VERSION
      || payload.clusterId !== this.clusterId
      || !this.membersById.has(payload.from)
    ) {
      throw new RabbitMqRaftGroupError("Raft peer belongs to a different cluster");
    }
    if (payload.kind === "raft" && !Array.isArray(payload.messages)) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid message batch");
    }
    if (payload.kind === "sole-connection-probe"
      && (typeof payload.requestId !== "string" || !isSoleConnectionProbe(payload.probe))) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid sole-connection probe");
    }
    if (payload.kind === "sole-connection-probe-response"
      && (typeof payload.requestId !== "string" || typeof payload.active !== "boolean")) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid sole-connection probe response");
    }
    if (payload.kind === "sole-connection-close"
      && (typeof payload.requestId !== "string" || !isSoleConnectionProbe(payload.probe))) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid sole-connection close request");
    }
    if (payload.kind === "sole-connection-close-response"
      && (typeof payload.requestId !== "string" || typeof payload.closed !== "boolean")) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid sole-connection close response");
    }
    if (payload.kind === "management-snapshot-request"
      && (typeof payload.requestId !== "string" || !isRabbitMqRaftManagementSnapshotQuery(payload.query))) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid management snapshot request");
    }
    if (payload.kind === "management-snapshot-response"
      && (typeof payload.requestId !== "string" || !isRabbitMqRaftAppliedValue(payload.snapshot))) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid management snapshot response");
    }
    if (payload.kind === "quorum-replica-prepare-request"
      && (typeof payload.requestId !== "string"
        || typeof payload.virtualHost !== "string"
        || payload.virtualHost.length === 0
        || typeof payload.queueName !== "string"
        || payload.queueName.length === 0
        || typeof payload.groupId !== "string"
        || payload.groupId.length === 0
        || !Array.isArray(payload.memberIds)
        || payload.memberIds.length === 0
        || !payload.memberIds.every((memberId) => typeof memberId === "string" && memberId.length > 0))) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid quorum replica preparation request");
    }
    if (payload.kind === "quorum-replica-prepare-response"
      && (typeof payload.requestId !== "string"
        || typeof payload.prepared !== "boolean"
        || (payload.message !== undefined && typeof payload.message !== "string"))) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid quorum replica preparation response");
    }
    if (payload.kind === "membership-change-request"
      && (typeof payload.requestId !== "string"
        || typeof payload.groupId !== "string"
        || payload.groupId.length === 0
        || typeof payload.memberId !== "string"
        || payload.memberId.length === 0
        || typeof payload.add !== "boolean"
        || (payload.membership !== "voter" && payload.membership !== "promotable")
        || !Number.isSafeInteger(payload.timeoutMs)
        || payload.timeoutMs < 1
        || payload.timeoutMs > 60_000)) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid membership change request");
    }
    if (payload.kind === "membership-change-response"
      && (typeof payload.requestId !== "string"
        || typeof payload.ok !== "boolean"
        || (!payload.ok && payload.reason !== "not-leader"
          && payload.reason !== "unavailable" && payload.reason !== "error")
        || (payload.leaderId !== undefined && typeof payload.leaderId !== "string")
        || (payload.message !== undefined && typeof payload.message !== "string"))) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid membership change response");
    }
    if (payload.kind === "stream-connection-close"
      && (typeof payload.requestId !== "string"
        || typeof payload.virtualHost !== "string"
        || typeof payload.connectionName !== "string")) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid Stream connection close request");
    }
    if (payload.kind === "stream-connection-close-response"
      && (typeof payload.requestId !== "string" || typeof payload.closed !== "boolean")) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid Stream connection close response");
    }
    if (payload.kind === "request-failed"
      && (typeof payload.requestId !== "string" || typeof payload.message !== "string")) {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid failure response");
    }
    if (payload.kind !== "raft"
      && payload.kind !== "request-failed"
      && payload.kind !== "client"
      && payload.kind !== "response"
      && payload.kind !== "sole-connection-probe"
      && payload.kind !== "sole-connection-probe-response"
      && payload.kind !== "sole-connection-close"
      && payload.kind !== "sole-connection-close-response"
      && payload.kind !== "management-snapshot-request"
      && payload.kind !== "management-snapshot-response"
      && payload.kind !== "quorum-replica-prepare-request"
      && payload.kind !== "quorum-replica-prepare-response"
      && payload.kind !== "membership-change-request"
      && payload.kind !== "membership-change-response"
      && payload.kind !== "stream-connection-close"
      && payload.kind !== "stream-connection-close-response") {
      throw new RabbitMqRaftGroupError("Raft peer sent an unknown message type");
    }
    return payload;
  }

  private trackSocket(socket: TLSSocket): boolean {
    if (this.closing || this.closed || socket.destroyed || this.sockets.size >= MAX_ACTIVE_SOCKETS) {
      socket.destroy();
      return false;
    }
    this.sockets.add(socket);
    socket.once("close", () => this.sockets.delete(socket));
    return true;
  }

  private readonly reportError = (error: Error): void => {
    try {
      this.onError(error);
    } catch {
      // Error reporting must not interrupt cluster recovery.
    }
  };

  private readonly reportTlsClientError = (error: Error): void => {
    if (!this.closing && isNonTransientNetworkError(error)) {
      this.reportError(error);
    }
  };
}

export class RabbitMqRaftGroup {
  readonly groupId: string;
  readonly nodeId: string;
  private readonly configuredMemberIds: readonly string[];
  private readonly owner: RabbitMqRaftNode;
  private readonly options: RabbitMqRaftGroupOptions;
  private readonly pendingMessages: unknown[][] = [];
  private readonly pendingProposals = new Map<string, PendingProposal>();
  /** Commands of this node that were proposed to another member. */
  private readonly watchedRequests = new Map<string, Pick<PendingProposal, "resolve" | "reject">>();
  /** The latest request IDs in the order in which they were applied. */
  private readonly appliedRequests = new Set<string>();
  private unwrittenProposals: PendingProposal[] = [];
  private proposalWrite: Promise<void> | undefined;
  private receivedMessages: unknown[] = [];
  private receiving = false;
  private node: RaftNode | undefined;
  private storage: SqliteStorage | undefined;
  private storagePath: string | undefined;
  private tickTimer: NodeJS.Timeout | undefined;
  private tickPending = false;
  private membershipChangeTail: Promise<void> = Promise.resolve();
  private coreTail: Promise<void> = Promise.resolve();
  private learnerPromotionPending = false;
  private lastLearnerPromotionCheck = 0;
  private started = false;
  private closing = false;
  private closed = false;
  private readonly closeController = new AbortController();
  private startOperation: Promise<void> | undefined;
  private closeOperation: Promise<void> | undefined;
  private desiredLeaderMemberId: string | undefined;
  private desiredLeaderTimeoutMs = DEFAULT_PROPOSAL_TIMEOUT_MS;
  /** How often this member still stands for election without waiting for the election timeout. */
  private earlyCandidacies = 0;
  private leaderTransferInFlight = false;
  private leaderTransferScheduled = false;
  private leaderTransferRetryTimer: NodeJS.Timeout | undefined;

  constructor(owner: RabbitMqRaftNode, options: RabbitMqRaftGroupOptions) {
    validateGroupOptions(options);
    this.owner = owner;
    this.options = options;
    this.groupId = options.groupId;
    this.nodeId = owner.nodeId;
    const memberIds = options.members ?? owner.clusterMemberIds();
    if (memberIds.length === 0) {
      throw new RangeError("Raft groups require at least one member");
    }
    const uniqueMemberIds = new Set<string>();
    for (const memberId of memberIds) {
      validateName(memberId, "Raft group member ID");
      if (owner.raftIdForMember(memberId) === undefined) {
        throw new RangeError("Raft group members must belong to the configured cluster");
      }
      if (uniqueMemberIds.has(memberId)) {
        throw new RangeError("Raft group member IDs must be unique");
      }
      uniqueMemberIds.add(memberId);
    }
    if (!uniqueMemberIds.has(owner.nodeId) && options.allowJoiningNode !== true) {
      throw new RangeError("Raft group members must include the local node");
    }
    this.configuredMemberIds = [...uniqueMemberIds].sort(compareStrings);
  }

  get memberIds(): readonly string[] {
    const peers = this.node?.peers;
    if (peers === undefined) {
      return this.configuredMemberIds;
    }
    return [...peers, ...this.node!.learners].map((raftId) => {
      const memberId = this.owner.memberForRaftId(raftId);
      if (memberId === undefined) {
        throw new RabbitMqRaftGroupError("Raft group membership refers to an unknown cluster member");
      }
      return memberId;
    }).sort(compareStrings);
  }

  get learnerIds(): readonly string[] {
    return (this.node?.learners ?? []).map((raftId) => {
      const memberId = this.owner.memberForRaftId(raftId);
      if (memberId === undefined) {
        throw new RabbitMqRaftGroupError("Raft group membership refers to an unknown cluster member");
      }
      return memberId;
    }).sort(compareStrings);
  }

  start(): Promise<void> {
    if (this.closed || this.closing) {
      return Promise.reject(new RabbitMqRaftGroupError("Raft group is closed"));
    }
    if (this.started) {
      return Promise.resolve();
    }
    if (this.startOperation !== undefined) {
      return this.startOperation;
    }
    const operation = this.startResources();
    this.startOperation = operation;
    void operation.then(
      () => {
        if (this.startOperation === operation) {
          this.startOperation = undefined;
        }
      },
      () => {
        if (this.startOperation === operation) {
          this.startOperation = undefined;
        }
      },
    );
    return operation;
  }

  async status(): Promise<RaftStatus | null> {
    if (!this.started || this.node === undefined) {
      return null;
    }
    return this.enqueueCore(() => this.requireNode().status());
  }

  async managementStatus(): Promise<{
    readonly status: RaftStatus | null;
    readonly lastWrittenIndex: number | null;
    readonly snapshotIndex: number | null;
    readonly memberIds: readonly string[];
    readonly learnerIds: readonly string[];
  }> {
    const status = await this.status();
    const storage = this.storage?.stats();
    const lastIndex = storage?.lastIndex;
    const snapshotIndex = storage?.snapshotIndex;
    const safeLastIndex = typeof lastIndex === "number" && Number.isSafeInteger(lastIndex) && lastIndex >= 0
      ? lastIndex
      : undefined;
    const safeSnapshotIndex = typeof snapshotIndex === "number"
      && Number.isSafeInteger(snapshotIndex)
      && snapshotIndex >= 0
      ? snapshotIndex
      : undefined;
    return {
      status,
      lastWrittenIndex: safeLastIndex === undefined
        ? safeSnapshotIndex ?? null
        : Math.max(safeLastIndex, safeSnapshotIndex ?? 0),
      snapshotIndex: safeSnapshotIndex ?? null,
      memberIds: this.memberIds,
      learnerIds: this.learnerIds,
    };
  }

  async ensureLeader(memberId: string, timeoutMs = DEFAULT_PROPOSAL_TIMEOUT_MS): Promise<void> {
    if (!this.memberIds.includes(memberId)) {
      throw new RabbitMqRaftGroupError("Requested leader is outside the Raft group");
    }
    this.desiredLeaderMemberId = memberId;
    this.desiredLeaderTimeoutMs = timeoutMs;
    await this.start();
    await this.tryTransferLeadership();
    const targetRaftId = this.owner.raftIdForMember(memberId);
    if (targetRaftId === undefined) {
      this.desiredLeaderMemberId = undefined;
      return;
    }
    const deadline = Date.now() + timeoutMs;
    while (!this.closing && !this.closed) {
      const status = await this.status();
      if (
        status !== null
        && (
          status.lead === targetRaftId
          || (status.role === "leader" && this.owner.raftIdForMember(this.nodeId) === targetRaftId)
        )
      ) {
        if (this.desiredLeaderMemberId === memberId) {
          this.desiredLeaderMemberId = undefined;
        }
        if (this.leaderTransferRetryTimer !== undefined) {
          clearTimeout(this.leaderTransferRetryTimer);
          this.leaderTransferRetryTimer = undefined;
        }
        return;
      }
      if (Date.now() >= deadline) {
        this.scheduleLeaderTransferRetry();
        return;
      }
      await new Promise<void>((resolveDelay) => setTimeout(resolveDelay, 25));
    }
  }

  async propose(
    command: ProposalData,
    options: RabbitMqRaftProposalOptions = {},
  ): Promise<RabbitMqRaftProposalResult> {
    await this.start();
    const status = await this.status();
    if (status === null) {
      throw new RabbitMqRaftGroupError("Raft group is not ready");
    }
    if (status.role === "leader") {
      try {
        return await this.proposeLocally(command, options);
      } catch (error) {
        if (!(error instanceof RabbitMqRaftNotLeaderError) || error.leaderId === undefined) {
          throw error;
        }
        return this.proposeThroughLeader(error.leaderId, command, options);
      }
    }
    const leaderRaftId = status.lead ?? await this.requireNode().waitForLeader(
      options.timeoutMs ?? DEFAULT_PROPOSAL_TIMEOUT_MS,
    );
    const leaderId = this.owner.memberForRaftId(leaderRaftId);
    if (leaderId === undefined) {
      throw new RabbitMqRaftNotLeaderError(undefined);
    }
    if (leaderId === this.nodeId) {
      return this.proposeLocally(command, options);
    }
    return this.proposeThroughLeader(leaderId, command, options);
  }

  async addMember(
    memberId: string,
    options: RabbitMqRaftProposalOptions = {},
  ): Promise<RabbitMqRaftMembershipChangeResult> {
    return this.changeMember(memberId, true, options);
  }

  async removeMember(
    memberId: string,
    options: RabbitMqRaftProposalOptions = {},
  ): Promise<RabbitMqRaftMembershipChangeResult> {
    return this.changeMember(memberId, false, options);
  }

  private async changeMember(
    memberId: string,
    add: boolean,
    options: RabbitMqRaftProposalOptions,
  ): Promise<RabbitMqRaftMembershipChangeResult> {
    const raftId = this.owner.raftIdForMember(memberId);
    if (raftId === undefined) {
      throw new RangeError("Raft group member must belong to the configured cluster");
    }
    await this.start();
    const status = await this.status();
    if (status?.role !== "leader") {
      const leaderId = status?.lead === undefined || status.lead === null
        ? this.memberIds.find((candidate) => candidate !== this.nodeId)
        : this.owner.memberForRaftId(status.lead);
      if (leaderId === undefined) {
        throw new RabbitMqRaftNotLeaderError(undefined);
      }
      return this.owner.changeGroupMembership(this.groupId, leaderId, memberId, add, options);
    }
    return this.changeMemberLocally(memberId, add, options);
  }

  private async changeMemberLocally(
    memberId: string,
    add: boolean,
    options: RabbitMqRaftProposalOptions,
  ): Promise<RabbitMqRaftMembershipChangeResult> {
    const raftId = this.owner.raftIdForMember(memberId);
    if (raftId === undefined) {
      throw new RangeError("Raft group member must belong to the configured cluster");
    }
    await this.start();
    const node = this.requireNode();
    let resultIndex: number | undefined;
    const operation = this.membershipChangeTail.then(async () => {
      await this.coreTail;
      this.stopTicking();
      try {
        const membershipOptions = {
          timeout: options.timeoutMs ?? DEFAULT_PROPOSAL_TIMEOUT_MS,
          abortSignal: options.abortSignal ?? this.closeController.signal,
        };
        if (add && options.membership === "promotable"
          && !node.peers.includes(raftId) && !node.learners.includes(raftId)) {
          resultIndex = (await node.addLearnerNode(raftId, membershipOptions)).index;
        } else if (add) {
          resultIndex = (await node.addNode(raftId, membershipOptions)).index;
        } else if (node.learners.includes(raftId)) {
          resultIndex = (await node.removeLearnerNode(raftId, membershipOptions)).index;
        } else {
          resultIndex = (await node.removeNode(raftId, membershipOptions)).index;
        }
      } finally {
        if (this.node === node && this.started && !this.closing && !this.closed) {
          this.startTicking(node);
        }
      }
    });
    this.membershipChangeTail = operation.then(() => undefined, () => undefined);
    try {
      await operation;
    } catch (error) {
      await node.status().catch(() => null);
      const isMember = node.peers.includes(raftId) || node.learners.includes(raftId);
      if (isMember === add) {
        const status = await node.status().catch(() => null);
        resultIndex = status?.commitIndex ?? 0;
      } else {
        throw error;
      }
    }
    return { index: resultIndex ?? 0, memberIds: this.memberIds };
  }

  async receiveRaft(messages: unknown[]): Promise<void> {
    if (this.closing || this.closed) {
      return;
    }
    if (!this.started || this.node === undefined) {
      if (this.pendingMessages.length < MAX_PENDING_MESSAGES_PER_GROUP) {
        this.pendingMessages.push(messages);
      }
      return;
    }
    // Messages that arrive while others are written to disk are then written together.
    this.receivedMessages.push(...messages);
    if (this.receiving) return;
    this.receiving = true;
    await this.enqueueCore(async () => {
      this.receiving = false;
      const received = this.receivedMessages;
      this.receivedMessages = [];
      await this.stepReceivedMessages(received);
    });
  }

  private async stepReceivedMessages(received: readonly unknown[]): Promise<void> {
    const memberIds = this.memberIds;
    const messages = received.filter((message) => {
      const origin = readMessageOrigin(message);
      if (origin === undefined) return true;
      const originMemberId = this.owner.memberForRaftId(origin);
      return originMemberId !== undefined && memberIds.includes(originMemberId);
    });
    const errors = await this.requireNode().stepMany(messages);
    this.startTickingIfMember(this.requireNode());
    const failed = errors.findIndex((error) => error !== undefined);
    if (failed === -1) return;
    const nameOf = (raftId: string | undefined, fallback: string): string => (
      raftId === undefined ? fallback : this.owner.memberForRaftId(raftId) ?? raftId
    );
    throw new RabbitMqRaftGroupError(
      "Raft group " + this.groupId + " rejected a message from "
        + nameOf(readMessageOrigin(messages[failed]), "unknown")
        + " to " + nameOf(readMessageDestination(messages[failed]), this.nodeId)
        + " with members [" + this.memberIds.join(",") + "] and learners [" + this.learnerIds.join(",") + "]: "
        + errors[failed]!.message,
    );
  }

  async handleClientRequest(
    command: ProposalData,
    timeoutMs: number,
    requestId?: string,
  ): Promise<RabbitMqRaftProposalResult> {
    const options = { timeoutMs, ...(requestId === undefined ? {} : { requestId }) };
    await this.start();
    const status = await this.status();
    if (status === null) {
      throw new RabbitMqRaftGroupError("Raft group is not ready");
    }
    if (status.role === "leader") {
      return this.proposeLocally(command, options);
    }
    const leaderRaftId = status.lead;
    if (leaderRaftId === null || leaderRaftId === undefined) {
      throw new RabbitMqRaftNotLeaderError(undefined);
    }
    const leaderId = this.owner.memberForRaftId(leaderRaftId);
    if (leaderId === undefined) {
      throw new RabbitMqRaftNotLeaderError(undefined);
    }
    if (leaderId === this.nodeId) {
      return this.proposeLocally(command, options);
    }
    throw new RabbitMqRaftNotLeaderError(leaderId);
  }

  registerNode(node: RaftNode): void {
    this.node = node;
  }

  close(): Promise<void> {
    if (this.closed) {
      return Promise.resolve();
    }
    if (this.closeOperation !== undefined) {
      return this.closeOperation;
    }
    this.closing = true;
    if (this.leaderTransferRetryTimer !== undefined) {
      clearTimeout(this.leaderTransferRetryTimer);
      this.leaderTransferRetryTimer = undefined;
    }
    this.desiredLeaderMemberId = undefined;
    this.closeController.abort(new RabbitMqRaftGroupError("Raft group is closing"));
    const operation = this.closeResources();
    this.closeOperation = operation;
    const finalize = (): void => {
      this.closed = true;
      this.owner.unregisterGroup(this.groupId, this);
      if (this.closeOperation === operation) {
        this.closeOperation = undefined;
      }
    };
    void operation.then(finalize, finalize);
    return operation;
  }

  async closeAndDeleteStorage(): Promise<void> {
    const storagePath = this.storagePath;
    await this.close();
    if (storagePath === undefined) {
      return;
    }
    await Promise.all([
      rm(storagePath, { force: true }),
      rm(storagePath + "-wal", { force: true }),
      rm(storagePath + "-shm", { force: true }),
    ]);
    this.storagePath = undefined;
  }

  private async startResources(): Promise<void> {
    await mkdir(this.owner.groupDataDirectory(), { recursive: true });
    const storagePath = join(
      this.owner.groupDataDirectory(),
      "rabbitmq-raft-" + this.owner.groupClusterId().slice(0, 16) + "-"
        + createHash("sha256").update(this.groupId).digest("hex").slice(0, 16) + ".sqlite",
    );
    this.storagePath = storagePath;
    const storage = new SqliteStorage({ file: storagePath });
    storage.open();
    this.storage = storage;
    try {
      const bootstrapMemberIds = persistGroupConfiguration(
        storage,
        this.owner.groupClusterId(),
        this.groupId,
        this.configuredMemberIds,
      );
      await this.replayAppliedCommands(storage);
      const node = new RaftNode({
        id: this.owner.raftIdForMember(this.nodeId) as string,
        peers: bootstrapMemberIds
          .map((memberId) => this.owner.raftIdForMember(memberId) as string)
          .sort(compareStrings),
        electionTick: this.options.electionTick ?? DEFAULT_ELECTION_TICK,
        heartbeatTick: this.options.heartbeatTick ?? DEFAULT_HEARTBEAT_TICK,
        preVote: true,
        checkQuorum: true,
        tickIntervalMs: 0,
        transport: this.owner.createTransport(this),
        storage,
        apply: async (entry: RaftEntry) => {
          const entryType = Number((entry as RaftEntry & { readonly entryType?: unknown }).entryType ?? 0);
          if (entryType === 1 || entryType === 2) {
            return;
          }
          if (entry.data === undefined) {
            return;
          }
          const data = Buffer.from(entry.data, "base64");
          const index = numericRaftIndex(entry.index);
          const term = numericRaftIndex(entry.term);
          if (!this.recordAppliedCommand(storage, index, term, data)) {
            return;
          }
          const committedCommand = unwrapProposalCommand(data);
          const proposal = committedCommand.requestId === undefined
            ? undefined
            : this.pendingProposals.get(committedCommand.requestId);
          const watcher = committedCommand.requestId === undefined
            ? undefined
            : this.watchedRequests.get(committedCommand.requestId);
          if (committedCommand.requestId !== undefined && this.isRepeatedRequest(committedCommand.requestId)) {
            proposal?.resolve({ index, term, value: RABBITMQ_RAFT_REPEATED_COMMAND });
            return;
          }
          try {
            const value = await this.options.onApply(committedCommand.command, {
              index,
              term,
              ...(proposal === undefined && watcher === undefined ? {} : { awaited: true }),
            });
            if (proposal !== undefined && value !== undefined && !isRabbitMqRaftAppliedValue(value)) {
              throw new RabbitMqRaftGroupError("Raft apply results must be JSON-safe values");
            }
            const result = {
              index,
              term,
              ...(value === undefined ? {} : { value: value as RabbitMqRaftAppliedValue }),
            };
            proposal?.resolve(result);
            watcher?.resolve(result);
          } catch (error) {
            proposal?.reject(toError(error));
            watcher?.reject(toError(error));
            throw error;
          }
        },
        onStateUpdate: (snapshot: RaftSnapshot) => {
          this.handleRaftStateUpdate(snapshot);
        },
      });
      this.node = node;
      await node.start();
      this.started = true;
      const pending = this.pendingMessages.splice(0);
      for (const messages of pending) {
        await this.receiveRaft(messages);
      }
      this.startTickingIfMember(node);
      const membershipDeadline = Date.now() + DEFAULT_PROPOSAL_TIMEOUT_MS;
      while (!sameMemberIds(this.memberIds, this.configuredMemberIds)) {
        if (Date.now() >= membershipDeadline) {
          throw new RabbitMqRaftGroupError("Raft group membership does not match its configured membership");
        }
        await this.enqueueCore(() => node.manualTick());
        await new Promise<void>((resolveDelay) => setTimeout(resolveDelay, 25));
      }
    } catch (error) {
      if (this.tickTimer !== undefined) {
        clearInterval(this.tickTimer);
        this.tickTimer = undefined;
      }
      this.started = false;
      const node = this.node;
      if (node !== undefined) {
        await node.stop().catch(() => undefined);
      }
      storage.close();
      this.storage = undefined;
      this.node = undefined;
      throw error;
    }
  }

  private async replayAppliedCommands(storage: SqliteStorage): Promise<void> {
    const database = storage.getDb() as DatabaseSync;
    database.exec(`
      CREATE TABLE IF NOT EXISTS rabbitmq_applied_commands(
        idx INTEGER PRIMARY KEY,
        term INTEGER NOT NULL,
        data BLOB NOT NULL
      );
    `);
    const rows = database
      .prepare("SELECT idx, term, data FROM rabbitmq_applied_commands ORDER BY idx ASC")
      .all() as Array<Record<string, unknown>>;
    for (const row of rows) {
      const index = parseStoredRaftIndex(row.idx);
      const term = parseStoredRaftIndex(row.term);
      const data = row.data instanceof Uint8Array ? Buffer.from(row.data) : undefined;
      if (index < 1 || data === undefined) {
        throw new RabbitMqRaftGroupError("Raft application log contains an invalid record");
      }
      const { command, requestId } = unwrapProposalCommand(data);
      if (requestId !== undefined && this.isRepeatedRequest(requestId)) continue;
      await this.options.onApply(command, { index, term, replayed: true });
    }
  }

  private recordAppliedCommand(
    storage: SqliteStorage,
    index: number,
    term: number,
    data: Buffer,
  ): boolean {
    const database = storage.getDb() as DatabaseSync;
    const existing = database.prepare(
      "SELECT term, data FROM rabbitmq_applied_commands WHERE idx = ?",
    ).get(index) as Record<string, unknown> | undefined;
    if (existing !== undefined) {
      const existingData = existing.data instanceof Uint8Array ? Buffer.from(existing.data) : undefined;
      if (parseStoredRaftIndex(existing.term) !== term || existingData === undefined || !existingData.equals(data)) {
        throw new RabbitMqRaftGroupError("Raft application log conflicts with an applied command");
      }
      return false;
    }
    database.prepare(
      "INSERT INTO rabbitmq_applied_commands(idx, term, data) VALUES (?, ?, ?)",
    ).run(index, term, data);
    return true;
  }

  private async closeResources(): Promise<void> {
    if (this.startOperation !== undefined) {
      await this.startOperation.catch(() => undefined);
    }
    if (this.tickTimer !== undefined) {
      clearInterval(this.tickTimer);
      this.tickTimer = undefined;
    }
    await this.coreTail;
    const node = this.node;
    if (node !== undefined && this.started) {
      await node.stop();
    }
    this.started = false;
    this.storage?.close();
    this.storage = undefined;
    this.node = undefined;
  }

  private scheduleLeaderTransfer(): void {
    if (
      this.desiredLeaderMemberId === undefined
      || this.leaderTransferScheduled
      || this.closing
      || this.closed
    ) {
      return;
    }
    this.leaderTransferScheduled = true;
    void this.coreTail.then(() => {
      this.leaderTransferScheduled = false;
      return this.tryTransferLeadership();
    }).catch(() => {
      this.leaderTransferScheduled = false;
      this.scheduleLeaderTransferRetry();
    });
  }

  private handleRaftStateUpdate(snapshot: RaftSnapshot): void {
    if (snapshot.role !== "leader" && this.pendingProposals.size > 0) {
      // Their callers find out from the next leader what became of them.
      for (const proposal of [...this.pendingProposals.values()]) {
        if (proposal.repeatable) proposal.reject(new RabbitMqRaftLeadershipLostError());
      }
    }
    const desiredLeaderMemberId = this.desiredLeaderMemberId;
    if (desiredLeaderMemberId === undefined) {
      return;
    }
    const desiredLeaderRaftId = this.owner.raftIdForMember(desiredLeaderMemberId);
    if (desiredLeaderRaftId === undefined) {
      this.desiredLeaderMemberId = undefined;
      return;
    }
    if (
      (snapshot.role === "leader" && snapshot.id === desiredLeaderRaftId)
      || snapshot.lead === desiredLeaderRaftId
    ) {
      this.desiredLeaderMemberId = undefined;
      if (this.leaderTransferRetryTimer !== undefined) {
        clearTimeout(this.leaderTransferRetryTimer);
        this.leaderTransferRetryTimer = undefined;
      }
      return;
    }
    if (snapshot.role === "leader") {
      this.scheduleLeaderTransfer();
    }
  }

  private async tryTransferLeadership(): Promise<void> {
    const desiredLeaderMemberId = this.desiredLeaderMemberId;
    const node = this.node;
    if (
      desiredLeaderMemberId === undefined
      || node === undefined
      || !this.started
      || this.closing
      || this.closed
      || this.leaderTransferInFlight
    ) {
      return;
    }
    this.leaderTransferInFlight = true;
    try {
      const status = await node.status();
      const targetRaftId = this.owner.raftIdForMember(desiredLeaderMemberId);
      if (targetRaftId === undefined) {
        this.desiredLeaderMemberId = undefined;
        return;
      }
      if (
        status === null
        || status.lead === targetRaftId
        || (status.role === "leader" && this.owner.raftIdForMember(this.nodeId) === targetRaftId)
      ) {
        this.desiredLeaderMemberId = undefined;
        return;
      }
      if (status.role !== "leader") {
        return;
      }
      await node.transferLeadership(targetRaftId, this.desiredLeaderTimeoutMs);
      if (this.desiredLeaderMemberId === desiredLeaderMemberId) {
        this.desiredLeaderMemberId = undefined;
      }
    } catch {
      this.scheduleLeaderTransferRetry();
    } finally {
      this.leaderTransferInFlight = false;
    }
  }

  private scheduleLeaderTransferRetry(): void {
    if (
      this.desiredLeaderMemberId === undefined
      || this.leaderTransferRetryTimer !== undefined
      || this.closing
      || this.closed
    ) {
      return;
    }
    this.leaderTransferRetryTimer = setTimeout(() => {
      this.leaderTransferRetryTimer = undefined;
      this.scheduleLeaderTransfer();
    }, 1000);
    this.leaderTransferRetryTimer.unref();
  }

  private async proposeLocally(
    command: ProposalData,
    options: RabbitMqRaftProposalOptions,
  ): Promise<RabbitMqRaftProposalResult> {
    if (this.closing || this.closed) {
      throw new RabbitMqRaftGroupError("Raft group is closing");
    }
    const requestId = options.requestId ?? createRabbitMqRaftRequestId();
    const pending = this.pendingProposals.get(requestId);
    if (pending !== undefined) return pending.promise;
    const timeoutMs = options.timeoutMs ?? DEFAULT_PROPOSAL_TIMEOUT_MS;
    const signal = options.abortSignal === undefined
      ? this.closeController.signal
      : AbortSignal.any([options.abortSignal, this.closeController.signal]);
    signal.throwIfAborted();
    let resolveResult: (result: RabbitMqRaftProposalResult) => void = () => undefined;
    let rejectResult: (error: Error) => void = () => undefined;
    const promise = new Promise<RabbitMqRaftProposalResult>((resolve, reject) => {
      resolveResult = resolve;
      rejectResult = reject;
    });
    const finish = (): void => {
      clearTimeout(timer);
      signal.removeEventListener("abort", onAbort);
      this.pendingProposals.delete(requestId);
    };
    const reject = (error: Error): void => {
      finish();
      rejectResult(error);
    };
    const onAbort = (): void => reject(Object.assign(new Error("Operation aborted"), { code: "AbortError" }));
    const timer = setTimeout(
      () => reject(Object.assign(new Error("Operation timed out"), { code: "Timeout" })),
      timeoutMs,
    );
    signal.addEventListener("abort", onAbort, { once: true });
    const proposal: PendingProposal = {
      requestId,
      promise,
      repeatable: options.requestId !== undefined,
      command: wrapProposalCommand(requestId, command),
      resolve: (result) => {
        finish();
        resolveResult(result);
      },
      reject,
    };
    this.pendingProposals.set(requestId, proposal);
    this.unwrittenProposals.push(proposal);
    this.scheduleProposalWrite();
    return promise;
  }

  /** Reports the result of a command when this member applies it, whichever member was the leader. */
  watchRequest(requestId: string): { readonly applied: Promise<RabbitMqRaftProposalResult>; stop(): void } {
    const applied = new Promise<RabbitMqRaftProposalResult>((resolve, reject) => {
      this.watchedRequests.set(requestId, { resolve, reject });
    });
    return { applied, stop: () => this.watchedRequests.delete(requestId) };
  }

  /** Whether the group has applied a command with this ID before. The same on every member. */
  private isRepeatedRequest(requestId: string): boolean {
    if (this.appliedRequests.has(requestId)) return true;
    this.appliedRequests.add(requestId);
    if (this.appliedRequests.size > REMEMBERED_REQUESTS) {
      for (const oldest of this.appliedRequests) {
        this.appliedRequests.delete(oldest);
        break;
      }
    }
    return false;
  }

  /** Writes the waiting proposals together. Those that arrive during the write go into the next one. */
  private scheduleProposalWrite(): void {
    if (this.proposalWrite !== undefined || this.unwrittenProposals.length === 0) return;
    this.proposalWrite = this.enqueueCore(async () => {
      this.proposalWrite = undefined;
      const proposals = this.takeProposalsToWrite();
      this.scheduleProposalWrite();
      try {
        const node = this.requireNode();
        const status = await node.status();
        if (status?.role !== "leader") {
          throw new RabbitMqRaftNotLeaderError(status?.lead == null
            ? undefined
            : this.owner.memberForRaftId(status.lead));
        }
        const errors = await node.proposeMany(proposals.map((proposal) => proposal.command));
        errors.forEach((error, index) => {
          if (error !== undefined) proposals[index]!.reject(error);
        });
      } catch (error) {
        for (const proposal of proposals) proposal.reject(toError(error));
      }
    });
  }

  private takeProposalsToWrite(): PendingProposal[] {
    let count = 0;
    let bytes = 0;
    while (count < this.unwrittenProposals.length && count < MAX_PROPOSALS_PER_WRITE) {
      bytes += this.unwrittenProposals[count]!.command.byteLength;
      if (count > 0 && bytes > MAX_PROPOSAL_BYTES_PER_WRITE) break;
      count += 1;
    }
    return this.unwrittenProposals.splice(0, count).filter((proposal) => (
      this.pendingProposals.has(proposal.requestId)
    ));
  }

  /** Resolves when this node has applied the entry with this index. */
  async waitUntilApplied(index: number, timeoutMs = DEFAULT_PROPOSAL_TIMEOUT_MS): Promise<void> {
    await this.requireNode().waitForCommit(index, {
      localApply: true,
      timeout: timeoutMs,
      abortSignal: this.closeController.signal,
    });
  }

  private async proposeThroughLeader(
    leaderId: string,
    command: ProposalData,
    options: RabbitMqRaftProposalOptions,
  ): Promise<RabbitMqRaftProposalResult> {
    const result = await this.owner.forwardToLeader(this.groupId, leaderId, command, options);
    await this.requireNode().waitForCommit(result.index, {
      localApply: true,
      timeout: options.timeoutMs ?? DEFAULT_PROPOSAL_TIMEOUT_MS,
      abortSignal: options.abortSignal === undefined
        ? this.closeController.signal
        : AbortSignal.any([options.abortSignal, this.closeController.signal]),
    });
    return result;
  }

  private requireNode(): RaftNode {
    if (this.node === undefined || !this.started) {
      throw new RabbitMqRaftGroupError("Raft group is not started");
    }
    return this.node;
  }

  private startTicking(node: RaftNode): void {
    if (this.tickTimer !== undefined || this.closing || this.closed) {
      return;
    }
    const firstCandidate = this.options.firstCandidate ?? this.configuredMemberIds[0];
    if (firstCandidate === this.nodeId) this.earlyCandidacies = MAX_EARLY_CANDIDACIES;
    const tick = (): void => {
      if (this.tickPending || this.closing || this.closed) {
        return;
      }
      const now = Date.now();
      this.tickPending = true;
      void this.enqueueCore(async () => {
        await node.manualTick();
        await this.standForEarlyElection(node);
      }).catch((error: unknown) => {
        this.owner.report(toError(error));
      }).finally(() => {
        this.tickPending = false;
      });
      if (node.learners.length > 0
        && now - this.lastLearnerPromotionCheck >= 1_000
        && !this.learnerPromotionPending) {
        this.lastLearnerPromotionCheck = now;
        this.learnerPromotionPending = true;
        void this.promoteCaughtUpLearners(node).catch((error: unknown) => {
          this.owner.report(toError(error));
        }).finally(() => {
          this.learnerPromotionPending = false;
        });
      }
    };
    this.tickTimer = setInterval(tick, this.options.tickIntervalMs ?? DEFAULT_TICK_INTERVAL_MS);
    this.tickTimer.unref();
    tick();
  }

  /**
   * Without this a new group would wait one or two seconds for the first election timeout. Members
   * that hear from a leader ignore the request, so it cannot disturb a group that works.
   */
  private async standForEarlyElection(node: RaftNode): Promise<void> {
    if (this.earlyCandidacies === 0) return;
    const raftId = this.owner.raftIdForMember(this.nodeId);
    const status = await node.status();
    if (status === null || raftId === undefined || !node.peers.includes(raftId)
      || status.role === "leader" || status.lead != null) {
      this.earlyCandidacies = 0;
      return;
    }
    this.earlyCandidacies -= 1;
    // The other members get some time to answer.
    if (this.earlyCandidacies % 2 === 1) await node.campaign();
  }

  private stopTicking(): void {
    if (this.tickTimer !== undefined) {
      clearInterval(this.tickTimer);
      this.tickTimer = undefined;
    }
  }

  private startTickingIfMember(node: RaftNode): void {
    const raftId = this.owner.raftIdForMember(this.nodeId);
    if (raftId !== undefined && (node.peers.includes(raftId) || node.learners.includes(raftId))) {
      this.startTicking(node);
    }
  }

  private async promoteCaughtUpLearners(node: RaftNode): Promise<void> {
    if (this.closing || this.closed || this.node !== node || !this.started) return;
    const status = await this.enqueueCore(() => node.status());
    if (status?.role !== "leader" || node.learners.length === 0) return;
    for (const raftId of [...node.learners]) {
      const memberId = this.owner.memberForRaftId(raftId);
      if (memberId === undefined) continue;
      try {
        const snapshot = await this.owner.queryManagementSnapshot(memberId, {
          collection: "raft-group-status",
          groupId: this.groupId,
          offset: 0,
          limit: 1,
        });
        if (!isRecord(snapshot) || !isRecord(snapshot.status)
          || typeof snapshot.status.lastApplied !== "number"
          || snapshot.status.lastApplied < status.commitIndex) {
          continue;
        }
        await this.changeMember(memberId, true, { membership: "voter" });
      } catch (error) {
        if (!this.closing && !this.closed) this.owner.report(toError(error));
      }
      if (this.closing || this.closed || this.node !== node) return;
    }
  }

  private enqueueCore<T>(operation: () => Promise<T>): Promise<T> {
    const pending = this.coreTail.then(operation);
    this.coreTail = pending.then(() => undefined, () => undefined);
    return pending;
  }
}

function persistGroupConfiguration(
  storage: SqliteStorage,
  clusterId: string,
  groupId: string,
  memberIds: readonly string[],
): readonly string[] {
  const database = storage.getDb() as DatabaseSync;
  database.exec(`
    CREATE TABLE IF NOT EXISTS rabbitmq_group_configuration (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      cluster_id TEXT NOT NULL,
      group_id TEXT NOT NULL,
      member_ids TEXT NOT NULL
    )
  `);
  database.exec("BEGIN IMMEDIATE");
  try {
    const memberIdsJson = JSON.stringify(memberIds);
    const existing = database.prepare(
      "SELECT cluster_id AS clusterId, group_id AS groupId, member_ids AS memberIds "
        + "FROM rabbitmq_group_configuration WHERE id = 1",
    ).get() as {
      readonly clusterId: string;
      readonly groupId: string;
      readonly memberIds: string;
    } | undefined;
    if (existing === undefined) {
      database.prepare(
        "INSERT INTO rabbitmq_group_configuration (id, cluster_id, group_id, member_ids) "
          + "VALUES (1, ?, ?, ?)",
      ).run(clusterId, groupId, memberIdsJson);
    } else if (existing.clusterId !== clusterId || existing.groupId !== groupId) {
      throw new RabbitMqRaftGroupError(
        "Raft group identity does not match its persisted configuration",
      );
    }
    database.exec("COMMIT");
    if (existing === undefined) {
      return [...memberIds];
    }
    let persistedMemberIds: unknown;
    try {
      persistedMemberIds = JSON.parse(existing.memberIds) as unknown;
    } catch {
      throw new RabbitMqRaftGroupError("Raft group bootstrap membership is invalid");
    }
    if (!Array.isArray(persistedMemberIds) || persistedMemberIds.length === 0
      || !persistedMemberIds.every((memberId) => typeof memberId === "string")) {
      throw new RabbitMqRaftGroupError("Raft group bootstrap membership is invalid");
    }
    return persistedMemberIds;
  } catch (error) {
    try {
      database.exec("ROLLBACK");
    } catch {
      // The transaction may already have been rolled back by SQLite.
    }
    throw error;
  }
}

function validateNodeOptions(options: RabbitMqRaftNodeOptions): void {
  validateName(options.nodeId, "nodeId");
  if (options.dataDirectory.trim().length === 0) {
    throw new RangeError("dataDirectory must be a non-empty path");
  }
  if (Buffer.byteLength(options.secret) < 32) {
    throw new RangeError("Raft cluster secrets must contain at least 32 bytes");
  }
  if (options.members.length === 0) {
    throw new RangeError("Raft nodes require at least one member");
  }
  const ids = new Set<string>();
  const addresses = new Set<string>();
  for (const member of options.members) {
    validateName(member.id, "cluster member ID");
    if (member.host.trim().length === 0) {
      throw new RangeError("cluster member hosts must be non-empty");
    }
    validateBoundedInteger(member.port, 1, 65_535, "cluster member port");
    if (ids.has(member.id)) {
      throw new RangeError("cluster member IDs must be unique");
    }
    const address = member.host.toLowerCase() + ":" + member.port;
    if (addresses.has(address)) {
      throw new RangeError("cluster member addresses must be unique");
    }
    ids.add(member.id);
    addresses.add(address);
  }
  if (!ids.has(options.nodeId)) {
    throw new RangeError("Raft members must include the local node");
  }
  if (options.tls.key === undefined || options.tls.cert === undefined || options.tls.ca === undefined) {
    throw new TypeError("Raft TLS requires a private key, certificate, and trusted CA");
  }
  validateBoundedInteger(options.maxFrameBytes ?? DEFAULT_MAX_FRAME_BYTES, 1024, 64 * 1024 * 1024, "maxFrameBytes");
}

function validateGroupOptions(options: RabbitMqRaftGroupOptions): void {
  validateName(options.groupId, "groupId");
  validateBoundedInteger(options.electionTick ?? DEFAULT_ELECTION_TICK, 2, 0x7fff_ffff, "electionTick");
  validateBoundedInteger(options.heartbeatTick ?? DEFAULT_HEARTBEAT_TICK, 1, 0x7fff_ffff, "heartbeatTick");
  validateBoundedInteger(options.tickIntervalMs ?? DEFAULT_TICK_INTERVAL_MS, 1, 60_000, "tickIntervalMs");
  if (options.heartbeatTick !== undefined && options.electionTick !== undefined
    && options.heartbeatTick >= options.electionTick) {
    throw new RangeError("heartbeatTick must be less than electionTick");
  }
}

function validateName(value: string, name: string): void {
  if (value.trim().length === 0 || value.length > 255) {
    throw new RangeError(name + " must contain between 1 and 255 characters");
  }
}

function validateBoundedInteger(value: number, minimum: number, maximum: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum) {
    throw new RangeError(name + " must be an integer from " + minimum + " to " + maximum);
  }
}

function toRaftNodeId(nodeId: string): string {
  const value = createHash("sha256").update(nodeId).digest().readBigUInt64BE(0);
  return (value === 0n ? 1n : value).toString();
}

function numericRaftIndex(value: number | string | undefined): number {
  if (value === undefined) {
    return 0;
  }
  const numeric = Number(value);
  return Number.isSafeInteger(numeric) && numeric >= 0 ? numeric : 0;
}

function compareStrings(left: string, right: string): number {
  if (left < right) {
    return -1;
  }
  if (left > right) {
    return 1;
  }
  return 0;
}

function sameMemberIds(left: readonly string[], right: readonly string[]): boolean {
  if (left.length !== right.length) {
    return false;
  }
  const sortedLeft = [...left].sort(compareStrings);
  const sortedRight = [...right].sort(compareStrings);
  return sortedLeft.every((memberId, index) => memberId === sortedRight[index]);
}

function readMessageDestination(message: unknown): string | undefined {
  if (message === null || typeof message !== "object" || !("to" in message)) {
    return undefined;
  }
  const destination = (message as { to?: unknown }).to;
  return destination === undefined || destination === null ? undefined : String(destination);
}

function readMessageOrigin(message: unknown): string | undefined {
  if (message === null || typeof message !== "object" || !("from" in message)) {
    return undefined;
  }
  const origin = (message as { from?: unknown }).from;
  return origin === undefined || origin === null ? undefined : String(origin);
}

function isSoleConnectionProbe(value: unknown): value is RabbitMqAmqp10SoleConnectionProbe {
  if (value === null || typeof value !== "object") return false;
  const probe = value as Partial<RabbitMqAmqp10SoleConnectionProbe>;
  return typeof probe.connectionId === "string"
    && typeof probe.containerId === "string"
    && typeof probe.username === "string"
    && typeof probe.virtualHost === "string";
}

function encodeProposalData(data: ProposalData): ClientEnvelope["command"] {
  if (typeof data === "string") {
    return { encoding: "utf8", data };
  }
  if (data instanceof ArrayBuffer) {
    return { encoding: "base64", data: Buffer.from(data).toString("base64") };
  }
  return {
    encoding: "base64",
    data: Buffer.from(data.buffer, data.byteOffset, data.byteLength).toString("base64"),
  };
}

function decodeProposalData(data: ClientEnvelope["command"]): ProposalData {
  if (data.encoding === "utf8") {
    return data.data;
  }
  return Buffer.from(data.data, "base64");
}

function wrapProposalCommand(requestId: string, command: ProposalData): Buffer {
  const requestIdBytes = Buffer.from(requestId, "ascii");
  if (requestIdBytes.byteLength !== 32 || !/^[0-9a-f]{32}$/.test(requestId)) {
    throw new RabbitMqRaftGroupError("Raft proposal request ID is invalid");
  }
  const commandBytes = typeof command === "string"
    ? Buffer.from(command, "utf8")
    : command instanceof ArrayBuffer
      ? Buffer.from(command)
      : Buffer.from(command.buffer, command.byteOffset, command.byteLength);
  return Buffer.concat([PROPOSAL_COMMAND_MARKER, requestIdBytes, commandBytes]);
}

function unwrapProposalCommand(data: Buffer): {
  readonly command: Buffer;
  readonly requestId?: string;
} {
  const requestIdEnd = PROPOSAL_COMMAND_MARKER.byteLength + 32;
  if (data.byteLength < requestIdEnd
    || !data.subarray(0, PROPOSAL_COMMAND_MARKER.byteLength).equals(PROPOSAL_COMMAND_MARKER)) {
    return { command: data };
  }
  const requestId = data.subarray(PROPOSAL_COMMAND_MARKER.byteLength, requestIdEnd).toString("ascii");
  if (!/^[0-9a-f]{32}$/.test(requestId)) {
    return { command: data };
  }
  return {
    command: data.subarray(requestIdEnd),
    requestId,
  };
}

function isRabbitMqRaftAppliedValue(
  value: unknown,
  ancestors = new WeakSet<object>(),
): value is RabbitMqRaftAppliedValue {
  if (value === null || typeof value === "string" || typeof value === "boolean") {
    return true;
  }
  if (typeof value === "number") {
    return Number.isFinite(value);
  }
  if (typeof value !== "object") {
    return false;
  }
  if (ancestors.has(value)) {
    return false;
  }
  ancestors.add(value);
  const valid = Array.isArray(value)
    ? value.every((item) => isRabbitMqRaftAppliedValue(item, ancestors))
    : (Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null)
      && Object.keys(value).every((key) => isRabbitMqRaftAppliedValue(
        (value as Record<string, unknown>)[key],
        ancestors,
      ));
  ancestors.delete(value);
  return valid;
}

function isRabbitMqRaftProposalResult(value: unknown): value is RabbitMqRaftProposalResult {
  if (value === null || typeof value !== "object") {
    return false;
  }
  const result = value as Record<string, unknown>;
  return Number.isSafeInteger(result.index)
    && Number.isSafeInteger(result.term)
    && (!Object.hasOwn(result, "value") || isRabbitMqRaftAppliedValue(result.value));
}

/**
 * Whether the same operation may succeed later. The failed one may still have been carried out:
 * a command that must not be applied twice is proposed again under the same request ID.
 */
export function isTransientRaftError(error: unknown): boolean {
  if (error instanceof RabbitMqRaftNotLeaderError) {
    return true;
  }
  if (error instanceof RabbitMqRaftGroupUnavailableError) {
    return true;
  }
  if (!(error instanceof Error)) {
    return false;
  }
  if (error.message.includes("timed out")
    || error.message.includes("closed the request")
    || error.message.includes(LEADERSHIP_LOST_MESSAGE)) {
    return true;
  }
  return isRecord(error) && typeof error.code === "string"
    && ["ECONNREFUSED", "ECONNRESET", "EPIPE", "ETIMEDOUT", "ENETUNREACH", "EHOSTUNREACH"].includes(error.code);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isRabbitMqRaftManagementSnapshotQuery(value: unknown): value is RabbitMqRaftManagementSnapshotQuery {
  if (!isRecord(value)) return false;
  const collectionValid = value.collection === "connections"
    || value.collection === "publishers"
    || value.collection === "consumers"
    || (value.collection === "raft-group-status"
      && typeof value.groupId === "string"
      && value.groupId.length > 0)
    || (value.collection === "node-status"
      && (value.telemetry === undefined || typeof value.telemetry === "boolean"))
    || (value.collection === "quorum-queue-status"
      && typeof value.vhost === "string"
      && typeof value.queueName === "string"
      && value.queueName.length > 0
      && typeof value.groupId === "string"
      && value.groupId.length > 0)
    || (value.collection === "vhost-connection-leases"
      && typeof value.vhost === "string"
      && value.vhost.length > 0
      && typeof value.transitionId === "string"
      && value.transitionId.length > 0)
    || (value.collection === "user-limit-leases"
      && typeof value.username === "string"
      && value.username.length > 0
      && (value.leaseKind === "connection" || value.leaseKind === "channel")
      && typeof value.transitionId === "string"
      && value.transitionId.length > 0);
  return collectionValid
    && Number.isSafeInteger(value.offset)
    && (value.offset as number) >= 0
    && Number.isSafeInteger(value.limit)
    && (value.limit as number) >= 1
    && (value.limit as number) <= 256;
}

function parseStoredRaftIndex(value: unknown): number {
  const index = typeof value === "number"
    ? value
    : typeof value === "string" && /^\d+$/.test(value)
      ? Number(value)
      : 0;
  return Number.isSafeInteger(index) && index >= 0 ? index : 0;
}

function listenTls(
  listener: ReturnType<typeof createTlsServer>,
  port: number,
  host: string,
): Promise<void> {
  return new Promise((resolveListen, rejectListen) => {
    listener.once("error", rejectListen);
    listener.listen(port, host, () => {
      listener.removeListener("error", rejectListen);
      resolveListen();
    });
  });
}

function isNonTransientNetworkError(error: unknown): boolean {
  if (!(error instanceof Error) || !("code" in error) || typeof error.code !== "string") {
    return true;
  }
  return !["ECONNREFUSED", "ECONNRESET", "EPIPE", "ETIMEDOUT", "ENETUNREACH", "EHOSTUNREACH"].includes(error.code);
}

function toError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}
