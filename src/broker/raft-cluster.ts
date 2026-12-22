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
  type WaitForCommitOptions,
} from "@distributed-cordis/raft-logic";
import { RabbitMqRaftGroupError } from '../error-definitions.js';
import type { RabbitMqAmqp10SoleConnectionProbe } from "./amqp10-sole-connection.js";


const RAFT_PROTOCOL_VERSION = 1;
const DEFAULT_MAX_FRAME_BYTES = 1024 * 1024;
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
  readonly onApply: (
    command: Buffer,
    metadata: { readonly index: number; readonly term: number; readonly replayed?: boolean },
  ) => void | RabbitMqRaftAppliedValue | Promise<void | RabbitMqRaftAppliedValue>;
  readonly electionTick?: number;
  readonly heartbeatTick?: number;
  readonly tickIntervalMs?: number;
}

export interface RabbitMqRaftProposalOptions {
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
  | StreamConnectionCloseResponseEnvelope;

interface SignedEnvelope {
  readonly payload: ClusterEnvelope;
  readonly signature: string;
}

export { RabbitMqRaftGroupError } from '../error-definitions.js';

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

  async sendRaftMessages(groupId: string, messages: unknown[]): Promise<void> {
    if (this.closing || this.closed) {
      return;
    }
    const group = this.groups.get(groupId);
    if (group === undefined) {
      throw new RabbitMqRaftGroupError("Raft group is not available on the local node");
    }
    const groups = new Map<string, unknown[]>();
    for (const message of messages) {
      const destination = readMessageDestination(message);
      if (destination === undefined || destination === this.raftIdForMember(this.nodeId)) {
        continue;
      }
      const memberId = this.memberForRaftId(destination);
      if (memberId === undefined) {
        throw new RabbitMqRaftGroupError("Raft message refers to an unknown cluster member");
      }
      const batch = groups.get(memberId) ?? [];
      batch.push(message);
      groups.set(memberId, batch);
    }
    await Promise.all([...groups].map(async ([memberId, batch]) => {
      try {
        await this.sendOneWay(memberId, {
          version: RAFT_PROTOCOL_VERSION,
          clusterId: this.clusterId,
          groupId,
          from: this.nodeId,
          kind: "raft",
          messages: batch,
        });
      } catch (error) {
        if (!this.closing && isNonTransientNetworkError(error)) {
          this.reportError(toError(error));
        }
      }
    }));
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
      return group.handleClientRequest(data, options.timeoutMs ?? DEFAULT_PROPOSAL_TIMEOUT_MS);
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
    let buffer = Buffer.alloc(0);
    let frameReceived = false;
    socket.on("data", (chunk: Buffer | string) => {
      if (frameReceived) {
        socket.destroy();
        return;
      }
      buffer = Buffer.concat([buffer, Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)]);
      if (buffer.byteLength < 4) {
        return;
      }
      const frameLength = buffer.readUInt32BE(0);
      if (frameLength === 0 || frameLength > this.maxFrameBytes) {
        socket.destroy();
        return;
      }
      if (buffer.byteLength < frameLength + 4) {
        return;
      }
      if (buffer.byteLength !== frameLength + 4) {
        socket.destroy();
        return;
      }
      frameReceived = true;
      void this.handleFrame(socket, buffer.subarray(4)).catch((error: unknown) => {
        this.reportError(toError(error));
        socket.destroy();
      });
    });
    socket.setTimeout(60_000, () => socket.destroy());
  }

  private async handleFrame(socket: TLSSocket, bytes: Buffer): Promise<void> {
    if (this.closing || this.closed) {
      socket.destroy();
      return;
    }
    const envelope = this.decodeEnvelope(bytes);
    if (envelope.kind === "sole-connection-probe") {
      const active = this.options.onSoleConnectionProbe?.(envelope.probe) ?? false;
      socket.end(this.encodeEnvelope({
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        from: this.nodeId,
        kind: "sole-connection-probe-response",
        requestId: envelope.requestId,
        active,
      }));
      return;
    }
    if (envelope.kind === "sole-connection-close") {
      const closed = await this.options.onSoleConnectionClose?.(envelope.probe) ?? false;
      socket.end(this.encodeEnvelope({
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        from: this.nodeId,
        kind: "sole-connection-close-response",
        requestId: envelope.requestId,
        closed,
      }));
      return;
    }
    if (envelope.kind === "management-snapshot-request") {
      const snapshot = envelope.query.collection === "raft-group-status"
        ? await this.groups.get(envelope.query.groupId)?.managementStatus() ?? null
        : await this.options.onManagementSnapshot?.(envelope.query) ?? null;
      if (!isRabbitMqRaftAppliedValue(snapshot)) {
        throw new RabbitMqRaftGroupError("Local management snapshot is not JSON-compatible");
      }
      socket.end(this.encodeEnvelope({
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        from: this.nodeId,
        kind: "management-snapshot-response",
        requestId: envelope.requestId,
        snapshot,
      }));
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
      socket.end(this.encodeEnvelope({
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        from: this.nodeId,
        kind: "quorum-replica-prepare-response",
        requestId: envelope.requestId,
        prepared,
        ...(message === undefined ? {} : { message }),
      }));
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
      socket.end(this.encodeEnvelope(response));
      return;
    }
    if (envelope.kind === "stream-connection-close") {
      const closed = await this.options.onStreamConnectionClose?.(envelope.virtualHost, envelope.connectionName) ?? false;
      socket.end(this.encodeEnvelope({
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        from: this.nodeId,
        kind: "stream-connection-close-response",
        requestId: envelope.requestId,
        closed,
      }));
      return;
    }
    if (envelope.kind === "raft") {
      const group = this.groups.get(envelope.groupId);
      if (group === undefined) {
        socket.end();
        return;
      }
      for (const message of envelope.messages) {
        const origin = readMessageOrigin(message);
        if (origin !== undefined && (
          this.memberForRaftId(origin) !== envelope.from
        )) {
          throw new RabbitMqRaftGroupError("Raft message origin does not match its authenticated peer");
        }
      }
      await group.receiveRaft(envelope.messages);
      socket.end();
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
      const result = await group.handleClientRequest(command, envelope.timeoutMs);
      socket.end(this.encodeEnvelope({
        version: RAFT_PROTOCOL_VERSION,
        clusterId: this.clusterId,
        groupId: envelope.groupId,
        from: this.nodeId,
        kind: "response",
        requestId: envelope.requestId,
        ok: true,
        result,
      }));
    } catch (error) {
      const leaderId = error instanceof RabbitMqRaftNotLeaderError ? error.leaderId : undefined;
      socket.end(this.encodeEnvelope({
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
      }));
      if (!(error instanceof RabbitMqRaftNotLeaderError) && leaderId === undefined) {
        this.reportError(toError(error));
      }
    }
  }

  private async sendOneWay(memberId: string, envelope: RaftEnvelope): Promise<void> {
    const member = this.membersById.get(memberId);
    if (member === undefined) {
      throw new RabbitMqRaftGroupError("Raft peer is not configured");
    }
    const socket = this.connectToMember(member);
    if (!this.trackSocket(socket)) {
      throw new Error("Raft node exceeded its active socket limit");
    }
    await new Promise<void>((resolveWrite, rejectWrite) => {
      let settled = false;
      let frameSent = false;
      let timeout: NodeJS.Timeout | undefined;
      const finish = (error?: Error): void => {
        if (settled) {
          return;
        }
        settled = true;
        if (timeout !== undefined) {
          clearTimeout(timeout);
        }
        socket.removeListener("error", onError);
        socket.removeListener("close", onClose);
        socket.removeListener("secureConnect", onSecureConnect);
        if (error === undefined) {
          resolveWrite();
        } else {
          rejectWrite(error);
        }
      };
      const onError = (error: Error): void => finish(error);
      const onClose = (): void => finish(frameSent
        ? undefined
        : new RabbitMqRaftGroupError("Raft peer closed before accepting a message"));
      const onSecureConnect = (): void => {
        try {
          const frame = this.encodeEnvelope(envelope);
          frameSent = true;
          socket.end(frame, (error?: Error | null) => {
            error === undefined || error === null ? finish() : finish(error);
          });
        } catch (error) {
          finish(toError(error));
        }
      };
      socket.once("error", onError);
      socket.once("close", onClose);
      socket.once("secureConnect", onSecureConnect);
      timeout = setTimeout(() => finish(new Error("Raft peer connection timed out")), 2000);
    }).finally(() => socket.destroy());
  }

  private async requestMember(
    member: RabbitMqRaftMember,
    envelope: ClientEnvelope
      | SoleConnectionProbeEnvelope
      | SoleConnectionCloseEnvelope
      | ManagementSnapshotRequestEnvelope
      | QuorumReplicaPrepareRequestEnvelope
      | MembershipChangeRequestEnvelope
      | StreamConnectionCloseRequestEnvelope,
    timeoutMs: number,
    abortSignal?: AbortSignal,
  ): Promise<ClusterEnvelope> {
    if (abortSignal?.aborted) {
      throw abortSignal.reason ?? new Error("Raft proposal was aborted");
    }
    const socket = this.connectToMember(member);
    if (!this.trackSocket(socket)) {
      throw new Error("Raft node exceeded its active socket limit");
    }
    const frame = await new Promise<Buffer>((resolveFrame, rejectFrame) => {
      let buffer = Buffer.alloc(0);
      let settled = false;
      const finish = (error?: Error, response?: Buffer) => {
        if (settled) {
          return;
        }
        settled = true;
        abortSignal?.removeEventListener("abort", onAbort);
        socket.destroy();
        if (error !== undefined) {
          rejectFrame(error);
        } else if (response !== undefined) {
          resolveFrame(response);
        } else {
          rejectFrame(new RabbitMqRaftGroupError("Raft leader closed the request without a response"));
        }
      };
      const onAbort = () => finish(abortSignal?.reason instanceof Error
        ? abortSignal.reason
        : new Error("Raft proposal was aborted"));
      abortSignal?.addEventListener("abort", onAbort, { once: true });
      socket.once("error", (error) => finish(error));
      socket.once("close", () => finish(new RabbitMqRaftGroupError("Raft leader closed the request without a response")));
      socket.once("secureConnect", () => socket.write(this.encodeEnvelope(envelope)));
      socket.on("data", (chunk: Buffer | string) => {
        buffer = Buffer.concat([buffer, Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)]);
        if (buffer.byteLength < 4) {
          return;
        }
        const frameLength = buffer.readUInt32BE(0);
        if (frameLength === 0 || frameLength > this.maxFrameBytes) {
          finish(new RabbitMqRaftGroupError("Raft leader response exceeded the frame limit"));
          return;
        }
        if (buffer.byteLength >= frameLength + 4) {
          if (buffer.byteLength !== frameLength + 4) {
            finish(new RabbitMqRaftGroupError("Raft leader returned trailing response data"));
            return;
          }
          finish(undefined, buffer.subarray(4));
        }
      });
      socket.setTimeout(timeoutMs, () => finish(new Error("Raft leader request timed out")));
    });
    return this.decodeEnvelope(frame);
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
    const signature = createHmac("sha256", this.options.secret).update(payload).digest("hex");
    const signed: SignedEnvelope = { payload: envelope, signature };
    const body = Buffer.from(JSON.stringify(signed));
    if (body.byteLength > this.maxFrameBytes) {
      throw new RabbitMqRaftGroupError("Raft message exceeded the configured frame limit");
    }
    const frame = Buffer.allocUnsafe(body.byteLength + 4);
    frame.writeUInt32BE(body.byteLength, 0);
    body.copy(frame, 4);
    return frame;
  }

  private decodeEnvelope(bytes: Buffer): ClusterEnvelope {
    let signed: SignedEnvelope;
    try {
      signed = JSON.parse(bytes.toString("utf8")) as SignedEnvelope;
    } catch {
      throw new RabbitMqRaftGroupError("Raft peer sent malformed JSON");
    }
    if (signed === null || typeof signed !== "object" || typeof signed.signature !== "string") {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid envelope");
    }
    const payload = signed.payload;
    if (payload === null || typeof payload !== "object") {
      throw new RabbitMqRaftGroupError("Raft peer sent an invalid payload");
    }
    const expectedSignature = createHmac("sha256", this.options.secret)
      .update(Buffer.from(JSON.stringify(payload)))
      .digest();
    const receivedSignature = Buffer.from(signed.signature, "hex");
    if (receivedSignature.byteLength !== expectedSignature.byteLength
      || !timingSafeEqual(receivedSignature, expectedSignature)) {
      throw new RabbitMqRaftGroupError("Raft peer message authentication failed");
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
    if (payload.kind !== "raft"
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
  private readonly pendingProposalResults = new Map<string, RabbitMqRaftAppliedValue | undefined>();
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
    await this.enqueueCore(async () => {
      for (const message of messages) {
        const origin = readMessageOrigin(message);
        if (origin !== undefined) {
          const originMemberId = this.owner.memberForRaftId(origin);
          if (originMemberId === undefined) {
            throw new RabbitMqRaftGroupError("Raft message origin is not a configured cluster member");
          }
          if (!this.memberIds.includes(originMemberId)) {
            continue;
          }
        }
        try {
          await this.requireNode().step(message);
        } catch (error) {
          const destination = readMessageDestination(message);
          const originMember = origin === undefined ? "unknown" : this.owner.memberForRaftId(origin) ?? origin;
          const destinationMember = destination === undefined
            ? this.nodeId
            : this.owner.memberForRaftId(destination) ?? destination;
          throw new RabbitMqRaftGroupError(
            "Raft group " + this.groupId + " rejected a message from " + originMember
              + " to " + destinationMember + " with members [" + this.memberIds.join(",") + "] and learners ["
              + this.learnerIds.join(",") + "]: "
              + (error instanceof Error ? error.message : String(error)),
          );
        }
      }
      this.startTickingIfMember(this.requireNode());
    });
  }

  async handleClientRequest(
    command: ProposalData,
    timeoutMs: number,
  ): Promise<RabbitMqRaftProposalResult> {
    await this.start();
    const status = await this.status();
    if (status === null) {
      throw new RabbitMqRaftGroupError("Raft group is not ready");
    }
    if (status.role === "leader") {
      return this.proposeLocally(command, { timeoutMs });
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
      return this.proposeLocally(command, { timeoutMs });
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
          const value = await this.options.onApply(committedCommand.command, {
            index,
            term,
          });
          if (committedCommand.requestId !== undefined
            && this.pendingProposalResults.has(committedCommand.requestId)) {
            if (value !== undefined && !isRabbitMqRaftAppliedValue(value)) {
              throw new RabbitMqRaftGroupError("Raft apply results must be JSON-safe values");
            }
            const appliedValue = value === undefined
              ? undefined
              : value as RabbitMqRaftAppliedValue;
            this.pendingProposalResults.set(committedCommand.requestId, appliedValue);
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
      const command = unwrapProposalCommand(data).command;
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
    const requestId = randomUUID().replaceAll("-", "");
    this.pendingProposalResults.set(requestId, undefined);
    try {
      const result = await this.enqueueCore(async () => {
        const node = this.requireNode();
        const before = await node.status();
        if (before?.role !== "leader") {
          const leaderId = before?.lead == null
            ? undefined
            : this.owner.memberForRaftId(before.lead);
          throw new RabbitMqRaftNotLeaderError(leaderId);
        }
        await node.propose(wrapProposalCommand(requestId, command));
        const after = await node.status();
        if (after === null) {
          throw new RabbitMqRaftGroupError("Raft node stopped while proposing a command");
        }
        return { index: after.lastLogIndex, term: after.term };
      });
      const waitOptions: WaitForCommitOptions = {
        localApply: true,
        timeout: options.timeoutMs ?? DEFAULT_PROPOSAL_TIMEOUT_MS,
        abortSignal: options.abortSignal === undefined
          ? this.closeController.signal
          : AbortSignal.any([options.abortSignal, this.closeController.signal]),
      };
      await this.requireNode().waitForCommit(result.index, waitOptions);
      const value = this.pendingProposalResults.get(requestId);
      return value === undefined ? result : { ...result, value };
    } finally {
      this.pendingProposalResults.delete(requestId);
    }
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
    this.tickTimer = setInterval(() => {
      if (this.tickPending || this.closing || this.closed) {
        return;
      }
      const now = Date.now();
      this.tickPending = true;
      void this.enqueueCore(() => node.manualTick()).catch((error: unknown) => {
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
    }, this.options.tickIntervalMs ?? DEFAULT_TICK_INTERVAL_MS);
    this.tickTimer.unref();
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
