export type NodeId = string;
export type RaftRole = 'leader' | 'candidate' | 'follower' | 'unknown';
export type ProposalData = Uint8Array | ArrayBuffer | string;

export interface RaftEntry {
  index?: number | string;
  term?: number | string;
  data?: string;
  [key: string]: unknown;
}

export interface RaftSnapshot {
  id: NodeId;
  role: RaftRole;
  term: number;
  lead: NodeId | null;
  commitIndex: number;
  lastApplied: number;
  lastLogIndex: number;
}

export interface RaftStatus extends RaftSnapshot {
  raft_state?: number;
  [key: string]: unknown;
}

export interface RaftTransport {
  send(fromId: NodeId, messages: unknown[]): Promise<void>;
  register?(node: RaftNode | ThreadedRaftNode): void;
  sendClientRequest?(leaderId: NodeId, data: ProposalData, options?: ClientRequestOptions): Promise<ProposalResult>;
}

export interface RaftStorage {
  initialState?(id: NodeId): Promise<Record<string, unknown> | null>;
  persistReady?(id: NodeId, ready: unknown): Promise<void>;
}

export interface Metrics {
  onPropose?(): void;
  onRejected?(reason: string, metadata?: object): void;
  onRoleChange?(previous: string, next: string): void;
}

export interface RaftNodeOptions {
  id: NodeId;
  peers?: NodeId[];
  learners?: NodeId[];
  electionTick: number;
  heartbeatTick: number;
  transport: RaftTransport;
  storage?: RaftStorage;
  apply: (entry: RaftEntry) => void | Promise<void>;
  tickIntervalMs?: number;
  preVote?: boolean;
  checkQuorum?: boolean;
  debug?: boolean;
  metrics?: Metrics;
  onStateUpdate?(snapshot: RaftSnapshot): void;
  onDrain?(): void;
}

export interface WorkerApplyOptions {
  module: string;
  export?: string;
  options?: unknown;
}

export type WorkerStorageOptions =
  | { kind: 'inmemory' | 'sqlite'; options?: Record<string, unknown> }
  | { module: string; export?: string; options?: unknown };

export interface ThreadedRaftNodeOptions extends Omit<RaftNodeOptions, 'apply' | 'storage'> {
  apply?: RaftNodeOptions['apply'];
  applyMode?: 'main' | 'worker';
  workerApply?: WorkerApplyOptions;
  workerStorage?: WorkerStorageOptions;
}

export interface AbortableOptions {
  timeout?: number;
  abortSignal?: AbortSignal;
}

export interface ClientRequestOptions extends AbortableOptions {
  autoForward?: boolean;
  waitFor?: 'none' | 'commit' | 'apply';
}

export interface ProposalResult {
  index: number;
  term: number;
}

export interface MembershipResult extends ProposalResult {
  members: NodeId[];
}

export interface WaitForCommitOptions extends AbortableOptions {
  localApply?: boolean;
}

export interface StableLeaderOptions {
  requireQuorum?: boolean;
  minTermResidencyTicks?: number;
  signal?: AbortSignal;
}

export interface StopOptions {
  drainApply?: boolean;
  drainTicks?: boolean;
}

export class RaftNode {
  constructor(options: RaftNodeOptions);
  readonly id: NodeId;
  readonly peers: NodeId[];
  readonly learners: NodeId[];
  start(): Promise<void>;
  stop(options?: StopOptions): Promise<void>;
  status(): Promise<RaftStatus | null>;
  propose(data: ProposalData): Promise<void>;
  proposeMany(items: readonly ProposalData[]): Promise<(Error | undefined)[]>;
  addNode(id: NodeId, options?: AbortableOptions): Promise<MembershipResult>;
  removeNode(id: NodeId, options?: AbortableOptions): Promise<MembershipResult>;
  addLearnerNode(id: NodeId, options?: AbortableOptions): Promise<MembershipResult>;
  removeLearnerNode(id: NodeId, options?: AbortableOptions): Promise<MembershipResult>;
  clientRequest(data: ProposalData, options?: ClientRequestOptions): Promise<ProposalResult>;
  schedulePropose(data: ProposalData, options?: AbortableOptions): Promise<ProposalResult>;
  onStateChange(callback: (snapshot: RaftSnapshot) => void): () => void;
  onBecameLeader(callback: (event: { term: number }) => void): () => void;
  onBecameFollower(callback: (event: { term: number; lead: NodeId | null }) => void): () => void;
  onRoleChange(callback: (event: { role: RaftRole; term: number; lead: NodeId | null }) => void): () => void;
  onCommitAdvanced(callback: (event: { commitIndex: number; term: number }) => void): () => void;
  onQuorumActive(callback: (event: { term: number; round: number }) => void): () => void;
  onTick(callback: (event: { tick: number; term: number; role: RaftRole }) => void): () => void;
  waitForLeader(timeoutMs?: number): Promise<NodeId>;
  waitForCommit(index: number, options?: WaitForCommitOptions): Promise<void>;
  barrier(): Promise<void>;
  readIndex(options?: AbortableOptions): Promise<number>;
  transferLeadership(targetId: NodeId, timeoutMs?: number): Promise<void>;
  stepDown(timeoutMs?: number): Promise<void>;
  waitForHeartbeatRound(rounds?: number, options?: { signal?: AbortSignal }): Promise<void>;
  waitForLeaderStable(options?: StableLeaderOptions): Promise<void>;
  runUntilStableLeader(timeoutMs?: number): Promise<NodeId>;
  manualTick(): Promise<void>;
  advanceTicks(count?: number): Promise<void>;
  step(message: unknown): Promise<void>;
  stepMany(messages: readonly unknown[]): Promise<(Error | undefined)[]>;
  campaign(): Promise<void>;
  sendHeartbeat(): Promise<void>;
}

export class ThreadedRaftNode {
  constructor(options: ThreadedRaftNodeOptions);
  readonly id: NodeId;
  readonly peers: NodeId[];
  start(): Promise<void>;
  stop(options?: StopOptions): Promise<void>;
  status(): Promise<RaftStatus | null>;
  propose(data: ProposalData): Promise<void>;
  addNode(id: NodeId, options?: AbortableOptions): Promise<MembershipResult>;
  removeNode(id: NodeId, options?: AbortableOptions): Promise<MembershipResult>;
  clientRequest(data: ProposalData, options?: ClientRequestOptions): Promise<ProposalResult>;
  schedulePropose(data: ProposalData, options?: AbortableOptions): Promise<ProposalResult>;
  onStateChange(callback: (snapshot: RaftSnapshot) => void): () => void;
  onBecameLeader(callback: (event: { term: number }) => void): () => void;
  onBecameFollower(callback: (event: { term: number; lead: NodeId | null }) => void): () => void;
  onRoleChange(callback: (event: { role: RaftRole; term: number; lead: NodeId | null }) => void): () => void;
  onCommitAdvanced(callback: (event: { commitIndex: number; term: number }) => void): () => void;
  onQuorumActive(callback: (event: { term: number; round: number }) => void): () => void;
  waitForLeader(timeoutMs?: number): Promise<NodeId>;
  waitForCommit(index: number, options?: WaitForCommitOptions): Promise<void>;
  barrier(): Promise<void>;
  readIndex(options?: AbortableOptions): Promise<number>;
  transferLeadership(targetId: NodeId, timeoutMs?: number): Promise<void>;
  stepDown(timeoutMs?: number): Promise<void>;
  waitForLeaderStable(options?: StableLeaderOptions): Promise<void>;
  runUntilStableLeader(timeoutMs?: number): Promise<NodeId>;
  manualTick(): Promise<void>;
  advanceTicks(count?: number): Promise<void>;
  step(message: unknown): Promise<void>;
  campaign(): Promise<void>;
  sendHeartbeat(): Promise<void>;
}

export class InMemoryTransport implements RaftTransport {
  register(node: RaftNode | ThreadedRaftNode): void;
  send(fromId: NodeId, messages: unknown[]): Promise<void>;
  sendClientRequest(leaderId: NodeId, data: ProposalData, options?: ClientRequestOptions): Promise<ProposalResult>;
  pendingCount(): number;
  flush(): Promise<void>;
}

export class InMemoryStorage implements RaftStorage {
  initialState(id: NodeId): Promise<Record<string, unknown> | null>;
  persistReady(id: NodeId, ready: unknown): Promise<void>;
}

export interface SqliteStorageOptions {
  file?: string;
  pragmas?: Record<string, string | number | boolean>;
  journalMode?: string;
  synchronous?: string | number;
  walAutocheckpoint?: number;
  busyTimeout?: number;
  foreignKeys?: boolean;
  onOpen?(database: unknown): void;
  [key: string]: unknown;
}

export class SqliteStorage implements RaftStorage {
  constructor(options?: SqliteStorageOptions);
  open(): void;
  close(): void;
  getDb(): unknown;
  checkpoint(mode?: string): void;
  vacuum(): void;
  pragma(name: string, value?: unknown): unknown;
  stats(): Record<string, unknown>;
  backup(toFile: string): Promise<void>;
  initialState(id: NodeId): Promise<Record<string, unknown> | null>;
  persistReady(id: NodeId, ready: unknown): Promise<void>;
}

export class RejectedError extends Error {
  constructor(message?: string, reason?: string);
  readonly code: 'Rejected' | 'NotLeader';
  reason?: string;
}

export class NotLeaderError extends RejectedError {
  constructor(term: number | string, leaderId?: NodeId, forwardHint?: { id?: NodeId });
  readonly code: 'NotLeader';
  term: number;
  leaderId?: NodeId;
  forwardHint?: { id?: NodeId };
}

export class TimeoutError extends Error {
  constructor(message?: string);
  readonly code: 'Timeout';
}

export interface MetricsSnapshot {
  proposes: number;
  rejections: number;
  rejectionsByReason: Record<string, number>;
  roleChanges: { leader: number; follower: number; candidate: number; transitions: Array<{ prev: string; next: string; ts: number }> };
  lastRejection: { reason: string; meta: object | null; ts: number } | null;
}

export class SimpleMetrics implements Metrics {
  onPropose(): void;
  onRejected(reason: string, metadata?: object): void;
  onRoleChange(previous: string, next: string): void;
  snapshot(): MetricsSnapshot;
  reset(): void;
}

export function waitForFirstStableLeader(
  nodes: Array<RaftNode | ThreadedRaftNode>,
  options?: StableLeaderOptions,
): Promise<RaftNode | ThreadedRaftNode>;
export function waitForReadyLeader(
  node: RaftNode | ThreadedRaftNode,
  options?: StableLeaderOptions & {
    leaderTimeoutMs?: number;
    commitTimeoutMs?: number;
    leaseTimeoutMs?: number;
    waitForApply?: boolean;
    ensureLease?: boolean;
  },
): Promise<void>;
export function leaderForwarder(
  transport: RaftTransport,
  getLeaderId: () => NodeId | null | undefined,
): (data: ProposalData, options?: ClientRequestOptions) => Promise<ProposalResult>;

export function loadWasm(customWasmUrl?: string | URL | Response | BufferSource | WebAssembly.Module): Promise<Record<string, unknown>>;
export function wasmReady(): Record<string, unknown>;
export function ready(customWasmUrl?: string | URL | Response | BufferSource | WebAssembly.Module): Promise<void>;
export function shutdownWasm(): Promise<void>;
export function shutdownAll(): Promise<void>;
