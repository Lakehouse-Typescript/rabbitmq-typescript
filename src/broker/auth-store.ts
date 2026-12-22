import { createHash, randomBytes, timingSafeEqual } from "node:crypto";
import { mkdir, open, readFile, rename, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";
import type {
  RabbitMqAuthenticatedUser,
  RabbitMqAuthenticationMechanism,
} from "./authentication.js";
import {
  compileRabbitMqTopicPermissions,
  compileRabbitMqPermissions,
  type CompiledRabbitMqPermissions,
  type CompiledRabbitMqTopicPermissions,
  type RabbitMqPermissions,
  type RabbitMqResourcePermissions,
  type RabbitMqTopicPermissions,
  type RabbitMqTopicResourcePermissions,
} from "./permissions.js";

export type RabbitMqPasswordHashingAlgorithm =
  | "rabbit_password_hashing_sha256"
  | "rabbit_password_hashing_sha512"
  | "rabbit_password_hashing_md5";

export type RabbitMqUserLimitName = "max-connections" | "max-channels";
export type RabbitMqUserLimitLeaseKind = "connection" | "channel";

export type RabbitMqUserLimits = Readonly<Partial<Record<RabbitMqUserLimitName, number>>>;

export interface RabbitMqManagedUser {
  readonly name: string;
  readonly hashing_algorithm: RabbitMqPasswordHashingAlgorithm;
  readonly has_password: boolean;
  readonly limits: RabbitMqUserLimits;
  readonly tags: readonly string[];
}

export interface RabbitMqDefinitionUser {
  readonly name: string;
  readonly password_hash: string;
  readonly hashing_algorithm: RabbitMqPasswordHashingAlgorithm;
  readonly limits: RabbitMqUserLimits;
  readonly tags: readonly string[];
}

export interface RabbitMqManagedPermission extends RabbitMqResourcePermissions {
  readonly user: string;
  readonly vhost: string;
}

export interface RabbitMqManagedTopicPermission extends RabbitMqTopicResourcePermissions {
  readonly user: string;
  readonly vhost: string;
  readonly exchange: string;
}

export interface RabbitMqUserStoreOptions {
  readonly users: Readonly<Record<string, string>>;
  readonly virtualHosts?: readonly string[];
  readonly userTags?: Readonly<Record<string, readonly string[]>>;
  readonly permissions?: RabbitMqPermissions;
  readonly topicPermissions?: RabbitMqTopicPermissions;
  readonly runtimeNodeId?: string;
}

export interface RabbitMqUserUpdate {
  readonly tags: readonly string[];
  readonly password?: string;
  readonly passwordHash?: string;
  readonly hashingAlgorithm?: RabbitMqPasswordHashingAlgorithm;
  readonly limits?: RabbitMqUserLimits;
}

type JsonValue = string | number | boolean | null | readonly JsonValue[] | { readonly [key: string]: JsonValue };

interface StoredUser {
  readonly name: string;
  readonly passwordHash: string;
  readonly hashingAlgorithm: RabbitMqPasswordHashingAlgorithm;
  readonly tags: readonly string[];
  readonly limits: RabbitMqUserLimits;
}

interface StoredPermission extends RabbitMqManagedPermission {}

interface StoredTopicPermission extends RabbitMqManagedTopicPermission {}

interface UserStoreSnapshot {
  readonly version: 1;
  readonly users: readonly StoredUser[];
  readonly permissions: readonly StoredPermission[];
  readonly topicPermissions: readonly StoredTopicPermission[];
  readonly permissionsConfigured: boolean;
}

type UserStoreCommand =
  | { readonly type: "user.put"; readonly user: StoredUser; readonly transitions?: readonly UserLimitLeaseTransition[] }
  | {
    readonly type: "user.limit.set";
    readonly username: string;
    readonly name: RabbitMqUserLimitName;
    readonly value: number;
    readonly transition?: UserLimitLeaseTransition;
  }
  | { readonly type: "user.limit.clear"; readonly username: string; readonly name: string }
  | { readonly type: "user.delete"; readonly name: string }
  | { readonly type: "permission.set"; readonly user: string; readonly vhost: string; readonly permission: RabbitMqResourcePermissions }
  | { readonly type: "permission.clear"; readonly user: string; readonly vhost: string }
  | { readonly type: "topic-permission.set"; readonly user: string; readonly vhost: string; readonly exchange: string; readonly permission: RabbitMqTopicResourcePermissions }
  | { readonly type: "topic-permission.clear"; readonly user: string; readonly vhost: string; readonly exchange?: string }
  | { readonly type: "user.limit.lease.acquire"; readonly kind: RabbitMqUserLimitLeaseKind; readonly username: string; readonly owner: string; readonly leaseId: string; readonly expiresAt: number }
  | { readonly type: "user.limit.lease.release"; readonly kind: RabbitMqUserLimitLeaseKind; readonly username: string; readonly owner: string; readonly leaseId: string }
  | { readonly type: "user.limit.lease.renew-owner"; readonly owner: string; readonly expiresAt: number }
  | { readonly type: "user.limit.lease.clear-owner"; readonly owner: string }
  | { readonly type: "user.limit.lease.transition.start"; readonly transition: UserLimitLeaseTransition }
  | { readonly type: "user.limit.lease.transition.cancel"; readonly transition: UserLimitLeaseTransition }
  | {
    readonly type: "user.limit.lease.import";
    readonly transition: UserLimitLeaseTransition;
    readonly leases: readonly RabbitMqUserLimitLeaseSnapshot[];
  }
  | { readonly type: "user.limit.lease.snapshot" };

type UserLimitLeaseCommand = Extract<UserStoreCommand, { readonly type: `user.limit.lease.${string}` }>;

type PersistentUserStoreCommand = Exclude<UserStoreCommand, UserLimitLeaseCommand>;

interface ActiveUserLimitLease {
  readonly kind: RabbitMqUserLimitLeaseKind;
  readonly username: string;
  readonly owner: string;
  expiresAt: number;
}

export type RabbitMqUserLimitLeaseSnapshot = Readonly<Record<string, string | number>> & {
  readonly kind: RabbitMqUserLimitLeaseKind;
  readonly username: string;
  readonly owner: string;
  readonly leaseId: string;
  readonly expiresAt: number;
};

interface UserLimitLeaseTransition {
  readonly username: string;
  readonly kind: RabbitMqUserLimitLeaseKind;
  readonly transitionId: string;
}

export interface RabbitMqUserLimitLeaseSnapshotPage {
  readonly transitionId: string;
  readonly ready: boolean;
  readonly total: number;
  readonly leases: readonly RabbitMqUserLimitLeaseSnapshot[];
}

const DEFAULT_HASHING_ALGORITHM: RabbitMqPasswordHashingAlgorithm = "rabbit_password_hashing_sha256";
const PASSWORD_SALT_LENGTH = 4;
const MAX_USER_TAGS = 32;
const USER_LIMIT_LEASE_TTL_MS = 30_000;

export class RabbitMqAuthenticationStore {
  private readonly virtualHosts = new Set<string>();
  private snapshot: UserStoreSnapshot;
  private compiledPermissions: CompiledRabbitMqPermissions | undefined;
  private compiledTopicPermissions: CompiledRabbitMqTopicPermissions | undefined;
  private persistedStatePath: string | undefined;
  private commandSubmitter: ((command: UserStoreCommand) => Promise<unknown>) | undefined;
  private userLimitLeaseSnapshotter: ((
    username: string,
    kind: RabbitMqUserLimitLeaseKind,
    transitionId: string,
  ) => Promise<readonly RabbitMqUserLimitLeaseSnapshot[]>) | undefined;
  private applyTail: Promise<void> = Promise.resolve();
  private readonly activeUserLimitLeases = new Map<string, ActiveUserLimitLease>();
  private readonly localUntrackedUserLimitLeases = new Map<string, ActiveUserLimitLease>();
  private readonly userLimitLeaseTransitions = new Map<string, string>();
  private readonly userLimitLeaseTransitionSnapshots = new Map<string, readonly RabbitMqUserLimitLeaseSnapshot[]>();
  private readonly userLimitLeaseTransitionTombstones = new Map<string, Set<string>>();
  private readonly runtimeNodeId: string;

  constructor(options: RabbitMqUserStoreOptions) {
    for (const virtualHost of options.virtualHosts ?? ["/"]) this.virtualHosts.add(virtualHost);
    this.runtimeNodeId = options.runtimeNodeId ?? "rabbit@localhost";
    const users = Object.entries(options.users).map(([name, password]) => ({
      name,
      passwordHash: hashPassword(password, DEFAULT_HASHING_ALGORITHM),
      hashingAlgorithm: DEFAULT_HASHING_ALGORITHM,
      tags: [...(options.userTags?.[name] ?? (name === "guest" ? ["administrator"] : []))],
      limits: {},
    }));
    const permissions = Object.entries(options.permissions ?? {}).flatMap(([user, virtualHosts]) => (
      Object.entries(virtualHosts).map(([vhost, permission]) => ({ user, vhost, ...permission }))
    ));
    const topicPermissions = Object.entries(options.topicPermissions ?? {}).flatMap(([user, virtualHosts]) => (
      Object.entries(virtualHosts).flatMap(([vhost, exchanges]) => (
        Object.entries(exchanges).map(([exchange, permission]) => ({ user, vhost, exchange, ...permission }))
      ))
    ));
    this.snapshot = {
      version: 1,
      users,
      permissions,
      topicPermissions,
      permissionsConfigured: options.permissions !== undefined,
    };
    this.rebuildCompiledPermissions();
  }

  get permissions(): CompiledRabbitMqPermissions | undefined {
    return this.snapshot.permissionsConfigured ? this.compiledPermissions : undefined;
  }

  get topicPermissions(): CompiledRabbitMqTopicPermissions | undefined {
    return this.compiledTopicPermissions;
  }

  async initialize(dataDirectory: string | undefined): Promise<void> {
    if (dataDirectory === undefined) return;
    const statePath = join(dataDirectory, "rabbitmq-typescript-auth.json");
    let serialized: string;
    try {
      serialized = await readFile(statePath, "utf8");
    } catch (error) {
      if (isErrorCode(error, "ENOENT")) {
        this.persistedStatePath = statePath;
        return;
      }
      throw error;
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(serialized) as unknown;
    } catch (error) {
      throw new Error("RabbitMQ authentication state file contains invalid JSON", { cause: error });
    }
    this.snapshot = readSnapshot(parsed);
    this.persistedStatePath = statePath;
    this.rebuildCompiledPermissions();
  }

  setCommandSubmitter(submitter: (command: UserStoreCommand) => Promise<unknown>): void {
    this.commandSubmitter = submitter;
  }

  setVirtualHosts(virtualHosts: readonly string[]): void {
    this.virtualHosts.clear();
    for (const virtualHost of virtualHosts) this.virtualHosts.add(virtualHost);
  }

  async removeVirtualHost(virtualHost: string): Promise<void> {
    this.virtualHosts.delete(virtualHost);
    const next: UserStoreSnapshot = {
      ...this.snapshot,
      permissions: this.snapshot.permissions.filter((permission) => permission.vhost !== virtualHost),
      topicPermissions: this.snapshot.topicPermissions.filter((permission) => permission.vhost !== virtualHost),
    };
    await this.persist(next);
    this.snapshot = next;
    this.rebuildCompiledPermissions();
  }

  setUserLimitLeaseSnapshotter(
    snapshotter: (
      username: string,
      kind: RabbitMqUserLimitLeaseKind,
      transitionId: string,
    ) => Promise<readonly RabbitMqUserLimitLeaseSnapshot[]>,
  ): void {
    this.userLimitLeaseSnapshotter = snapshotter;
  }

  async applyReplicatedCommand(bytes: Uint8Array): Promise<boolean | readonly RabbitMqUserLimitLeaseSnapshot[] | undefined> {
    let envelope: unknown;
    try {
      envelope = JSON.parse(Buffer.from(bytes).toString("utf8")) as unknown;
    } catch (error) {
      throw new Error("RabbitMQ authentication command contains invalid JSON", { cause: error });
    }
    if (!isRecord(envelope) || envelope.version !== 1) {
      throw new TypeError("RabbitMQ authentication command has an unsupported shape");
    }
    return this.enqueueApply(readCommand(envelope.command));
  }

  authenticate(
    username: string,
    secret: string,
    mechanism: RabbitMqAuthenticationMechanism = "PLAIN",
  ): RabbitMqAuthenticatedUser | undefined {
    const user = this.snapshot.users.find((candidate) => candidate.name === username);
    if (user === undefined) return undefined;
    if (mechanism !== "EXTERNAL" && !verifyPassword(secret, user.passwordHash, user.hashingAlgorithm)) {
      return undefined;
    }
    return { username, tags: [...user.tags] };
  }

  listUsers(): readonly RabbitMqManagedUser[] {
    return this.snapshot.users
      .map((user) => this.describeUser(user))
      .sort((left, right) => compareStrings(left.name, right.name));
  }

  listUsersForDefinitions(): readonly RabbitMqDefinitionUser[] {
    return this.snapshot.users
      .map((user) => ({
        name: user.name,
        password_hash: user.passwordHash,
        hashing_algorithm: user.hashingAlgorithm,
        limits: copyJsonObject(user.limits),
        tags: [...user.tags],
      }))
      .sort((left, right) => compareStrings(left.name, right.name));
  }

  listUsersWithoutPermissions(): readonly RabbitMqManagedUser[] {
    if (!this.snapshot.permissionsConfigured) return [];
    const permittedUsers = new Set(this.snapshot.permissions.map((permission) => permission.user));
    return this.listUsers().filter((user) => !permittedUsers.has(user.name));
  }

  getUser(username: string): RabbitMqManagedUser | undefined {
    const user = this.snapshot.users.find((candidate) => candidate.name === username);
    return user === undefined ? undefined : this.describeUser(user);
  }

  getUserLimits(username: string): RabbitMqUserLimits | undefined {
    const user = this.snapshot.users.find((candidate) => candidate.name === username);
    return user === undefined ? undefined : { ...user.limits };
  }

  listUserLimits(): readonly { readonly user: string; readonly value: RabbitMqUserLimits }[] {
    return this.snapshot.users
      .filter((user) => Object.keys(user.limits).length > 0)
      .map((user) => ({ user: user.name, value: { ...user.limits } }))
      .sort((left, right) => compareStrings(left.user, right.user));
  }

  async setUserLimit(username: string, name: RabbitMqUserLimitName, value: number): Promise<void> {
    validateUserLimit(name, value);
    await this.applyUserLimitChanges(username, [{ kind: userLimitKind(name), value }], async (transitions) => {
      const transition = transitions[0];
      await this.submit({
        type: "user.limit.set",
        username,
        name,
        value,
        ...(transition === undefined ? {} : { transition }),
      });
    });
  }

  async clearUserLimit(username: string, name: string): Promise<void> {
    if (name.length === 0) throw new TypeError("User limit name must not be empty");
    await this.submit({ type: "user.limit.clear", username, name });
  }

  async tryAcquireUserConnection(username: string, leaseId: string): Promise<boolean> {
    if (!this.shouldReplicateUserLimitLease(username, "connection")) {
      return this.trackUnreplicatedUserLimitLease("connection", username, leaseId);
    }
    const result = await this.submit({
      type: "user.limit.lease.acquire",
      kind: "connection",
      username,
      owner: this.runtimeNodeId,
      leaseId,
      expiresAt: this.nextLeaseExpiry(),
    });
    return result === true;
  }

  async releaseUserConnection(leaseId: string): Promise<void> {
    const key = userLimitLeaseKey(this.runtimeNodeId, "connection", leaseId);
    const activeLease = this.activeUserLimitLeases.get(key);
    const knownLease = activeLease ?? this.localUntrackedUserLimitLeases.get(key);
    if (knownLease === undefined) return;
    if (activeLease === undefined && !this.shouldReplicateUserLimitLease(knownLease.username, "connection")
      && !this.userLimitLeaseTransitions.has(userLimitTransitionKey(knownLease.username, "connection"))) {
      this.localUntrackedUserLimitLeases.delete(key);
      return;
    }
    await this.submit({
      type: "user.limit.lease.release",
      kind: "connection",
      username: knownLease.username,
      owner: this.runtimeNodeId,
      leaseId,
    });
  }

  async tryAcquireUserChannel(username: string, leaseId: string): Promise<boolean> {
    if (!this.shouldReplicateUserLimitLease(username, "channel")) {
      return this.trackUnreplicatedUserLimitLease("channel", username, leaseId);
    }
    const result = await this.submit({
      type: "user.limit.lease.acquire",
      kind: "channel",
      username,
      owner: this.runtimeNodeId,
      leaseId,
      expiresAt: this.nextLeaseExpiry(),
    });
    return result === true;
  }

  async releaseUserChannel(leaseId: string): Promise<void> {
    const key = userLimitLeaseKey(this.runtimeNodeId, "channel", leaseId);
    const activeLease = this.activeUserLimitLeases.get(key);
    const knownLease = activeLease ?? this.localUntrackedUserLimitLeases.get(key);
    if (knownLease === undefined) return;
    if (activeLease === undefined && !this.shouldReplicateUserLimitLease(knownLease.username, "channel")
      && !this.userLimitLeaseTransitions.has(userLimitTransitionKey(knownLease.username, "channel"))) {
      this.localUntrackedUserLimitLeases.delete(key);
      return;
    }
    await this.submit({
      type: "user.limit.lease.release",
      kind: "channel",
      username: knownLease.username,
      owner: this.runtimeNodeId,
      leaseId,
    });
  }

  async renewRuntimeUserLimitLeases(): Promise<void> {
    if (this.commandSubmitter === undefined
      || ![...this.activeUserLimitLeases.values()].some((lease) => lease.owner === this.runtimeNodeId)) return;
    await this.submit({
      type: "user.limit.lease.renew-owner",
      owner: this.runtimeNodeId,
      expiresAt: Date.now() + USER_LIMIT_LEASE_TTL_MS,
    });
  }

  async clearRuntimeUserLimitLeases(): Promise<void> {
    await this.submit({ type: "user.limit.lease.clear-owner", owner: this.runtimeNodeId });
  }

  async synchronizeRuntimeUserLimitLeases(): Promise<void> {
    if (this.commandSubmitter === undefined) return;
    const result = await this.submit({ type: "user.limit.lease.snapshot" });
    if (!isUserLimitLeaseSnapshotList(result)) {
      throw new TypeError("Cluster returned an invalid user limit lease snapshot");
    }
    this.activeUserLimitLeases.clear();
    for (const lease of result) {
      this.activeUserLimitLeases.set(userLimitLeaseKey(lease.owner, lease.kind, lease.leaseId), {
        kind: lease.kind,
        username: lease.username,
        owner: lease.owner,
        expiresAt: lease.expiresAt,
      });
    }
  }

  async localUserLimitLeaseSnapshotPage(
    username: string,
    kind: RabbitMqUserLimitLeaseKind,
    transitionId: string,
    offset: number,
    limit: number,
  ): Promise<RabbitMqUserLimitLeaseSnapshotPage> {
    await this.applyTail;
    const transitionKey = userLimitTransitionKey(username, kind);
    if (this.userLimitLeaseTransitions.get(transitionKey) !== transitionId) {
      return { transitionId, ready: false, total: 0, leases: [] };
    }
    let snapshot = this.userLimitLeaseTransitionSnapshots.get(transitionId);
    if (snapshot === undefined) {
      snapshot = [...this.localUntrackedUserLimitLeases]
        .filter(([, lease]) => lease.username === username && lease.kind === kind)
        .map(([key, lease]) => ({
          username: lease.username,
          owner: lease.owner,
          kind: lease.kind,
          leaseId: key.split("\u0000").slice(2).join("\u0000"),
          expiresAt: Date.now() + USER_LIMIT_LEASE_TTL_MS,
        }))
        .sort((left, right) => compareStrings(left.leaseId, right.leaseId));
      this.userLimitLeaseTransitionSnapshots.set(transitionId, snapshot);
    }
    return {
      transitionId,
      ready: true,
      total: snapshot.length,
      leases: snapshot.slice(offset, offset + limit),
    };
  }

  private shouldReplicateUserLimitLease(username: string, kind: RabbitMqUserLimitLeaseKind): boolean {
    if (this.commandSubmitter === undefined) return true;
    if (this.userLimitLeaseTransitions.has(userLimitTransitionKey(username, kind))) return true;
    const limitName = kind === "connection" ? "max-connections" : "max-channels";
    const limit = this.getUserLimits(username)?.[limitName];
    return limit !== undefined && limit >= 0;
  }

  private trackUnreplicatedUserLimitLease(
    kind: RabbitMqUserLimitLeaseKind,
    username: string,
    leaseId: string,
  ): boolean {
    const key = userLimitLeaseKey(this.runtimeNodeId, kind, leaseId);
    const existing = this.localUntrackedUserLimitLeases.get(key) ?? this.activeUserLimitLeases.get(key);
    if (existing !== undefined) return existing.username === username;
    this.localUntrackedUserLimitLeases.set(key, {
      kind,
      username,
      owner: this.runtimeNodeId,
      expiresAt: Number.MAX_SAFE_INTEGER,
    });
    return true;
  }

  private async applyUserLimitChanges(
    username: string,
    changes: readonly { readonly kind: RabbitMqUserLimitLeaseKind; readonly value: number }[],
    commit: (transitions: readonly UserLimitLeaseTransition[]) => Promise<void>,
  ): Promise<void> {
    const transitions: UserLimitLeaseTransition[] = [];
    try {
      if (this.commandSubmitter !== undefined) {
        const current = this.getUserLimits(username) ?? {};
        for (const change of changes) {
          const name = change.kind === "connection" ? "max-connections" : "max-channels";
          const previous = current[name];
          if (change.value < 0 || (previous !== undefined && previous >= 0)) continue;
          const transition = { username, kind: change.kind, transitionId: randomBytes(16).toString("hex") };
          transitions.push(transition);
          const deadline = Date.now() + 30_000;
          while (await this.submit({ type: "user.limit.lease.transition.start", transition }) !== true) {
            if (Date.now() >= deadline) throw new Error("Timed out waiting for a user limit update to finish");
            await new Promise<void>((resolve) => setTimeout(resolve, 10));
          }
        }
      }
      for (const transition of transitions) {
        const leases = this.userLimitLeaseSnapshotter === undefined
          ? this.localUntrackedLeaseSnapshots(transition.username, transition.kind)
          : await this.userLimitLeaseSnapshotter(
            transition.username,
            transition.kind,
            transition.transitionId,
          );
        for (let offset = 0; offset < leases.length; offset += 128) {
          await this.submit({
            type: "user.limit.lease.import",
            transition,
            leases: leases.slice(offset, offset + 128),
          });
        }
      }
      await commit(transitions);
    } catch (error) {
      for (const transition of transitions) {
        await this.submit({ type: "user.limit.lease.transition.cancel", transition }).catch(() => undefined);
      }
      throw error;
    }
  }

  private localUntrackedLeaseSnapshots(
    username: string,
    kind: RabbitMqUserLimitLeaseKind,
  ): readonly RabbitMqUserLimitLeaseSnapshot[] {
    return [...this.localUntrackedUserLimitLeases]
      .filter(([, lease]) => lease.username === username && lease.kind === kind)
      .map(([key, lease]) => ({
        username: lease.username,
        owner: lease.owner,
        kind: lease.kind,
        leaseId: key.split("\u0000").slice(2).join("\u0000"),
        expiresAt: Date.now() + USER_LIMIT_LEASE_TTL_MS,
      }));
  }

  private nextLeaseExpiry(): number {
    return this.commandSubmitter === undefined ? Number.MAX_SAFE_INTEGER : Date.now() + USER_LIMIT_LEASE_TTL_MS;
  }

  hasUser(username: string): boolean {
    return this.snapshot.users.some((user) => user.name === username);
  }

  async putUser(username: string, update: RabbitMqUserUpdate): Promise<void> {
    if (username.length === 0) throw new RangeError("User name must not be empty");
    if (update.password !== undefined && update.passwordHash !== undefined) {
      throw new RangeError("Provide either password or password_hash");
    }
    validateTags(update.tags);
    validateUserLimits(update.limits ?? {});
    const previous = this.snapshot.users.find((user) => user.name === username);
    const algorithm = update.hashingAlgorithm ?? previous?.hashingAlgorithm ?? DEFAULT_HASHING_ALGORITHM;
    const passwordHash = update.passwordHash !== undefined
      ? validateEncodedPasswordHash(update.passwordHash, algorithm)
      : update.password !== undefined
        ? hashPassword(update.password, algorithm)
        : "";
    const user: StoredUser = {
      name: username,
      passwordHash,
      hashingAlgorithm: algorithm,
      tags: [...update.tags],
      limits: mergeUserLimits(previous?.limits ?? {}, update.limits ?? {}),
    };
    const limitChanges = Object.entries(update.limits ?? {}).flatMap(([name, value]) => (
      value === undefined ? [] : [{ kind: userLimitKind(name as RabbitMqUserLimitName), value }]
    ));
    await this.applyUserLimitChanges(username, limitChanges, async (transitions) => {
      await this.submit({
        type: "user.put",
        user,
        ...(transitions.length === 0 ? {} : { transitions }),
      });
    });
  }

  async deleteUser(username: string): Promise<void> {
    await this.submit({ type: "user.delete", name: username });
  }

  listPermissions(): readonly RabbitMqManagedPermission[] {
    return this.snapshot.permissions
      .map((permission) => ({ ...permission }))
      .sort((left, right) => compareStrings(left.vhost, right.vhost) || compareStrings(left.user, right.user));
  }

  listUserPermissions(username: string): readonly RabbitMqManagedPermission[] {
    return this.listPermissions().filter((permission) => permission.user === username);
  }

  listTopicPermissions(): readonly RabbitMqManagedTopicPermission[] {
    return this.snapshot.topicPermissions
      .map((permission) => ({ ...permission }))
      .sort((left, right) => compareStrings(left.vhost, right.vhost)
        || compareStrings(left.user, right.user)
        || compareStrings(left.exchange, right.exchange));
  }

  listUserTopicPermissions(username: string): readonly RabbitMqManagedTopicPermission[] {
    return this.listTopicPermissions().filter((permission) => permission.user === username);
  }

  listVhostTopicPermissions(vhost: string): readonly RabbitMqManagedTopicPermission[] {
    return this.listTopicPermissions().filter((permission) => permission.vhost === vhost);
  }

  listUserVhostTopicPermissions(vhost: string, username: string): readonly RabbitMqManagedTopicPermission[] {
    return this.listTopicPermissions().filter((permission) => (
      permission.vhost === vhost && permission.user === username
    ));
  }

  async setTopicPermission(
    vhost: string,
    username: string,
    exchange: string,
    permission: RabbitMqTopicResourcePermissions,
  ): Promise<void> {
    if (exchange.length === 0) throw new RangeError("exchange must not be empty");
    validateTopicPermission(permission);
    await this.submit({
      type: "topic-permission.set",
      user: username,
      vhost,
      exchange,
      permission: { ...permission },
    });
  }

  async clearTopicPermissions(vhost: string, username: string, exchange?: string): Promise<void> {
    await this.submit({
      type: "topic-permission.clear",
      user: username,
      vhost,
      ...(exchange === undefined ? {} : { exchange }),
    });
  }

  getPermission(vhost: string, username: string): RabbitMqManagedPermission | undefined {
    const permission = this.snapshot.permissions.find((item) => item.vhost === vhost && item.user === username);
    return permission === undefined ? undefined : { ...permission };
  }

  async setPermission(vhost: string, username: string, permission: RabbitMqResourcePermissions): Promise<void> {
    validatePermission(permission);
    await this.submit({ type: "permission.set", user: username, vhost, permission: { ...permission } });
  }

  async clearPermission(vhost: string, username: string): Promise<void> {
    await this.submit({ type: "permission.clear", user: username, vhost });
  }

  saltAndHash(password: string): string {
    return hashPassword(password, DEFAULT_HASHING_ALGORITHM);
  }

  private describeUser(user: StoredUser): RabbitMqManagedUser {
    return {
      name: user.name,
      hashing_algorithm: user.hashingAlgorithm,
      has_password: user.passwordHash.length > 0,
      limits: copyJsonObject(user.limits),
      tags: [...user.tags],
    };
  }

  private async submit(command: UserStoreCommand): Promise<unknown> {
    const submitter = this.commandSubmitter;
    if (submitter === undefined) {
      return this.enqueueApply(command);
    }
    return submitter(command);
  }

  private enqueueApply(command: UserStoreCommand): Promise<boolean | readonly RabbitMqUserLimitLeaseSnapshot[] | undefined> {
    const operation = this.applyTail.then(() => this.apply(command));
    this.applyTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private async apply(command: UserStoreCommand): Promise<boolean | readonly RabbitMqUserLimitLeaseSnapshot[] | undefined> {
    if (isUserLimitLeaseCommand(command)) {
      return this.applyUserLimitLeaseCommand(command);
    }
    const next = applyCommand(this.snapshot, command, [...this.virtualHosts]);
    const compiled = compileSnapshotPermissions(next);
    const compiledTopicPermissions = compileSnapshotTopicPermissions(next);
    await this.persist(next);
    this.snapshot = next;
    this.compiledPermissions = compiled;
    this.compiledTopicPermissions = compiledTopicPermissions;
    if (command.type === "user.limit.set" && command.transition !== undefined) {
      this.finishUserLimitLeaseTransition(command.transition);
    } else if (command.type === "user.put") {
      for (const transition of command.transitions ?? []) this.finishUserLimitLeaseTransition(transition);
    }
    return undefined;
  }

  private applyUserLimitLeaseCommand(
    command: UserLimitLeaseCommand,
  ): boolean | readonly RabbitMqUserLimitLeaseSnapshot[] | undefined {
    const now = Date.now();
    for (const [key, lease] of this.activeUserLimitLeases) {
      if (lease.expiresAt <= now) this.activeUserLimitLeases.delete(key);
    }
    if (command.type === "user.limit.lease.acquire") {
      const key = userLimitLeaseKey(command.owner, command.kind, command.leaseId);
      const existing = this.activeUserLimitLeases.get(key);
      if (existing !== undefined) return existing.username === command.username;
      const activeForUser = [...this.activeUserLimitLeases.values()].filter((lease) => (
        lease.kind === command.kind && lease.username === command.username
      )).length;
      const limitName = command.kind === "connection" ? "max-connections" : "max-channels";
      const limit = this.getUserLimits(command.username)?.[limitName];
      if (limit !== undefined && limit >= 0 && activeForUser >= limit) return false;
      this.activeUserLimitLeases.set(key, {
        kind: command.kind,
        username: command.username,
        owner: command.owner,
        expiresAt: command.expiresAt,
      });
      this.localUntrackedUserLimitLeases.delete(key);
      return true;
    }
    if (command.type === "user.limit.lease.release") {
      const key = userLimitLeaseKey(command.owner, command.kind, command.leaseId);
      const transitionKey = userLimitTransitionKey(command.username, command.kind);
      const transitionId = this.userLimitLeaseTransitions.get(transitionKey);
      if (transitionId !== undefined) {
        const tombstones = this.userLimitLeaseTransitionTombstones.get(transitionId) ?? new Set<string>();
        tombstones.add(key);
        this.userLimitLeaseTransitionTombstones.set(transitionId, tombstones);
      }
      this.activeUserLimitLeases.delete(key);
      this.localUntrackedUserLimitLeases.delete(key);
      return undefined;
    }
    if (command.type === "user.limit.lease.renew-owner") {
      for (const lease of this.activeUserLimitLeases.values()) {
        if (lease.owner === command.owner) lease.expiresAt = Math.max(lease.expiresAt, command.expiresAt);
      }
      return undefined;
    }
    if (command.type === "user.limit.lease.snapshot") {
      return [...this.activeUserLimitLeases].map(([key, lease]) => ({
        ...lease,
        leaseId: key.split("\u0000").slice(2).join("\u0000"),
      }));
    }
    if (command.type === "user.limit.lease.transition.start") {
      const key = userLimitTransitionKey(command.transition.username, command.transition.kind);
      if (this.userLimitLeaseTransitions.has(key)) return false;
      this.userLimitLeaseTransitions.set(key, command.transition.transitionId);
      return true;
    }
    if (command.type === "user.limit.lease.transition.cancel") {
      this.finishUserLimitLeaseTransition(command.transition);
      return undefined;
    }
    if (command.type === "user.limit.lease.import") {
      const key = userLimitTransitionKey(command.transition.username, command.transition.kind);
      if (this.userLimitLeaseTransitions.get(key) !== command.transition.transitionId) return undefined;
      const tombstones = this.userLimitLeaseTransitionTombstones.get(command.transition.transitionId);
      for (const lease of command.leases) {
        if (lease.username !== command.transition.username || lease.kind !== command.transition.kind) {
          throw new TypeError("RabbitMQ user limit lease import has an invalid user or kind");
        }
        const leaseKey = userLimitLeaseKey(lease.owner, lease.kind, lease.leaseId);
        if (tombstones?.has(leaseKey)) continue;
        const existing = this.activeUserLimitLeases.get(leaseKey);
        if (existing !== undefined && existing.username !== lease.username) {
          throw new TypeError("RabbitMQ user limit lease import conflicts with an active lease");
        }
        this.activeUserLimitLeases.set(leaseKey, {
          kind: lease.kind,
          username: lease.username,
          owner: lease.owner,
          expiresAt: lease.expiresAt,
        });
        this.localUntrackedUserLimitLeases.delete(leaseKey);
      }
      return undefined;
    }
    for (const [key, lease] of this.activeUserLimitLeases) {
      if (lease.owner === command.owner) this.activeUserLimitLeases.delete(key);
    }
    for (const [key, lease] of this.localUntrackedUserLimitLeases) {
      if (lease.owner === command.owner) this.localUntrackedUserLimitLeases.delete(key);
    }
    return undefined;
  }

  private finishUserLimitLeaseTransition(transition: UserLimitLeaseTransition): void {
    const key = userLimitTransitionKey(transition.username, transition.kind);
    if (this.userLimitLeaseTransitions.get(key) !== transition.transitionId) return;
    this.userLimitLeaseTransitions.delete(key);
    this.userLimitLeaseTransitionSnapshots.delete(transition.transitionId);
    this.userLimitLeaseTransitionTombstones.delete(transition.transitionId);
  }

  private rebuildCompiledPermissions(): void {
    this.compiledPermissions = compileSnapshotPermissions(this.snapshot);
    this.compiledTopicPermissions = compileSnapshotTopicPermissions(this.snapshot);
  }

  private async persist(snapshot: UserStoreSnapshot): Promise<void> {
    const statePath = this.persistedStatePath;
    if (statePath === undefined) return;
    const directory = dirname(statePath);
    await mkdir(directory, { recursive: true, mode: 0o700 });
    const temporaryPath = statePath + "." + randomBytes(12).toString("hex") + ".tmp";
    let handle: Awaited<ReturnType<typeof open>> | undefined;
    try {
      handle = await open(temporaryPath, "wx", 0o600);
      await handle.writeFile(JSON.stringify(snapshot) + "\n", "utf8");
      await handle.sync();
      await handle.close();
      handle = undefined;
      await rename(temporaryPath, statePath);
      const directoryHandle = await open(directory, "r");
      try {
        await directoryHandle.sync();
      } finally {
        await directoryHandle.close();
      }
    } catch (error) {
      await handle?.close().catch(() => undefined);
      await unlink(temporaryPath).catch(() => undefined);
      throw error;
    }
  }
}

function applyCommand(
  snapshot: UserStoreSnapshot,
  command: PersistentUserStoreCommand,
  virtualHosts: readonly string[],
): UserStoreSnapshot {
  switch (command.type) {
    case "user.put": {
      const users = snapshot.users.filter((user) => user.name !== command.user.name);
      users.push(command.user);
      return { ...snapshot, users };
    }
    case "user.limit.set": {
      const users = snapshot.users.map((user) => user.name === command.username
        ? { ...user, limits: { ...user.limits, [command.name]: command.value } }
        : user);
      return { ...snapshot, users };
    }
    case "user.limit.clear": {
      const users = snapshot.users.map((user) => {
        if (user.name !== command.username) return user;
        if (command.name === "all") return { ...user, limits: {} };
        const limits = { ...user.limits } as Partial<Record<RabbitMqUserLimitName, number>>;
        delete limits[command.name as RabbitMqUserLimitName];
        return { ...user, limits };
      });
      return { ...snapshot, users };
    }
    case "user.delete":
      return {
        ...snapshot,
        users: snapshot.users.filter((user) => user.name !== command.name),
        permissions: snapshot.permissions.filter((permission) => permission.user !== command.name),
        topicPermissions: snapshot.topicPermissions.filter((permission) => permission.user !== command.name),
      };
    case "permission.set": {
      const currentPermissions = snapshot.permissionsConfigured
        ? snapshot.permissions
        : defaultPermissions(snapshot, virtualHosts);
      const permissions = currentPermissions.filter((permission) => (
        permission.user !== command.user || permission.vhost !== command.vhost
      ));
      permissions.push({ user: command.user, vhost: command.vhost, ...command.permission });
      return { ...snapshot, permissions, permissionsConfigured: true };
    }
    case "permission.clear": {
      const currentPermissions = snapshot.permissionsConfigured
        ? snapshot.permissions
        : defaultPermissions(snapshot, virtualHosts);
      return {
        ...snapshot,
        permissions: currentPermissions.filter((permission) => (
          permission.user !== command.user || permission.vhost !== command.vhost
        )),
        permissionsConfigured: true,
      };
    }
    case "topic-permission.set": {
      const topicPermissions = snapshot.topicPermissions.filter((permission) => (
        permission.user !== command.user || permission.vhost !== command.vhost || permission.exchange !== command.exchange
      ));
      topicPermissions.push({ user: command.user, vhost: command.vhost, exchange: command.exchange, ...command.permission });
      return { ...snapshot, topicPermissions };
    }
    case "topic-permission.clear":
      return {
        ...snapshot,
        topicPermissions: snapshot.topicPermissions.filter((permission) => (
          permission.user !== command.user
          || permission.vhost !== command.vhost
          || (command.exchange !== undefined && permission.exchange !== command.exchange)
        )),
      };
  }
}

function isUserLimitLeaseCommand(command: UserStoreCommand): command is UserLimitLeaseCommand {
  return command.type.startsWith("user.limit.lease.");
}

function userLimitLeaseKey(owner: string, kind: RabbitMqUserLimitLeaseKind, leaseId: string): string {
  return owner + "\u0000" + kind + "\u0000" + leaseId;
}

function userLimitTransitionKey(username: string, kind: RabbitMqUserLimitLeaseKind): string {
  return username + "\u0000" + kind;
}

function userLimitKind(name: RabbitMqUserLimitName): RabbitMqUserLimitLeaseKind {
  return name === "max-connections" ? "connection" : "channel";
}

function defaultPermissions(
  snapshot: UserStoreSnapshot,
  virtualHosts: readonly string[],
): StoredPermission[] {
  return snapshot.users.flatMap((user) => virtualHosts.map((vhost) => ({
    user: user.name,
    vhost,
    configure: ".*",
    write: ".*",
    read: ".*",
  })));
}

function compileSnapshotPermissions(snapshot: UserStoreSnapshot): CompiledRabbitMqPermissions | undefined {
  if (!snapshot.permissionsConfigured) return undefined;
  const permissions: Record<string, Record<string, RabbitMqResourcePermissions>> = Object.create(null) as Record<
    string,
    Record<string, RabbitMqResourcePermissions>
  >;
  for (const permission of snapshot.permissions) {
    const virtualHosts = permissions[permission.user] ??= Object.create(null) as Record<
      string,
      RabbitMqResourcePermissions
    >;
    virtualHosts[permission.vhost] = {
      configure: permission.configure,
      write: permission.write,
      read: permission.read,
    };
  }
  return compileRabbitMqPermissions(permissions);
}

function compileSnapshotTopicPermissions(snapshot: UserStoreSnapshot): CompiledRabbitMqTopicPermissions | undefined {
  if (snapshot.topicPermissions.length === 0) return undefined;
  const permissions: Record<string, Record<string, Record<string, RabbitMqTopicResourcePermissions>>> = Object.create(null) as Record<
    string,
    Record<string, Record<string, RabbitMqTopicResourcePermissions>>
  >;
  for (const permission of snapshot.topicPermissions) {
    const virtualHosts = permissions[permission.user] ??= Object.create(null) as Record<
      string,
      Record<string, RabbitMqTopicResourcePermissions>
    >;
    const exchanges = virtualHosts[permission.vhost] ??= Object.create(null) as Record<
      string,
      RabbitMqTopicResourcePermissions
    >;
    exchanges[permission.exchange] = { write: permission.write, read: permission.read };
  }
  return compileRabbitMqTopicPermissions(permissions);
}

function readSnapshot(value: unknown): UserStoreSnapshot {
  if (!isRecord(value) || value.version !== 1 || !Array.isArray(value.users) || !Array.isArray(value.permissions)
    || typeof value.permissionsConfigured !== "boolean") {
    throw new TypeError("RabbitMQ authentication state file has an unsupported shape");
  }
  const users = value.users.map((entry) => {
    if (!isRecord(entry) || typeof entry.name !== "string" || entry.name.length === 0
      || typeof entry.passwordHash !== "string" || !isHashingAlgorithm(entry.hashingAlgorithm)
      || !Array.isArray(entry.tags) || entry.tags.some((tag) => typeof tag !== "string")
      || !isUserLimits(entry.limits)) {
      throw new TypeError("RabbitMQ authentication state file contains an invalid user");
    }
    validateTags(entry.tags as string[]);
    validateEncodedPasswordHash(Buffer.from(entry.passwordHash, "base64").toString("base64"), entry.hashingAlgorithm);
    return {
      name: entry.name,
      passwordHash: entry.passwordHash,
      hashingAlgorithm: entry.hashingAlgorithm,
      tags: [...entry.tags] as string[],
      limits: { ...entry.limits },
    } satisfies StoredUser;
  });
  const permissions = value.permissions.map((entry) => {
    if (!isRecord(entry) || typeof entry.user !== "string" || typeof entry.vhost !== "string"
      || typeof entry.configure !== "string" || typeof entry.write !== "string" || typeof entry.read !== "string") {
      throw new TypeError("RabbitMQ authentication state file contains an invalid permission");
    }
    const permission = { user: entry.user, vhost: entry.vhost, configure: entry.configure, write: entry.write, read: entry.read };
    validatePermission(permission);
    return permission;
  });
  const topicPermissions = (Array.isArray(value.topicPermissions) ? value.topicPermissions : []).map((entry) => {
    if (!isRecord(entry) || typeof entry.user !== "string" || typeof entry.vhost !== "string"
      || typeof entry.exchange !== "string" || typeof entry.write !== "string" || typeof entry.read !== "string") {
      throw new TypeError("RabbitMQ authentication state file contains an invalid topic permission");
    }
    const permission = {
      user: entry.user,
      vhost: entry.vhost,
      exchange: entry.exchange,
      write: entry.write,
      read: entry.read,
    };
    validateTopicPermission(permission);
    return permission;
  });
  const snapshot: UserStoreSnapshot = {
    version: 1,
    users,
    permissions,
    topicPermissions,
    permissionsConfigured: value.permissionsConfigured,
  };
  compileSnapshotPermissions(snapshot);
  compileSnapshotTopicPermissions(snapshot);
  return snapshot;
}

function readCommand(value: unknown): UserStoreCommand {
  if (!isRecord(value) || typeof value.type !== "string") {
    throw new TypeError("RabbitMQ authentication command has an unsupported shape");
  }
  if (value.type === "user.put") {
    const user = readSnapshot({
      version: 1,
      users: [value.user],
      permissions: [],
      permissionsConfigured: false,
    }).users[0];
    if (user === undefined) throw new TypeError("RabbitMQ authentication command has no user");
    const transitions = value.transitions === undefined ? undefined : readUserLimitLeaseTransitions(value.transitions);
    if (transitions?.some((transition) => transition.username !== user.name)) {
      throw new TypeError("RabbitMQ user command has an invalid user limit transition");
    }
    return { type: "user.put", user, ...(transitions === undefined ? {} : { transitions }) };
  }
  if (value.type === "user.delete" && typeof value.name === "string") {
    return { type: "user.delete", name: value.name };
  }
  if (value.type === "user.limit.set" && typeof value.username === "string"
    && isUserLimitName(value.name) && typeof value.value === "number") {
    validateUserLimit(value.name, value.value);
    const transition = value.transition === undefined ? undefined : readUserLimitLeaseTransition(value.transition);
    if (transition !== undefined
      && (transition.username !== value.username || transition.kind !== userLimitKind(value.name))) {
      throw new TypeError("RabbitMQ user limit command has an invalid transition");
    }
    return {
      type: "user.limit.set",
      username: value.username,
      name: value.name,
      value: value.value,
      ...(transition === undefined ? {} : { transition }),
    };
  }
  if (value.type === "user.limit.clear" && typeof value.username === "string" && typeof value.name === "string") {
    if (value.name.length === 0) throw new TypeError("User limit name must not be empty");
    return { type: "user.limit.clear", username: value.username, name: value.name };
  }
  if (value.type === "permission.set" && typeof value.user === "string" && typeof value.vhost === "string"
    && isRecord(value.permission)) {
    const permission = {
      configure: value.permission.configure,
      write: value.permission.write,
      read: value.permission.read,
    };
    validatePermission(permission);
    return { type: "permission.set", user: value.user, vhost: value.vhost, permission };
  }
  if (value.type === "permission.clear" && typeof value.user === "string" && typeof value.vhost === "string") {
    return { type: "permission.clear", user: value.user, vhost: value.vhost };
  }
  if (value.type === "topic-permission.set" && typeof value.user === "string" && typeof value.vhost === "string"
    && typeof value.exchange === "string" && isRecord(value.permission)) {
    const permission = { write: value.permission.write, read: value.permission.read };
    validateTopicPermission(permission);
    return {
      type: "topic-permission.set",
      user: value.user,
      vhost: value.vhost,
      exchange: value.exchange,
      permission,
    };
  }
  if (value.type === "topic-permission.clear" && typeof value.user === "string" && typeof value.vhost === "string"
    && (value.exchange === undefined || typeof value.exchange === "string")) {
    return {
      type: "topic-permission.clear",
      user: value.user,
      vhost: value.vhost,
      ...(value.exchange === undefined ? {} : { exchange: value.exchange }),
    };
  }
  if (value.type === "user.limit.lease.acquire" && isUserLimitLeaseKind(value.kind)
    && typeof value.username === "string" && typeof value.owner === "string"
    && typeof value.leaseId === "string" && typeof value.expiresAt === "number") {
    validateLeaseFields(value.owner, value.leaseId, value.expiresAt);
    return {
      type: "user.limit.lease.acquire",
      kind: value.kind,
      username: value.username,
      owner: value.owner,
      leaseId: value.leaseId,
      expiresAt: value.expiresAt,
    };
  }
  if (value.type === "user.limit.lease.release" && isUserLimitLeaseKind(value.kind)
    && typeof value.username === "string" && typeof value.owner === "string" && typeof value.leaseId === "string") {
    if (value.username.length === 0 || value.owner.length === 0 || value.leaseId.length === 0) {
      throw new TypeError("RabbitMQ authentication command has an invalid user limit lease");
    }
    return {
      type: "user.limit.lease.release",
      kind: value.kind,
      username: value.username,
      owner: value.owner,
      leaseId: value.leaseId,
    };
  }
  if (value.type === "user.limit.lease.renew-owner" && typeof value.owner === "string"
    && typeof value.expiresAt === "number") {
    validateLeaseFields(value.owner, "runtime", value.expiresAt);
    return { type: "user.limit.lease.renew-owner", owner: value.owner, expiresAt: value.expiresAt };
  }
  if (value.type === "user.limit.lease.clear-owner" && typeof value.owner === "string" && value.owner.length > 0) {
    return { type: "user.limit.lease.clear-owner", owner: value.owner };
  }
  if (value.type === "user.limit.lease.transition.start" || value.type === "user.limit.lease.transition.cancel") {
    const transition = readUserLimitLeaseTransition(value.transition);
    return { type: value.type, transition };
  }
  if (value.type === "user.limit.lease.import") {
    const transition = readUserLimitLeaseTransition(value.transition);
    if (!Array.isArray(value.leases) || !value.leases.every(isUserLimitLeaseSnapshot)) {
      throw new TypeError("RabbitMQ user limit lease import has an invalid lease list");
    }
    return { type: "user.limit.lease.import", transition, leases: value.leases };
  }
  if (value.type === "user.limit.lease.snapshot") {
    return { type: "user.limit.lease.snapshot" };
  }
  throw new TypeError("RabbitMQ authentication command has an unsupported shape");
}

function validatePermission(value: unknown): asserts value is RabbitMqResourcePermissions {
  if (!isRecord(value) || typeof value.configure !== "string" || typeof value.write !== "string"
    || typeof value.read !== "string") {
    throw new TypeError("configure, write, and read permissions must be strings");
  }
  compileRabbitMqPermissions({ _validation: { "/": value as unknown as RabbitMqResourcePermissions } });
}

function validateTopicPermission(value: unknown): asserts value is RabbitMqTopicResourcePermissions {
  if (!isRecord(value) || typeof value.write !== "string" || typeof value.read !== "string") {
    throw new TypeError("write and read topic permissions must be strings");
  }
  compileRabbitMqTopicPermissions({
    _validation: { "/": { _validation: value as unknown as RabbitMqTopicResourcePermissions } },
  });
}

function validateTags(tags: readonly string[]): void {
  if (!Array.isArray(tags) || tags.some((tag) => typeof tag !== "string")) {
    throw new TypeError("tags must be a string or an array of strings");
  }
  if (tags.length > MAX_USER_TAGS) {
    throw new RangeError("A user can have at most " + MAX_USER_TAGS + " tags");
  }
}

function mergeUserLimits(current: RabbitMqUserLimits, updates: RabbitMqUserLimits): RabbitMqUserLimits {
  return { ...current, ...updates };
}

function validateUserLimits(value: unknown): asserts value is RabbitMqUserLimits {
  if (!isRecord(value)) throw new TypeError("limits must be an object");
  for (const [name, limit] of Object.entries(value)) {
    if (!isUserLimitName(name)) {
      throw new TypeError("Unsupported user limit " + name);
    }
    validateUserLimit(name, limit);
  }
}

function validateUserLimit(name: RabbitMqUserLimitName, value: unknown): asserts value is number {
  if (!Number.isSafeInteger(value)) {
    throw new TypeError(name + " must be an integer");
  }
}

function isUserLimits(value: unknown): value is RabbitMqUserLimits {
  if (!isRecord(value)) return false;
  return Object.entries(value).every(([name, limit]) => (
    isUserLimitName(name) && Number.isSafeInteger(limit)
  ));
}

function isUserLimitName(value: unknown): value is RabbitMqUserLimitName {
  return value === "max-connections" || value === "max-channels";
}

function isUserLimitLeaseKind(value: unknown): value is RabbitMqUserLimitLeaseKind {
  return value === "connection" || value === "channel";
}

function readUserLimitLeaseTransition(value: unknown): UserLimitLeaseTransition {
  if (!isRecord(value) || typeof value.username !== "string" || value.username.length === 0
    || !isUserLimitLeaseKind(value.kind) || typeof value.transitionId !== "string"
    || value.transitionId.length === 0) {
    throw new TypeError("RabbitMQ user limit transition has an unsupported shape");
  }
  return { username: value.username, kind: value.kind, transitionId: value.transitionId };
}

function readUserLimitLeaseTransitions(value: unknown): readonly UserLimitLeaseTransition[] {
  if (!Array.isArray(value) || !value.every((item) => {
    try {
      readUserLimitLeaseTransition(item);
      return true;
    } catch {
      return false;
    }
  })) {
    throw new TypeError("RabbitMQ user limit transitions have an unsupported shape");
  }
  return value.map(readUserLimitLeaseTransition);
}

function isUserLimitLeaseSnapshot(value: unknown): value is RabbitMqUserLimitLeaseSnapshot {
  return isRecord(value)
    && isUserLimitLeaseKind(value.kind)
    && typeof value.username === "string"
    && typeof value.owner === "string"
    && value.owner.length > 0
    && typeof value.leaseId === "string"
    && value.leaseId.length > 0
    && typeof value.expiresAt === "number"
    && Number.isSafeInteger(value.expiresAt)
    && value.expiresAt > 0;
}

function validateLeaseFields(owner: string, leaseId: string, expiresAt: number): void {
  if (owner.length === 0 || leaseId.length === 0 || !Number.isSafeInteger(expiresAt) || expiresAt <= 0) {
    throw new TypeError("RabbitMQ authentication command has an invalid user limit lease");
  }
}

function isUserLimitLeaseSnapshotList(value: unknown): value is readonly RabbitMqUserLimitLeaseSnapshot[] {
  return Array.isArray(value) && value.every(isUserLimitLeaseSnapshot);
}

function hashPassword(password: string, algorithm: RabbitMqPasswordHashingAlgorithm): string {
  const salt = randomBytes(PASSWORD_SALT_LENGTH);
  return Buffer.concat([salt, digest(algorithm, Buffer.concat([salt, Buffer.from(password, "utf8")]))]).toString("base64");
}

function verifyPassword(password: string, encodedHash: string, algorithm: RabbitMqPasswordHashingAlgorithm): boolean {
  if (encodedHash.length === 0 || password.length === 0) return false;
  let hash: Buffer;
  try {
    hash = Buffer.from(encodedHash, "base64");
  } catch {
    return false;
  }
  const digestLength = digest(algorithm, Buffer.alloc(0)).byteLength;
  if (hash.byteLength !== PASSWORD_SALT_LENGTH + digestLength) return false;
  const salt = hash.subarray(0, PASSWORD_SALT_LENGTH);
  const expected = hash.subarray(PASSWORD_SALT_LENGTH);
  const actual = digest(algorithm, Buffer.concat([salt, Buffer.from(password, "utf8")]));
  return timingSafeEqual(expected, actual);
}

function validateEncodedPasswordHash(
  value: string,
  algorithm: RabbitMqPasswordHashingAlgorithm,
): string {
  if (value.length === 0) return "";
  if (!/^[A-Za-z0-9+/]+={0,2}$/u.test(value) || value.length % 4 === 1) {
    throw new TypeError("password_hash must be valid base64");
  }
  const decoded = Buffer.from(value, "base64");
  const expectedLength = PASSWORD_SALT_LENGTH + digest(algorithm, Buffer.alloc(0)).byteLength;
  if (decoded.byteLength !== expectedLength) {
    throw new TypeError("password_hash has an invalid length for " + algorithm);
  }
  return decoded.toString("base64");
}

function digest(algorithm: RabbitMqPasswordHashingAlgorithm, value: Uint8Array): Buffer {
  const name = algorithm === "rabbit_password_hashing_sha512"
    ? "sha512"
    : algorithm === "rabbit_password_hashing_md5"
      ? "md5"
      : "sha256";
  return createHash(name).update(value).digest();
}

function isHashingAlgorithm(value: unknown): value is RabbitMqPasswordHashingAlgorithm {
  return value === "rabbit_password_hashing_sha256"
    || value === "rabbit_password_hashing_sha512"
    || value === "rabbit_password_hashing_md5";
}

function isJsonObject(value: unknown): value is Readonly<Record<string, JsonValue>> {
  return isRecord(value) && Object.values(value).every(isJsonValue);
}

function isJsonValue(value: unknown): value is JsonValue {
  if (value === null || typeof value === "string" || typeof value === "boolean") return true;
  if (typeof value === "number") return Number.isFinite(value);
  if (Array.isArray(value)) return value.every(isJsonValue);
  return isJsonObject(value);
}

function copyJsonObject(value: Readonly<Record<string, JsonValue>>): Readonly<Record<string, JsonValue>> {
  return JSON.parse(JSON.stringify(value)) as Readonly<Record<string, JsonValue>>;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isErrorCode(error: unknown, code: string): boolean {
  return typeof error === "object" && error !== null && "code" in error && error.code === code;
}

function compareStrings(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}
