import { randomBytes } from "node:crypto";
import { mkdir, open, readFile, rename, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";

export type RabbitMqRuntimeParameterValue =
  | string
  | number
  | boolean
  | null
  | readonly RabbitMqRuntimeParameterValue[]
  | { readonly [key: string]: RabbitMqRuntimeParameterValue };

export interface RabbitMqRuntimeParameter {
  readonly component: string;
  readonly vhost: string;
  readonly name: string;
  readonly value: RabbitMqRuntimeParameterValue;
}

export interface RabbitMqGlobalRuntimeParameter {
  readonly name: string;
  readonly value: RabbitMqRuntimeParameterValue;
}

export type RabbitMqVirtualHostLimitName = "max-connections" | "max-queues";

export interface RabbitMqVirtualHostLimits {
  readonly "max-connections"?: number;
  readonly "max-queues"?: number;
}

export interface RabbitMqVirtualHostConnectionLeaseSnapshot {
  readonly vhost: string;
  readonly owner: string;
  readonly leaseId: string;
  readonly expiresAt: number;
}

export interface RabbitMqVirtualHostConnectionLeaseSnapshotPage {
  readonly transitionId: string;
  readonly ready: boolean;
  readonly total: number;
  readonly leases: readonly RabbitMqVirtualHostConnectionLeaseSnapshot[];
}

export interface RabbitMqRuntimeParameterStoreOptions {
  readonly virtualHosts: readonly string[];
  readonly runtimeNodeId?: string;
}

interface RuntimeParameterStoreSnapshot {
  readonly version: 1;
  readonly parameters: readonly RabbitMqRuntimeParameter[];
  readonly globalParameters: readonly RabbitMqGlobalRuntimeParameter[];
}

export type RabbitMqRuntimeParameterStoreCommand =
  | { readonly type: "parameter.put"; readonly parameter: RabbitMqRuntimeParameter }
  | { readonly type: "parameter.delete"; readonly vhost: string; readonly component: string; readonly name: string }
  | { readonly type: "parameter.clear-vhost"; readonly vhost: string }
  | { readonly type: "parameter.global.put"; readonly parameter: RabbitMqGlobalRuntimeParameter }
  | { readonly type: "parameter.global.delete"; readonly name: string }
  | {
    readonly type: "vhost.connection.lease.acquire";
    readonly vhost: string;
    readonly owner: string;
    readonly leaseId: string;
    readonly expiresAt: number;
  }
  | { readonly type: "vhost.connection.lease.release"; readonly vhost: string; readonly owner: string; readonly leaseId: string }
  | { readonly type: "vhost.connection.lease.renew-owner"; readonly owner: string; readonly expiresAt: number }
  | { readonly type: "vhost.connection.lease.clear-owner"; readonly owner: string }
  | { readonly type: "vhost.connection.lease.clear-vhost"; readonly vhost: string }
  | { readonly type: "vhost.connection.lease.transition.start"; readonly vhost: string; readonly transitionId: string }
  | { readonly type: "vhost.connection.lease.transition.cancel"; readonly vhost: string; readonly transitionId: string }
  | {
    readonly type: "vhost.connection.lease.import";
    readonly vhost: string;
    readonly transitionId: string;
    readonly leases: readonly RabbitMqVirtualHostConnectionLeaseSnapshot[];
  }
  | {
    readonly type: "parameter.put.with-vhost-connection-transition";
    readonly parameter: RabbitMqRuntimeParameter;
    readonly vhost: string;
    readonly transitionId: string;
  };

const VHOST_LIMIT_COMPONENT = "vhost-limits";
const VHOST_LIMIT_PARAMETER = "limits";
const VHOST_CONNECTION_LEASE_TTL_MS = 30_000;

interface VirtualHostConnectionLease {
  readonly vhost: string;
  readonly owner: string;
  expiresAt: number;
}

export class RabbitMqRuntimeParameterStore {
  private readonly virtualHosts: Set<string>;
  private snapshot: RuntimeParameterStoreSnapshot = { version: 1, parameters: [], globalParameters: [] };
  private persistedStatePath: string | undefined;
  private commandSubmitter: ((command: RabbitMqRuntimeParameterStoreCommand) => Promise<unknown>) | undefined;
  private virtualHostConnectionLeaseSnapshotter: ((
    vhost: string,
    transitionId: string,
  ) => Promise<readonly RabbitMqVirtualHostConnectionLeaseSnapshot[]>) | undefined;
  private readonly runtimeNodeId: string;
  private readonly activeVirtualHostConnectionLeases = new Map<string, VirtualHostConnectionLease>();
  private readonly localUnreplicatedVirtualHostConnectionLeases = new Map<string, VirtualHostConnectionLease>();
  private readonly virtualHostConnectionLeaseTransitions = new Map<string, string>();
  private readonly virtualHostConnectionLeaseTransitionSnapshots = new Map<
    string,
    readonly RabbitMqVirtualHostConnectionLeaseSnapshot[]
  >();
  private readonly virtualHostConnectionLeaseTransitionTombstones = new Map<string, Set<string>>();
  private applyTail: Promise<void> = Promise.resolve();

  constructor(options: RabbitMqRuntimeParameterStoreOptions) {
    this.virtualHosts = new Set(options.virtualHosts);
    this.runtimeNodeId = options.runtimeNodeId ?? "rabbit@localhost";
  }

  async initialize(dataDirectory: string | undefined): Promise<void> {
    if (dataDirectory === undefined) return;
    const statePath = join(dataDirectory, "rabbitmq-typescript-runtime-parameters.json");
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
      throw new Error("RabbitMQ runtime parameter state file contains invalid JSON", { cause: error });
    }
    this.snapshot = readSnapshot(parsed, this.virtualHosts);
    this.persistedStatePath = statePath;
  }

  setCommandSubmitter(submitter: (command: RabbitMqRuntimeParameterStoreCommand) => Promise<unknown>): void {
    this.commandSubmitter = submitter;
  }

  setVirtualHostConnectionLeaseSnapshotter(
    snapshotter: (
      vhost: string,
      transitionId: string,
    ) => Promise<readonly RabbitMqVirtualHostConnectionLeaseSnapshot[]>,
  ): void {
    this.virtualHostConnectionLeaseSnapshotter = snapshotter;
  }

  setVirtualHosts(virtualHosts: readonly string[]): void {
    this.virtualHosts.clear();
    for (const virtualHost of virtualHosts) this.virtualHosts.add(virtualHost);
  }

  list(vhost?: string, component?: string): readonly RabbitMqRuntimeParameter[] {
    return this.snapshot.parameters
      .filter((parameter) => (vhost === undefined || parameter.vhost === vhost)
        && (component === undefined || parameter.component === component))
      .map(copyParameter)
      .sort((left, right) => compareStrings(left.vhost, right.vhost)
        || compareStrings(left.component, right.component)
        || compareStrings(left.name, right.name));
  }

  get(vhost: string, component: string, name: string): RabbitMqRuntimeParameter | undefined {
    const parameter = this.snapshot.parameters.find((candidate) => (
      candidate.vhost === vhost && candidate.component === component && candidate.name === name
    ));
    return parameter === undefined ? undefined : copyParameter(parameter);
  }

  async put(parameter: RabbitMqRuntimeParameter): Promise<void> {
    const checked = readRuntimeParameter(parameter, this.virtualHosts);
    if (checked.component === "policy") throw new TypeError("Policies must be managed through the policy API");
    validateBuiltInRuntimeParameter(checked);
    if (checked.component === VHOST_LIMIT_COMPONENT && checked.name === VHOST_LIMIT_PARAMETER) {
      await this.putVirtualHostLimitsParameter(checked);
      return;
    }
    await this.submit({ type: "parameter.put", parameter: checked });
  }

  async delete(vhost: string, component: string, name: string): Promise<void> {
    if (vhost.length === 0 || !this.virtualHosts.has(vhost)) throw new TypeError("Virtual host does not exist");
    if (component.length === 0) throw new TypeError("Runtime parameter component must not be empty");
    if (name.length === 0) throw new TypeError("Runtime parameter name must not be empty");
    await this.submit({ type: "parameter.delete", vhost, component, name });
  }

  listGlobal(): readonly RabbitMqGlobalRuntimeParameter[] {
    return this.snapshot.globalParameters.map(copyGlobalParameter)
      .sort((left, right) => compareStrings(left.name, right.name));
  }

  /** Configured cluster display name, or the node name until one is set. */
  clusterName(nodeName: string): string {
    const configured = this.getGlobal("cluster_name")?.value;
    return typeof configured === "string" ? configured : nodeName;
  }

  getGlobal(name: string): RabbitMqGlobalRuntimeParameter | undefined {
    const parameter = this.snapshot.globalParameters.find((candidate) => candidate.name === name);
    return parameter === undefined ? undefined : copyGlobalParameter(parameter);
  }

  async putGlobal(parameter: RabbitMqGlobalRuntimeParameter): Promise<void> {
    const checked = readGlobalParameter(parameter);
    if (checked.name === "cluster_name" && typeof checked.value !== "string") {
      throw new TypeError("cluster_name must be a string");
    }
    await this.submit({ type: "parameter.global.put", parameter: checked });
  }

  async deleteGlobal(name: string): Promise<void> {
    if (name.length === 0) throw new TypeError("Global runtime parameter name must not be empty");
    await this.submit({ type: "parameter.global.delete", name });
  }

  getVirtualHostLimits(vhost: string): RabbitMqVirtualHostLimits {
    const parameter = this.get(vhost, VHOST_LIMIT_COMPONENT, VHOST_LIMIT_PARAMETER);
    if (parameter === undefined) return {};
    return readVirtualHostLimits(parameter.value);
  }

  getVirtualHostLimit(vhost: string, name: RabbitMqVirtualHostLimitName): number | undefined {
    const limit = this.getVirtualHostLimits(vhost)[name];
    return limit === undefined || limit < 0 ? undefined : limit;
  }

  async setVirtualHostLimit(vhost: string, name: RabbitMqVirtualHostLimitName, value: number): Promise<void> {
    validateVirtualHostLimit(name, value);
    const limits = { ...this.getVirtualHostLimits(vhost), [name]: value };
    await this.put({ component: VHOST_LIMIT_COMPONENT, vhost, name: VHOST_LIMIT_PARAMETER, value: limits });
  }

  private async putVirtualHostLimitsParameter(parameter: RabbitMqRuntimeParameter): Promise<void> {
    const limits = readVirtualHostLimits(parameter.value);
    if (limits["max-connections"] === undefined || limits["max-connections"] < 0
      || this.getVirtualHostLimit(parameter.vhost, "max-connections") !== undefined) {
      await this.submit({ type: "parameter.put", parameter });
      return;
    }
    const transitionId = randomBytes(16).toString("hex");
    const deadline = Date.now() + 30_000;
    while (await this.submit({
      type: "vhost.connection.lease.transition.start",
      vhost: parameter.vhost,
      transitionId,
    }) !== true) {
      if (Date.now() >= deadline) throw new Error("Timed out waiting for a virtual host connection limit update to finish");
      await new Promise<void>((resolve) => setTimeout(resolve, 10));
    }
    try {
      const leases = this.virtualHostConnectionLeaseSnapshotter === undefined
        ? this.localUnreplicatedVirtualHostConnectionLeaseSnapshots(parameter.vhost)
        : await this.virtualHostConnectionLeaseSnapshotter(parameter.vhost, transitionId);
      for (let offset = 0; offset < leases.length; offset += 128) {
        await this.submit({
          type: "vhost.connection.lease.import",
          vhost: parameter.vhost,
          transitionId,
          leases: leases.slice(offset, offset + 128),
        });
      }
      await this.submit({
        type: "parameter.put.with-vhost-connection-transition",
        parameter,
        vhost: parameter.vhost,
        transitionId,
      });
    } catch (error) {
      await this.submit({
        type: "vhost.connection.lease.transition.cancel",
        vhost: parameter.vhost,
        transitionId,
      }).catch(() => undefined);
      throw error;
    }
  }

  async clearVirtualHostLimit(vhost: string, name: RabbitMqVirtualHostLimitName): Promise<void> {
    const limits = { ...this.getVirtualHostLimits(vhost) };
    delete limits[name];
    if (Object.keys(limits).length === 0) {
      if (this.get(vhost, VHOST_LIMIT_COMPONENT, VHOST_LIMIT_PARAMETER) !== undefined) {
        await this.delete(vhost, VHOST_LIMIT_COMPONENT, VHOST_LIMIT_PARAMETER);
      }
      return;
    }
    await this.put({ component: VHOST_LIMIT_COMPONENT, vhost, name: VHOST_LIMIT_PARAMETER, value: limits });
  }

  async tryAcquireVirtualHostConnection(vhost: string, leaseId: string): Promise<boolean> {
    if (leaseId.length === 0) throw new TypeError("Virtual host connection lease ID must not be empty");
    if (!this.shouldReplicateVirtualHostConnectionLease(vhost)) {
      return this.trackUnreplicatedVirtualHostConnectionLease(vhost, leaseId);
    }
    const result = await this.submit({
      type: "vhost.connection.lease.acquire",
      vhost,
      owner: this.runtimeNodeId,
      leaseId,
      expiresAt: Date.now() + VHOST_CONNECTION_LEASE_TTL_MS,
    });
    return result === true;
  }

  async releaseVirtualHostConnection(leaseId: string): Promise<void> {
    const key = virtualHostConnectionLeaseKey(this.runtimeNodeId, leaseId);
    const active = this.activeVirtualHostConnectionLeases.get(key);
    const local = this.localUnreplicatedVirtualHostConnectionLeases.get(key);
    const vhost = active?.vhost ?? local?.vhost;
    if (vhost === undefined) return;
    if (active === undefined && !this.shouldReplicateVirtualHostConnectionLease(vhost)) {
      this.localUnreplicatedVirtualHostConnectionLeases.delete(key);
      return;
    }
    await this.submit({
      type: "vhost.connection.lease.release",
      vhost,
      owner: this.runtimeNodeId,
      leaseId,
    });
  }

  async renewRuntimeVirtualHostConnectionLeases(): Promise<void> {
    if (this.commandSubmitter === undefined
      || ![...this.activeVirtualHostConnectionLeases.values()].some((lease) => lease.owner === this.runtimeNodeId)) return;
    await this.submit({
      type: "vhost.connection.lease.renew-owner",
      owner: this.runtimeNodeId,
      expiresAt: Date.now() + VHOST_CONNECTION_LEASE_TTL_MS,
    });
  }

  async clearRuntimeVirtualHostConnectionLeases(): Promise<void> {
    if (![...this.activeVirtualHostConnectionLeases.values()].some((lease) => lease.owner === this.runtimeNodeId)
      && ![...this.localUnreplicatedVirtualHostConnectionLeases.values()]
        .some((lease) => lease.owner === this.runtimeNodeId)) return;
    await this.submit({ type: "vhost.connection.lease.clear-owner", owner: this.runtimeNodeId });
  }

  async localVirtualHostConnectionLeaseSnapshotPage(
    vhost: string,
    transitionId: string,
    offset: number,
    limit: number,
  ): Promise<RabbitMqVirtualHostConnectionLeaseSnapshotPage> {
    await this.applyTail;
    if (this.virtualHostConnectionLeaseTransitions.get(vhost) !== transitionId) {
      return { transitionId, ready: false, total: 0, leases: [] };
    }
    let snapshot = this.virtualHostConnectionLeaseTransitionSnapshots.get(transitionId);
    if (snapshot === undefined) {
      snapshot = this.localUnreplicatedVirtualHostConnectionLeaseSnapshots(vhost);
      this.virtualHostConnectionLeaseTransitionSnapshots.set(transitionId, snapshot);
    }
    return { transitionId, ready: true, total: snapshot.length, leases: snapshot.slice(offset, offset + limit) };
  }

  async removeVirtualHost(vhost: string): Promise<void> {
    this.virtualHosts.delete(vhost);
    if (this.snapshot.parameters.some((parameter) => parameter.vhost === vhost)) {
      await this.submit({ type: "parameter.clear-vhost", vhost });
    }
    await this.submit({ type: "vhost.connection.lease.clear-vhost", vhost });
  }

  async applyReplicatedCommand(bytes: Uint8Array): Promise<boolean | undefined> {
    let envelope: unknown;
    try {
      envelope = JSON.parse(Buffer.from(bytes).toString("utf8")) as unknown;
    } catch (error) {
      throw new Error("RabbitMQ runtime parameter command contains invalid JSON", { cause: error });
    }
    if (!isRecord(envelope) || envelope.version !== 1) {
      throw new TypeError("RabbitMQ runtime parameter command has an unsupported shape");
    }
    return this.enqueueApply(readCommand(envelope.command, this.virtualHosts));
  }

  private async submit(command: RabbitMqRuntimeParameterStoreCommand): Promise<unknown> {
    const submitter = this.commandSubmitter;
    if (submitter === undefined) {
      return this.enqueueApply(command);
    }
    return submitter(command);
  }

  private enqueueApply(command: RabbitMqRuntimeParameterStoreCommand): Promise<boolean | undefined> {
    const operation = this.applyTail.then(() => this.apply(command));
    this.applyTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private async apply(command: RabbitMqRuntimeParameterStoreCommand): Promise<boolean | undefined> {
    if (isVirtualHostConnectionLeaseCommand(command)) {
      return this.applyVirtualHostConnectionLeaseCommand(command);
    }
    let parameters = this.snapshot.parameters;
    let globalParameters = this.snapshot.globalParameters;
    const transitionToFinish = command.type === "parameter.put.with-vhost-connection-transition"
      ? { vhost: command.vhost, transitionId: command.transitionId }
      : undefined;
    if (command.type === "parameter.put" || command.type === "parameter.put.with-vhost-connection-transition") {
      parameters = [
        ...parameters.filter((parameter) => parameter.vhost !== command.parameter.vhost
          || parameter.component !== command.parameter.component || parameter.name !== command.parameter.name),
        command.parameter,
      ];
    } else if (command.type === "parameter.delete") {
      parameters = parameters.filter((parameter) => parameter.vhost !== command.vhost
        || parameter.component !== command.component || parameter.name !== command.name);
    } else if (command.type === "parameter.clear-vhost") {
      parameters = parameters.filter((parameter) => parameter.vhost !== command.vhost);
    } else if (command.type === "parameter.global.put") {
      globalParameters = [
        ...globalParameters.filter((parameter) => parameter.name !== command.parameter.name),
        command.parameter,
      ];
    } else {
      globalParameters = globalParameters.filter((parameter) => parameter.name !== command.name);
    }
    const next: RuntimeParameterStoreSnapshot = { version: 1, parameters, globalParameters };
    await this.persist(next);
    this.snapshot = next;
    if (transitionToFinish !== undefined) {
      this.finishVirtualHostConnectionLeaseTransition(transitionToFinish.vhost, transitionToFinish.transitionId);
    }
    return undefined;
  }

  private applyVirtualHostConnectionLeaseCommand(
    command: Extract<RabbitMqRuntimeParameterStoreCommand, { readonly type: `vhost.connection.lease.${string}` }>,
  ): boolean | undefined {
    const now = Date.now();
    for (const [key, lease] of this.activeVirtualHostConnectionLeases) {
      if (lease.expiresAt <= now) this.activeVirtualHostConnectionLeases.delete(key);
    }
    if (command.type === "vhost.connection.lease.acquire") {
      const key = virtualHostConnectionLeaseKey(command.owner, command.leaseId);
      const existing = this.activeVirtualHostConnectionLeases.get(key);
      if (existing !== undefined) return existing.vhost === command.vhost;
      if (!this.virtualHosts.has(command.vhost)) return false;
      const limit = this.getVirtualHostLimit(command.vhost, "max-connections");
      const activeForVirtualHost = [...this.activeVirtualHostConnectionLeases.values()]
        .filter((lease) => lease.vhost === command.vhost).length;
      if (limit !== undefined && activeForVirtualHost >= limit) return false;
      this.activeVirtualHostConnectionLeases.set(key, {
        vhost: command.vhost,
        owner: command.owner,
        expiresAt: command.expiresAt,
      });
      this.localUnreplicatedVirtualHostConnectionLeases.delete(key);
      return true;
    }
    if (command.type === "vhost.connection.lease.release") {
      const key = virtualHostConnectionLeaseKey(command.owner, command.leaseId);
      const transitionId = this.virtualHostConnectionLeaseTransitions.get(command.vhost);
      if (transitionId !== undefined) {
        const tombstones = this.virtualHostConnectionLeaseTransitionTombstones.get(transitionId) ?? new Set<string>();
        tombstones.add(key);
        this.virtualHostConnectionLeaseTransitionTombstones.set(transitionId, tombstones);
      }
      this.activeVirtualHostConnectionLeases.delete(key);
      this.localUnreplicatedVirtualHostConnectionLeases.delete(key);
      return undefined;
    }
    if (command.type === "vhost.connection.lease.renew-owner") {
      for (const lease of this.activeVirtualHostConnectionLeases.values()) {
        if (lease.owner === command.owner) lease.expiresAt = Math.max(lease.expiresAt, command.expiresAt);
      }
      return undefined;
    }
    if (command.type === "vhost.connection.lease.transition.start") {
      if (this.virtualHostConnectionLeaseTransitions.has(command.vhost)) return false;
      this.virtualHostConnectionLeaseTransitions.set(command.vhost, command.transitionId);
      return true;
    }
    if (command.type === "vhost.connection.lease.transition.cancel") {
      this.finishVirtualHostConnectionLeaseTransition(command.vhost, command.transitionId);
      return undefined;
    }
    if (command.type === "vhost.connection.lease.clear-vhost") {
      for (const [key, lease] of this.activeVirtualHostConnectionLeases) {
        if (lease.vhost === command.vhost) this.activeVirtualHostConnectionLeases.delete(key);
      }
      for (const [key, lease] of this.localUnreplicatedVirtualHostConnectionLeases) {
        if (lease.vhost === command.vhost) this.localUnreplicatedVirtualHostConnectionLeases.delete(key);
      }
      const transitionId = this.virtualHostConnectionLeaseTransitions.get(command.vhost);
      if (transitionId !== undefined) this.finishVirtualHostConnectionLeaseTransition(command.vhost, transitionId);
      return undefined;
    }
    if (command.type === "vhost.connection.lease.import") {
      if (this.virtualHostConnectionLeaseTransitions.get(command.vhost) !== command.transitionId) return undefined;
      const tombstones = this.virtualHostConnectionLeaseTransitionTombstones.get(command.transitionId);
      for (const lease of command.leases) {
        if (lease.vhost !== command.vhost) {
          throw new TypeError("RabbitMQ virtual host connection lease import has an invalid virtual host");
        }
        const key = virtualHostConnectionLeaseKey(lease.owner, lease.leaseId);
        if (tombstones?.has(key)) continue;
        const existing = this.activeVirtualHostConnectionLeases.get(key);
        if (existing !== undefined && existing.vhost !== lease.vhost) {
          throw new TypeError("RabbitMQ virtual host connection lease import conflicts with an active lease");
        }
        this.activeVirtualHostConnectionLeases.set(key, {
          vhost: lease.vhost,
          owner: lease.owner,
          expiresAt: lease.expiresAt,
        });
        this.localUnreplicatedVirtualHostConnectionLeases.delete(key);
      }
      return undefined;
    }
    for (const [key, lease] of this.activeVirtualHostConnectionLeases) {
      if (lease.owner === command.owner) this.activeVirtualHostConnectionLeases.delete(key);
    }
    for (const [key, lease] of this.localUnreplicatedVirtualHostConnectionLeases) {
      if (lease.owner === command.owner) this.localUnreplicatedVirtualHostConnectionLeases.delete(key);
    }
    return undefined;
  }

  private shouldReplicateVirtualHostConnectionLease(vhost: string): boolean {
    if (this.virtualHostConnectionLeaseTransitions.has(vhost)) return true;
    return this.getVirtualHostLimit(vhost, "max-connections") !== undefined;
  }

  private trackUnreplicatedVirtualHostConnectionLease(vhost: string, leaseId: string): boolean {
    if (!this.virtualHosts.has(vhost)) return false;
    const key = virtualHostConnectionLeaseKey(this.runtimeNodeId, leaseId);
    const existing = this.localUnreplicatedVirtualHostConnectionLeases.get(key)
      ?? this.activeVirtualHostConnectionLeases.get(key);
    if (existing !== undefined) return existing.vhost === vhost;
    this.localUnreplicatedVirtualHostConnectionLeases.set(key, {
      vhost,
      owner: this.runtimeNodeId,
      expiresAt: Number.MAX_SAFE_INTEGER,
    });
    return true;
  }

  private localUnreplicatedVirtualHostConnectionLeaseSnapshots(
    vhost: string,
  ): readonly RabbitMqVirtualHostConnectionLeaseSnapshot[] {
    return [...this.localUnreplicatedVirtualHostConnectionLeases]
      .filter(([, lease]) => lease.vhost === vhost)
      .map(([key, lease]) => ({
        vhost: lease.vhost,
        owner: lease.owner,
        leaseId: key.split("\u0000").slice(1).join("\u0000"),
        expiresAt: Date.now() + VHOST_CONNECTION_LEASE_TTL_MS,
      }))
      .sort((left, right) => compareStrings(left.leaseId, right.leaseId));
  }

  private finishVirtualHostConnectionLeaseTransition(vhost: string, transitionId: string): void {
    if (this.virtualHostConnectionLeaseTransitions.get(vhost) !== transitionId) return;
    this.virtualHostConnectionLeaseTransitions.delete(vhost);
    this.virtualHostConnectionLeaseTransitionSnapshots.delete(transitionId);
    this.virtualHostConnectionLeaseTransitionTombstones.delete(transitionId);
  }

  private async persist(snapshot: RuntimeParameterStoreSnapshot): Promise<void> {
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

function readSnapshot(value: unknown, virtualHosts: ReadonlySet<string>): RuntimeParameterStoreSnapshot {
  if (!isRecord(value) || value.version !== 1 || !Array.isArray(value.parameters)
    || (value.globalParameters !== undefined && !Array.isArray(value.globalParameters))) {
    throw new TypeError("RabbitMQ runtime parameter state file has an unsupported shape");
  }
  const parameters = value.parameters.map((parameter) => readRuntimeParameter(parameter, virtualHosts, false))
    .filter((parameter) => virtualHosts.has(parameter.vhost));
  const globalParameters = (value.globalParameters ?? []).map(readGlobalParameter);
  assertUnique(parameters, (parameter) => `${parameter.vhost}\u0000${parameter.component}\u0000${parameter.name}`);
  assertUnique(globalParameters, (parameter) => parameter.name);
  for (const parameter of parameters) validateBuiltInRuntimeParameter(parameter);
  return { version: 1, parameters, globalParameters };
}

function readCommand(value: unknown, virtualHosts: ReadonlySet<string>): RabbitMqRuntimeParameterStoreCommand {
  if (!isRecord(value) || typeof value.type !== "string") {
    throw new TypeError("RabbitMQ runtime parameter command has an unsupported shape");
  }
  if (value.type === "parameter.put") {
    const parameter = readRuntimeParameter(value.parameter, virtualHosts, false);
    validateBuiltInRuntimeParameter(parameter);
    return { type: "parameter.put", parameter };
  }
  if (value.type === "parameter.put.with-vhost-connection-transition"
    && typeof value.vhost === "string" && value.vhost.length > 0
    && typeof value.transitionId === "string" && value.transitionId.length > 0) {
    const parameter = readRuntimeParameter(value.parameter, virtualHosts, false);
    validateBuiltInRuntimeParameter(parameter);
    if (parameter.vhost !== value.vhost || parameter.component !== VHOST_LIMIT_COMPONENT
      || parameter.name !== VHOST_LIMIT_PARAMETER) {
      throw new TypeError("RabbitMQ virtual host connection limit transition has an invalid parameter");
    }
    return {
      type: "parameter.put.with-vhost-connection-transition",
      parameter,
      vhost: value.vhost,
      transitionId: value.transitionId,
    };
  }
  if (value.type === "parameter.delete"
    && typeof value.vhost === "string" && value.vhost.length > 0
    && typeof value.component === "string" && value.component.length > 0
    && typeof value.name === "string" && value.name.length > 0) {
    return { type: "parameter.delete", vhost: value.vhost, component: value.component, name: value.name };
  }
  if (value.type === "parameter.clear-vhost" && typeof value.vhost === "string" && value.vhost.length > 0) {
    return { type: "parameter.clear-vhost", vhost: value.vhost };
  }
  if (value.type === "parameter.global.put") {
    return { type: "parameter.global.put", parameter: readGlobalParameter(value.parameter) };
  }
  if (value.type === "parameter.global.delete" && typeof value.name === "string" && value.name.length > 0) {
    return { type: "parameter.global.delete", name: value.name };
  }
  if (value.type === "vhost.connection.lease.acquire"
    && typeof value.vhost === "string" && value.vhost.length > 0
    && typeof value.owner === "string" && value.owner.length > 0
    && typeof value.leaseId === "string" && value.leaseId.length > 0
    && typeof value.expiresAt === "number" && Number.isSafeInteger(value.expiresAt)) {
    return {
      type: "vhost.connection.lease.acquire",
      vhost: value.vhost,
      owner: value.owner,
      leaseId: value.leaseId,
      expiresAt: value.expiresAt,
    };
  }
  if (value.type === "vhost.connection.lease.release"
    && typeof value.vhost === "string" && value.vhost.length > 0
    && typeof value.owner === "string" && value.owner.length > 0
    && typeof value.leaseId === "string" && value.leaseId.length > 0) {
    return {
      type: "vhost.connection.lease.release",
      vhost: value.vhost,
      owner: value.owner,
      leaseId: value.leaseId,
    };
  }
  if (value.type === "vhost.connection.lease.renew-owner"
    && typeof value.owner === "string" && value.owner.length > 0
    && typeof value.expiresAt === "number" && Number.isSafeInteger(value.expiresAt)) {
    return { type: "vhost.connection.lease.renew-owner", owner: value.owner, expiresAt: value.expiresAt };
  }
  if (value.type === "vhost.connection.lease.clear-owner"
    && typeof value.owner === "string" && value.owner.length > 0) {
    return { type: "vhost.connection.lease.clear-owner", owner: value.owner };
  }
  if (value.type === "vhost.connection.lease.clear-vhost"
    && typeof value.vhost === "string" && value.vhost.length > 0) {
    return { type: "vhost.connection.lease.clear-vhost", vhost: value.vhost };
  }
  if ((value.type === "vhost.connection.lease.transition.start"
    || value.type === "vhost.connection.lease.transition.cancel")
    && typeof value.vhost === "string" && value.vhost.length > 0
    && typeof value.transitionId === "string" && value.transitionId.length > 0) {
    return {
      type: value.type,
      vhost: value.vhost,
      transitionId: value.transitionId,
    };
  }
  if (value.type === "vhost.connection.lease.import"
    && typeof value.vhost === "string" && value.vhost.length > 0
    && typeof value.transitionId === "string" && value.transitionId.length > 0
    && Array.isArray(value.leases)) {
    return {
      type: "vhost.connection.lease.import",
      vhost: value.vhost,
      transitionId: value.transitionId,
      leases: value.leases.map(readVirtualHostConnectionLeaseSnapshot),
    };
  }
  throw new TypeError("RabbitMQ runtime parameter command has an unsupported shape");
}

function isVirtualHostConnectionLeaseCommand(
  command: RabbitMqRuntimeParameterStoreCommand,
): command is Extract<RabbitMqRuntimeParameterStoreCommand, { readonly type: `vhost.connection.lease.${string}` }> {
  return command.type === "vhost.connection.lease.acquire"
    || command.type === "vhost.connection.lease.release"
    || command.type === "vhost.connection.lease.renew-owner"
    || command.type === "vhost.connection.lease.clear-owner"
    || command.type === "vhost.connection.lease.clear-vhost"
    || command.type === "vhost.connection.lease.transition.start"
    || command.type === "vhost.connection.lease.transition.cancel"
    || command.type === "vhost.connection.lease.import";
}

function readVirtualHostConnectionLeaseSnapshot(value: unknown): RabbitMqVirtualHostConnectionLeaseSnapshot {
  if (!isRecord(value) || typeof value.vhost !== "string" || value.vhost.length === 0
    || typeof value.owner !== "string" || value.owner.length === 0
    || typeof value.leaseId !== "string" || value.leaseId.length === 0
    || typeof value.expiresAt !== "number" || !Number.isSafeInteger(value.expiresAt)) {
    throw new TypeError("RabbitMQ virtual host connection lease snapshot has an invalid shape");
  }
  return {
    vhost: value.vhost,
    owner: value.owner,
    leaseId: value.leaseId,
    expiresAt: value.expiresAt,
  };
}

function readRuntimeParameter(
  value: unknown,
  virtualHosts: ReadonlySet<string>,
  requireKnownVirtualHost = true,
): RabbitMqRuntimeParameter {
  if (!isRecord(value) || typeof value.component !== "string" || value.component.length === 0
    || typeof value.vhost !== "string" || value.vhost.length === 0
    || (requireKnownVirtualHost && !virtualHosts.has(value.vhost))
    || typeof value.name !== "string" || value.name.length === 0 || !isRuntimeParameterValue(value.value)) {
    throw new TypeError("RabbitMQ runtime parameter has an invalid shape");
  }
  return { component: value.component, vhost: value.vhost, name: value.name, value: copyJsonValue(value.value) };
}

function readGlobalParameter(value: unknown): RabbitMqGlobalRuntimeParameter {
  if (!isRecord(value) || typeof value.name !== "string" || value.name.length === 0
    || !isRuntimeParameterValue(value.value)) {
    throw new TypeError("RabbitMQ global runtime parameter has an invalid shape");
  }
  return { name: value.name, value: copyJsonValue(value.value) };
}

function validateBuiltInRuntimeParameter(parameter: RabbitMqRuntimeParameter): void {
  if (parameter.component !== VHOST_LIMIT_COMPONENT) return;
  if (parameter.name !== VHOST_LIMIT_PARAMETER) {
    throw new TypeError("The vhost-limits component only supports the limits parameter");
  }
  readVirtualHostLimits(parameter.value);
}

function readVirtualHostLimits(value: RabbitMqRuntimeParameterValue): RabbitMqVirtualHostLimits {
  if (!isRecord(value)) throw new TypeError("vhost-limits value must be an object");
  const limits: Partial<Record<RabbitMqVirtualHostLimitName, number>> = {};
  for (const [name, limit] of Object.entries(value)) {
    if (name !== "max-connections" && name !== "max-queues") {
      throw new TypeError("Unsupported virtual host limit " + name);
    }
    if (typeof limit !== "number") throw new TypeError(name + " must be an integer");
    validateVirtualHostLimit(name, limit);
    limits[name] = limit;
  }
  return limits;
}

function validateVirtualHostLimit(name: RabbitMqVirtualHostLimitName, value: number): void {
  if (!Number.isSafeInteger(value)) throw new TypeError(name + " must be an integer");
}

function isRuntimeParameterValue(value: unknown): value is RabbitMqRuntimeParameterValue {
  if (value === null || typeof value === "string" || typeof value === "boolean") return true;
  if (typeof value === "number") return Number.isFinite(value);
  if (Array.isArray(value)) return value.every(isRuntimeParameterValue);
  return isRecord(value) && Object.values(value).every(isRuntimeParameterValue);
}

function copyParameter(parameter: RabbitMqRuntimeParameter): RabbitMqRuntimeParameter {
  return { ...parameter, value: copyJsonValue(parameter.value) };
}

function copyGlobalParameter(parameter: RabbitMqGlobalRuntimeParameter): RabbitMqGlobalRuntimeParameter {
  return { ...parameter, value: copyJsonValue(parameter.value) };
}

function copyJsonValue(value: RabbitMqRuntimeParameterValue): RabbitMqRuntimeParameterValue {
  if (Array.isArray(value)) return value.map(copyJsonValue);
  if (isRecord(value)) {
    const result: Record<string, RabbitMqRuntimeParameterValue> = {};
    for (const [name, item] of Object.entries(value)) result[name] = copyJsonValue(item as RabbitMqRuntimeParameterValue);
    return result;
  }
  return value;
}

function assertUnique<T>(values: readonly T[], keyFor: (value: T) => string): void {
  const keys = new Set<string>();
  for (const value of values) {
    const key = keyFor(value);
    if (keys.has(key)) throw new TypeError("RabbitMQ runtime parameter state contains a duplicate name");
    keys.add(key);
  }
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

function virtualHostConnectionLeaseKey(owner: string, leaseId: string): string {
  return owner + "\u0000" + leaseId;
}
