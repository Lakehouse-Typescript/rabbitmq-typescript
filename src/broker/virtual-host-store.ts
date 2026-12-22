import { randomBytes, randomUUID } from "node:crypto";
import { mkdir, open, readFile, rename, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";

export type RabbitMqVirtualHostQueueType = "classic" | "quorum" | "stream";

export interface RabbitMqVirtualHost {
  readonly name: string;
  readonly generation: string;
  readonly description: string;
  readonly tags: string;
  readonly defaultQueueType: RabbitMqVirtualHostQueueType;
  readonly protectedFromDeletion: boolean;
  readonly tracing: boolean;
}

export interface RabbitMqVirtualHostStoreOptions {
  readonly virtualHosts: readonly {
    readonly name: string;
    readonly defaultQueueType: RabbitMqVirtualHostQueueType;
  }[];
}

interface VirtualHostStoreSnapshot {
  readonly version: 1;
  readonly virtualHosts: readonly RabbitMqVirtualHost[];
  readonly deletedVirtualHosts: readonly string[];
}

type VirtualHostStoreCommand =
  | { readonly type: "vhost.put"; readonly virtualHost: RabbitMqVirtualHost }
  | { readonly type: "vhost.delete"; readonly name: string };

export class RabbitMqVirtualHostStore {
  private snapshot: VirtualHostStoreSnapshot;
  private persistedStatePath: string | undefined;
  private commandSubmitter: ((command: VirtualHostStoreCommand) => Promise<unknown>) | undefined;
  private applyListener: (() => void | Promise<void>) | undefined;
  private applyTail: Promise<void> = Promise.resolve();

  constructor(options: RabbitMqVirtualHostStoreOptions) {
    const virtualHosts = options.virtualHosts.map(({ name, defaultQueueType }) => ({
      name,
      generation: "initial",
      description: "",
      tags: "",
      defaultQueueType,
      protectedFromDeletion: false,
      tracing: false,
    }));
    this.snapshot = { version: 1, virtualHosts, deletedVirtualHosts: [] };
  }

  async initialize(dataDirectory: string | undefined): Promise<void> {
    if (dataDirectory === undefined) return;
    const statePath = join(dataDirectory, "rabbitmq-typescript-vhosts.json");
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
      throw new Error("RabbitMQ virtual host state file contains invalid JSON", { cause: error });
    }
    const persisted = readSnapshot(parsed);
    const deletedVirtualHosts = new Set(persisted.deletedVirtualHosts);
    const merged = new Map(persisted.virtualHosts.map((virtualHost) => [virtualHost.name, virtualHost]));
    for (const configured of this.snapshot.virtualHosts) {
      if (!deletedVirtualHosts.has(configured.name) && !merged.has(configured.name)) {
        merged.set(configured.name, configured);
      }
    }
    this.snapshot = { ...persisted, virtualHosts: [...merged.values()] };
    this.persistedStatePath = statePath;
  }

  setCommandSubmitter(submitter: (command: VirtualHostStoreCommand) => Promise<unknown>): void {
    this.commandSubmitter = submitter;
  }

  setApplyListener(listener: () => void | Promise<void>): void {
    this.applyListener = listener;
  }

  async applyReplicatedCommand(bytes: Uint8Array): Promise<void> {
    let envelope: unknown;
    try {
      envelope = JSON.parse(Buffer.from(bytes).toString("utf8")) as unknown;
    } catch (error) {
      throw new Error("RabbitMQ virtual host command contains invalid JSON", { cause: error });
    }
    if (!isRecord(envelope) || envelope.version !== 1) {
      throw new TypeError("RabbitMQ virtual host command has an unsupported shape");
    }
    await this.enqueueApply(readCommand(envelope.command));
  }

  list(): readonly RabbitMqVirtualHost[] {
    return this.snapshot.virtualHosts.map(copyVirtualHost)
      .sort((left, right) => compareStrings(left.name, right.name));
  }

  get(name: string): RabbitMqVirtualHost | undefined {
    const virtualHost = this.snapshot.virtualHosts.find((candidate) => candidate.name === name);
    return virtualHost === undefined ? undefined : copyVirtualHost(virtualHost);
  }

  async put(virtualHost: RabbitMqVirtualHost): Promise<void> {
    const existing = this.get(virtualHost.name);
    const checked = readVirtualHost({
      ...virtualHost,
      generation: existing?.generation ?? randomUUID(),
    });
    await this.submit({ type: "vhost.put", virtualHost: checked });
  }

  async delete(name: string): Promise<void> {
    if (name.length === 0) throw new TypeError("Virtual host name must not be empty");
    await this.submit({ type: "vhost.delete", name });
  }

  private async submit(command: VirtualHostStoreCommand): Promise<void> {
    const submitter = this.commandSubmitter;
    if (submitter === undefined) {
      await this.enqueueApply(command);
      return;
    }
    await submitter(command);
  }

  private enqueueApply(command: VirtualHostStoreCommand): Promise<void> {
    const operation = this.applyTail.then(() => this.apply(command));
    this.applyTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private async apply(command: VirtualHostStoreCommand): Promise<void> {
    const nextVirtualHosts = command.type === "vhost.put"
      ? [
        ...this.snapshot.virtualHosts.filter((candidate) => candidate.name !== command.virtualHost.name),
        command.virtualHost,
      ]
      : this.snapshot.virtualHosts.filter((candidate) => candidate.name !== command.name);
    const nextDeletedVirtualHosts = new Set(this.snapshot.deletedVirtualHosts);
    if (command.type === "vhost.put") nextDeletedVirtualHosts.delete(command.virtualHost.name);
    else nextDeletedVirtualHosts.add(command.name);
    const next: VirtualHostStoreSnapshot = {
      version: 1,
      virtualHosts: nextVirtualHosts,
      deletedVirtualHosts: [...nextDeletedVirtualHosts],
    };
    await this.persist(next);
    this.snapshot = next;
    await this.applyListener?.();
  }

  private async persist(snapshot: VirtualHostStoreSnapshot): Promise<void> {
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

function readSnapshot(value: unknown): VirtualHostStoreSnapshot {
  if (!isRecord(value) || value.version !== 1 || !Array.isArray(value.virtualHosts)
    || (value.deletedVirtualHosts !== undefined
      && (!Array.isArray(value.deletedVirtualHosts) || value.deletedVirtualHosts.some((name) => typeof name !== "string")))) {
    throw new TypeError("RabbitMQ virtual host state file has an unsupported shape");
  }
  const virtualHosts = value.virtualHosts.map(readVirtualHost);
  const names = new Set<string>();
  for (const virtualHost of virtualHosts) {
    if (names.has(virtualHost.name)) throw new TypeError("RabbitMQ virtual host state contains a duplicate name");
    names.add(virtualHost.name);
  }
  return { version: 1, virtualHosts, deletedVirtualHosts: (value.deletedVirtualHosts ?? []) as string[] };
}

function readCommand(value: unknown): VirtualHostStoreCommand {
  if (!isRecord(value) || typeof value.type !== "string") {
    throw new TypeError("RabbitMQ virtual host command has an unsupported shape");
  }
  if (value.type === "vhost.put") {
    return { type: "vhost.put", virtualHost: readVirtualHost(value.virtualHost) };
  }
  if (value.type === "vhost.delete" && typeof value.name === "string" && value.name.length > 0) {
    return { type: "vhost.delete", name: value.name };
  }
  throw new TypeError("RabbitMQ virtual host command has an unsupported shape");
}

function readVirtualHost(value: unknown): RabbitMqVirtualHost {
  if (!isRecord(value)
    || typeof value.name !== "string"
    || value.name.length === 0
    || typeof value.generation !== "string"
    || value.generation.length === 0
    || typeof value.description !== "string"
    || typeof value.tags !== "string"
    || !isQueueType(value.defaultQueueType)
    || typeof value.protectedFromDeletion !== "boolean"
    || typeof value.tracing !== "boolean") {
    throw new TypeError("RabbitMQ virtual host has an invalid shape");
  }
  return {
    name: value.name,
    generation: value.generation,
    description: value.description,
    tags: value.tags,
    defaultQueueType: value.defaultQueueType,
    protectedFromDeletion: value.protectedFromDeletion,
    tracing: false,
  };
}

function isQueueType(value: unknown): value is RabbitMqVirtualHostQueueType {
  return value === "classic" || value === "quorum" || value === "stream";
}

function copyVirtualHost(virtualHost: RabbitMqVirtualHost): RabbitMqVirtualHost {
  return { ...virtualHost };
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
