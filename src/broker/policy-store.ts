import { randomBytes } from "node:crypto";
import { mkdir, open, readFile, rename, unlink } from "node:fs/promises";
import { dirname, join } from "node:path";
import type { AmqpFieldTable, AmqpFieldValue } from "../protocol/amqp091/field-table.js";

export type RabbitMqPolicyApplyTo =
  | "all"
  | "exchanges"
  | "queues"
  | "classic_queues"
  | "quorum_queues"
  | "streams";

export type RabbitMqPolicyJsonValue =
  | string
  | number
  | boolean
  | null
  | readonly RabbitMqPolicyJsonValue[]
  | { readonly [key: string]: RabbitMqPolicyJsonValue };

export interface RabbitMqPolicy {
  readonly name: string;
  readonly vhost: string;
  readonly pattern: string;
  readonly definition: Readonly<Record<string, RabbitMqPolicyJsonValue>>;
  readonly priority: number;
  readonly applyTo: RabbitMqPolicyApplyTo;
}

export interface RabbitMqPolicyStoreOptions {
  readonly virtualHosts: readonly string[];
}

interface PolicyStoreSnapshot {
  readonly version: 1;
  readonly policies: readonly RabbitMqPolicy[];
  readonly operatorPolicies: readonly RabbitMqPolicy[];
}

type PolicyStoreCommand =
  | { readonly type: "policy.put"; readonly operator: boolean; readonly policy: RabbitMqPolicy }
  | { readonly type: "policy.delete"; readonly operator: boolean; readonly vhost: string; readonly name: string };

interface QueuePolicyArgument {
  readonly argument: string;
  readonly queueTypes: ReadonlySet<"classic" | "quorum" | "stream">;
}

const APPLY_TO_VALUES = new Set<RabbitMqPolicyApplyTo>([
  "all",
  "exchanges",
  "queues",
  "classic_queues",
  "quorum_queues",
  "streams",
]);

const QUEUE_POLICY_ARGUMENTS: Readonly<Record<string, QueuePolicyArgument>> = {
  "expires": { argument: "x-expires", queueTypes: new Set(["classic", "quorum"]) },
  "message-ttl": { argument: "x-message-ttl", queueTypes: new Set(["classic", "quorum"]) },
  "dead-letter-exchange": { argument: "x-dead-letter-exchange", queueTypes: new Set(["classic", "quorum"]) },
  "dead-letter-routing-key": { argument: "x-dead-letter-routing-key", queueTypes: new Set(["classic", "quorum"]) },
  "dead-letter-strategy": { argument: "x-dead-letter-strategy", queueTypes: new Set(["quorum"]) },
  "max-length": { argument: "x-max-length", queueTypes: new Set(["classic", "quorum"]) },
  "max-length-bytes": { argument: "x-max-length-bytes", queueTypes: new Set(["classic", "quorum", "stream"]) },
  "max-in-memory-length": { argument: "x-max-in-memory-length", queueTypes: new Set(["quorum"]) },
  "max-in-memory-bytes": { argument: "x-max-in-memory-bytes", queueTypes: new Set(["quorum"]) },
  "overflow": { argument: "x-overflow", queueTypes: new Set(["classic", "quorum"]) },
  "delivery-limit": { argument: "x-delivery-limit", queueTypes: new Set(["quorum"]) },
  "max-age": { argument: "x-max-age", queueTypes: new Set(["stream"]) },
  "queue-leader-locator": { argument: "x-queue-leader-locator", queueTypes: new Set(["quorum", "stream"]) },
  "member-placement-tag": { argument: "x-member-placement-tag", queueTypes: new Set(["quorum"]) },
  "target-group-size": { argument: "x-quorum-initial-group-size", queueTypes: new Set(["quorum"]) },
  "stream-max-segment-size-bytes": {
    argument: "x-stream-max-segment-size-bytes",
    queueTypes: new Set(["stream"]),
  },
};

const STREAM_POLICY_ARGUMENTS = new Set([
  "x-max-length-bytes",
  "x-max-age",
  "x-stream-max-segment-size-bytes",
]);

const OPERATOR_MINIMUM_ARGUMENTS = new Set([
  "x-expires",
  "x-message-ttl",
  "x-max-length",
  "x-max-length-bytes",
  "x-max-in-memory-length",
  "x-max-in-memory-bytes",
  "x-delivery-limit",
]);

const OPERATOR_MAXIMUM_ARGUMENTS = new Set(["x-quorum-initial-group-size"]);

const OPERATOR_POLICY_KEYS = new Set([
  "delivery-limit",
  "expires",
  "max-in-memory-bytes",
  "max-in-memory-length",
  "max-length",
  "max-length-bytes",
  "member-placement-tag",
  "message-ttl",
  "overflow",
  "target-group-size",
]);

export class RabbitMqPolicyStore {
  private readonly virtualHosts: Set<string>;
  private snapshot: PolicyStoreSnapshot = { version: 1, policies: [], operatorPolicies: [] };
  private persistedStatePath: string | undefined;
  private commandSubmitter: ((command: PolicyStoreCommand) => Promise<unknown>) | undefined;
  private applyListener: (() => void | Promise<void>) | undefined;
  private applyTail: Promise<void> = Promise.resolve();

  constructor(options: RabbitMqPolicyStoreOptions) {
    this.virtualHosts = new Set(options.virtualHosts);
  }

  async initialize(dataDirectory: string | undefined): Promise<void> {
    if (dataDirectory === undefined) return;
    const statePath = join(dataDirectory, "rabbitmq-typescript-policies.json");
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
      throw new Error("RabbitMQ policy state file contains invalid JSON", { cause: error });
    }
    this.snapshot = readSnapshot(parsed, this.virtualHosts);
    this.persistedStatePath = statePath;
  }

  setCommandSubmitter(submitter: (command: PolicyStoreCommand) => Promise<unknown>): void {
    this.commandSubmitter = submitter;
  }

  setVirtualHosts(virtualHosts: readonly string[]): void {
    this.virtualHosts.clear();
    for (const virtualHost of virtualHosts) this.virtualHosts.add(virtualHost);
  }

  async removeVirtualHost(vhost: string): Promise<void> {
    this.virtualHosts.delete(vhost);
    const policies = this.snapshot.policies.filter((policy) => policy.vhost !== vhost);
    const operatorPolicies = this.snapshot.operatorPolicies.filter((policy) => policy.vhost !== vhost);
    if (policies.length === this.snapshot.policies.length
      && operatorPolicies.length === this.snapshot.operatorPolicies.length) return;
    const next: PolicyStoreSnapshot = { ...this.snapshot, policies, operatorPolicies };
    await this.persist(next);
    this.snapshot = next;
    await this.applyListener?.();
  }

  setApplyListener(listener: () => void | Promise<void>): void {
    this.applyListener = listener;
  }

  async applyReplicatedCommand(bytes: Uint8Array): Promise<void> {
    let envelope: unknown;
    try {
      envelope = JSON.parse(Buffer.from(bytes).toString("utf8")) as unknown;
    } catch (error) {
      throw new Error("RabbitMQ policy command contains invalid JSON", { cause: error });
    }
    if (!isRecord(envelope) || envelope.version !== 1) {
      throw new TypeError("RabbitMQ policy command has an unsupported shape");
    }
    await this.enqueueApply(readCommand(envelope.command, this.virtualHosts));
  }

  listPolicies(operator = false, vhost?: string): readonly RabbitMqPolicy[] {
    const policies = operator ? this.snapshot.operatorPolicies : this.snapshot.policies;
    return policies
      .filter((policy) => vhost === undefined || policy.vhost === vhost)
      .map(copyPolicy)
      .sort((left, right) => compareStrings(left.vhost, right.vhost) || compareStrings(left.name, right.name));
  }

  getPolicy(name: string, vhost: string, operator = false): RabbitMqPolicy | undefined {
    const policies = operator ? this.snapshot.operatorPolicies : this.snapshot.policies;
    const policy = policies.find((candidate) => candidate.name === name && candidate.vhost === vhost);
    return policy === undefined ? undefined : copyPolicy(policy);
  }

  async putPolicy(policy: RabbitMqPolicy, operator = false): Promise<void> {
    const checked = readPolicy(policy, this.virtualHosts);
    validateOperatorPolicy(checked, operator);
    await this.submit({ type: "policy.put", operator, policy: checked });
  }

  async deletePolicy(name: string, vhost: string, operator = false): Promise<void> {
    if (name.length === 0) throw new TypeError("Policy name must not be empty");
    if (!this.virtualHosts.has(vhost)) throw new TypeError("Policy virtual host does not exist");
    await this.submit({ type: "policy.delete", operator, vhost, name });
  }

  resolveQueueArguments(
    vhost: string,
    queueName: string,
    queueType: "classic" | "quorum" | "stream",
    argumentsTable: AmqpFieldTable,
  ): AmqpFieldTable {
    const userPolicy = selectPolicy(this.snapshot.policies, vhost, queueName, queueType);
    const operatorPolicy = selectPolicy(this.snapshot.operatorPolicies, vhost, queueName, queueType);
    if (userPolicy === undefined && operatorPolicy === undefined) return argumentsTable;

    const result: [string, AmqpFieldValue][] = argumentsTable.map(([name, value]) => [name, value]);
    if (userPolicy !== undefined) {
      applyPolicyDefinition(result, userPolicy.definition, queueType, false);
    }
    if (operatorPolicy !== undefined) {
      applyPolicyDefinition(result, operatorPolicy.definition, queueType, true);
    }
    return result;
  }

  resolveExchangeArguments(vhost: string, exchangeName: string, argumentsTable: AmqpFieldTable): AmqpFieldTable {
    const policy = selectExchangePolicy(this.snapshot.policies, vhost, exchangeName);
    if (policy === undefined) return argumentsTable;
    const alternateExchange = policy.definition["alternate-exchange"];
    if (typeof alternateExchange !== "string" || argumentsTable.some(([name]) => name === "alternate-exchange")) {
      return argumentsTable;
    }
    return [...argumentsTable, ["alternate-exchange", { type: "longstr", value: alternateExchange }]];
  }

  private async submit(command: PolicyStoreCommand): Promise<void> {
    const submitter = this.commandSubmitter;
    if (submitter === undefined) {
      await this.enqueueApply(command);
      return;
    }
    await submitter(command);
  }

  private enqueueApply(command: PolicyStoreCommand): Promise<void> {
    const operation = this.applyTail.then(() => this.apply(command));
    this.applyTail = operation.then(() => undefined, () => undefined);
    return operation;
  }

  private async apply(command: PolicyStoreCommand): Promise<void> {
    const listName = command.operator ? "operatorPolicies" : "policies";
    const current = this.snapshot[listName];
    const nextPolicies = command.type === "policy.put"
      ? [
        ...current.filter((policy) => policy.name !== command.policy.name || policy.vhost !== command.policy.vhost),
        command.policy,
      ]
      : current.filter((policy) => policy.name !== command.name || policy.vhost !== command.vhost);
    const next: PolicyStoreSnapshot = { ...this.snapshot, [listName]: nextPolicies };
    await this.persist(next);
    this.snapshot = next;
    await this.applyListener?.();
  }

  private async persist(snapshot: PolicyStoreSnapshot): Promise<void> {
    const statePath = this.persistedStatePath;
    if (statePath === undefined) return;
    const directory = dirname(statePath);
    await mkdir(directory, { recursive: true, mode: 0o700 });
    const temporaryPath = statePath + "." + cryptoRandomSuffix() + ".tmp";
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

function selectPolicy(
  policies: readonly RabbitMqPolicy[],
  vhost: string,
  queueName: string,
  queueType: "classic" | "quorum" | "stream",
): RabbitMqPolicy | undefined {
  return policies
    .filter((policy) => policy.vhost === vhost && appliesToQueue(policy.applyTo, queueType) && matchesPattern(policy.pattern, queueName))
    .sort((left, right) => right.priority - left.priority || compareStrings(left.name, right.name))[0];
}

function selectExchangePolicy(
  policies: readonly RabbitMqPolicy[],
  vhost: string,
  exchangeName: string,
): RabbitMqPolicy | undefined {
  return policies
    .filter((policy) => policy.vhost === vhost
      && (policy.applyTo === "all" || policy.applyTo === "exchanges")
      && matchesPattern(policy.pattern, exchangeName))
    .sort((left, right) => right.priority - left.priority || compareStrings(left.name, right.name))[0];
}

function appliesToQueue(applyTo: RabbitMqPolicyApplyTo, queueType: "classic" | "quorum" | "stream"): boolean {
  if (applyTo === "all" || applyTo === "queues") return true;
  if (applyTo === "classic_queues") return queueType === "classic";
  if (applyTo === "quorum_queues") return queueType === "quorum";
  if (applyTo === "streams") return queueType === "stream";
  return false;
}

function matchesPattern(pattern: string, queueName: string): boolean {
  return new RegExp(pattern, "u").test(queueName);
}

function applyPolicyDefinition(
  target: [string, AmqpFieldValue][],
  definition: Readonly<Record<string, RabbitMqPolicyJsonValue>>,
  queueType: "classic" | "quorum" | "stream",
  operator: boolean,
): void {
  for (const [name, rawValue] of Object.entries(definition)) {
    const mapping = QUEUE_POLICY_ARGUMENTS[name];
    if (mapping === undefined || !mapping.queueTypes.has(queueType)) continue;
    const value = toFieldValue(rawValue);
    if (value === undefined) continue;
    const currentIndex = target.findIndex(([argument]) => argument === mapping.argument);
    const policyOverridesArgument = name === "member-placement-tag"
      || (queueType === "stream" && STREAM_POLICY_ARGUMENTS.has(mapping.argument))
      || (queueType === "quorum" && name === "overflow");
    if (!operator && currentIndex >= 0 && !policyOverridesArgument) continue;
    if (operator && currentIndex >= 0 && OPERATOR_MINIMUM_ARGUMENTS.has(mapping.argument)) {
      const conservative = smallerValue(target[currentIndex]![1], value, mapping.argument);
      replaceArgument(target, mapping.argument, conservative);
      continue;
    }
    if (operator && currentIndex >= 0 && OPERATOR_MAXIMUM_ARGUMENTS.has(mapping.argument)) {
      replaceArgument(target, mapping.argument, largerValue(target[currentIndex]![1], value));
      continue;
    }
    replaceArgument(target, mapping.argument, value);
  }
}

function smallerValue(current: AmqpFieldValue, policy: AmqpFieldValue, argument: string): AmqpFieldValue {
  const currentInteger = fieldInteger(current);
  const policyInteger = fieldInteger(policy);
  if (currentInteger === undefined || policyInteger === undefined) return policy;
  if (argument === "x-delivery-limit") {
    if (currentInteger < 0n) return policyInteger < 0n ? current : policy;
    if (policyInteger < 0n) return current;
  }
  return currentInteger <= policyInteger ? current : policy;
}

function largerValue(current: AmqpFieldValue, policy: AmqpFieldValue): AmqpFieldValue {
  const currentInteger = fieldInteger(current);
  const policyInteger = fieldInteger(policy);
  if (currentInteger === undefined || policyInteger === undefined) return policy;
  return currentInteger >= policyInteger ? current : policy;
}

function fieldInteger(value: AmqpFieldValue): bigint | undefined {
  if (value.type === "byte" || value.type === "unsignedByte" || value.type === "short"
    || value.type === "unsignedShort" || value.type === "signedInt" || value.type === "unsignedInt") {
    return BigInt(value.value);
  }
  if (value.type === "long") return value.value;
  return undefined;
}

function replaceArgument(target: [string, AmqpFieldValue][], name: string, value: AmqpFieldValue): void {
  const firstIndex = target.findIndex(([argument]) => argument === name);
  if (firstIndex < 0) {
    target.push([name, value]);
    return;
  }
  target.splice(firstIndex, 1, [name, value]);
  for (let index = target.length - 1; index > firstIndex; index -= 1) {
    if (target[index]![0] === name) target.splice(index, 1);
  }
}

function toFieldValue(value: RabbitMqPolicyJsonValue): AmqpFieldValue | undefined {
  if (typeof value === "string") return { type: "longstr", value };
  if (typeof value === "boolean") return { type: "bool", value };
  if (typeof value !== "number" || !Number.isSafeInteger(value)) return undefined;
  if (value >= -0x8000_0000 && value <= 0x7fff_ffff) return { type: "signedInt", value };
  if (value >= 0 && value <= 0xffff_ffff) return { type: "unsignedInt", value };
  return { type: "long", value: BigInt(value) };
}

function readSnapshot(value: unknown, virtualHosts: ReadonlySet<string>): PolicyStoreSnapshot {
  if (!isRecord(value) || value.version !== 1 || !Array.isArray(value.policies)) {
    throw new TypeError("RabbitMQ policy state file has an unsupported shape");
  }
  if (value.operatorPolicies !== undefined && !Array.isArray(value.operatorPolicies)) {
    throw new TypeError("RabbitMQ policy state file contains an invalid operator policy list");
  }
  const policies = value.policies.map((policy) => readPolicy(policy, virtualHosts));
  const operatorPolicies = (value.operatorPolicies ?? []).map((entry) => {
    const policy = readPolicy(entry, virtualHosts);
    validateOperatorPolicy(policy, true);
    return policy;
  });
  return { version: 1, policies, operatorPolicies };
}

function readCommand(value: unknown, virtualHosts: ReadonlySet<string>): PolicyStoreCommand {
  if (!isRecord(value) || typeof value.type !== "string" || typeof value.operator !== "boolean") {
    throw new TypeError("RabbitMQ policy command has an unsupported shape");
  }
  if (value.type === "policy.put") {
    const policy = readPolicy(value.policy, virtualHosts);
    validateOperatorPolicy(policy, value.operator);
    return { type: "policy.put", operator: value.operator, policy };
  }
  if (value.type === "policy.delete" && typeof value.vhost === "string" && typeof value.name === "string") {
    if (value.name.length === 0 || !virtualHosts.has(value.vhost)) {
      throw new TypeError("RabbitMQ policy delete command has an invalid target");
    }
    return { type: "policy.delete", operator: value.operator, vhost: value.vhost, name: value.name };
  }
  throw new TypeError("RabbitMQ policy command has an unsupported shape");
}

function readPolicy(value: unknown, virtualHosts: ReadonlySet<string>): RabbitMqPolicy {
  if (!isRecord(value) || typeof value.name !== "string" || value.name.length === 0
    || typeof value.vhost !== "string" || !virtualHosts.has(value.vhost)
    || typeof value.pattern !== "string" || typeof value.priority !== "number"
    || !Number.isSafeInteger(value.priority) || typeof value.applyTo !== "string"
    || !APPLY_TO_VALUES.has(value.applyTo as RabbitMqPolicyApplyTo) || !isRecord(value.definition)) {
    throw new TypeError("RabbitMQ policy has an invalid shape");
  }
  try {
    new RegExp(value.pattern, "u");
  } catch (error) {
    throw new TypeError("RabbitMQ policy pattern is invalid", { cause: error });
  }
  const definition: Record<string, RabbitMqPolicyJsonValue> = Object.create(null) as Record<
    string,
    RabbitMqPolicyJsonValue
  >;
  for (const [name, definitionValue] of Object.entries(value.definition)) {
    if (name.length === 0 || !isJsonValue(definitionValue)) {
      throw new TypeError("RabbitMQ policy definition contains an invalid value");
    }
    validatePolicyDefinitionEntry(name, definitionValue);
    definition[name] = definitionValue;
  }
  return {
    name: value.name,
    vhost: value.vhost,
    pattern: value.pattern,
    definition,
    priority: value.priority,
    applyTo: value.applyTo as RabbitMqPolicyApplyTo,
  };
}

function validatePolicyDefinitionEntry(name: string, value: RabbitMqPolicyJsonValue): void {
  const stringKeys = new Set([
    "alternate-exchange",
    "dead-letter-exchange",
    "dead-letter-routing-key",
    "dead-letter-strategy",
    "max-age",
    "member-placement-tag",
    "overflow",
    "queue-leader-locator",
  ]);
  if (stringKeys.has(name) && typeof value !== "string") {
    throw new TypeError("RabbitMQ policy value for " + JSON.stringify(name) + " must be a string");
  }
  if (name === "member-placement-tag" && typeof value === "string" && value.length === 0) {
    throw new TypeError("RabbitMQ member-placement-tag policy value must not be empty");
  }
  if (name === "queue-leader-locator" && value !== "client-local" && value !== "balanced") {
    throw new TypeError("RabbitMQ queue-leader-locator policy value is not supported");
  }
  if (name === "overflow" && value !== "drop-head" && value !== "reject-publish" && value !== "reject-publish-dlx") {
    throw new TypeError("RabbitMQ overflow policy value is not supported");
  }
  if (name === "dead-letter-strategy" && value !== "at-most-once" && value !== "at-least-once") {
    throw new TypeError("RabbitMQ dead-letter-strategy policy value is not supported");
  }
  const integerKeys = new Set([
    "delivery-limit",
    "expires",
    "max-in-memory-bytes",
    "max-in-memory-length",
    "max-length",
    "max-length-bytes",
    "message-ttl",
    "stream-max-segment-size-bytes",
    "target-group-size",
  ]);
  if (!integerKeys.has(name)) return;
  if (typeof value !== "number" || !Number.isSafeInteger(value)) {
    throw new TypeError("RabbitMQ policy value for " + JSON.stringify(name) + " must be a safe integer");
  }
  const minimum = name === "delivery-limit" ? -1 : name === "target-group-size" || name === "expires" ? 1 : 0;
  if (value < minimum) {
    throw new TypeError("RabbitMQ policy value for " + JSON.stringify(name) + " is out of range");
  }
}

function validateOperatorPolicy(policy: RabbitMqPolicy, operator: boolean): void {
  if (!operator) return;
  const unsupportedKey = Object.keys(policy.definition).find((key) => !OPERATOR_POLICY_KEYS.has(key));
  if (unsupportedKey !== undefined) {
    throw new TypeError("Operator policy definition contains an unsupported key " + JSON.stringify(unsupportedKey));
  }
}

function isJsonValue(value: unknown): value is RabbitMqPolicyJsonValue {
  if (value === null || typeof value === "string" || typeof value === "boolean") return true;
  if (typeof value === "number") return Number.isFinite(value);
  if (Array.isArray(value)) return value.every(isJsonValue);
  return isRecord(value) && Object.values(value).every(isJsonValue);
}

function copyPolicy(policy: RabbitMqPolicy): RabbitMqPolicy {
  return {
    ...policy,
    definition: JSON.parse(JSON.stringify(policy.definition)) as Readonly<Record<string, RabbitMqPolicyJsonValue>>,
  };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isErrorCode(error: unknown, code: string): boolean {
  return typeof error === "object" && error !== null && "code" in error && error.code === code;
}

function cryptoRandomSuffix(): string {
  return randomBytes(12).toString("hex");
}

function compareStrings(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}
