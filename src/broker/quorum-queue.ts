import { decodeStoredMessage, encodeStoredMessage, type StoredMessage } from "./persistence.js";
import type { AmqpFieldValue } from "../protocol/amqp091/field-table.js";
import { setAmqp10MessageAnnotations } from "../protocol/amqp10/index.js";
import type { RabbitMqRaftAppliedValue } from "./raft-cluster.js";
import { QuorumQueueStateMachineError } from '../error-definitions.js';


const COMMAND_VERSION = 1;

export type QuorumDelayedRetryType = "all" | "failed" | "returned";

export interface QuorumDelayedRetryOptions {
  readonly type: QuorumDelayedRetryType;
  readonly minMs: bigint;
  readonly maxMs: bigint;
}

export type QuorumQueueCommand =
  | { readonly version: 1; readonly type: "publish"; readonly message: StoredMessage }
  | {
    readonly version: 1;
    readonly type: "claim";
    readonly consumerId: string;
    readonly nodeId?: string;
    readonly nowMs?: string;
  }
  | {
    readonly version: 1;
    readonly type: "consumer.register";
    readonly consumerId: string;
    readonly nodeId: string;
    readonly priority: string;
  }
  | { readonly version: 1; readonly type: "consumer.unregister"; readonly consumerId: string }
  | { readonly version: 1; readonly type: "consumer.resetNode"; readonly nodeId: string }
  | {
    readonly version: 1;
    readonly type: "settle";
    readonly consumerId: string;
    readonly deliveryIds: readonly string[];
    readonly requeue: boolean;
    readonly deliveryFailed: boolean;
    readonly deferredToken?: string;
    readonly messageUpdates?: readonly { readonly deliveryId: string; readonly message: StoredMessage }[];
    readonly nowMs?: string;
  }
  | {
    readonly version: 1;
    readonly type: "defer.claim";
    readonly consumerId: string;
    readonly nodeId?: string;
    readonly tokens: readonly string[];
  }
  | { readonly version: 1; readonly type: "defer.release"; readonly consumerId: string }
  | { readonly version: 1; readonly type: "promote"; readonly nowMs: string }
  | { readonly version: 1; readonly type: "recover"; readonly consumerId: string }
  | { readonly version: 1; readonly type: "discard"; readonly messageIds: readonly string[] }
  | {
    readonly version: 1;
    readonly type: "dead-letter.begin";
    readonly messageId: string;
    readonly message: StoredMessage;
  }
  | { readonly version: 1; readonly type: "dead-letter.confirm"; readonly messageId: string }
  | { readonly version: 1; readonly type: "inspect" }
  | { readonly version: 1; readonly type: "purge" }
  | { readonly version: 1; readonly type: "delete"; readonly ifEmpty: boolean };

export interface QuorumQueueSnapshot {
  readonly readyMessages: readonly StoredMessage[];
  readonly delayedMessages: readonly StoredMessage[];
  readonly messages: readonly StoredMessage[];
  readonly pendingDeadLetters: readonly { readonly sourceMessageId: string; readonly message: StoredMessage }[];
  readonly readyCount: number;
  readonly delayedCount: number;
  readonly unacknowledgedCount: number;
  readonly activeConsumerId?: string | null;
  readonly nextDelayedAt?: string;
}

interface QuorumDelivery {
  readonly id: string;
  readonly messageId: string;
  readonly consumerId: string;
  readonly nodeId?: string;
  readonly sequence: number;
}

interface QuorumConsumerRegistration {
  readonly consumerId: string;
  readonly nodeId: string;
  readonly priority: bigint;
  readonly sequence: number;
}

export { QuorumQueueStateMachineError } from '../error-definitions.js';

export function encodeQuorumQueueCommand(command: QuorumQueueCommand): Buffer {
  return Buffer.from(JSON.stringify(command), "utf8");
}

export class QuorumQueueStateMachine {
  private readonly messages = new Map<string, StoredMessage>();
  private readonly readyMessageIds: string[] = [];
  private readonly returnedMessageIds: string[] = [];
  private readonly delayedReadyAt = new Map<string, bigint>();
  private readonly deferredMessageIdsByToken = new Map<string, string[]>();
  private readonly deferredClaimsByConsumer = new Map<string, Map<string, string[]>>();
  private readonly deferredClaimOwners = new Map<string, string>();
  private readonly deferredClaimNodes = new Map<string, string>();
  private readonly deliveries = new Map<string, QuorumDelivery>();
  private readonly messageOrder = new Map<string, number>();
  private readonly messagePriorities = new Map<string, number>();
  private readonly pendingDeadLetters = new Map<string, StoredMessage>();
  private readonly consumerRegistrations = new Map<string, QuorumConsumerRegistration>();
  private nextDeliverySequence = 1;
  private nextConsumerSequence = 1;
  private nextMessageSequence = 1;
  private activeConsumerId: string | undefined;
  private singleActiveConsumerEnabled = false;
  private deleted = false;

  constructor(
    private deliveryLimit: bigint = 20n,
    private delayedRetry: QuorumDelayedRetryOptions | undefined = undefined,
  ) {
    if (deliveryLimit < -1n) {
      throw new RangeError("Quorum queue deliveryLimit must be -1 or greater");
    }
    if (delayedRetry !== undefined && (delayedRetry.minMs <= 0n || delayedRetry.maxMs <= 0n)) {
      throw new RangeError("Quorum queue delayed retry requires positive delay limits");
    }
  }

  updatePolicyOptions(options: {
    readonly deliveryLimit: bigint;
    readonly delayedRetry: QuorumDelayedRetryOptions | undefined;
  }): void {
    if (options.deliveryLimit < -1n) {
      throw new RangeError("Quorum queue deliveryLimit must be -1 or greater");
    }
    this.deliveryLimit = options.deliveryLimit;
    this.delayedRetry = options.delayedRetry;
  }

  updateMessages(messages: readonly StoredMessage[]): void {
    for (const message of messages) {
      if (this.messages.has(message.id)) {
        this.messages.set(message.id, { ...message });
      }
    }
  }

  apply(commandBytes: Buffer): RabbitMqRaftAppliedValue {
    const command = decodeQuorumQueueCommand(commandBytes);
    if (this.deleted && command.type !== "inspect" && command.type !== "delete") {
      return { ok: false, message: "Quorum queue has been deleted" };
    }
    switch (command.type) {
      case "publish":
        return this.publish(command.message);
      case "claim":
        return this.claim(command.consumerId, parseOptionalTimestamp(command.nowMs, "claim"), command.nodeId);
      case "consumer.register":
        return this.registerConsumer(command.consumerId, command.nodeId, BigInt(command.priority));
      case "consumer.unregister":
        return this.unregisterConsumer(command.consumerId);
      case "consumer.resetNode":
        return this.resetConsumersForNode(command.nodeId);
      case "settle":
        return this.settle(
          command.consumerId,
          command.deliveryIds,
          command.requeue,
          command.deliveryFailed,
          command.messageUpdates,
          parseOptionalTimestamp(command.nowMs, "settle"),
          command.deferredToken,
        );
      case "defer.claim":
        return this.claimDeferred(command.consumerId, command.tokens, command.nodeId);
      case "defer.release":
        return this.releaseDeferredClaims(command.consumerId);
      case "promote":
        return this.promote(parseTimestamp(command.nowMs, "promote"));
      case "recover":
        return this.recover(command.consumerId);
      case "discard":
        return this.discard(command.messageIds);
      case "dead-letter.begin":
        return this.beginDeadLetter(command.messageId, command.message);
      case "dead-letter.confirm":
        return this.confirmDeadLetter(command.messageId);
      case "inspect":
        return appliedSnapshotValue(this.snapshot());
      case "purge":
        return this.purge();
      case "delete":
        return this.delete(command.ifEmpty);
    }
  }

  get readyCount(): number {
    return this.returnedMessageIds.length + this.readyMessageIds.length + this.delayedReadyAt.size;
  }

  get delayedCount(): number {
    return this.delayedReadyAt.size;
  }

  get nextDelayedAt(): bigint | undefined {
    let next: bigint | undefined;
    for (const readyAt of this.delayedReadyAt.values()) {
      if (next === undefined || readyAt < next) {
        next = readyAt;
      }
    }
    return next;
  }

  get unacknowledgedCount(): number {
    return this.deliveries.size;
  }

  peekReadyMessageId(): string | undefined {
    return this.returnedMessageIds[0] ?? this.readyMessageIds[0];
  }

  snapshot(): QuorumQueueSnapshot {
    const readyIds = [...this.returnedMessageIds, ...this.readyMessageIds];
    const readyMessages = readyIds.map((messageId) => {
      const message = this.messages.get(messageId);
      if (message === undefined) {
        throw new QuorumQueueStateMachineError("Ready queue refers to a missing message");
      }
      return { ...message };
    });
    const delayedMessages = [...this.delayedReadyAt.entries()]
      .sort(([leftId, leftAt], [rightId, rightAt]) => (
        leftAt < rightAt ? -1 : leftAt > rightAt ? 1 : (this.messageOrder.get(leftId) ?? 0) - (this.messageOrder.get(rightId) ?? 0)
      ))
      .map(([messageId]) => {
        const message = this.messages.get(messageId);
        if (message === undefined) {
          throw new QuorumQueueStateMachineError("Delayed queue refers to a missing message");
        }
        return { ...message };
      });
    const messages = [...this.messages.entries()]
      .sort(([leftId], [rightId]) => (this.messageOrder.get(leftId) ?? 0) - (this.messageOrder.get(rightId) ?? 0))
      .map(([, message]) => ({ ...message }));
    return {
      readyMessages,
      delayedMessages,
      messages,
      pendingDeadLetters: [...this.pendingDeadLetters].map(([sourceMessageId, message]) => ({
        sourceMessageId,
        message: { ...message },
      })),
      readyCount: readyMessages.length + delayedMessages.length,
      delayedCount: delayedMessages.length,
      unacknowledgedCount: this.deliveries.size,
      activeConsumerId: this.activeConsumerId ?? null,
      ...(this.nextDelayedAt === undefined ? {} : { nextDelayedAt: this.nextDelayedAt.toString() }),
    };
  }

  private publish(message: StoredMessage): RabbitMqRaftAppliedValue {
    if (this.messages.has(message.id)) {
      throw new QuorumQueueStateMachineError("A quorum queue message ID can only be published once");
    }
    const order = this.nextMessageSequence;
    if (!Number.isSafeInteger(order) || order === Number.MAX_SAFE_INTEGER) {
      throw new QuorumQueueStateMachineError("Quorum queue message sequence exceeded the safe integer range");
    }
    this.messages.set(message.id, { ...message });
    this.messageOrder.set(message.id, order);
    this.messagePriorities.set(message.id, this.priorityFor(message));
    this.nextMessageSequence += 1;
    if (message.quorumReadyAt !== undefined) {
      const readyAt = parseTimestamp(message.quorumReadyAt, "published message");
      this.delayedReadyAt.set(message.id, readyAt);
      if (message.quorumDeferralToken !== undefined) {
        this.addDeferredMessage(message.quorumDeferralToken, message.id);
      }
    } else if (message.quorumReturned === true || message.deliveryAttempted) {
      this.returnedMessageIds.push(message.id);
    } else {
      this.insertReadyMessage(message.id);
    }
    return { messageId: message.id, readyCount: this.readyCount };
  }

  private claim(
    consumerId: string,
    nowMs: bigint | undefined,
    nodeId?: string,
  ): RabbitMqRaftAppliedValue {
    if (nowMs !== undefined) {
      this.promote(nowMs);
    }
    if (this.singleActiveConsumerEnabled) {
      const handoffReady = this.advanceActiveConsumer();
      if (this.consumerRegistrations.has(consumerId)) {
        if (!handoffReady || this.activeConsumerId !== consumerId) {
          return null;
        }
      } else if (!consumerId.startsWith("basic.get:")) {
        return null;
      }
    }
    const deferredMessageId = this.takeClaimedDeferred(consumerId);
    const messageId = deferredMessageId ?? this.returnedMessageIds[0] ?? this.readyMessageIds[0];
    if (messageId === undefined) {
      return null;
    }
    const message = this.messages.get(messageId);
    if (message === undefined) {
      throw new QuorumQueueStateMachineError("Ready queue refers to a missing message");
    }
    const sequence = this.nextDeliverySequence;
    if (!Number.isSafeInteger(sequence) || sequence === Number.MAX_SAFE_INTEGER) {
      throw new QuorumQueueStateMachineError("Quorum queue delivery sequence exceeded the safe integer range");
    }
    if (deferredMessageId !== undefined) {
      this.delayedReadyAt.delete(messageId);
    } else if (this.returnedMessageIds[0] === messageId) {
      this.returnedMessageIds.shift();
    } else {
      this.readyMessageIds.shift();
    }
    this.nextDeliverySequence += 1;
    const deliveryId = String(sequence);
    const deliveredMessage: StoredMessage = {
      ...incrementStoredMessageHeader(message, "x-acquired-count"),
      deliveryAttempted: true,
      quorumReturned: false,
    };
    delete deliveredMessage.quorumReadyAt;
    delete deliveredMessage.quorumDeferralToken;
    this.messages.set(messageId, deliveredMessage);
    const registration = this.consumerRegistrations.get(consumerId);
    const deliveryNodeId = nodeId ?? registration?.nodeId;
    this.deliveries.set(deliveryId, {
      id: deliveryId,
      messageId,
      consumerId,
      ...(deliveryNodeId === undefined ? {} : { nodeId: deliveryNodeId }),
      sequence,
    });
    return {
      deliveryId,
      message: appliedMessageValue(deliveredMessage),
      ...(deferredMessageId === undefined ? {} : { deferred: true }),
    };
  }

  private registerConsumer(consumerId: string, nodeId: string, priority: bigint): RabbitMqRaftAppliedValue {
    this.singleActiveConsumerEnabled = true;
    const existing = this.consumerRegistrations.get(consumerId);
    if (existing === undefined && this.nextConsumerSequence === Number.MAX_SAFE_INTEGER) {
      throw new QuorumQueueStateMachineError("Quorum consumer sequence exceeded the safe integer range");
    }
    this.consumerRegistrations.set(consumerId, {
      consumerId,
      nodeId,
      priority,
      sequence: existing?.sequence ?? this.nextConsumerSequence++,
    });
    this.advanceActiveConsumer();
    return { ok: true, activeConsumerId: this.activeConsumerId ?? null };
  }

  private unregisterConsumer(consumerId: string): RabbitMqRaftAppliedValue {
    this.consumerRegistrations.delete(consumerId);
    this.releaseDeferredClaims(consumerId);
    this.advanceActiveConsumer();
    return { ok: true, activeConsumerId: this.activeConsumerId ?? null };
  }

  private resetConsumersForNode(nodeId: string): RabbitMqRaftAppliedValue {
    const consumerIds = new Set([...this.consumerRegistrations.values()]
      .filter((registration) => registration.nodeId === nodeId)
      .map((registration) => registration.consumerId));
    for (const [consumerId, ownerNodeId] of this.deferredClaimNodes) {
      if (ownerNodeId === nodeId) consumerIds.add(consumerId);
    }
    const recovered = [...this.deliveries.values()]
      .filter((delivery) => delivery.nodeId === nodeId || consumerIds.has(delivery.consumerId))
      .sort((left, right) => left.sequence - right.sequence);
    const recovery = this.recoverDeliveries(recovered);
    for (const consumerId of consumerIds) {
      this.releaseDeferredClaims(consumerId);
      this.consumerRegistrations.delete(consumerId);
    }
    this.advanceActiveConsumer();
    return {
      ok: true,
      recoveredCount: recovery.recoveredCount,
      activeConsumerId: this.activeConsumerId ?? null,
    };
  }

  private advanceActiveConsumer(): boolean {
    const active = this.activeConsumerId === undefined
      ? undefined
      : this.consumerRegistrations.get(this.activeConsumerId);
    const preferred = [...this.consumerRegistrations.values()].reduce<QuorumConsumerRegistration | undefined>(
      (selected, candidate) => selected === undefined
        || candidate.priority > selected.priority
        || (candidate.priority === selected.priority && candidate.sequence < selected.sequence)
        ? candidate
        : selected,
      undefined,
    );
    if (active === undefined) {
      this.activeConsumerId = preferred?.consumerId;
      return true;
    }
    if (preferred === undefined || preferred.priority <= active.priority) {
      return true;
    }
    const activeHasOutstandingDeliveries = [...this.deliveries.values()]
      .some((delivery) => delivery.consumerId === active.consumerId);
    if (!activeHasOutstandingDeliveries) {
      this.activeConsumerId = preferred.consumerId;
      return true;
    }
    return false;
  }

  private settle(
    consumerId: string,
    deliveryIds: readonly string[],
    requeue: boolean,
    deliveryFailed: boolean,
    messageUpdates: readonly { readonly deliveryId: string; readonly message: StoredMessage }[] | undefined,
    nowMs: bigint | undefined,
    deferredToken: string | undefined,
  ): RabbitMqRaftAppliedValue {
    const selected = new Map<string, QuorumDelivery>();
    for (const deliveryId of deliveryIds) {
      const delivery = this.deliveries.get(deliveryId);
      if (delivery === undefined) {
        continue;
      }
      if (delivery.consumerId !== consumerId) {
        throw new QuorumQueueStateMachineError("A delivery can only be settled by its owning consumer");
      }
      selected.set(delivery.id, delivery);
    }
    const ordered = [...selected.values()].sort((left, right) => left.sequence - right.sequence);
    const updatedMessages = new Map<string, StoredMessage>();
    for (const update of messageUpdates ?? []) {
      const delivery = selected.get(update.deliveryId);
      const storedMessage = delivery === undefined ? undefined : this.messages.get(delivery.messageId);
      if (delivery === undefined || storedMessage?.id !== update.message.id || updatedMessages.has(update.deliveryId)) {
        throw new QuorumQueueStateMachineError("Quorum queue settlement message update is invalid");
      }
      updatedMessages.set(update.deliveryId, update.message);
    }
    for (const delivery of ordered) {
      if (!this.messages.has(delivery.messageId)) {
        throw new QuorumQueueStateMachineError("Delivery refers to a missing message");
      }
    }
    const discardedMessageIds: string[] = [];
    const returnedMessages: Array<{ readonly deliveryId: string; readonly message: ReturnType<typeof appliedMessageValue> }> = [];
    const discardedMessages: Array<{ readonly deliveryId: string; readonly message: ReturnType<typeof appliedMessageValue> }> = [];
    for (const delivery of ordered) {
      this.deliveries.delete(delivery.id);
      let message = updatedMessages.get(delivery.id) ?? this.messages.get(delivery.messageId) as StoredMessage;
      if (updatedMessages.has(delivery.id)) this.messages.set(delivery.messageId, message);
      if (deliveryFailed) {
        message = incrementStoredMessageHeader(message, "x-delivery-count");
      }
      const deliveryCount = storedMessageHeaderCount(message, "x-delivery-count");
      if (requeue && deliveryFailed && this.deliveryLimit !== -1n && deliveryCount > this.deliveryLimit) {
        discardedMessages.push({
          deliveryId: delivery.id,
          message: appliedMessageValue({
            ...message,
            redelivered: true,
            deliveryAttempted: true,
            quorumReturned: true,
          }),
        });
        this.removeMessage(delivery.messageId);
        discardedMessageIds.push(delivery.messageId);
        continue;
      }
      if (requeue) {
        const returnedMessage: StoredMessage = {
          ...message,
          redelivered: true,
          deliveryAttempted: false,
          quorumReturned: true,
        };
        const explicitReadyAt = returnedMessage.quorumReadyAt === undefined
          ? undefined
          : parseTimestamp(returnedMessage.quorumReadyAt, "settled message");
        const futureDeliveryAt = explicitReadyAt !== undefined && nowMs !== undefined && explicitReadyAt > nowMs
          ? explicitReadyAt
          : undefined;
        const delayedRetryApplies = futureDeliveryAt === undefined && this.shouldDelay(deliveryFailed);
        if (futureDeliveryAt !== undefined || delayedRetryApplies) {
          if (nowMs === undefined) {
            throw new QuorumQueueStateMachineError("Delayed quorum settlement requires a timestamp");
          }
          let readyAt = futureDeliveryAt;
          if (readyAt === undefined) {
            const count = storedMessageHeaderCount(returnedMessage, "x-delivery-count");
            const multiplier = count > 1n ? count : 1n;
            const delay = this.delayedRetry!.minMs * multiplier;
            readyAt = nowMs + (delay < this.delayedRetry!.maxMs ? delay : this.delayedRetry!.maxMs);
          }
          returnedMessage.quorumReadyAt = readyAt.toString();
          if (futureDeliveryAt !== undefined && deferredToken !== undefined) {
            returnedMessage.quorumDeferralToken = deferredToken;
            this.addDeferredMessage(deferredToken, delivery.messageId);
          } else {
            delete returnedMessage.quorumDeferralToken;
            this.removeDeferredMessage(delivery.messageId);
          }
          this.delayedReadyAt.set(delivery.messageId, readyAt);
        } else {
          delete returnedMessage.quorumReadyAt;
          delete returnedMessage.quorumDeferralToken;
          this.removeDeferredMessage(delivery.messageId);
          this.returnedMessageIds.push(delivery.messageId);
        }
        this.messages.set(delivery.messageId, returnedMessage);
        returnedMessages.push({
          deliveryId: delivery.id,
          message: appliedMessageValue(returnedMessage),
        });
      } else {
        if (deliveryFailed) {
          discardedMessages.push({
            deliveryId: delivery.id,
            message: appliedMessageValue({
              ...message,
              redelivered: true,
              deliveryAttempted: true,
              quorumReturned: false,
            }),
          });
        }
        this.removeMessage(delivery.messageId);
      }
    }
    this.advanceActiveConsumer();
    return {
      settledCount: ordered.length,
      readyCount: this.readyCount,
      unacknowledgedCount: this.deliveries.size,
      discardedMessageIds,
      returnedMessages,
      discardedMessages,
    };
  }

  private recover(consumerId: string): RabbitMqRaftAppliedValue {
    const recovered = [...this.deliveries.values()]
      .filter((delivery) => delivery.consumerId === consumerId)
      .sort((left, right) => left.sequence - right.sequence);
    const result = this.recoverDeliveries(recovered);
    this.releaseDeferredClaims(consumerId);
    this.advanceActiveConsumer();
    return {
      recoveredCount: result.recoveredCount,
      readyCount: this.readyCount,
      unacknowledgedCount: this.deliveries.size,
    };
  }

  private recoverDeliveries(recovered: readonly QuorumDelivery[]): { readonly recoveredCount: number } {
    for (const delivery of recovered) {
      if (!this.messages.has(delivery.messageId)) {
        throw new QuorumQueueStateMachineError("Delivery refers to a missing message");
      }
    }
    for (const delivery of recovered) {
      this.deliveries.delete(delivery.id);
      const message = this.messages.get(delivery.messageId) as StoredMessage;
      this.messages.set(delivery.messageId, {
        ...message,
        redelivered: true,
        deliveryAttempted: false,
        quorumReturned: true,
      });
    }
    for (const delivery of recovered) {
      this.returnedMessageIds.push(delivery.messageId);
    }
    return { recoveredCount: recovered.length };
  }

  private discard(messageIds: readonly string[]): RabbitMqRaftAppliedValue {
    const readyIds = new Set([
      ...this.returnedMessageIds,
      ...this.readyMessageIds,
      ...this.delayedReadyAt.keys(),
    ]);
    for (const messageId of messageIds) {
      if (!readyIds.has(messageId)) {
        throw new QuorumQueueStateMachineError("A quorum queue can only discard a ready message");
      }
    }
    const discardedIds = new Set(messageIds);
    for (let index = this.readyMessageIds.length - 1; index >= 0; index -= 1) {
      const messageId = this.readyMessageIds[index];
      if (messageId !== undefined && discardedIds.has(messageId)) {
        this.readyMessageIds.splice(index, 1);
      }
    }
    for (let index = this.returnedMessageIds.length - 1; index >= 0; index -= 1) {
      const messageId = this.returnedMessageIds[index];
      if (messageId !== undefined && discardedIds.has(messageId)) {
        this.returnedMessageIds.splice(index, 1);
      }
    }
    for (const messageId of discardedIds) {
      this.removeMessage(messageId);
    }
    return { discardedCount: discardedIds.size, readyCount: this.readyCount };
  }

  private beginDeadLetter(messageId: string, message: StoredMessage): RabbitMqRaftAppliedValue {
    if (this.pendingDeadLetters.has(messageId)) {
      return { started: true, alreadyPending: true };
    }
    if (!this.messages.has(messageId)) {
      return { started: false };
    }
    const returnedIndex = this.returnedMessageIds.indexOf(messageId);
    if (returnedIndex !== -1) {
      this.returnedMessageIds.splice(returnedIndex, 1);
    }
    const readyIndex = this.readyMessageIds.indexOf(messageId);
    if (readyIndex !== -1) {
      this.readyMessageIds.splice(readyIndex, 1);
    }
    this.delayedReadyAt.delete(messageId);
    this.removeDeferredMessage(messageId);
    const sourceMessage = this.messages.get(messageId);
    if (sourceMessage !== undefined) {
      const updatedSourceMessage: StoredMessage = { ...sourceMessage };
      delete updatedSourceMessage.quorumReadyAt;
      this.messages.set(messageId, updatedSourceMessage);
    }
    for (const [deliveryId, delivery] of this.deliveries) {
      if (delivery.messageId === messageId) {
        this.deliveries.delete(deliveryId);
      }
    }
    this.pendingDeadLetters.set(messageId, { ...message });
    return { started: true, alreadyPending: false };
  }

  private confirmDeadLetter(messageId: string): RabbitMqRaftAppliedValue {
    if (!this.pendingDeadLetters.has(messageId)) {
      return { confirmed: false };
    }
    this.pendingDeadLetters.delete(messageId);
    this.removeMessage(messageId);
    return { confirmed: true, readyCount: this.readyCount };
  }

  private purge(): RabbitMqRaftAppliedValue {
    const purgedCount = this.readyCount;
    for (const messageId of [...this.returnedMessageIds, ...this.readyMessageIds]) {
      this.removeMessage(messageId);
    }
    for (const messageId of this.delayedReadyAt.keys()) {
      this.removeMessage(messageId);
    }
    this.returnedMessageIds.length = 0;
    this.readyMessageIds.length = 0;
    this.deferredMessageIdsByToken.clear();
    this.deferredClaimsByConsumer.clear();
    this.deferredClaimOwners.clear();
    this.deferredClaimNodes.clear();
    return { purgedCount };
  }

  private delete(ifEmpty: boolean): RabbitMqRaftAppliedValue {
    const messageCount = this.readyCount;
    if (ifEmpty && messageCount > 0) {
      return { ok: false, message: "Queue contains messages", messageCount };
    }
    this.deleted = true;
    return { ok: true, messageCount };
  }

  private promote(nowMs: bigint): RabbitMqRaftAppliedValue {
    const ready = [...this.delayedReadyAt.entries()]
      .filter(([, readyAt]) => readyAt <= nowMs)
      .sort(([leftId, leftAt], [rightId, rightAt]) => (
        leftAt < rightAt ? -1 : leftAt > rightAt ? 1 : (this.messageOrder.get(leftId) ?? 0) - (this.messageOrder.get(rightId) ?? 0)
      ));
    for (const [messageId] of ready) {
      this.delayedReadyAt.delete(messageId);
      this.removeDeferredMessage(messageId);
      const message = this.messages.get(messageId);
      if (message === undefined) {
        throw new QuorumQueueStateMachineError("Delayed queue refers to a missing message");
      }
      const promotedMessage: StoredMessage = { ...message };
      delete promotedMessage.quorumReadyAt;
      delete promotedMessage.quorumDeferralToken;
      this.messages.set(messageId, promotedMessage);
      this.returnedMessageIds.push(messageId);
    }
    return { promotedCount: ready.length, readyCount: this.readyCount, delayedCount: this.delayedCount };
  }

  private shouldDelay(deliveryFailed: boolean): boolean {
    switch (this.delayedRetry?.type) {
      case "all":
        return true;
      case "failed":
        return deliveryFailed;
      case "returned":
        return !deliveryFailed;
      default:
        return false;
    }
  }

  private insertReadyMessage(messageId: string): void {
    const priority = this.messagePriorities.get(messageId) ?? 0;
    const order = this.messageOrder.get(messageId);
    if (order === undefined) {
      throw new QuorumQueueStateMachineError("Ready queue message has no sequence number");
    }
    let lower = 0;
    let upper = this.readyMessageIds.length;
    while (lower < upper) {
      const index = Math.floor((lower + upper) / 2);
      const existingId = this.readyMessageIds[index];
      if (existingId === undefined) {
        upper = index;
        continue;
      }
      const existingPriority = this.messagePriorities.get(existingId) ?? 0;
      const existingOrder = this.messageOrder.get(existingId);
      if (existingOrder === undefined) {
        throw new QuorumQueueStateMachineError("Ready queue message has no sequence number");
      }
      if (priority > existingPriority || (priority === existingPriority && order < existingOrder)) {
        upper = index;
      } else {
        lower = index + 1;
      }
    }
    this.readyMessageIds.splice(lower, 0, messageId);
  }

  private priorityFor(message: StoredMessage): number {
    const priority = decodeStoredMessage(message).properties.priority ?? 4;
    return Math.min(Math.max(priority, 0), 31);
  }

  private removeMessage(messageId: string): void {
    this.removeDeferredMessage(messageId);
    this.messages.delete(messageId);
    this.messageOrder.delete(messageId);
    this.messagePriorities.delete(messageId);
    this.delayedReadyAt.delete(messageId);
  }

  private claimDeferred(
    consumerId: string,
    tokens: readonly string[],
    nodeId: string | undefined,
  ): RabbitMqRaftAppliedValue {
    const claims = this.deferredClaimsByConsumer.get(consumerId) ?? new Map<string, string[]>();
    let claimedCount = 0;
    for (const token of tokens) {
      const messageIds = this.deferredMessageIdsByToken.get(token);
      if (messageIds === undefined) continue;
      this.deferredMessageIdsByToken.delete(token);
      const liveMessageIds = messageIds.filter((messageId) => (
        this.delayedReadyAt.has(messageId)
        && this.messages.get(messageId)?.quorumDeferralToken === token
      ));
      if (liveMessageIds.length === 0) continue;
      const existing = claims.get(token) ?? [];
      const merged = [...existing, ...liveMessageIds]
        .sort((leftId, rightId) => (this.messageOrder.get(leftId) ?? 0) - (this.messageOrder.get(rightId) ?? 0));
      for (const messageId of liveMessageIds) this.deferredClaimOwners.set(messageId, consumerId);
      claims.set(token, merged);
      claimedCount += liveMessageIds.length;
    }
    if (claims.size > 0) {
      this.deferredClaimsByConsumer.set(consumerId, claims);
      if (nodeId !== undefined) this.deferredClaimNodes.set(consumerId, nodeId);
    }
    return { claimedCount };
  }

  private releaseDeferredClaims(consumerId: string): RabbitMqRaftAppliedValue {
    const claims = this.deferredClaimsByConsumer.get(consumerId);
    if (claims === undefined) return { releasedCount: 0 };
    let releasedCount = 0;
    for (const [token, messageIds] of claims) {
      const liveMessageIds = messageIds.filter((messageId) => (
        this.delayedReadyAt.has(messageId)
        && this.messages.get(messageId)?.quorumDeferralToken === token
      ));
      if (liveMessageIds.length === 0) continue;
      const existing = this.deferredMessageIdsByToken.get(token) ?? [];
      const merged = [...existing, ...liveMessageIds]
        .sort((leftId, rightId) => (this.messageOrder.get(leftId) ?? 0) - (this.messageOrder.get(rightId) ?? 0));
      this.deferredMessageIdsByToken.set(token, merged);
      releasedCount += liveMessageIds.length;
      for (const messageId of liveMessageIds) this.deferredClaimOwners.delete(messageId);
    }
    this.deferredClaimsByConsumer.delete(consumerId);
    this.deferredClaimNodes.delete(consumerId);
    return { releasedCount };
  }

  private takeClaimedDeferred(consumerId: string): string | undefined {
    const claims = this.deferredClaimsByConsumer.get(consumerId);
    if (claims === undefined) return undefined;
    for (const [token, messageIds] of claims) {
      while (messageIds.length > 0) {
        const messageId = messageIds.shift();
        if (messageId === undefined) continue;
        this.deferredClaimOwners.delete(messageId);
        if (
          this.delayedReadyAt.has(messageId)
          && this.messages.get(messageId)?.quorumDeferralToken === token
        ) {
          if (messageIds.length === 0) claims.delete(token);
          if (claims.size === 0) {
            this.deferredClaimsByConsumer.delete(consumerId);
            this.deferredClaimNodes.delete(consumerId);
          }
          return messageId;
        }
      }
      claims.delete(token);
    }
    this.deferredClaimsByConsumer.delete(consumerId);
    this.deferredClaimNodes.delete(consumerId);
    return undefined;
  }

  private addDeferredMessage(token: string, messageId: string): void {
    const messageIds = this.deferredMessageIdsByToken.get(token) ?? [];
    if (!messageIds.includes(messageId)) messageIds.push(messageId);
    messageIds.sort((leftId, rightId) => (this.messageOrder.get(leftId) ?? 0) - (this.messageOrder.get(rightId) ?? 0));
    this.deferredMessageIdsByToken.set(token, messageIds);
  }

  private removeDeferredMessage(messageId: string): void {
    const message = this.messages.get(messageId);
    const token = message?.quorumDeferralToken;
    if (token !== undefined) {
      const messageIds = this.deferredMessageIdsByToken.get(token);
      if (messageIds !== undefined) {
        const remaining = messageIds.filter((candidate) => candidate !== messageId);
        if (remaining.length === 0) this.deferredMessageIdsByToken.delete(token);
        else this.deferredMessageIdsByToken.set(token, remaining);
      }
    }
    const owner = this.deferredClaimOwners.get(messageId);
    if (owner === undefined) return;
    const claims = this.deferredClaimsByConsumer.get(owner);
    if (claims !== undefined) {
      for (const [claimToken, messageIds] of claims) {
        const remaining = messageIds.filter((candidate) => candidate !== messageId);
        if (remaining.length === 0) claims.delete(claimToken);
        else if (remaining.length !== messageIds.length) claims.set(claimToken, remaining);
      }
      if (claims.size === 0) {
        this.deferredClaimsByConsumer.delete(owner);
        this.deferredClaimNodes.delete(owner);
      }
    }
    this.deferredClaimOwners.delete(messageId);
  }
}

function decodeQuorumQueueCommand(commandBytes: Buffer): QuorumQueueCommand {
  let value: unknown;
  try {
    value = JSON.parse(commandBytes.toString("utf8")) as unknown;
  } catch {
    throw new QuorumQueueStateMachineError("Quorum queue command is not valid JSON");
  }
  if (!isRecord(value) || value.version !== COMMAND_VERSION || typeof value.type !== "string") {
    throw new QuorumQueueStateMachineError("Quorum queue command has an unsupported version or shape");
  }
  switch (value.type) {
    case "publish":
      if (!hasExactKeys(value, ["version", "type", "message"]) || !isStoredMessage(value.message)) {
        throw new QuorumQueueStateMachineError("Quorum queue publish command is invalid");
      }
      try {
        decodeStoredMessage(value.message);
      } catch {
        throw new QuorumQueueStateMachineError("Quorum queue publish message is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "claim":
      if (!hasOptionalKeys(value, ["version", "type", "consumerId"], ["nodeId", "nowMs"])
        || !isNonEmptyString(value.consumerId)
        || (value.nodeId !== undefined && !isNonEmptyString(value.nodeId))
        || !isOptionalTimestamp(value.nowMs)) {
        throw new QuorumQueueStateMachineError("Quorum queue consumer command is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "consumer.register":
      if (!hasExactKeys(value, ["version", "type", "consumerId", "nodeId", "priority"])
        || !isNonEmptyString(value.consumerId)
        || !isNonEmptyString(value.nodeId)
        || typeof value.priority !== "string"
        || !/^-?\d+$/.test(value.priority)) {
        throw new QuorumQueueStateMachineError("Quorum consumer registration command is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "consumer.unregister":
      if (!hasExactKeys(value, ["version", "type", "consumerId"]) || !isNonEmptyString(value.consumerId)) {
        throw new QuorumQueueStateMachineError("Quorum consumer removal command is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "consumer.resetNode":
      if (!hasExactKeys(value, ["version", "type", "nodeId"]) || !isNonEmptyString(value.nodeId)) {
        throw new QuorumQueueStateMachineError("Quorum consumer node reset command is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "recover":
      if (!hasExactKeys(value, ["version", "type", "consumerId"]) || !isNonEmptyString(value.consumerId)) {
        throw new QuorumQueueStateMachineError("Quorum queue consumer command is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "settle":
      if (!hasOptionalKeys(value, ["version", "type", "consumerId", "deliveryIds", "requeue", "deliveryFailed"], ["nowMs", "messageUpdates", "deferredToken"])
        || !isNonEmptyString(value.consumerId)
        || !Array.isArray(value.deliveryIds)
        || !value.deliveryIds.every(isNonEmptyString)
        || typeof value.requeue !== "boolean"
        || typeof value.deliveryFailed !== "boolean"
        || (value.deferredToken !== undefined && !isDeferralToken(value.deferredToken))
        || (value.messageUpdates !== undefined && !isStoredMessageUpdates(value.messageUpdates))
        || !isOptionalTimestamp(value.nowMs)) {
        throw new QuorumQueueStateMachineError("Quorum queue settlement command is invalid");
      }
      for (const update of value.messageUpdates ?? []) {
        try {
          decodeStoredMessage(update.message);
        } catch {
          throw new QuorumQueueStateMachineError("Quorum queue settlement message update is invalid");
        }
      }
      return value as unknown as QuorumQueueCommand;
    case "defer.claim":
      if (!hasOptionalKeys(value, ["version", "type", "consumerId", "tokens"], ["nodeId"])
        || !isNonEmptyString(value.consumerId)
        || (value.nodeId !== undefined && !isNonEmptyString(value.nodeId))
        || !Array.isArray(value.tokens)
        || value.tokens.length > 256
        || !value.tokens.every(isDeferralToken)) {
        throw new QuorumQueueStateMachineError("Quorum deferred claim command is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "defer.release":
      if (!hasExactKeys(value, ["version", "type", "consumerId"]) || !isNonEmptyString(value.consumerId)) {
        throw new QuorumQueueStateMachineError("Quorum deferred claim release command is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "promote":
      if (!hasExactKeys(value, ["version", "type", "nowMs"]) || !isTimestamp(value.nowMs)) {
        throw new QuorumQueueStateMachineError("Quorum queue promotion command is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "purge":
      if (!hasExactKeys(value, ["version", "type"])) {
        throw new QuorumQueueStateMachineError("Quorum queue purge command is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "delete":
      if (!hasExactKeys(value, ["version", "type", "ifEmpty"]) || typeof value.ifEmpty !== "boolean") {
        throw new QuorumQueueStateMachineError("Quorum queue delete command is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "inspect":
      if (!hasExactKeys(value, ["version", "type"])) {
        throw new QuorumQueueStateMachineError("Quorum queue inspection command is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "discard":
      if (!hasExactKeys(value, ["version", "type", "messageIds"])
        || !Array.isArray(value.messageIds)
        || value.messageIds.length === 0
        || !value.messageIds.every(isNonEmptyString)) {
        throw new QuorumQueueStateMachineError("Quorum queue discard command is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "dead-letter.begin":
      if (!hasExactKeys(value, ["version", "type", "messageId", "message"])
        || !isNonEmptyString(value.messageId)
        || !isStoredMessage(value.message)) {
        throw new QuorumQueueStateMachineError("Quorum queue dead-letter begin command is invalid");
      }
      try {
        decodeStoredMessage(value.message);
      } catch {
        throw new QuorumQueueStateMachineError("Quorum queue dead-letter message is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    case "dead-letter.confirm":
      if (!hasExactKeys(value, ["version", "type", "messageId"]) || !isNonEmptyString(value.messageId)) {
        throw new QuorumQueueStateMachineError("Quorum queue dead-letter confirm command is invalid");
      }
      return value as unknown as QuorumQueueCommand;
    default:
      throw new QuorumQueueStateMachineError("Quorum queue command type is unsupported");
  }
}

function isStoredMessage(value: unknown): value is StoredMessage {
  if (!isRecord(value)) {
    return false;
  }
  const keys = ["id", "exchange", "routingKey", "body", "contentHeader", "redelivered", "deliveryAttempted"];
  if (value.amqp10Message !== undefined) {
    keys.push("amqp10Message");
  }
  if (value.quorumReturned !== undefined) {
    keys.push("quorumReturned");
  }
  for (const name of ["enqueuedAt", "messageExpiresAt", "queueTtlExpiresAt"] as const) {
    if (value[name] !== undefined) keys.push(name);
  }
  if (value.expiresAt !== undefined) {
    keys.push("expiresAt");
  }
  if (value.quorumReadyAt !== undefined) {
    keys.push("quorumReadyAt");
  }
  if (value.quorumDeferralToken !== undefined) {
    keys.push("quorumDeferralToken");
  }
  return hasExactKeys(value, keys)
    && isNonEmptyString(value.id)
    && typeof value.exchange === "string"
    && typeof value.routingKey === "string"
    && typeof value.body === "string"
    && typeof value.contentHeader === "string"
    && (value.amqp10Message === undefined || typeof value.amqp10Message === "string")
    && typeof value.redelivered === "boolean"
    && typeof value.deliveryAttempted === "boolean"
    && (value.enqueuedAt === undefined || isTimestamp(value.enqueuedAt))
    && (value.messageExpiresAt === undefined || isTimestamp(value.messageExpiresAt))
    && (value.queueTtlExpiresAt === undefined || isTimestamp(value.queueTtlExpiresAt))
    && (value.quorumReturned === undefined || typeof value.quorumReturned === "boolean")
    && (value.expiresAt === undefined || isTimestamp(value.expiresAt))
    && (value.quorumReadyAt === undefined || isTimestamp(value.quorumReadyAt))
    && (value.quorumDeferralToken === undefined
      || (isDeferralToken(value.quorumDeferralToken) && value.quorumReadyAt !== undefined));
}

function isStoredMessageUpdates(
  value: unknown,
): value is readonly { readonly deliveryId: string; readonly message: StoredMessage }[] {
  return Array.isArray(value) && value.every((update: unknown) => (
    isRecord(update)
    && hasExactKeys(update, ["deliveryId", "message"])
    && isNonEmptyString(update.deliveryId)
    && isStoredMessage(update.message)
  ));
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function hasExactKeys(value: Record<string, unknown>, expected: readonly string[]): boolean {
  const actual = Object.keys(value).sort();
  const sortedExpected = [...expected].sort();
  return actual.length === sortedExpected.length
    && actual.every((key, index) => key === sortedExpected[index]);
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === "string" && value.length > 0;
}

function isTimestamp(value: unknown): value is string {
  return typeof value === "string" && /^\d+$/.test(value);
}

function isDeferralToken(value: unknown): value is string {
  return typeof value === "string" && Buffer.byteLength(value, "utf8") <= 256;
}

function isOptionalTimestamp(value: unknown): value is undefined | string {
  return value === undefined || isTimestamp(value);
}

function parseTimestamp(value: string, command: string): bigint {
  if (!isTimestamp(value)) {
    throw new QuorumQueueStateMachineError("Quorum queue " + command + " command timestamp is invalid");
  }
  return BigInt(value);
}

function parseOptionalTimestamp(value: string | undefined, command: string): bigint | undefined {
  return value === undefined ? undefined : parseTimestamp(value, command);
}

function hasOptionalKeys(
  value: Record<string, unknown>,
  required: readonly string[],
  optional: readonly string[],
): boolean {
  const keys = Object.keys(value);
  if (required.some((key) => !keys.includes(key))) {
    return false;
  }
  return keys.every((key) => required.includes(key) || optional.includes(key));
}

function appliedMessageValue(message: StoredMessage): { readonly [key: string]: RabbitMqRaftAppliedValue } {
  return {
    id: message.id,
    exchange: message.exchange,
    routingKey: message.routingKey,
    body: message.body,
    contentHeader: message.contentHeader,
    ...(message.amqp10Message === undefined ? {} : { amqp10Message: message.amqp10Message }),
    redelivered: message.redelivered,
    deliveryAttempted: message.deliveryAttempted,
    ...(message.quorumReturned === true ? { quorumReturned: true } : {}),
    ...(message.expiresAt === undefined ? {} : { expiresAt: message.expiresAt }),
    ...(message.quorumReadyAt === undefined ? {} : { quorumReadyAt: message.quorumReadyAt }),
    ...(message.quorumDeferralToken === undefined ? {} : { quorumDeferralToken: message.quorumDeferralToken }),
  };
}

function appliedSnapshotValue(snapshot: QuorumQueueSnapshot): RabbitMqRaftAppliedValue {
  return {
    readyMessages: snapshot.readyMessages.map(appliedMessageValue),
    delayedMessages: snapshot.delayedMessages.map(appliedMessageValue),
    messages: snapshot.messages.map(appliedMessageValue),
    pendingDeadLetters: snapshot.pendingDeadLetters.map(({ sourceMessageId, message }) => ({
      sourceMessageId,
      message: appliedMessageValue(message),
    })),
    readyCount: snapshot.readyCount,
    delayedCount: snapshot.delayedCount,
    unacknowledgedCount: snapshot.unacknowledgedCount,
    activeConsumerId: snapshot.activeConsumerId ?? null,
    ...(snapshot.nextDelayedAt === undefined ? {} : { nextDelayedAt: snapshot.nextDelayedAt }),
  };
}

function incrementStoredMessageHeader(message: StoredMessage, name: string): StoredMessage {
  const decoded = decodeStoredMessage(message);
  const nextCount = storedMessageHeaderCount(message, name) + 1n;
  if (nextCount > 0x7fff_ffff_ffff_ffffn) {
    throw new QuorumQueueStateMachineError("Quorum queue message count exceeded the AMQP long range");
  }
  const headers = (decoded.properties.headers ?? [])
    .filter(([key]) => key !== name);
  headers.push([name, { type: "long", value: nextCount }]);
  let amqp10Message = decoded.amqp10Message;
  if (amqp10Message !== undefined) {
    try {
      amqp10Message = setAmqp10MessageAnnotations(amqp10Message, [[
        { type: "symbol", value: name },
        { type: "long", value: nextCount },
      ]]);
    } catch {}
  }
  return encodeStoredMessage({
    ...decoded,
    ...(amqp10Message === undefined ? {} : { amqp10Message }),
    properties: { ...decoded.properties, headers },
  });
}

function storedMessageHeaderCount(message: StoredMessage, name: string): bigint {
  const value = decodeStoredMessage(message).properties.headers?.find(([key]) => key === name)?.[1];
  if (value === undefined) {
    return 0n;
  }
  switch (value.type) {
    case "long":
      return value.value < 0n ? 0n : value.value;
    case "byte":
    case "unsignedByte":
    case "short":
    case "unsignedShort":
    case "signedInt":
    case "unsignedInt":
      return Number.isSafeInteger(value.value) && value.value > 0 ? BigInt(value.value) : 0n;
    default:
      return 0n;
  }
}
