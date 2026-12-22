import { createHash, randomUUID } from "node:crypto";
import type { BrokerMessage, BrokerState } from "./state.js";
import type { AmqpFieldTable } from "../protocol/amqp091/field-table.js";
import { matchesMqttTopicFilter } from "../protocol/mqtt/topic.js";

const RETAINED_QUEUE_PREFIX = "mqtt_retained_";
const RETAINED_TOPIC_HEADER = "x-mqtt-retained-topic";
const RETAINED_QOS_HEADER = "x-mqtt-retained-qos";
const RETAINED_FLAG_HEADER = "x-mqtt-retained-flag";

export interface RabbitMqMqttRetainedMessage {
  readonly topic: string;
  readonly message: BrokerMessage;
  readonly qos: number;
  readonly retainAsPublished: boolean;
}

export class RabbitMqMqttRetainedStore {
  private operation: Promise<unknown> = Promise.resolve();

  constructor(
    private readonly broker: BrokerState,
    private readonly connectionId = "mqtt-retained-store",
  ) {}

  async set(topic: string, message: BrokerMessage, qos: number, retainAsPublished: boolean): Promise<void> {
    await this.withLock(async () => {
      const queueName = retainedQueueName(topic);
      if (message.body.byteLength === 0) {
        if (this.broker.hasQueue(queueName)) {
          await this.broker.deleteQueue(queueName, this.connectionId, false, false);
        }
        return;
      }
      if (!this.broker.hasQueue(queueName)) {
        await this.broker.declareQueue(queueName, {
          durable: true,
          exclusive: false,
          autoDelete: false,
          arguments: [["x-queue-type", { type: "longstr", value: "classic" }]],
        }, this.connectionId, false);
      }
      const retained: BrokerMessage = {
        ...message,
        id: randomUUID(),
        exchange: "",
        routingKey: queueName,
        properties: {
          ...message.properties,
        deliveryMode: 2,
          headers: withRetainedHeaders(message.properties.headers ?? [], topic, qos, retainAsPublished),
        },
        redelivered: false,
        deliveryAttempted: false,
      };
      await this.broker.publish("", queueName, retained);
      await this.takeLatest(queueName);
    });
  }

  async matching(topicFilters: readonly string[]): Promise<readonly RabbitMqMqttRetainedMessage[]> {
    return this.withLock(async () => {
      const queues = await this.broker.listQueues();
      const retained: RabbitMqMqttRetainedMessage[] = [];
      for (const queue of queues) {
        if (!queue.name.startsWith(RETAINED_QUEUE_PREFIX)) continue;
        const latest = await this.takeLatest(queue.name);
        if (latest === undefined) continue;
        const topic = readStringHeader(latest.properties.headers ?? [], RETAINED_TOPIC_HEADER);
        const qos = readNumberHeader(latest.properties.headers ?? [], RETAINED_QOS_HEADER) ?? 0;
        const retainAsPublished = readBooleanHeader(latest.properties.headers ?? [], RETAINED_FLAG_HEADER) ?? false;
        if (topic !== undefined && topicFilters.some((filter) => matchesMqttTopicFilter(filter, topic))) {
          retained.push({ topic, message: latest, qos, retainAsPublished });
        }
      }
      return retained;
    });
  }

  private async takeLatest(queueName: string): Promise<BrokerMessage | undefined> {
    const messages: BrokerMessage[] = [];
    while (true) {
      const result = await this.broker.takeMessage(queueName, this.connectionId);
      if (result.message === undefined) break;
      messages.push(result.message);
    }
    if (messages.length === 0) return undefined;
    const latest = messages[messages.length - 1]!;
    if (messages.length > 1) {
      await this.broker.acknowledge(messages.slice(0, -1).map((message) => ({ queueName, message })));
    }
    await this.broker.requeue(queueName, [latest], false);
    return latest;
  }

  private async withLock<T>(operation: () => Promise<T>): Promise<T> {
    const current = this.operation.then(operation);
    this.operation = current.then(() => undefined, () => undefined);
    return current;
  }
}

function retainedQueueName(topic: string): string {
  return RETAINED_QUEUE_PREFIX + createHash("sha256").update(topic, "utf8").digest("hex");
}

function withRetainedHeaders(
  headers: AmqpFieldTable,
  topic: string,
  qos: number,
  retainAsPublished: boolean,
): AmqpFieldTable {
  return [
    ...headers.filter(([name]) => (
      name !== RETAINED_TOPIC_HEADER && name !== RETAINED_QOS_HEADER && name !== RETAINED_FLAG_HEADER
    )),
    [RETAINED_TOPIC_HEADER, { type: "longstr", value: topic }],
    [RETAINED_QOS_HEADER, { type: "unsignedByte", value: qos }],
    [RETAINED_FLAG_HEADER, { type: "bool", value: retainAsPublished }],
  ];
}

function readStringHeader(headers: AmqpFieldTable, name: string): string | undefined {
  const value = headers.find(([headerName]) => headerName === name)?.[1];
  if (value?.type !== "longstr") return undefined;
  return typeof value.value === "string" ? value.value : Buffer.from(value.value).toString("utf8");
}

function readNumberHeader(headers: AmqpFieldTable, name: string): number | undefined {
  const value = headers.find(([headerName]) => headerName === name)?.[1];
  return value?.type === "byte" || value?.type === "unsignedByte"
    ? value.value
    : undefined;
}

function readBooleanHeader(headers: AmqpFieldTable, name: string): boolean | undefined {
  const value = headers.find(([headerName]) => headerName === name)?.[1];
  return value?.type === "bool" ? value.value : undefined;
}
