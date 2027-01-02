import { createHash, randomUUID } from "node:crypto";
import { isIP } from "node:net";
import type { Duplex } from "node:stream";
import { BrokerOperationError } from "../error-definitions.js";
import {
  MqttControlPacketType,
  MqttPacketDecoder,
  MqttPacketWriter,
  MqttProtocolError,
  decodeMqttAcknowledgement,
  decodeMqttConnect,
  decodeMqttDisconnect,
  decodeMqttPublish,
  decodeMqttSubscribe,
  decodeMqttUnsubscribe,
  encodeMqttAcknowledgement,
  encodeMqttConnack,
  encodeMqttPacket,
  encodeMqttPublish,
  matchesMqttTopicFilter,
  mqttFilterToRoutingKey,
  mqttTopicToRoutingKey,
  routingKeyToMqttTopic,
  type MqttAcknowledgementPacket,
  type MqttConnectPacket,
  type MqttProperties,
  type MqttPropertyValue,
  type MqttProtocolLevel,
  type MqttSubscription,
} from "../protocol/mqtt/index.js";
import type { AmqpFieldTable, AmqpFieldValue } from "../protocol/amqp091/field-table.js";
import { OrderedReplies } from "./ordered-replies.js";
import {
  compileRabbitMqPermissions,
  compileRabbitMqTopicPermissions,
  type CompiledRabbitMqPermissions,
  type CompiledRabbitMqTopicPermissions,
} from "./permissions.js";
import type { RabbitMqAuthenticationRequest, RabbitMqAuthenticatedUser } from "./authentication.js";
import type {
  ConnectionSettings,
  RabbitMqManagementConnectionRecord,
  RabbitMqManagementConsumerRecord,
} from "./connection.js";
import {
  BrokerState,
  type BrokerConsumer,
  type BrokerMessage,
} from "./state.js";
import { RabbitMqMqttRetainedStore } from "./mqtt-retained-store.js";

const MQTT_TOPIC_EXCHANGE = "amq.topic";
const MQTT_QUEUE_TYPE_ARGUMENT = ["x-queue-type", { type: "longstr", value: "classic" }] as const;
const RETAINED_TOPIC_HEADER = "x-mqtt-retained-topic";
const WILL_MESSAGE_EXPIRY_HEADER = "x-mqtt-will-message-expiry-interval";

export interface RabbitMqMqttConnectionOptions {
  readonly broker: BrokerState;
  readonly settings: ConnectionSettings;
  readonly virtualHost: string;
  readonly allowAnonymous: boolean;
  readonly prefetch: number;
  readonly maxPacketSize: number;
  readonly maxUnauthenticatedPacketSize: number;
  readonly topicAliasMaximum: number;
  readonly maxSessionExpiryIntervalSeconds: number;
  readonly retainedStore: RabbitMqMqttRetainedStore;
  readonly remoteAddress?: string;
  readonly remotePort?: number;
  readonly localAddress?: string;
  readonly localPort?: number;
  readonly secure: boolean;
  readonly onError: (error: Error) => void;
  readonly onSessionStart: (
    key: string,
    connection: RabbitMqMqttConnection,
    cleanStart: boolean,
  ) => Promise<void>;
  readonly onSessionEnd: (key: string, connection: RabbitMqMqttConnection) => void;
}

interface MqttSessionSubscription {
  readonly topicFilter: string;
  readonly routingKey: string;
  readonly qos: number;
  readonly noLocal: boolean;
  readonly retainAsPublished: boolean;
  readonly retainHandling: number;
  readonly subscriptionIdentifier?: number;
}

interface PendingOutgoingMessage {
  readonly queueName?: string;
  readonly message?: BrokerMessage;
  readonly consumer?: BrokerConsumer;
}

interface MqttQos1Record {
  readonly fingerprint: string;
  readonly reasonCode: number;
}

export class RabbitMqMqttConnection {
  readonly id = randomUUID();
  private readonly decoder: MqttPacketDecoder;
  private readonly pendingOutgoing = new Map<number, PendingOutgoingMessage>();
  /** Acknowledgements that wait for their message to be on disk. */
  private readonly publishReplies = new OrderedReplies((error) => {
    if (this.socket.destroyed) return;
    this.reportError(error);
    this.socket.destroy();
  });
  private readonly completedIncomingQos1 = new Map<number, MqttQos1Record>();
  private readonly incomingQos2 = new Map<number, string>();
  private readonly subscriptions = new Map<string, MqttSessionSubscription>();
  private readonly finishedPromise: Promise<void>;
  private resolveFinished: () => void = () => undefined;
  private writeTail: Promise<void> = Promise.resolve();
  private protocolLevel: MqttProtocolLevel | undefined;
  private username: string | undefined;
  private userConnectionLimitAcquired = false;
  private virtualHostConnectionLimitAcquired = false;
  private clientId: string | undefined;
  private sessionKey: string | undefined;
  private readonly consumers = new Map<number, BrokerConsumer>();
  private sessionExpirySeconds: number | undefined;
  private clientMaxPacketSize: number | undefined;
  private clientTopicAliasMaximum = 0;
  private readonly incomingTopicAliases = new Map<number, string>();
  private readonly outgoingTopicAliases = new Map<string, number>();
  private connected = false;
  private gracefulDisconnect = false;
  private disconnectReceived = false;
  private suppressWill = false;
  private serverDisconnectInitiated = false;
  private forceWillPublication = false;
  private will: MqttConnectPacket["will"];
  private nextPacketIdentifier = 1;
  private effectivePrefetch: number;
  private handshakeTimer: NodeJS.Timeout | undefined;
  private keepAliveTimer: NodeJS.Timeout | undefined;
  private lastPacketAt = Date.now();
  private finished = false;
  private consumerInFlight = 0;
  private authenticatedPermissions: CompiledRabbitMqPermissions | undefined;
  private authenticatedTopicPermissions: CompiledRabbitMqTopicPermissions | undefined;

  constructor(
    private readonly socket: Duplex & { destroySoon?: () => void },
    private readonly options: RabbitMqMqttConnectionOptions,
  ) {
    this.decoder = new MqttPacketDecoder({ maxPacketSize: options.maxUnauthenticatedPacketSize });
    this.effectivePrefetch = options.prefetch;
    this.finishedPromise = new Promise<void>((resolve) => {
      this.resolveFinished = resolve;
    });
  }

  get mqttSessionKey(): string | undefined {
    return this.sessionKey;
  }

  get managementVirtualHost(): string | undefined {
    return this.connected && !this.finished ? this.options.virtualHost : undefined;
  }

  managementConnection(nodeName: string): RabbitMqManagementConnectionRecord | undefined {
    if (this.managementVirtualHost === undefined
      || this.username === undefined
      || this.protocolLevel === undefined
      || this.clientId === undefined
      || this.socket.destroyed) {
      return undefined;
    }
    const peerHost = this.options.remoteAddress;
    const peerPort = this.options.remotePort;
    const localHost = this.options.localAddress;
    const localPort = this.options.localPort;
    const name = peerHost === undefined || peerPort === undefined || localHost === undefined || localPort === undefined
      ? this.id
      : formatManagementPeerAddress(peerHost, peerPort) + " -> " + formatManagementPeerAddress(localHost, localPort);
    const protocol = this.protocolLevel === 3
      ? "MQTT 3.1"
      : this.protocolLevel === 4
        ? "MQTT 3.1.1"
        : "MQTT 5.0";
    return {
      name,
      virtualHost: this.options.virtualHost,
      user: this.username,
      node: nodeName,
      protocol,
      type: "network",
      state: "running",
      channels: 0,
      ...(peerHost === undefined ? {} : { peerHost }),
      ...(peerPort === undefined ? {} : { peerPort }),
      ...(localHost === undefined ? {} : { host: localHost }),
      ...(localPort === undefined ? {} : { port: localPort }),
      authMechanism: "none",
      secure: this.options.secure,
      frameMax: 0,
      heartbeat: this.keepAliveSeconds,
      clientProperties: [["client_id", { type: "longstr", value: this.clientId }]],
    };
  }

  get mqttSessionQueueNames(): readonly string[] {
    const clientId = this.clientId;
    return clientId === undefined ? [] : [0, 1].map((qos) => createSubscriptionQueueName(clientId, qos));
  }

  get mqttSessionExpirySeconds(): number | undefined {
    return this.sessionExpirySeconds;
  }

  managementConsumers(nodeName: string): readonly RabbitMqManagementConsumerRecord[] {
    const connection = this.managementConnection(nodeName);
    const clientId = this.clientId;
    if (connection === undefined || clientId === undefined) return [];
    return [...this.consumers].flatMap(([qos, consumer]) => {
      if (!consumer.isConnected()) return [];
      return [{
        virtualHost: this.options.virtualHost,
        queueName: createSubscriptionQueueName(clientId, qos),
        consumerTag: consumer.tag,
        ackRequired: !consumer.noAck,
        active: true,
        exclusive: false,
        prefetchCount: qos === 0 ? 0 : this.effectivePrefetch,
        arguments: [],
        user: connection.user,
        channelDetails: {
          connectionName: connection.name,
          name: "",
          node: connection.node,
          number: 0,
          peerHost: connection.peerHost,
          peerPort: connection.peerPort,
          user: connection.user,
        },
      }];
    });
  }

  get mqttWillDelaySeconds(): number {
    return getNumberProperty(this.will?.properties ?? new Map(), 24) ?? 0;
  }

  run(): Promise<void> {
    if (this.handshakeTimer === undefined) {
      this.handshakeTimer = setTimeout(() => this.socket.destroy(), this.options.settings.handshakeTimeoutMs);
      this.handshakeTimer.unref();
    }
    return this.runConnection();
  }

  async closeForSessionTakeover(publishWillImmediately: boolean): Promise<void> {
    this.forceWillPublication = publishWillImmediately;
    this.suppressWill = !publishWillImmediately;
    if (this.connected && this.protocolLevel === 5) {
      await this.sendServerDisconnect(0x8e).catch(() => undefined);
    }
    closeMqttSocketSoon(this.socket);
    await this.finishedPromise;
  }

  async closeForManagement(reason?: string): Promise<void> {
    if (this.finished) return;
    if (this.connected && this.protocolLevel === 5) {
      await this.sendServerDisconnect(0x8b, reason).catch(() => undefined);
    }
    closeMqttSocketSoon(this.socket);
  }

  shutdown(): void {
    this.suppressWill = true;
    this.socket.destroy();
  }

  private async runConnection(): Promise<void> {
    try {
      for await (const chunk of this.socket) {
        this.lastPacketAt = Date.now();
        this.resetKeepAliveTimer();
        let packet = this.decoder.pushNext(chunk);
        while (packet !== undefined) {
          if (!this.connected) {
            if (packet.type !== MqttControlPacketType.Connect) {
              throw new MqttProtocolError("The first MQTT control packet must be CONNECT");
            }
            const accepted = await this.handleConnect(packet);
            if (!accepted) return;
          } else {
            await this.handlePacket(packet);
          }
          if (this.socket.destroyed || this.disconnectReceived) return;
          packet = this.decoder.pushNext();
        }
      }
      this.decoder.finish();
    } catch (error) {
      if (!this.serverDisconnectInitiated
        && !(error instanceof MqttProtocolError)
        && !(error instanceof BrokerOperationError)) {
        this.reportError(error);
      }
      if (this.connected && this.protocolLevel === 5 && !this.socket.destroyed) {
        await this.sendServerDisconnect(error instanceof BrokerOperationError ? 0x87 : 0x81).catch(() => undefined);
      }
      closeMqttSocketSoon(this.socket);
    } finally {
      await this.cleanup();
    }
  }

  private async handleConnect(packet: Parameters<typeof decodeMqttConnect>[0]): Promise<boolean> {
    const connect = decodeMqttConnect(packet);
    this.protocolLevel = connect.protocolLevel;
    if (connect.protocolLevel === 3
      && (Buffer.byteLength(connect.clientId, "utf8") > 23 || !/^[A-Za-z0-9]+$/.test(connect.clientId))) {
      await this.sendConnectFailure(connect.protocolLevel, 0x85);
      return false;
    }
    const authenticatedUser = await this.authenticate(connect);
    if (authenticatedUser === undefined) {
      await this.sendConnectFailure(connect.protocolLevel, connect.username === undefined ? 0x86 : 0x86);
      return false;
    }
    this.decoder.setMaxPacketSize(this.options.maxPacketSize);
    this.username = authenticatedUser.username;
    this.authenticatedPermissions = authenticatedUser.permissions === undefined
      ? undefined
      : compileRabbitMqPermissions({ [authenticatedUser.username]: authenticatedUser.permissions });
    this.authenticatedTopicPermissions = authenticatedUser.topicPermissions === undefined
      ? undefined
      : compileRabbitMqTopicPermissions({ [authenticatedUser.username]: authenticatedUser.topicPermissions });
    if (!this.hasVirtualHostAccess()) {
      await this.sendConnectFailure(connect.protocolLevel, 0x87);
      return false;
    }
    if (connect.properties.has(21) || connect.properties.has(22)) {
      await this.sendConnectFailure(connect.protocolLevel, 0x8c);
      return false;
    }
    if (!this.options.broker.hasExchange(MQTT_TOPIC_EXCHANGE)) {
      await this.sendConnectFailure(connect.protocolLevel, 0x88);
      return false;
    }
    if (!await this.options.settings.authenticationStore.tryAcquireUserConnection(this.username, this.id)) {
      await this.sendConnectFailure(connect.protocolLevel, 0x97);
      return false;
    }
    this.userConnectionLimitAcquired = true;
    if (!await this.options.settings.runtimeParameterStore.tryAcquireVirtualHostConnection(
      this.options.virtualHost,
      this.id,
    )) {
      this.userConnectionLimitAcquired = false;
      await this.options.settings.authenticationStore.releaseUserConnection(this.id);
      await this.sendConnectFailure(connect.protocolLevel, 0x97);
      return false;
    }
    this.virtualHostConnectionLimitAcquired = true;

    const clientId = connect.clientId.length === 0 ? "mqtt-" + randomUUID() : connect.clientId;
    this.clientId = clientId;
    this.will = connect.will;
    this.keepAliveSeconds = connect.keepAlive;
    this.effectivePrefetch = Math.min(
      this.options.prefetch,
      getNumberProperty(connect.properties, 33) ?? this.options.prefetch,
    );
    this.clientMaxPacketSize = getNumberProperty(connect.properties, 39);
    this.clientTopicAliasMaximum = getNumberProperty(connect.properties, 34) ?? 0;
    this.sessionExpirySeconds = this.readSessionExpiry(connect);
    this.sessionKey = this.options.virtualHost + "\u0000" + clientId;
    await this.options.onSessionStart(this.sessionKey, this, connect.cleanStart);

    const cleanStart = connect.cleanStart;
    const sessionQueueNames = this.mqttSessionQueueNames;
    const existingSessionQueueNames = sessionQueueNames.filter((queueName) => this.options.broker.hasQueue(queueName));
    if (cleanStart) {
      await this.publishPendingWillNow();
    } else {
      await this.cancelPendingWillBeforeExpiry();
    }
    if (cleanStart) {
      for (const queueName of existingSessionQueueNames) {
        await this.options.broker.deleteQueue(queueName, this.id, false, false);
      }
    }
    const sessionPresent = !cleanStart && existingSessionQueueNames.length > 0;
    this.loadSubscriptions();
    await this.sendConnectSuccess(connect, sessionPresent, clientId);
    this.connected = true;
    if (this.handshakeTimer !== undefined) {
      clearTimeout(this.handshakeTimer);
      this.handshakeTimer = undefined;
    }
    this.resetKeepAliveTimer();
    for (const queueName of existingSessionQueueNames) {
      await this.registerConsumer(qosFromSubscriptionQueueName(queueName));
    }
    return true;
  }

  private async authenticate(connect: MqttConnectPacket): Promise<RabbitMqAuthenticatedUser | undefined> {
    const anonymous = connect.username === undefined;
    if (anonymous && !this.options.allowAnonymous) return undefined;
    const username = anonymous
      ? this.options.settings.anonymousLogin === false
        ? "anonymous"
        : this.options.settings.anonymousLogin.username
      : connect.username!;
    const secret = anonymous
      ? this.options.settings.anonymousLogin === false
        ? ""
        : this.options.settings.anonymousLogin.secret
      : connect.password?.toString("utf8") ?? "";
    const remoteAddress = this.options.remoteAddress;
    if (username === "guest" && !this.options.settings.allowGuestRemote && !isLoopbackAddress(remoteAddress)) {
      return undefined;
    }
    const request: RabbitMqAuthenticationRequest = {
      username,
      secret,
      mechanism: anonymous ? "ANONYMOUS" : "PLAIN",
      ...(remoteAddress === undefined ? {} : { remoteAddress }),
    };
    if (this.options.settings.authenticationProvider !== undefined) {
      return this.options.settings.authenticationProvider.authenticate(request);
    }
    return this.options.settings.authenticationStore.authenticate(username, secret);
  }

  private readSessionExpiry(connect: MqttConnectPacket): number | undefined {
    if (connect.protocolLevel !== 5) return connect.cleanStart ? 0 : undefined;
    const requested = getNumberProperty(connect.properties, 17) ?? 0;
    return Math.min(requested, this.options.maxSessionExpiryIntervalSeconds);
  }

  private async sendConnectFailure(protocolLevel: MqttProtocolLevel, reasonCode: number): Promise<void> {
    const connectReason = protocolLevel === 5
      ? reasonCode
      : reasonCode === 0x86
        ? 0x04
        : reasonCode === 0x88
          ? 0x03
          : reasonCode === 0x85
            ? 0x02
          : 0x05;
    await this.sendPacket(encodeMqttConnack(protocolLevel, false, connectReason, [], this.options.maxPacketSize));
    this.gracefulDisconnect = true;
    closeMqttSocketSoon(this.socket);
  }

  private async sendConnectSuccess(
    connect: MqttConnectPacket,
    sessionPresent: boolean,
    clientId: string,
  ): Promise<void> {
    if (connect.protocolLevel !== 5) {
      await this.sendPacket(encodeMqttConnack(connect.protocolLevel, sessionPresent, 0, [], this.options.maxPacketSize));
      return;
    }
    const properties: Array<readonly [number, MqttPropertyValue]> = [
      [33, Math.max(1, Math.min(this.effectivePrefetch, 0xffff))],
      [34, this.options.topicAliasMaximum],
      [36, 1],
      [37, 1],
      [39, this.options.maxPacketSize],
      [40, 1],
      [41, 1],
      [42, 0],
    ];
    if (connect.clientId.length === 0) properties.push([18, clientId]);
    if (connect.properties.has(17)) properties.push([17, this.sessionExpirySeconds ?? 0]);
    await this.sendPacket(encodeMqttConnack(5, sessionPresent, 0, properties, this.options.maxPacketSize));
  }

  private async registerConsumer(qos: number): Promise<void> {
    if (this.consumers.has(qos)) return;
    const queueName = this.requireSessionQueue(qos);
    const consumer: BrokerConsumer = {
      tag: "mqtt:" + this.id + ":qos" + String(qos),
      traceContext: {
        connectionName: this.id,
        channelNumber: 0,
        username: this.username ?? "",
      },
      noAck: qos === 0,
      exclusive: false,
      priority: 0n,
      canReceive: () => this.connected
        && !this.finished
        && !this.socket.destroyed
        && (qos === 0 || this.pendingOutgoing.size < this.effectivePrefetch),
      availableDeliveries: () => (
        qos === 0 ? Number.POSITIVE_INFINITY : this.effectivePrefetch - this.pendingOutgoing.size
      ),
      isConnected: () => this.connected && !this.finished && !this.socket.destroyed,
      hasOutstandingDeliveries: () => this.pendingOutgoing.size > 0,
      beginDelivery: () => {
        this.consumerInFlight += 1;
      },
      deliver: async (deliveredQueueName, message) => this.deliverQueueMessage(deliveredQueueName, message, consumer),
      endDelivery: () => {
        this.consumerInFlight = Math.max(0, this.consumerInFlight - 1);
      },
      cancel: () => undefined,
    };
    this.consumers.set(qos, consumer);
    await this.options.broker.addConsumer(queueName, this.id, consumer);
    await this.options.broker.dispatchQueue(queueName);
  }

  private async handlePacket(packet: Parameters<typeof decodeMqttPublish>[0]): Promise<void> {
    switch (packet.type) {
      case MqttControlPacketType.Publish:
        await this.handlePublish(packet);
        return;
      case MqttControlPacketType.Puback:
        await this.handleOutgoingAcknowledgement(decodeMqttAcknowledgement(packet, this.protocolLevel!));
        return;
      case MqttControlPacketType.Pubrel:
        await this.handleIncomingPubrel(decodeMqttAcknowledgement(packet, this.protocolLevel!));
        return;
      case MqttControlPacketType.Subscribe:
        await this.handleSubscribe(packet);
        return;
      case MqttControlPacketType.Unsubscribe:
        await this.handleUnsubscribe(packet);
        return;
      case MqttControlPacketType.Pingreq:
        if (packet.body.byteLength !== 0) throw new MqttProtocolError("MQTT PINGREQ packet must have an empty body");
        await this.sendPacket(encodeMqttPacket(MqttControlPacketType.Pingresp, 0, Buffer.alloc(0), {
          maxPacketSize: this.options.maxPacketSize,
        }));
        return;
      case MqttControlPacketType.Disconnect:
        await this.handleDisconnect(packet);
        return;
      default:
        throw new MqttProtocolError("MQTT client sent a packet that is invalid in the current state");
    }
  }

  private async handlePublish(packet: Parameters<typeof decodeMqttPublish>[0]): Promise<void> {
    const publish = decodeMqttPublish(packet, this.protocolLevel!);
    const topic = await this.resolvePublishTopic(publish.topic, publish.properties);
    if (topic === undefined) return;
    if (publish.qos === 2 && this.protocolLevel === 5) {
      await this.sendServerDisconnect(0x9b);
      closeMqttSocketSoon(this.socket);
      return;
    }
    const fingerprint = createHash("sha256").update(packet.body).digest("hex");
    if (publish.qos === 1 && publish.packetIdentifier !== undefined) {
      const previous = this.completedIncomingQos1.get(publish.packetIdentifier);
      if (publish.duplicate && previous?.fingerprint === fingerprint) {
        const { packetIdentifier } = publish;
        await this.publishReplies.send(undefined, () => (
          this.sendPublishAcknowledgement(MqttControlPacketType.Puback, packetIdentifier, previous.reasonCode)
        ));
        return;
      }
    }
    if (publish.qos === 2 && publish.packetIdentifier !== undefined && publish.duplicate) {
      const previous = this.incomingQos2.get(publish.packetIdentifier);
      if (previous === fingerprint) {
        const { packetIdentifier } = publish;
        await this.publishReplies.send(undefined, () => (
          this.sendPublishAcknowledgement(MqttControlPacketType.Pubrec, packetIdentifier)
        ));
        return;
      }
    }
    const routingKey = mqttTopicToRoutingKey(topic);
    this.requireResourcePermission("write", "exchange", MQTT_TOPIC_EXCHANGE);
    this.requireTopicPermission("write", routingKey);
    const message = this.createBrokerMessage(topic, routingKey, publish.payload, publish.properties, publish.qos, publish.retain);
    this.options.broker.validatePublish(MQTT_TOPIC_EXCHANGE, message);
    const result = await this.options.broker.publish(MQTT_TOPIC_EXCHANGE, routingKey, message, undefined, {
      connectionName: this.id,
      channelNumber: 0,
      username: this.username ?? "",
    }, { deferPersistence: true });
    if (publish.retain) {
      await this.options.retainedStore.set(topic, message, Math.min(publish.qos, 1), publish.retain);
    }
    const { packetIdentifier } = publish;
    if (packetIdentifier === undefined) return;
    if (publish.qos === 2) this.incomingQos2.set(packetIdentifier, fingerprint);
    await this.publishReplies.send(result.persisted, async (failure, stored) => {
      if (failure !== undefined) throw failure;
      const reasonCode = (stored ?? result).rejected && this.protocolLevel === 5 ? 0x97 : 0;
      if (publish.qos === 1) {
        this.completedIncomingQos1.set(packetIdentifier, { fingerprint, reasonCode });
        await this.sendPublishAcknowledgement(MqttControlPacketType.Puback, packetIdentifier, reasonCode);
      } else {
        await this.sendPublishAcknowledgement(MqttControlPacketType.Pubrec, packetIdentifier);
      }
    });
  }

  private createBrokerMessage(
    topic: string,
    routingKey: string,
    payload: Buffer,
    mqttProperties: MqttProperties,
    qos: number,
    retain: boolean,
  ): BrokerMessage {
    const userProperties = getPropertyValues(mqttProperties, 38).filter(isStringPair);
    const headers: Array<readonly [string, AmqpFieldValue]> = [
      ...userProperties.map(([name, value]) => [name, { type: "longstr", value }] as const),
      ["x-mqtt-publish-qos", { type: "unsignedByte", value: Math.min(qos, 1) }],
      ["x-mqtt-origin-client-id", { type: "longstr", value: this.clientId ?? "" }],
      ["x-mqtt-retain-published", { type: "bool", value: retain }],
    ];
    const correlationData = getPropertyValues(mqttProperties, 9)[0];
    if (Buffer.isBuffer(correlationData)) {
      headers.push(["x-mqtt-correlation-data", { type: "binary", value: correlationData }]);
    }
    const payloadFormat = getNumberProperty(mqttProperties, 1);
    if (payloadFormat !== undefined) {
      headers.push(["x-mqtt-payload-format-indicator", { type: "unsignedByte", value: payloadFormat }]);
    }
    const expiry = getNumberProperty(mqttProperties, 2);
    const contentType = getStringProperty(mqttProperties, 3);
    const responseTopic = getStringProperty(mqttProperties, 8);
    return {
      id: randomUUID(),
      body: Buffer.from(payload),
      properties: {
        deliveryMode: qos === 0 ? 1 : 2,
        ...(contentType === undefined ? {} : { contentType }),
        ...(responseTopic === undefined ? {} : { replyTo: responseTopic }),
        ...(expiry === undefined ? {} : { expiration: String(expiry * 1000) }),
        headers,
        ...(this.username === undefined ? {} : { userId: this.username }),
      },
      exchange: MQTT_TOPIC_EXCHANGE,
      routingKey,
      redelivered: false,
      deliveryAttempted: false,
    };
  }

  private async handleSubscribe(packet: Parameters<typeof decodeMqttSubscribe>[0]): Promise<void> {
    const subscribe = decodeMqttSubscribe(packet, this.protocolLevel!);
    const response = new MqttPacketWriter().writeUInt16(subscribe.packetIdentifier);
    if (this.protocolLevel === 5) response.writeVariableByteInteger(0);
    const newlyAdded: Array<{ readonly subscription: MqttSubscription; readonly previous: boolean }> = [];
    for (const requested of subscribe.subscriptions) {
      let reasonCode: number;
      try {
        const routingKey = mqttFilterToRoutingKey(requested.topicFilter);
        if (isSharedSubscriptionFilter(requested.topicFilter)) {
          throw new BrokerOperationError("Shared MQTT subscriptions are not enabled", 540);
        }
        this.requireResourcePermission("read", "exchange", MQTT_TOPIC_EXCHANGE);
        this.requireTopicPermission("read", routingKey);
        const grantedQos = Math.min(requested.qos, 1);
        const queueName = await this.ensureSessionQueue(grantedQos);
        this.requireResourcePermission("write", "queue", queueName);
        this.requireResourcePermission("read", "queue", queueName);
        const previous = this.subscriptions.get(requested.topicFilter);
        const subscriptionIdentifier = getNumberProperty(subscribe.properties, 11);
        const subscription: MqttSessionSubscription = {
          topicFilter: requested.topicFilter,
          routingKey,
          qos: grantedQos,
          noLocal: requested.noLocal,
          retainAsPublished: requested.retainAsPublished,
          retainHandling: requested.retainHandling,
          ...(subscriptionIdentifier === undefined ? {} : { subscriptionIdentifier }),
        };
        if (previous === undefined || !sameMqttSubscription(previous, subscription)) {
          await this.options.broker.bindQueue(
            queueName,
            MQTT_TOPIC_EXCHANGE,
            routingKey,
            mqttBindingArguments(subscription),
            this.id,
          );
          if (previous !== undefined) {
            await this.options.broker.unbindQueue(
              this.requireSessionQueue(previous.qos),
              MQTT_TOPIC_EXCHANGE,
              previous.routingKey,
              mqttBindingArguments(previous),
              this.id,
            );
          }
          this.subscriptions.set(requested.topicFilter, subscription);
        }
        await this.registerConsumer(grantedQos);
        newlyAdded.push({ subscription: requested, previous: previous !== undefined });
        reasonCode = grantedQos;
      } catch (error) {
        reasonCode = this.protocolLevel === 5
          ? error instanceof BrokerOperationError && error.replyCode === 403
            ? 0x87
            : 0x8f
          : 0x80;
      }
      response.writeByte(reasonCode);
    }
    await this.sendPacket(encodeMqttPacket(MqttControlPacketType.Suback, 0, response.toBuffer(), {
      maxPacketSize: this.options.maxPacketSize,
    }));
    if (newlyAdded.length > 0) {
      await this.deliverRetainedMessages(newlyAdded);
    }
  }

  private async deliverRetainedMessages(
    newlyAdded: readonly { readonly subscription: MqttSubscription; readonly previous: boolean }[],
  ): Promise<void> {
    const eligible = newlyAdded.filter(({ subscription, previous }) => (
      subscription.retainHandling === 0 || (subscription.retainHandling === 1 && !previous)
    ));
    if (eligible.length === 0) return;
    const messages = await this.options.retainedStore.matching(eligible.map(({ subscription }) => subscription.topicFilter));
    for (const retained of messages) {
      const matches = eligible
        .map(({ subscription }) => this.subscriptions.get(subscription.topicFilter))
        .filter((subscription): subscription is MqttSessionSubscription => (
          subscription !== undefined && matchesMqttTopicFilter(subscription.topicFilter, retained.topic)
        ));
      if (matches.length === 0) continue;
      const selectedQos = Math.max(...matches.map((subscription) => subscription.qos));
      const subscriptionsAtQos = matches.filter((subscription) => subscription.qos === selectedQos);
      const identifiers = subscriptionsAtQos
        .flatMap((subscription) => subscription.subscriptionIdentifier === undefined
          ? []
          : [subscription.subscriptionIdentifier]);
      const retain = subscriptionsAtQos.some((subscription) => subscription.retainAsPublished)
        ? retained.retainAsPublished
        : true;
      await this.sendPublication(
        retained.topic,
        { ...retained.message, redelivered: false },
        Math.min(retained.qos, selectedQos),
        retain,
        identifiers,
      );
    }
  }

  private async handleUnsubscribe(packet: Parameters<typeof decodeMqttUnsubscribe>[0]): Promise<void> {
    const unsubscribe = decodeMqttUnsubscribe(packet, this.protocolLevel!);
    const response = new MqttPacketWriter().writeUInt16(unsubscribe.packetIdentifier);
    if (this.protocolLevel === 5) response.writeVariableByteInteger(0);
    for (const topicFilter of unsubscribe.topicFilters) {
      const subscription = this.subscriptions.get(topicFilter);
      if (subscription !== undefined) {
        await this.options.broker.unbindQueue(
          this.requireSessionQueue(subscription.qos),
          MQTT_TOPIC_EXCHANGE,
          subscription.routingKey,
          mqttBindingArguments(subscription),
          this.id,
        );
        this.subscriptions.delete(topicFilter);
      }
      if (this.protocolLevel === 5) response.writeByte(0);
    }
    await this.sendPacket(encodeMqttPacket(MqttControlPacketType.Unsuback, 0, response.toBuffer(), {
      maxPacketSize: this.options.maxPacketSize,
    }));
  }

  private async deliverQueueMessage(
    queueName: string,
    message: BrokerMessage,
    consumer: BrokerConsumer,
  ): Promise<void> {
    const topic = readStringHeader(message.properties.headers ?? [], "x-mqtt-retained-topic")
      ?? routingKeyToMqttTopic(message.routingKey);
    const originClientId = readStringHeader(message.properties.headers ?? [], "x-mqtt-origin-client-id");
    const queueQos = qosFromSubscriptionQueueName(queueName);
    const identifiers: number[] = [];
    let matched = false;
    let retainAsPublished = false;
    for (const subscription of this.subscriptions.values()) {
      if (subscription.qos !== queueQos) continue;
      if (subscription.noLocal && originClientId !== undefined && originClientId === this.clientId) continue;
      if (!matchesMqttTopicFilter(subscription.topicFilter, topic)) continue;
      matched = true;
      retainAsPublished ||= subscription.retainAsPublished;
      if (subscription.subscriptionIdentifier !== undefined) identifiers.push(subscription.subscriptionIdentifier);
    }
    if (!matched) {
      if (!consumer.noAck) await this.options.broker.acknowledge([{ queueName, message, consumer }]);
      return;
    }
    const qos = Math.min(
      readNumberHeader(message.properties.headers ?? [], "x-mqtt-publish-qos") ?? 1,
      queueQos,
    );
    const retainedFlag = retainAsPublished
      && (readBooleanHeader(message.properties.headers ?? [], "x-mqtt-retain-published") ?? false);
    await this.sendPublication(topic, message, qos, retainedFlag, identifiers, { queueName, message, consumer });
  }

  private async sendPublication(
    topic: string,
    message: BrokerMessage,
    qos: number,
    retain: boolean,
    subscriptionIdentifiers: readonly number[],
    pending?: PendingOutgoingMessage,
  ): Promise<void> {
    if (qos === 0) {
      const packet = this.encodePublication(topic, message, 0, undefined, retain, subscriptionIdentifiers);
      await this.sendPacket(packet);
      if (pending?.queueName !== undefined && pending.message !== undefined && pending.consumer !== undefined) {
        await this.options.broker.acknowledge([{
          queueName: pending.queueName,
          message: pending.message,
          consumer: pending.consumer,
        }]);
      }
      return;
    }
    if (this.pendingOutgoing.size >= this.effectivePrefetch) {
      throw new Error("MQTT client receive maximum was reached");
    }
    const packetIdentifier = this.allocatePacketIdentifier();
    const record: PendingOutgoingMessage = pending === undefined
      ? {}
      : {
        ...(pending.queueName === undefined ? {} : { queueName: pending.queueName }),
        ...(pending.message === undefined ? {} : { message: pending.message }),
        ...(pending.consumer === undefined ? {} : { consumer: pending.consumer }),
      };
    this.pendingOutgoing.set(packetIdentifier, record);
    try {
      await this.sendPacket(this.encodePublication(topic, message, 1, packetIdentifier, retain, subscriptionIdentifiers));
    } catch (error) {
      this.pendingOutgoing.delete(packetIdentifier);
      throw error;
    }
  }

  private encodePublication(
    topic: string,
    message: BrokerMessage,
    qos: number,
    packetIdentifier: number | undefined,
    retain: boolean,
    subscriptionIdentifiers: readonly number[],
  ): Buffer {
    const properties: Array<readonly [number, MqttPropertyValue]> = [];
    if (this.protocolLevel === 5) {
      if (message.properties.contentType !== undefined) properties.push([3, message.properties.contentType]);
      if (message.properties.replyTo !== undefined) properties.push([8, message.properties.replyTo]);
      const correlationData = findHeader(message.properties.headers ?? [], "x-mqtt-correlation-data");
      if (correlationData?.type === "binary") properties.push([9, Buffer.from(correlationData.value)]);
      const payloadFormat = readNumberHeader(message.properties.headers ?? [], "x-mqtt-payload-format-indicator");
      if (payloadFormat !== undefined) properties.push([1, payloadFormat]);
      const remainingExpiry = message.expiresAt === undefined
        ? undefined
        : Math.max(0, Math.ceil(Number(message.expiresAt - BigInt(Date.now())) / 1000));
      if (remainingExpiry !== undefined) properties.push([2, remainingExpiry]);
      for (const identifier of new Set(subscriptionIdentifiers)) properties.push([11, identifier]);
      for (const [name, value] of message.properties.headers ?? []) {
        if (name.startsWith("x-mqtt-") || name === RETAINED_TOPIC_HEADER) continue;
        if (value.type === "longstr" && typeof value.value === "string") properties.push([38, [name, value.value]]);
      }
    }
    let encodedTopic = topic;
    if (this.protocolLevel === 5 && this.clientTopicAliasMaximum > 0) {
      const existingAlias = this.outgoingTopicAliases.get(topic);
      if (existingAlias !== undefined) {
        encodedTopic = "";
        properties.push([35, existingAlias]);
      } else if (this.outgoingTopicAliases.size < this.clientTopicAliasMaximum) {
        const alias = this.outgoingTopicAliases.size + 1;
        this.outgoingTopicAliases.set(topic, alias);
        properties.push([35, alias]);
      }
    }
    const maximum = Math.min(this.options.maxPacketSize, this.clientMaxPacketSize ?? this.options.maxPacketSize);
    return encodeMqttPublish(
      this.protocolLevel!,
      encodedTopic,
      message.body,
      qos,
      packetIdentifier,
      retain,
      message.redelivered,
      properties,
      maximum,
    );
  }

  private async resolvePublishTopic(topic: string, properties: MqttProperties): Promise<string | undefined> {
    if (this.protocolLevel !== 5) return topic;
    const alias = getNumberProperty(properties, 35);
    if (alias === undefined) return topic;
    if (alias === 0 || alias > this.options.topicAliasMaximum) {
      await this.sendServerDisconnect(0x94);
      closeMqttSocketSoon(this.socket);
      return undefined;
    }
    if (topic.length === 0) {
      const established = this.incomingTopicAliases.get(alias);
      if (established === undefined) {
        await this.sendServerDisconnect(0x82);
        closeMqttSocketSoon(this.socket);
        return undefined;
      }
      return established;
    }
    this.incomingTopicAliases.set(alias, topic);
    return topic;
  }

  private async handleOutgoingAcknowledgement(acknowledgement: MqttAcknowledgementPacket): Promise<void> {
    if (acknowledgement.type !== MqttControlPacketType.Puback) return;
    const pending = this.pendingOutgoing.get(acknowledgement.packetIdentifier);
    if (pending === undefined) return;
    this.pendingOutgoing.delete(acknowledgement.packetIdentifier);
    if (pending.queueName !== undefined && pending.message !== undefined && pending.consumer !== undefined) {
      await this.options.broker.acknowledge([{
        queueName: pending.queueName,
        message: pending.message,
        consumer: pending.consumer,
      }]);
    }
    if (pending.queueName !== undefined) await this.options.broker.dispatchQueue(pending.queueName);
  }

  private async handleIncomingPubrel(acknowledgement: MqttAcknowledgementPacket): Promise<void> {
    if (acknowledgement.type !== MqttControlPacketType.Pubrel) return;
    this.incomingQos2.delete(acknowledgement.packetIdentifier);
    await this.sendPublishAcknowledgement(MqttControlPacketType.Pubcomp, acknowledgement.packetIdentifier);
  }

  private async sendPublishAcknowledgement(
    type: MqttAcknowledgementPacket["type"],
    packetIdentifier: number,
    reasonCode = 0,
  ): Promise<void> {
    await this.sendPacket(encodeMqttAcknowledgement(
      type,
      this.protocolLevel!,
      packetIdentifier,
      reasonCode,
      [],
      this.options.maxPacketSize,
    ));
  }

  private async handleDisconnect(packet: Parameters<typeof decodeMqttDisconnect>[0]): Promise<void> {
    const disconnect = decodeMqttDisconnect(packet, this.protocolLevel!);
    if (this.protocolLevel === 5) {
      const expiry = getNumberProperty(disconnect.properties, 17);
      if (expiry !== undefined) {
        if (this.sessionExpirySeconds === undefined || expiry <= this.sessionExpirySeconds) {
          this.sessionExpirySeconds = expiry;
        }
      }
      this.gracefulDisconnect = disconnect.reasonCode !== 0x04;
      if (disconnect.reasonCode === 0x04) this.suppressWill = false;
    } else {
      this.gracefulDisconnect = true;
    }
    this.disconnectReceived = true;
    await this.publishReplies.drain();
    closeMqttSocketSoon(this.socket);
  }

  private loadSubscriptions(): void {
    this.subscriptions.clear();
    const exchange = this.options.broker.getExchange(MQTT_TOPIC_EXCHANGE);
    for (const qos of [0, 1]) {
      const queueName = this.requireSessionQueue(qos);
      for (const binding of exchange.queueBindings) {
        if (binding.queueName !== queueName) continue;
        const topicFilter = readStringHeader(binding.arguments, "x-mqtt-topic-filter")
          ?? routingKeyToMqttTopic(binding.routingKey);
        const subscriptionIdentifier = readNumberHeader(binding.arguments, "x-mqtt-subscription-identifier");
        this.subscriptions.set(topicFilter, {
          topicFilter,
          routingKey: binding.routingKey,
          qos: readNumberHeader(binding.arguments, "x-mqtt-subscription-qos") ?? qos,
          noLocal: readBooleanHeader(binding.arguments, "x-mqtt-no-local") ?? false,
          retainAsPublished: readBooleanHeader(binding.arguments, "x-mqtt-retain-as-published") ?? false,
          retainHandling: readNumberHeader(binding.arguments, "x-mqtt-retain-handling") ?? 0,
          ...(subscriptionIdentifier === undefined ? {} : { subscriptionIdentifier }),
        });
      }
    }
  }

  private requireSessionQueue(qos: number): string {
    const clientId = this.clientId;
    if (clientId === undefined) throw new Error("MQTT session queue is unavailable");
    return createSubscriptionQueueName(clientId, qos);
  }

  private async ensureSessionQueue(qos: number): Promise<string> {
    const queueName = this.requireSessionQueue(qos);
    if (this.options.broker.hasQueue(queueName)) return queueName;
    this.requireResourcePermission("configure", "queue", queueName);
    const persistent = this.sessionExpirySeconds === undefined || this.sessionExpirySeconds > 0;
    await this.options.broker.declareQueue(queueName, {
      durable: persistent,
      exclusive: !persistent,
      autoDelete: false,
      arguments: [MQTT_QUEUE_TYPE_ARGUMENT],
    }, this.id, false);
    return queueName;
  }

  private requireResourcePermission(
    permission: "configure" | "write" | "read",
    resourceType: "exchange" | "queue",
    resourceName: string,
  ): void {
    const checkedName = resourceType === "exchange" && resourceName.length === 0 ? "amq.default" : resourceName;
    for (const permissions of [this.options.settings.authenticationStore.permissions, this.authenticatedPermissions]) {
      if (permissions === undefined) continue;
      const pattern = permissions.get(this.username ?? "")?.get(this.options.virtualHost)?.[permission];
      if (pattern === undefined || !pattern.test(checkedName)) {
        throw new BrokerOperationError("MQTT access to " + resourceType + " " + resourceName + " is refused", 403);
      }
    }
  }

  private requireTopicPermission(permission: "read" | "write", routingKey: string): void {
    const patterns = [this.options.settings.authenticationStore.topicPermissions, this.authenticatedTopicPermissions]
      .flatMap((permissions) => {
        const pattern = permissions?.get(this.username ?? "")?.get(this.options.virtualHost)?.get(MQTT_TOPIC_EXCHANGE);
        return pattern === undefined ? [] : [pattern];
      });
    if (patterns.every((pattern) => pattern[permission].test(routingKey))) return;
    throw new BrokerOperationError("MQTT topic access to " + routingKey + " is refused", 403);
  }

  private hasVirtualHostAccess(): boolean {
    for (const permissions of [this.options.settings.authenticationStore.permissions, this.authenticatedPermissions]) {
      if (permissions !== undefined && permissions.get(this.username ?? "")?.has(this.options.virtualHost) !== true) {
        return false;
      }
    }
    return true;
  }

  private allocatePacketIdentifier(): number {
    for (let attempt = 0; attempt < 0xffff; attempt += 1) {
      const candidate = this.nextPacketIdentifier;
      this.nextPacketIdentifier = candidate === 0xffff ? 1 : candidate + 1;
      if (!this.pendingOutgoing.has(candidate)) return candidate;
    }
    throw new MqttProtocolError("MQTT connection has no available packet identifiers");
  }

  private resetKeepAliveTimer(): void {
    if (this.keepAliveTimer !== undefined) {
      clearTimeout(this.keepAliveTimer);
      this.keepAliveTimer = undefined;
    }
    if (!this.connected || this.keepAliveSeconds === 0) return;
    this.keepAliveTimer = setTimeout(() => {
      if (Date.now() - this.lastPacketAt >= this.keepAliveSeconds * 1500) {
        this.socket.destroy();
      } else {
        this.resetKeepAliveTimer();
      }
    }, this.keepAliveSeconds * 1500);
    this.keepAliveTimer.unref();
  }

  private keepAliveSeconds = 0;

  private async sendServerDisconnect(reasonCode: number, reason?: string): Promise<void> {
    if (this.protocolLevel !== 5 || this.socket.destroyed) return;
    const properties = reason === undefined
      ? Buffer.alloc(0)
      : new MqttPacketWriter().writeByte(31).writeUtf8String(reason).toBuffer();
    const body = new MqttPacketWriter()
      .writeByte(reasonCode)
      .writeVariableByteInteger(properties.byteLength)
      .writeRaw(properties)
      .toBuffer();
    await this.sendPacket(encodeMqttPacket(MqttControlPacketType.Disconnect, 0, body, {
      maxPacketSize: this.options.maxPacketSize,
    }));
    this.serverDisconnectInitiated = true;
  }

  private async sendPacket(packet: Uint8Array): Promise<void> {
    const bytes = Buffer.from(packet);
    const operation = this.writeTail.then(() => writeToSocket(this.socket, bytes));
    this.writeTail = operation.catch(() => undefined);
    await operation;
  }

  private reportError(error: unknown): void {
    try {
      this.options.onError(error instanceof Error ? error : new Error(String(error)));
    } catch {
      // Error reporting is isolated from connection processing.
    }
  }

  private async cleanup(): Promise<void> {
    if (this.finished) return;
    this.finished = true;
    if (this.handshakeTimer !== undefined) clearTimeout(this.handshakeTimer);
    if (this.keepAliveTimer !== undefined) clearTimeout(this.keepAliveTimer);
    this.connected = false;
    if (this.userConnectionLimitAcquired && this.username !== undefined) {
      this.userConnectionLimitAcquired = false;
      await this.options.settings.authenticationStore.releaseUserConnection(this.id);
    }
    if (this.virtualHostConnectionLimitAcquired) {
      this.virtualHostConnectionLimitAcquired = false;
      await this.options.settings.runtimeParameterStore.releaseVirtualHostConnection(this.id);
    }
    const queueNames = this.mqttSessionQueueNames;
    for (const [qos, consumer] of this.consumers) {
      await this.options.broker.removeConsumer(this.requireSessionQueue(qos), consumer)
        .catch((error: unknown) => this.reportError(error));
    }
    for (const queueName of queueNames) {
      if (!this.options.broker.hasQueue(queueName)) continue;
      const pending = [...this.pendingOutgoing.values()].flatMap((entry) => (
        entry.queueName === queueName && entry.message !== undefined ? [entry.message] : []
      ));
      if (pending.length > 0) {
        await this.options.broker.requeue(queueName, pending, false).catch((error: unknown) => this.reportError(error));
      }
      if (this.sessionExpirySeconds === 0) {
        await this.options.broker.deleteQueue(queueName, this.id, false, false)
          .catch((error: unknown) => this.reportError(error));
      }
    }
    await this.options.broker.closeConnection(this.id).catch((error: unknown) => this.reportError(error));
    this.pendingOutgoing.clear();
    if (!this.suppressWill && !this.gracefulDisconnect && this.will !== undefined && this.connected === false) {
      await this.publishWill();
    }
    if (this.sessionKey !== undefined) this.options.onSessionEnd(this.sessionKey, this);
    this.resolveFinished();
  }

  private async publishWill(): Promise<void> {
    const will = this.will;
    if (will === undefined || this.username === undefined) return;
    try {
      const delaySeconds = this.mqttWillDelaySeconds;
      const sessionExpirySeconds = this.sessionExpirySeconds;
      const effectiveDelaySeconds = sessionExpirySeconds === undefined
        ? delaySeconds
        : Math.min(delaySeconds, sessionExpirySeconds);
      if (!this.forceWillPublication && effectiveDelaySeconds > 0) {
        await this.scheduleDelayedWill(will, effectiveDelaySeconds);
      } else {
        await this.publishWillImmediately(will);
      }
    } catch (error) {
      this.reportError(error);
    }
  }

  private async scheduleDelayedWill(
    will: NonNullable<MqttConnectPacket["will"]>,
    delaySeconds: number,
  ): Promise<void> {
    const queueName = this.requireWillQueueName();
    const routingKey = mqttTopicToRoutingKey(will.topic);
    const delayMs = BigInt(delaySeconds) * 1_000n;
    await this.options.broker.declareQueue(queueName, {
      durable: true,
      exclusive: false,
      autoDelete: false,
      arguments: [
        MQTT_QUEUE_TYPE_ARGUMENT,
        ["x-message-ttl", { type: "long", value: delayMs }],
        ["x-expires", { type: "long", value: delayMs + 1_000n }],
        ["x-dead-letter-exchange", { type: "longstr", value: MQTT_TOPIC_EXCHANGE }],
        ["x-dead-letter-routing-key", { type: "longstr", value: routingKey }],
      ],
    }, this.id, false);
    const message = this.createWillBrokerMessage(will, false);
    await this.options.broker.publish("", queueName, {
      ...message,
      exchange: "",
      routingKey: queueName,
      properties: { ...message.properties, deliveryMode: 2 },
    }, undefined, { connectionName: this.id, channelNumber: 0, username: this.username ?? "" });
  }

  private async publishWillImmediately(will: NonNullable<MqttConnectPacket["will"]>): Promise<void> {
    const routingKey = mqttTopicToRoutingKey(will.topic);
    const message = this.createWillBrokerMessage(will, true);
    await this.options.broker.publish(MQTT_TOPIC_EXCHANGE, routingKey, message, undefined, {
      connectionName: this.id,
      channelNumber: 0,
      username: this.username ?? "",
    });
    if (will.retain) {
      await this.options.retainedStore.set(will.topic, message, Math.min(will.qos, 1), will.retain);
    }
  }

  private createWillBrokerMessage(
    will: NonNullable<MqttConnectPacket["will"]>,
    startMessageExpiry: boolean,
  ): BrokerMessage {
    const willMessageExpiry = getNumberProperty(will.properties, 2);
    const publishProperties = new Map<number, readonly MqttPropertyValue[]>(
      [...will.properties].filter(([identifier]) => identifier !== 2),
    );
    const routingKey = mqttTopicToRoutingKey(will.topic);
    const message = this.createBrokerMessage(
      will.topic,
      routingKey,
      will.payload,
      publishProperties,
      Math.min(will.qos, 1),
      will.retain,
    );
    if (willMessageExpiry === undefined) return message;
    const headers = message.properties.headers ?? [];
    if (startMessageExpiry) {
      return {
        ...message,
        properties: {
          ...message.properties,
          expiration: String(willMessageExpiry * 1_000),
          headers,
        },
        expiresAt: BigInt(Date.now()) + BigInt(willMessageExpiry) * 1_000n,
      };
    }
    return {
      ...message,
      properties: {
        ...message.properties,
        headers: [
          ...headers,
          [WILL_MESSAGE_EXPIRY_HEADER, { type: "unsignedInt", value: willMessageExpiry }],
        ],
      },
    };
  }

  private async cancelPendingWillBeforeExpiry(): Promise<void> {
    const queueName = this.getWillQueueName();
    if (queueName === undefined || !this.options.broker.hasQueue(queueName)) return;
    const queue = this.options.broker.getQueue(queueName, this.id);
    const due = queue.messages.some((message) => (
      message.expiresAt !== undefined && message.expiresAt <= BigInt(Date.now())
    ));
    if (due) {
      await this.publishPendingWillNow();
      return;
    }
    await this.options.broker.deleteQueue(queueName, this.id, false, false);
  }

  private async publishPendingWillNow(): Promise<void> {
    const queueName = this.getWillQueueName();
    if (queueName === undefined || !this.options.broker.hasQueue(queueName)) return;
    const routedQueues = await this.options.broker.deadLetterQueueMessagesImmediately(queueName);
    for (const routedQueue of routedQueues) {
      if (routedQueue !== queueName) await this.options.broker.dispatchQueue(routedQueue);
    }
    if (this.options.broker.hasQueue(queueName)) {
      await this.options.broker.deleteQueue(queueName, this.id, false, false);
    }
  }

  private requireWillQueueName(): string {
    const queueName = this.getWillQueueName();
    if (queueName === undefined) throw new Error("MQTT Will queue identity is unavailable");
    return queueName;
  }

  private getWillQueueName(): string | undefined {
    return this.clientId === undefined ? undefined : "mqtt-will-" + this.clientId;
  }

  private resetWill(): void {
    this.will = undefined;
  }
}

function mqttBindingArguments(subscription: MqttSessionSubscription): AmqpFieldTable {
  const argumentsTable: AmqpFieldTable = [
    ["x-mqtt-topic-filter", { type: "longstr", value: subscription.topicFilter }],
    ["x-mqtt-subscription-qos", { type: "unsignedByte", value: subscription.qos }],
    ["x-mqtt-no-local", { type: "bool", value: subscription.noLocal }],
    ["x-mqtt-retain-as-published", { type: "bool", value: subscription.retainAsPublished }],
    ["x-mqtt-retain-handling", { type: "unsignedByte", value: subscription.retainHandling }],
    ...(subscription.subscriptionIdentifier === undefined
      ? []
      : [["x-mqtt-subscription-identifier", { type: "unsignedInt", value: subscription.subscriptionIdentifier }] as const]),
  ];
  return argumentsTable;
}

function sameMqttSubscription(left: MqttSessionSubscription, right: MqttSessionSubscription): boolean {
  return left.routingKey === right.routingKey
    && left.qos === right.qos
    && left.noLocal === right.noLocal
    && left.retainAsPublished === right.retainAsPublished
    && left.retainHandling === right.retainHandling
    && left.subscriptionIdentifier === right.subscriptionIdentifier;
}

function createSubscriptionQueueName(clientId: string, qos: number): string {
  return "mqtt-subscription-" + clientId + "qos" + String(qos);
}

function qosFromSubscriptionQueueName(queueName: string): number {
  return queueName.endsWith("qos0") ? 0 : 1;
}

function getPropertyValues(properties: MqttProperties, identifier: number): readonly MqttPropertyValue[] {
  return properties.get(identifier) ?? [];
}

function getNumberProperty(properties: MqttProperties, identifier: number): number | undefined {
  const value = getPropertyValues(properties, identifier)[0];
  return typeof value === "number" ? value : undefined;
}

function getStringProperty(properties: MqttProperties, identifier: number): string | undefined {
  const value = getPropertyValues(properties, identifier)[0];
  return typeof value === "string" ? value : undefined;
}

function isStringPair(value: MqttPropertyValue): value is readonly [string, string] {
  return Array.isArray(value) && value.length === 2
    && typeof value[0] === "string" && typeof value[1] === "string";
}

function readStringHeader(headers: AmqpFieldTable, name: string): string | undefined {
  const value = findHeader(headers, name);
  if (value?.type !== "longstr") return undefined;
  return typeof value.value === "string" ? value.value : Buffer.from(value.value).toString("utf8");
}

function readNumberHeader(headers: AmqpFieldTable, name: string): number | undefined {
  const value = findHeader(headers, name);
  return value?.type === "byte" || value?.type === "unsignedByte" || value?.type === "unsignedInt"
    ? value.value
    : undefined;
}

function readBooleanHeader(headers: AmqpFieldTable, name: string): boolean | undefined {
  const value = findHeader(headers, name);
  return value?.type === "bool" ? value.value : undefined;
}

function findHeader(headers: AmqpFieldTable, name: string): AmqpFieldValue | undefined {
  return headers.find(([headerName]) => headerName === name)?.[1];
}

function isSharedSubscriptionFilter(topicFilter: string): boolean {
  return topicFilter.startsWith("$share/") || topicFilter.startsWith("$queue/");
}

function isLoopbackAddress(address: string | undefined): boolean {
  return address === "127.0.0.1" || address === "::1" || address?.startsWith("127.") === true
    || address?.startsWith("::ffff:127.") === true;
}

function formatManagementPeerAddress(address: string, port: number): string {
  return isIP(address) === 6 ? "[" + address + "]:" + String(port) : address + ":" + String(port);
}

function closeMqttSocketSoon(socket: Duplex & { destroySoon?: () => void }): void {
  if (socket.destroySoon !== undefined) socket.destroySoon();
  else socket.end();
}

function writeToSocket(socket: Duplex, bytes: Buffer): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    if (socket.destroyed) {
      reject(new Error("MQTT socket is closed"));
      return;
    }
    try {
      socket.write(bytes, (error?: Error | null) => {
        if (error !== undefined && error !== null) reject(error);
        else resolve();
      });
    } catch (error) {
      reject(error);
    }
  });
}
