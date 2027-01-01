# MQTT protocol

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](usage.md)

The MQTT protocol package provides packet framing and field codecs for MQTT 3.1,
3.1.1, and 5.0 implementations.

```ts
import {
  MqttControlPacketType,
  MqttPacketDecoder,
  encodeMqttPacket,
} from "rabbitmq-typescript/protocol/mqtt";

const decoder = new MqttPacketDecoder();
const packets = decoder.push(networkChunk);
const ping = encodeMqttPacket(MqttControlPacketType.Pingresp, 0, Buffer.alloc(0));
```

The decoder accepts fragmented input and returns each complete packet in order.
Packet-size limits, fixed-header flags, variable byte integers, binary fields,
and UTF-8 fields are validated by the codec.

The MQTT listener supports topic aliases in both directions. The configured
`mqtt.topicAliasMaximum` value defaults to `16` and can be set to `0` to disable
topic aliases.

## MQTT subscriptions

Subscriptions use a session queue named `mqtt-subscription-<client-id>qos0` or
`mqtt-subscription-<client-id>qos1`, according to the granted QoS. Subscriptions
with the same QoS share a queue, and a session can use one queue for each QoS
level. Queues are created when a client subscribes. Persistent session queues
retain their subscriptions and queued messages until the session expires.

Active MQTT consumers appear in the management consumer list. Their
`channel_details.number` is `0`, and the connection name identifies the MQTT
connection.

Inbound MQTT packets are limited to 64 KiB before authentication by default.
After a successful CONNECT, `mqtt.maxPacketSize` controls the maximum packet
size and defaults to 16 MiB. Set `mqtt.maxUnauthenticatedPacketSize` to adjust
the limit for CONNECT packets.

## MQTT over WebSocket

Set `mqtt.webSocket` to enable an HTTP WebSocket listener. It uses RabbitMQ's
`/ws` endpoint and defaults to port `15675`. The WebSocket server selects the
`mqtt` subprotocol, also accepts `mqttv3.1` for MQTT 3.1 clients, and carries
MQTT packets in binary messages. A WebSocket message can contain partial or
multiple MQTT packets.

```ts
const server = createRabbitMqServer({
  mqtt: {
    port: false,
    webSocket: {
      port: 15675,
      tls: {
        port: 15676,
        options: { key, cert },
      },
    },
  },
});
```

Set a listener port to `0` to let the operating system choose an available port.
WebSocket TLS uses the same certificate options as the other TLS listeners.

## Will messages

MQTT 5 Will Delay Interval defers a Will until the interval elapses or its session
ends. Reconnecting to the same persistent session before the interval elapses cancels
the pending Will. Starting a clean session publishes a pending Will as the prior
session ends. Delayed Wills use durable queue storage, so their timers continue across
broker restarts.

The effective delay is the smaller of the Will Delay Interval and the Session Expiry
Interval. A delayed Will is routed through the MQTT topic exchange when it is published.
For a retained delayed Will, subscribers receive the publication and the retained store
keeps its current state, matching RabbitMQ's documented behavior.
