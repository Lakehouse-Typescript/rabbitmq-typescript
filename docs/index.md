# Guides

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](usage.md)

Start a broker, configure its authentication and TLS listeners, or explore the AMQP wire
format.

## Send a message

- [Publish and consume](publish-consume.md) — Send and acknowledge a message with an AMQP client.
- [Stream queues](streams.md) — Declare durable streams, configure retention, and consume from offsets.

## Broker setup

- [Broker core](broker.md) — Configure routing, queues, persistence, and virtual hosts.
- [Authentication providers](authentication.md) — Configure users and external identity providers.
- [Management HTTP API](management.md) — Inspect broker topology and readiness over HTTP or HTTPS.
- [TLS listener](tls.md) — Add a TLS listener with a certificate and key.

## Protocol

- [AMQP protocols](protocol.md) — Explore AMQP 0-9-1 broker behavior and AMQP 1.0 wire and link support.
- [MQTT protocol](mqtt.md) — Connect MQTT 3.1, 3.1.1, and 5.0 clients over TCP or WebSocket.
