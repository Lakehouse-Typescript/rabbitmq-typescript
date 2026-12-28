# RabbitMQ TypeScript — AMQP 0-9-1 message broker for Node.js

Run a RabbitMQ-compatible broker in a Node.js process. Publish and consume messages with AMQP clients, manage queues over HTTP, or embed the broker in a TypeScript test suite.

Node.js 22.15+ · [`rabbitmq-typescript` on npm](https://www.npmjs.com/package/rabbitmq-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/rabbitmq-typescript/blob/main/FEATURES.md) · [Protocol and development notes](docs/usage.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Install the package and save the server as `server.mjs`.

```sh
npm install rabbitmq-typescript
```

```js
import { createRabbitMqServer } from "rabbitmq-typescript";

const server = createRabbitMqServer({
  host: "127.0.0.1",
  port: 5672,
  dataDirectory: "./rabbitmq-data",
});

const { address, port } = await server.listen();
console.log(`AMQP listening on ${address}:${port}`);

const shutdown = () => {
  server.close().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
};
process.once("SIGINT", shutdown);
process.once("SIGTERM", shutdown);
```

Run `node server.mjs`. Once you see `AMQP listening on 127.0.0.1:5672`, run the [publisher and consumer](docs/publish-consume.md) in a second terminal. The client prints `Hello from RabbitMQ`. Press Ctrl+C to close the broker. Restart in the same directory to reuse `rabbitmq-data`.

## Embed the broker

For parallel tests, give each server a temporary data directory and set `port: 0`. Connect to the port returned by `listen()` and await `server.close()` before removing the directory. The [broker API](docs/broker.md) also supports `await using`.

## Guides

Explore [streams](docs/streams.md), [MQTT](docs/mqtt.md), [authentication](docs/authentication.md), [TLS](docs/tls.md) and the [management API](docs/management.md). The [protocol guide](docs/protocol.md) covers AMQP frames. RabbitMQ 4.4.2 is the compatibility reference.
