# RabbitMQ TypeScript - Run an AMQP 0-9-1 message broker in Node.js

Run a RabbitMQ-compatible broker inside Node.js. Your AMQP 0-9-1 clients can publish and consume messages as usual, and you can manage queues over HTTP or start a separate broker for each test.

Node.js 22.15+ · [`rabbitmq-typescript` on npm](https://www.npmjs.com/package/rabbitmq-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [Compare delivery after a restart](#compare-delivery-after-a-restart) · [Features](https://github.com/Lakehouse-Typescript/rabbitmq-typescript/blob/main/FEATURES.md) · [Protocol and development notes](docs/usage.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Start a local AMQP broker, then publish and consume a message from a second terminal. Install the broker in a new directory.

```sh
npm install rabbitmq-typescript
```

Save this as `server.mjs`. It listens on `127.0.0.1` and stores data in `./rabbitmq-data`.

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

1. Run `node server.mjs` and wait for `AMQP listening on 127.0.0.1:5672`.
2. In a second terminal, run the [publisher and consumer](docs/publish-consume.md) from the same directory. The client prints `Hello from RabbitMQ`.
3. Press Ctrl+C in the first terminal to close the broker. Restart it in the same directory to reuse the stored data.

## Embed the broker

Give each test a temporary data directory. Set `port: 0` so the operating system picks a free port, then connect to the port returned by `listen()`. Await `server.close()` before removing the directory. The [broker API](docs/broker.md) also supports `await using`.

## Compare delivery after a restart

Keep the same broker directory between runs and check when the consumer acknowledges each message. The [NATS example](https://github.com/Lakehouse-Typescript/nats-typescript) follows a durable consumer through a restart using stream sequence numbers.

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `createRabbitMqServer`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { createRabbitMqServer } from 'rabbitmq-typescript'; console.log(createRabbitMqServer.name)")
```

## Guides

Explore [streams](docs/streams.md), [MQTT](docs/mqtt.md), [authentication](docs/authentication.md), [TLS](docs/tls.md) and the [management API](docs/management.md). The [protocol guide](docs/protocol.md) covers AMQP frames. RabbitMQ 4.4.2 is the compatibility reference.
