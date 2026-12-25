# rabbitmq-typescript

Node.js 22.15.0+ · [npm][lh-pkg] · [Ecosystem][lh-hub]

A TypeScript message broker for Node.js, built against RabbitMQ and AMQP 0-9-1. RabbitMQ 4.4.2 is the compatibility reference.

[Quick start](#quick-start) · [Guides](#guides) · [Development](#development) · [License](#license)

## Quick start

Use Node.js 22.15 or later. Install the package, then save the following as `server.mjs`.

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

await server.listen();

const shutdown = () => {
  server.close().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
};
process.once("SIGINT", shutdown);
process.once("SIGTERM", shutdown);
```

Start the broker with `node server.mjs`. The [publish and consume guide](docs/publish-consume.md)
connects an AMQP client and sends a message.

## Guides

[Guide index](docs/index.md)

- [Publish and consume](docs/publish-consume.md)
- [Broker core](docs/broker.md)
- [Stream queues](docs/streams.md)
- [MQTT protocol](docs/mqtt.md)
- [Authentication providers](docs/authentication.md)
- [Management HTTP API](docs/management.md)
- [TLS listener](docs/tls.md)
- [AMQP wire codecs](docs/protocol.md)

## Development

```sh
npm ci
npm run build
npm run typecheck
npm test
```

## License

Apache License 2.0. See [LICENSE](LICENSE).

[lh-pkg]: https://www.npmjs.com/package/rabbitmq-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
