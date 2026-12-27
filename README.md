# RabbitMQ TypeScript — AMQP message broker

Run a RabbitMQ-compatible message broker in Node.js and route messages over AMQP 0-9-1. The TypeScript broker uses RabbitMQ 4.4.2 as its compatibility reference.

Node.js 22.15.0+ · [`rabbitmq-typescript` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#quick-start) · [Embedded broker](#embed-the-broker) · [Features](https://github.com/Lakehouse-Typescript/rabbitmq-typescript/blob/main/FEATURES.md) · [Guides](#guides) · [Development](#development) · [License](#license)

## Quick start

Start a broker on loopback, then use the [publish and consume guide](docs/publish-consume.md)
to send and receive a message. With Node.js 22.15 or later, install the package
and save the example as `server.mjs`.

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

Run `node server.mjs` and wait for `AMQP listening on 127.0.0.1:5672`.
Run the guide’s client in a second terminal. It prints `Hello from RabbitMQ`.
Press Ctrl+C in the
first terminal to close the broker. Restart in the same directory to reuse
`rabbitmq-data`.

For tests running in parallel, use `port: 0` and give each broker a
separate temporary `dataDirectory`. Connect the client to the `port` returned
by `listen()`. Await `server.close()` before removing that directory.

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

## Apply the AMQP 0-9-1 frame limit

During connection tuning, a server offer of 131,072 bytes and a client
limit of 65,536 bytes select 65,536. A zero on one side accepts the other
side's limit. The broker applies the negotiated value to its input decoder.

For a standalone decoder call `decoder.setMaxFrameSize(65536)` after tuning.
The seven-byte header and final frame marker leave 65,528 bytes of payload.
A declared payload of 65,529 raises `AmqpProtocolError` for a 65,537-byte
frame. Split large message bodies across frames.

## Embed the broker

Import `createRabbitMqServer`, `RabbitMqServer` and `RabbitMqServerOptions`
from `rabbitmq-typescript/broker`. Call `await server.listen()` before connecting
clients and `await server.close()` when the owner shuts down. For frame handling,
use the matching `rabbitmq-typescript/protocol/*` entry point.

## Resource cleanup

Use `await using` with `RabbitMqServer` to call `close()` on scope exit.

Keep the broker in scope while clients are connected. Leaving the scope waits for broker
shutdown.

## Narrow caught errors

Import `isBrokerOperationError` from `rabbitmq-typescript/errors`.
`isBrokerOperationError(error, 404)` narrows `error.replyCode` to `404`. Pass
several values to match any of them, or just `error` to match the class.

## Development

```sh
npm ci
npm run build
npm run typecheck
npm test
```

### Decode a fragmented message

A single socket read can contain several packets or just part of one. The
MQTT tests reuse a scratch buffer across fragments and check that each
decoded body retains its original bytes.

```sh
npm run build
node --test test/mqtt-protocol.test.mjs
```

## License

Apache License 2.0. See [LICENSE](LICENSE).

[lh-pkg]: https://www.npmjs.com/package/rabbitmq-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
