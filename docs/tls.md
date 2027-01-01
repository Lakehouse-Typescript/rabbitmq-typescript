# TLS listener

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](usage.md)

The server can accept TLS connections alongside its existing AMQP TCP listener. TLS
options are passed to Node.js, and the TLS listener defaults to port 5671. Its bound
address is available from `server.tlsAddress()` after `listen()` completes.

```ts
import { readFileSync } from "node:fs";
import { createRabbitMqServer } from "rabbitmq-typescript";

const server = createRabbitMqServer({
  host: "127.0.0.1",
  port: 5672,
  tls: {
    port: 5671,
    options: {
      key: readFileSync("./server-key.pem"),
      cert: readFileSync("./server-cert.pem"),
    },
  },
});

await server.listen();
const tlsAddress = server.tlsAddress();
```
