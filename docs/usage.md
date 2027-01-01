# RabbitMQ TypeScript — Protocol and development notes

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md)

## Apply the AMQP 0-9-1 frame limit

During connection tuning, a server offer of 131,072 bytes and a client
limit of 65,536 bytes select 65,536. A zero on one side accepts the other
side's limit. The broker applies the negotiated value to its input decoder.

For a standalone decoder call `decoder.setMaxFrameSize(65536)` after tuning.
The seven-byte header and final frame marker leave 65,528 bytes of payload.
A declared payload of 65,529 raises `AmqpProtocolError` for a 65,537-byte
frame. Split large message bodies across frames.

## Check error types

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
