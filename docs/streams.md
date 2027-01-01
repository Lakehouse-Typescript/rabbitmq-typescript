# Stream queues

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](usage.md)

[Stream protocol listener](#stream-protocol-listener) · [Declare a stream](#declare-a-stream) · [Consume from an offset](#consume-from-an-offset) · [Filter stream messages](#filter-stream-messages) · [Publish messages](#publish-messages)

RabbitMQ stream queues are durable append-only logs. Each message receives a stable
offset, and every consumer keeps an independent position so applications can replay
messages after earlier consumers have acknowledged them.

## Stream protocol listener

Enable the RabbitMQ Stream protocol with the `stream` server option. Its TCP port
defaults to `5552`, and `streamAddress()` returns the bound address after `listen()`.
Use port `0` to let the operating system choose a port during tests.

```js
const server = createRabbitMqServer({
  dataDirectory: "./rabbitmq-data",
  stream: { host: "127.0.0.1", port: 5552 },
});

await server.listen();
const streamAddress = server.streamAddress();
```

Set `stream.tls` to accept encrypted Stream connections on port `5551` by default.
`streamTlsAddress()` returns the bound TLS address. The listener can use its own Node.js
TLS options, or reuse `tls.options` from the main server configuration.
Set `stream.port` to `false` to run the Stream protocol over TLS only.

```js
const server = createRabbitMqServer({
  stream: {
    port: false,
    tls: {
      port: 5551,
      options: {
        key: readFileSync("./server-key.pem"),
        cert: readFileSync("./server-cert.pem"),
      },
    },
  },
});

await server.listen();
const streamTlsAddress = server.streamTlsAddress();
```

The listener uses the server's configured users or authentication provider with SASL
PLAIN. It applies the configured virtual-host and queue resource permissions. Stream
frames default to a 1 MiB maximum, with an 8 KiB limit during connection negotiation.
The listener supports connection negotiation, metadata lookup, stream creation and
deletion, message publishing with confirmations, and credit-driven subscriptions.
Subscribers can select an offset, replenish delivery credit, and use the `filter.*`
properties with `match-unfiltered` to select entries. Offset resolution and stream
statistics are available through the Stream protocol. `StoreOffset` and `QueryOffset`
share named offsets across Stream connections. Publisher references provide deduplication
across connections, and publisher sequence state and named offsets persist across server
restarts when `dataDirectory` is configured. Durable stream creation uses the server's
`dataDirectory`.

The Stream protocol supports super-stream creation, deletion, partition lookup, and routing.
Creating a super stream declares a durable direct exchange and durable stream queues for its
partitions. The default partition limit is 1,000 and can be adjusted with
`stream.maxSuperStreamPartitions`.

```js
const server = createRabbitMqServer({
  dataDirectory: "./rabbitmq-data",
  stream: { port: 5552, maxSuperStreamPartitions: 1_000 },
});
```

Publisher IDs increase for each named publisher on a stream. Re-publishing an ID that the
stream has already accepted is confirmed without appending another message. Keep publishing
for a given reference to one live producer at a time.

## Declare a stream

Configure `dataDirectory` on the server to store stream entries across restarts, then
declare a durable stream queue with `x-queue-type: stream`.

```js
await channel.assertQueue("events", {
  durable: true,
  arguments: {
    "x-queue-type": "stream",
    "x-max-length-bytes": 20_000_000,
    "x-max-age": "7D",
    "x-stream-max-segment-size-bytes": 100_000_000,
  },
});
```

Streams persist every message. `x-max-length-bytes` and `x-max-age` configure retention
by stored size and age. Retention is applied at segment boundaries and keeps at least
one non-empty segment. Segment sizes range from 4,096 to 3,000,000,000 bytes, with a
default of 500,000,000 bytes. Stream declarations accept `x-stream-filter-size-bytes`
values from 16 to 255 bytes, with a default of 16 bytes.

Policies can set retention values for matching streams and reapply updated retention
settings as policy definitions change. Each stream records the segment size selected at
creation, including a value provided by a matching policy.

Durable stream entries are stored in per-queue segment files. Journal checkpoints retain
queue metadata and stream offset bounds while segment files provide message replay.
Standalone durable streams keep offset and filter metadata available in memory and load
message payloads from their segment files when a consumer receives them.

Clustered streams replicate across members. Retention controls which entries consumers
can read. Plan disk capacity for the [full Raft history](./broker.md#clustered-quorum-queues),
including entries past the retention window. The
`x-initial-cluster-size` queue argument sets the initial replica count. By default,
replicas span all configured cluster members. `queueLeaderLocator` on the server sets the
default placement for new stream leaders and defaults to `client-local`. A queue's
`x-queue-leader-locator` argument overrides that default. `client-local` selects the
declaring member. `balanced` selects the member with the fewest stream leaders for
clusters with fewer than 1,000 queues and chooses randomly at 1,000 or more queues.

Stream metadata reports endpoints for the members that host the requested streams, plus
each stream's current leader and replicas. Cluster member entries can set `streamHost`
and `streamPort` for custom TCP endpoints, plus `streamTlsHost` and `streamTlsPort` for
custom TLS endpoints. The member `host` and the common Stream listener port are used when
these fields are omitted.
Provide per-member ports when cluster nodes use different or dynamically assigned Stream
listener ports.

## Consume from an offset

Set per-consumer prefetch before consuming and use manual acknowledgements. Each
delivery includes its stable offset in the `x-stream-offset` message header.

```js
await channel.prefetch(100);
await channel.consume(
  "events",
  (message) => {
    if (message === null) return;
    console.log(message.properties.headers["x-stream-offset"]);
    console.log(message.content.toString());
    channel.ack(message);
  },
  {
    noAck: false,
    arguments: { "x-stream-offset": "first" },
  },
);
```

The `x-stream-offset` consumer argument accepts `first`, `last`, `next`, an integer
offset, an AMQP timestamp, or an age interval such as `30m`. `first` attaches to the
first retained message. `last` attaches to the newest message. `next` and an omitted
value start at the current end of the stream. Integer and timestamp positions clamp to
the retained range. Each accepted stream append forms a chunk, so timestamp positions
attach at the matching append boundary.

Acknowledgements return consumer credit and leave the stream entries available for
other consumers and later replay. `basic.recover` restarts delivery of unacknowledged
offsets for the same consumer.

## Filter stream messages

Publish a string-valued `x-stream-filter-value` header to label an entry. A consumer can
set `x-stream-filter` to one string or an array of strings to receive entries matching
any selected value. Set `x-stream-match-unfiltered` to `true` to include entries without
a filter value.

```js
channel.sendToQueue("events", Buffer.from("invoice-created"), {
  headers: { "x-stream-filter-value": "invoices" },
});

await channel.consume("events", handleMessage, {
  arguments: {
    "x-stream-offset": "first",
    "x-stream-filter": ["invoices", "orders"],
    "x-stream-match-unfiltered": true,
  },
});
```

AMQP 1.0 stream receiver links use source filters for the same options. Add a described
filter with descriptor `rabbitmq:stream-offset-spec` to choose `first`, `last`, `next`, a
numeric offset, a timestamp, or an age interval. The `rabbitmq:stream-filter` descriptor
accepts one string or a list of strings. Matching entries are selected when any listed
value matches. Set the boolean `rabbitmq:stream-match-unfiltered` filter to `true` to
include entries that omit the filter value.

Use `amqp:properties-filter` and `amqp:application-properties-filter` source filters to
match message properties and application properties. Each filter can specify up to 16
fields. String references can match exactly, by the `&p:` prefix, or by the `&s:` suffix.
Property and application-property filters can be combined on a stream receiver link.

Use the `sql-filter` name with descriptor `amqp:sql-filter` to filter with an expression
such as `properties.subject LIKE 'order.%' AND application_properties.region = 'EMEA'`.
SQL filters support `header.priority`, all standard AMQP properties, and application
properties, with comparisons, `AND`, `OR`, `NOT`, arithmetic, `IN`, `IS NULL`, `LIKE`, and
`UTC()`. SQL filters can be combined with the RabbitMQ stream-value filter. Property
filters and SQL filters use RabbitMQ's mutually exclusive selection behavior.

## Publish messages

Streams use ordinary AMQP 0-9-1 queue routing, so a stream can be the destination of the
default exchange or a binding on another exchange.

```js
channel.sendToQueue("events", Buffer.from("order-created"), {
  contentType: "text/plain",
  messageId: "event-123",
});
```
