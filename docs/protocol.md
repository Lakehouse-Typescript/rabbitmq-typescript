# AMQP protocols

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](usage.md)

## AMQP 0-9-1

The first protocol module provides:

- Protocol header encoding and validation
- Method, content-header, content-body, and heartbeat frame encoding
- Incremental decoding across fragmented and combined TCP input
- Frame size, channel, heartbeat, and frame-end validation
- Spec-derived method definitions with typed method field encoding and decoding
- RabbitMQ's legacy `access.request` and `basic.credit` wire compatibility methods
- Binary-safe AMQP field tables, arrays, and scalar values
- Basic message property headers and frame-sized content chunking

The machine-readable AMQP specification is included in the spec directory.

Connection tuning follows RabbitMQ 4.4.2. The server's `frameMax` defaults to 131,072
bytes and accepts `0` for an unlimited post-tune maximum. Clients negotiate a minimum frame
size of 8,192 bytes. `initialFrameMax` controls inbound frames before tuning and defaults
to 8,192 bytes.

After negotiation, fatal frame errors receive a `connection.close` frame with reply code
501 (`FRAME_ERROR`). The server allows three seconds for that frame to leave the socket
before closing the connection.

### Exact identifiers and binary headers

Use a signed 64-bit `long` for a database ID and `binary` for bytes such as a
BSON document. The codec copies the visible part of a typed array into the
encoded table. Decoded binary values own their bytes, so the caller can reuse
the input buffer.

```js
import { decodeFieldTable, encodeFieldTable } from "rabbitmq-typescript/protocol/amqp091";

const wire = encodeFieldTable([
  ["id", { type: "long", value: 9007199254740993n }],
  ["doc", { type: "binary", value: Uint8Array.of(5, 0, 0, 0, 0) }],
  ["price", { type: "decimal", scale: 2, value: 1250 }],
]);
const { entries } = decodeFieldTable(wire);
console.log(entries[0][1].value); // 9007199254740993n
```

Use whole numbers for integer fields, decimal coefficients and decimal scales.
The price in this example represents 12.50.

## AMQP 1.0 wire primitives and broker links

The `rabbitmq-typescript/protocol/amqp10` package subpath exports AMQP 1.0 protocol
headers, AMQP and SASL frame codecs, an incremental frame decoder, and encoders and
decoders for primitive values, described values, lists, maps, scalar arrays, and message
sections. The performative codec maps standard SASL, connection, session, and link
descriptors while preserving their encoded field lists and any trailing transfer payload.
The same exports are available from the package root.

These wire primitives follow the [OASIS AMQP 1.0 types](../spec/README.md) and transport
specifications. They provide the protocol foundation for AMQP 1.0 broker connections.

AMQP 1.0 connection establishment shares the broker's TCP and TLS listeners with AMQP
0-9-1. It covers SASL PLAIN, ANONYMOUS when enabled, configured TLS EXTERNAL login, and
connection `open` and `close` exchanges. Connection open maps the shared `heartbeat`
setting to AMQP 1.0 idle timeout behavior and uses empty frames for keepalive traffic.
Session `begin` and `end` exchanges use the existing `channelMax` setting.

### Sole connection enforcement

AMQP 1.0 clients can request the `sole-connection-for-container` capability in the
connection `open` performative. The broker returns the capability and advertises weak
duplicate detection. Enforcement is scoped by virtual host and container ID, and a
replacement connection must authenticate as the same user as the current owner.

The default `refuse-connection` policy rejects a live duplicate with an
`amqp:invalid-field` error for `container-id`. Clients can request
`close-existing` with the `sole-connection-enforcement-policy` property. That policy
closes the current connection with `amqp:resource-locked` and admits its replacement.
Clustered brokers replicate connection ownership and check the owning node when
evaluating a live connection. If the owning node times out, weak detection allows
the new connection to claim the container ID.

AMQP 1.0 sender and receiver links support RabbitMQ address v2 queue and exchange
addresses. Queue links use the broker's existing publish, consume, permission, and
settlement paths. Transfers support session windows, link credit, drain and echo flow
behavior, delivery outcomes, and frame-sized fragmentation. AMQP 1.0 message sections map
to AMQP 0-9-1 basic properties for cross-protocol delivery. Messages retain their original
AMQP 1.0 wire bytes in broker storage, and deliveries include RabbitMQ exchange and
routing-key annotations while keeping the original bare message sections intact. Quorum
consumers can update message annotations with the modified outcome and return or
dead-letter the delivery according to its settlement fields.

### AMQP 1.0 management

The broker advertises the `LINK_PAIR_V1_0` connection capability and serves management
requests at `/management` over paired AMQP 1.0 links. The request sender targets
`/management`, the response receiver sources `/management`, and both links share a name
and include the `paired: true` attach property. Request messages use `properties.to` for
the management path, `properties.subject` for the HTTP method, and `properties.reply-to`
with the value `$me`. An optional `message-id` is returned as the response
`correlation-id`.

Responses carry the HTTP status in `properties.subject`, the `http:response` application
property with value `1.1`, and an AMQP value body. Management requests can read, declare,
purge, and delete queues, declare and delete exchanges, create and remove bindings, and
read a binding by source, destination, and binding key. Resource and topic permissions
apply to each operation.

Set `allowDeprecatedAmqp10AddressV1: true` to support RabbitMQ address v1 while migrating
clients. The option defaults to `false`, matching RabbitMQ 4.4.2. V1 sender addresses
include `/exchange/:exchange/:routing-key`, `/exchange/:exchange`, `/topic/:routing-key`,
`/amq/queue/:queue`, `/queue/:queue`, and `/queue`. V1 receiver addresses include
`/exchange/:exchange/:binding-key`, `/topic/:binding-key`, `/amq/queue/:queue`, and
`/queue/:queue`. Queue declarations use the AMQP terminus durability setting and the
classic queue type. Exchange and topic receiver addresses create a generated queue with
the requested binding.

AMQP 1.0 quorum receiver links advertise the `rabbitmq:deferral-tokens` source
capability. Consumers can defer a modified delivery under an application token and
request matching messages through the `rabbitmq:deferral-tokens` property on a link
`flow` performative. Matching deferred deliveries arrive ahead of the ordinary queue
backlog when link credit is available.

Dynamic source and target termini support the `temporary-queue` capability. The broker
creates an exclusive classic queue, returns its `/queues/{name}` address, and removes the
queue when its creating link detaches. Links using that address detach with
`amqp:resource-deleted` when the queue is removed. Dynamic source termini also support
RabbitMQ's `rabbitmq:volatile-queue` capability with settled sender deliveries.

AMQP 1.0 stream receiver links accept RabbitMQ source filters for stream offsets and
filter values. The `rabbitmq:stream-offset-spec` descriptor selects `first`, `last`,
`next`, a numeric offset, a timestamp, or an age interval. The `rabbitmq:stream-filter`
descriptor accepts a string or a list of strings, and
`rabbitmq:stream-match-unfiltered` controls delivery of entries without a filter value.
The `amqp:properties-filter` and `amqp:application-properties-filter` descriptors match
message properties and application properties. String references support exact, `&p:`
prefix, and `&s:` suffix matching, with up to 16 fields in each filter.

Stream receiver links can also use the `sql-filter` name with the `amqp:sql-filter`
descriptor. SQL filters support message header priority, message properties, and
application properties with comparisons, `AND`, `OR`, `NOT`, arithmetic, `IN`, `IS NULL`,
`LIKE`, and `UTC()`. A receiver can combine an SQL filter with the RabbitMQ stream-value
filter. Property filters and SQL filters follow RabbitMQ's mutually exclusive selection
and accepted-filter response behavior.
