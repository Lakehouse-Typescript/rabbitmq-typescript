# Broker core

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](usage.md)

On this page

- [Topic permissions](#topic-permissions)
- [Routing keys and headers](#routing-keys-and-headers)
- [Message storage and virtual hosts](#message-storage-and-virtual-hosts)
- [Resource alarms](#resource-alarms)
- [Stream queues](streams.md)
- [Default queue type](#default-queue-type)
- [Queue leader locator](#queue-leader-locator)
- [Quorum member placement](#quorum-member-placement)
- [Server-named queue prefixes](#server-named-queue-prefixes)
- [Delayed quorum delivery](#delayed-quorum-delivery)
- [Quorum deferred messages](#quorum-deferred-messages)
- [Quorum delayed retry](#quorum-delayed-retry)
- [Quorum dead-lettering](#quorum-dead-lettering)
- [Modulus hash exchange](#modulus-hash-exchange)
- [Consistent hash exchange](#consistent-hash-exchange)

The broker supports TCP and Unix-domain socket connections, plus optional TLS listeners,
channels, queue and exchange declarations, RabbitMQ built-in exchanges,
direct/fanout/topic/headers, x-modulus-hash and x-consistent-hash routing,
exchange-to-exchange bindings, alternate exchange chains, consumers, manual
acknowledgements, publisher confirms, and mandatory returns. Sender-selected CC and BCC
routing is supported, with BCC headers removed from delivered messages. Classic queues
can opt into priority ordering with
`x-max-priority`, with FIFO ordering retained within each priority level. Classic and
quorum consumers can use `x-priority` to select higher-priority ready consumers while
retaining round-robin delivery among equal priorities. Exclusive queues are scoped to their declaring
connection and removed when that connection closes. Exclusive consumers reserve queue
consumption until cancelled. AMQP 0-9-1 Direct Reply-To routes volatile RPC replies
through one automatic-ack consumer on the requester's publishing channel. Classic and
quorum queues support Single Active Consumer with the `x-single-active-consumer` boolean
argument. One registered consumer receives deliveries at a time, and another registered
consumer takes over when the active consumer leaves. On takeover, the broker promotes a
waiting consumer with the highest priority. Quorum queues coordinate active ownership and
priority handoffs through replicated queue state. A higher-priority consumer takes over
after the active consumer's outstanding deliveries are acknowledged. Applications receive
SAC deliveries through registered consumers. Server-named queues can be declared with an empty name and
referenced by empty-name shortcuts on their channel. Quorum queues persist every
published message, support priority levels 0–31, and return requeued deliveries ahead
of new publications. They track `x-acquired-count` and `x-delivery-count`, use a default
delivery limit of 20, and support `x-delivery-limit: -1` for unlimited delivery failures.
`basic.reject` and channel loss count as failed attempts, while `basic.nack` and
`basic.recover` return messages without increasing the failure count. See the
[RabbitMQ quorum queue documentation](https://www.rabbitmq.com/docs/quorum-queues) for
the delivery-limit behavior. Clustered quorum queues replicate message and consumer
state across selected members. Their initial group size is controlled by
`x-quorum-initial-group-size`, which defaults to the smaller of three and the configured
cluster member count. Queue consumer counts and `ifUnused` deletion checks reflect
registrations across the cluster. Queue deletion is replicated, and declaring the same
name again creates a fresh queue generation. Outstanding deliveries are tracked by their
broker node and returned for redelivery after that node restarts, including deliveries
that remained in flight after consumer cancellation. Consumer prefetch follows RabbitMQ
4.4 behavior.
`prefetch-count` applies per consumer by default. `prefetch-size` is accepted for client
compatibility, with delivery flow controlled by message count. `basic.get` fetches are
independent of prefetch settings. Setting
`allowGlobalQos: true` enables channel-wide prefetch limits for classic queues, while
quorum queues use per-consumer prefetch capped at 2,000. When both scopes are
configured, deliveries respect both limits. Setting `allowTransientNonExclusiveQueues: true`
enables transient non-exclusive classic queues. Durable classic queues, transient
exclusive queues, and quorum queues are available with the default settings.
Setting `allowDeprecatedQueueMasterLocator: true` permits the legacy
`x-queue-master-locator` argument on classic queues. New declarations can use
`x-queue-leader-locator`. Auto-delete exchanges are
removed when their last outgoing binding disappears. Queue and exchange deletion, along
with queue unbinding, are idempotent when a resource or binding is already absent.
Clients advertising `consumer_cancel_notify` receive `basic.cancel` when a queue
deletion removes their consumer, after any delivery already in flight completes.
When a queue name is reused, the broker isolates the replacement queue and its
dead-letter exchange from late acknowledgements, rejections and redeliveries for
the original queue.
If the channel closes while the broker prepares a delivery, the broker returns the
claimed message to its original queue if that queue still exists.

Channel flow follows RabbitMQ 4.4.2 method responses, acknowledging `active=true` and returning
`NOT_IMPLEMENTED` for `active=false`. Channel transactions batch message publishes and
acknowledgements or rejections until commit,
and rollback clears the staged work. `tx.commit-ok` is sent once the messages are stored,
and the commit returns `PRECONDITION_FAILED` when a full queue rejects one of them. Each
transaction can contain up to 10,000 uncommitted publishes. Published `user-id` properties are validated against the
authenticated username. When `permissions` is provided, entries are keyed by username
and virtual host, with RabbitMQ-style `configure`, `write`, and `read`
regular-expression patterns. Omitting the option preserves the existing access behavior
for configured users and vhosts. Optional `topicPermissions` add routing-key patterns
per user, virtual host, and topic exchange. They apply to published routing keys,
sender-selected CC and BCC routes, and queue or exchange binding keys. Patterns support
`{username}` and `{vhost}` expansion. A topic exchange without a topic-permission entry
follows its regular resource permissions. New queues that dead-letter to an exchange
with topic permissions use an explicit dead-letter routing key, which is checked against
the declaring user's write pattern.

Quorum queues enforce delivery acknowledgement timeouts. The `consumerTimeoutMs` server
option sets the default in milliseconds and defaults to 1,800,000. A queue can set
`x-consumer-timeout` when it is declared, and a consumer can set the same argument when
it is registered. Consumer settings take precedence over queue settings. Timed-out
deliveries are returned for redelivery, and clients advertising `consumer_cancel_notify`
receive a cancellation notification for a timed-out consumer. Manually acknowledged
`basic.get` deliveries use the queue and server timeout settings as well. A timed-out
`basic.get` returns its delivery and closes the channel with `PRECONDITION_FAILED`.

The timeout continues while an acknowledgement or rejection is staged. If a consumer
times out and its channel stays open, the client can roll back the transaction.
Trying to commit a timed-out delivery closes the channel with `PRECONDITION_FAILED`
before the broker publishes any staged messages. Once commit starts with valid
deliveries, the broker protects those deliveries from timeout until storage finishes.

## Resource alarms

The server monitors process resident memory and available disk space. The memory
watermark defaults to 60% of the runtime's constrained memory limit, or 60% of host
memory when the runtime omits that limit. Set `memoryHighWatermarkBytes` to provide
an absolute byte threshold. When `dataDirectory` is configured, the disk free-space
threshold defaults to 50,000,000 bytes. Set `diskFreeLimitBytes` to choose another
threshold. When a configured threshold is crossed, publishing connections receive
`connection.blocked` and pause publishing until the resource recovers. Clients receive
`connection.unblocked` when they advertise support for blocked-connection notifications.
The `resourceAlarmCheckIntervalMs` option sets the sampling interval and defaults to
10,000 milliseconds.

## Delayed quorum delivery

Publish a message to a quorum queue with the `x-opt-delivery-time` header set to an
AMQP `long` containing a Unix timestamp in milliseconds. A future timestamp keeps the
message persisted and counted toward queue limits while it waits, then makes it
available to consumers at the scheduled time. Routing and publisher confirmation happen
when the message is published. The header remains available on the delivered message.

## Server-named queue prefixes

Pass a non-empty long-string `x-name-prefix` argument when declaring a queue with an
empty name to choose the start of its generated name. RabbitMQ appends a hyphen and a
unique identifier. Prefixes support up to 64 UTF-8 bytes. An omitted or empty prefix
uses `amq.gen`.

## Default queue type

Queue declarations use `classic` by default. Set `defaultQueueType` to `classic`, `quorum`,
or `stream` to choose a server-wide default. Set an entry in
`virtualHostDefaultQueueTypes` to choose a different default for a configured virtual
host. An explicit `x-queue-type` queue argument takes precedence. Queue declarations
that omit the type use the configured default when their durability and lifecycle
settings are compatible with it, and keep their effective type across broker restarts.

## Queue leader locator

Set `queueLeaderLocator` to `client-local` or `balanced` to choose the default locator
for new clustered quorum queues and streams. The default is `client-local`. A queue's
`x-queue-leader-locator` argument selects the locator for that declaration. Matching
`queue-leader-locator` policy definitions provide a default for new queue declarations.

## Quorum member placement

Give each `cluster.members` entry a `tags` object to describe node groups such as
availability zones. Set `quorumMemberPlacementTag` to the tag key used for new quorum
queues. The `x-member-placement-tag` queue argument selects a key for one queue. Members
are distributed across tag groups, and nodes without the selected key form their own
group. A matching `member-placement-tag` policy selects the key for queues in its scope,
with operator policy precedence over user policy. Standard member placement is the
fallback when the selected key is absent across the cluster.

## Quorum delayed retry

Quorum queues support linear delayed retry through queue arguments. Set
`x-delayed-retry-type` to `all`, `failed`, or `returned` and provide a positive
`x-delayed-retry-min` in milliseconds. Queue-level settings follow RabbitMQ 4.4.2
runtime behavior. A recognized retry type with a positive integer minimum enables
delayed retry. An omitted, non-positive, or non-integer maximum defaults to the
minimum, while a positive maximum is used as the delay cap. The retry delay follows
`min(x-delayed-retry-min * delivery-count, x-delayed-retry-max)`. The default retry
type is `disabled`.

`failed` delays returns that increase `x-delivery-count`, including rejected deliveries
and channel recovery. `returned` delays returns that leave the count unchanged, such as
negative acknowledgements and explicit recovery. `all` delays both return types. Delayed
messages remain replicated and durable, count toward queue length and message counts,
expire according to their message TTL, and become available for redelivery at their
scheduled time.

## Quorum deferred messages

AMQP 1.0 consumers on quorum queues can defer a delivery with a `modified` outcome that
sets `x-opt-deferral-token` and a future `x-opt-delivery-time` message annotation. Tokens
are application-selected strings up to 256 UTF-8 bytes. The delivery time is Unix epoch
milliseconds and gives each deferred message a scheduled return to the available backlog.

An attached consumer can request up to 256 tokens in the
`rabbitmq:deferral-tokens` property of a `flow` performative. Matching messages are
delivered ahead of the available backlog, subject to link credit. Messages under one
token are delivered oldest first. Deferred messages are replicated and count toward
queue limits and message counts. After connection recovery, consumers can repeat their
outstanding token claims.

## Modulus hash exchange

The `x-modulus-hash` exchange selects one bound queue or exchange for each message.
It hashes the ordered routing-key list with RabbitMQ's Erlang `phash2` function in the
`2^27` range, then indexes the sorted destination list. Exchange destinations sort
before queues, and names follow binary ordering. Candidate selection is independent of binding key text. Each distinct binding adds a candidate slot, so repeated bindings to
one destination provide weighted routing. With an empty binding list, the
alternate exchange handles the message.

## Consistent hash exchange

The `x-consistent-hash` exchange selects one bound queue or exchange through a weighted
bucket ring. By default, it hashes the first message routing key with Erlang-compatible
`phash2` and jump consistent hashing. The same hash input selects the same bucket while
the ring topology stays unchanged.

Bind a destination with a positive integer string from `1` through `10000` as its binding
key. That value sets the destination's bucket weight. The first binding for a destination
adds its weight to the ring, and later bindings for that destination leave its existing
weight in place. Unbinding a destination removes its buckets. A later binding can add the
destination again with a new weight.

Set the exchange argument `hash-header` to hash a message field-table value. Set
`hash-property` to `correlation_id`, `message_id`, or `timestamp` to hash that basic
property. These options select one hash source for the exchange. With an empty binding list,
the configured alternate exchange handles the message. Durable bindings rebuild
the ring when the broker starts.

## Routing keys and headers

Each exchange considers the publication key together with all `CC` and `BCC`
keys. For example, an exchange bound on `sale` can forward a message to a second
exchange that matches `CC: ["audit"]`. Each queue receives one copy. The
alternate exchange receives the message when all keys miss the local bindings.
For topic exchanges, an empty key has zero words, so `#` matches it and `*`
requires a word.

Use `{ "x-match": "all", site: "uk", event: null }` as the binding arguments
on a headers exchange to select messages with `site` equal to `uk` and an
`event` header of any value. Choose `any` to match one or more conditions.
The `all-with-x` and `any-with-x` modes include fields whose names begin with
`x-`. You can supply the same binding arguments in any order when unbinding.

## Topic permissions

Pass topic permissions when creating the broker.

```ts
const server = createRabbitMqServer({
  topicPermissions: {
    app: {
      "/": {
        "amq.topic": {
          write: "^{username}\\..+$",
          read: "^{username}\\..+$",
        },
      },
    },
  },
});
```

## Message storage and virtual hosts

Message TTL can be set per queue or per message, and unused queues can expire with
`x-expires`. Expired and rejected messages can be routed to dead-letter exchanges with
RabbitMQ-compatible `x-death` metadata. Queue message-count and body-byte limits support
head dropping, rejected publisher confirms, and dead-lettering on overflow. Durable
exchanges, queues, queue bindings, exchange bindings, and delivery-mode 2 messages can
be stored in a local write-ahead journal. Messages that were delivered without an
acknowledgement are recovered for redelivery. The `maxMessageSize` option sets the largest
accepted message payload. It defaults to 16 MiB, accepts configured values up to 512 MiB,
and closes the channel with `PRECONDITION_FAILED` when a publish exceeds the limit.
To keep a recent window alongside a full feed, bind two durable classic queues to one
fanout exchange. Give the recent queue `x-max-length: 512` and the default
`drop-head` policy. Its next delivery starts at the oldest of the last 512 ready
messages. The other queue retains the complete backlog. For a byte limit, use
`x-max-length-bytes` to count just the message bodies. Publisher confirms cover the
routed publication, and each queue tracks its own consumer acknowledgements.

Configured virtual hosts have separate exchanges, queues, bindings, messages, and journals.
`server.broker` refers to `/`, and `server.getBroker(virtualHost)` returns the state for
another configured virtual host.

```ts
import { createRabbitMqServer } from "rabbitmq-typescript";

const server = createRabbitMqServer({
  host: "127.0.0.1",
  port: 5672,
  dataDirectory: "./rabbitmq-data",
});

await server.listen();
```

Set `unixSocketPath` to accept AMQP connections over a Unix-domain socket alongside the
TCP listener and optional TLS listener. `unixSocketAddress()` returns the active socket
path. The server removes the socket file it created when it closes.

Server startup and shutdown coordinate with journal initialization. Calling `close()`
during startup cancels the pending listener and waits for journal cleanup. Create a new
server instance for a new runtime lifecycle.

## Quorum dead-lettering

Quorum queues support `x-dead-letter-strategy: at-least-once` when they also set
`x-dead-letter-exchange` and `x-overflow: reject-publish`. The default strategy is
`at-most-once`. With at-least-once enabled, dead-lettered messages stay in the source
queue until every routed target queue accepts the transfer. Pending messages remain
included in the source queue's configured `x-max-length` and `x-max-length-bytes` limits,
and the broker retries transfers when a target is offline or declines a message.

Use idempotent dead-letter consumers for at-least-once delivery. A retry can deliver a
message twice if the target accepts it before the source records the confirmation. See
the [RabbitMQ quorum queue documentation](https://www.rabbitmq.com/docs/quorum-queues)
for the strategy's guarantees and configuration.

## Durability

The data directory is locked while the broker is open and the journal is compacted into
a checkpoint when the broker closes. Keep `rabbitmq-typescript.journal.progress` with
the journal in backups. After each group of writes the broker syncs a receipt for the
durable prefix before confirming messages. Startup requires a complete prefix that
matches the receipt. Older journals acquire a receipt on first open. Restore the full
directory from one consistent backup if verification fails. Use an external record
to detect a rollback of both files together.

The broker sends a publisher confirm for a persistent message after the message is synced to
disk. Messages that arrive during a sync share the next one, so publishers that keep several
messages unconfirmed get a much higher throughput than those that wait for each confirm.
Consumers can receive a message before its sync has finished. Closing a channel or connection
also waits for the disk, so everything a client did before a clean close survives a crash.

When the disk refuses a write, the broker rejects the affected messages and writes its whole
state to a new journal file as soon as the disk accepts it.

## Clustered quorum queues

Each server in a cluster uses its own durable data directory and a unique `nodeId`. The
`members` list, shared `secret`, and peer TLS configuration are the same on every node.
The peer TLS certificate and CA authenticate Raft traffic between members.

```ts
import { readFileSync } from "node:fs";
import { createRabbitMqServer } from "rabbitmq-typescript";

const members = [
  { id: "node-a", host: "127.0.0.1", port: 5679 },
  { id: "node-b", host: "127.0.0.1", port: 5680 },
  { id: "node-c", host: "127.0.0.1", port: 5681 },
];

const server = createRabbitMqServer({
  dataDirectory: "./rabbitmq-data/node-a",
  cluster: {
    nodeId: "node-a",
    members,
    secret: process.env.RAFT_SECRET!,
    tls: {
      key: readFileSync("./certs/node-a-key.pem"),
      cert: readFileSync("./certs/node-a-cert.pem"),
      ca: readFileSync("./certs/cluster-ca.pem"),
    },
  },
});

await server.listen();
```

The peer protocol requires matching broker versions on every member. A starting node waits for a majority of the members before `listen()` resolves, so
the nodes can start in any order. `cluster.startTimeoutMs` limits the wait, which is five
minutes by default.

A message in a clustered queue is confirmed when a majority of the queue's members has synced
it to disk. During failover, the other nodes forward unconfirmed messages to the next
leader, which stores each one once. The queue's members apply
`x-max-length` and `x-max-length-bytes` themselves, so the limits also hold when several nodes
publish at the same time.

The Raft log retains the full history of a clustered queue or stream, including
acknowledged messages. Budget disk space and startup time for all messages ever
published to the queue. Deleting the queue removes its log.

Use the same member addresses on each server and give each node its own data directory
and certificate. Set `x-quorum-initial-group-size` on a queue to choose how many
configured members hold its Raft group. Configure `queueLeaderLocator` on each server
to choose the default placement for new clustered queues. Set it to `client-local` to
place a new queue leader on the declaring node when it is a group member. Set it to
`balanced` to choose a least-led group member while the cluster has fewer than 1,000
queues. Quorum queues balance across quorum leaders, and streams balance across stream
leaders. At 1,000 or more queues, the locator selects a member at random. The
`x-queue-leader-locator` queue argument overrides the server default. The legacy
argument values `random`, `least-leaders`, and `min-masters` are accepted as aliases for
`balanced`.
