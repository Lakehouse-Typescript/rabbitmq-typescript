# Management HTTP API

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](usage.md)

The Management HTTP API provides authenticated broker inspection, topology reads, and
readiness checks. Enable an HTTP listener with the `management` server option. The
listener defaults to port `15672` and uses the configured server host.

```js
import { createRabbitMqServer } from "rabbitmq-typescript";

const server = createRabbitMqServer({
  host: "127.0.0.1",
  port: 5672,
  management: { port: 15672 },
});

await server.listen();
const managementAddress = server.managementAddress();
```

Set `management.port` to `false` to use HTTPS only. The HTTPS listener defaults to port
`15671`. It accepts its own Node.js TLS options, or reuses `tls.options` from the main
server configuration. `managementTlsAddress()` returns its bound address.

```js
const server = createRabbitMqServer({
  management: {
    port: false,
    tls: {
      options: {
        key: readFileSync("./server-key.pem"),
        cert: readFileSync("./server-cert.pem"),
      },
    },
  },
});
```

The API uses HTTP Basic authentication with the configured users or
`authenticationProvider`. A user with the `management`, `policymaker`, `monitoring`, or
`administrator` tag can access management reads. The default `guest` user has the
`administrator` tag and retains RabbitMQ's loopback-only login behavior. Configure tags
for static users with `userTags`.

```js
const server = createRabbitMqServer({
  users: { dashboard: "dashboard-secret" },
  userTags: { dashboard: ["monitoring"] },
  management: { port: 15672 },
});
```

The current API surface includes:

- `GET /api/whoami` for the authenticated username and tags
- `GET /api/version` for the RabbitMQ-compatible version string
- `GET /api/overview` for broker and topology counts
- `GET` and `PUT /api/cluster-name` for the cluster's display name
- `GET /api/nodes` and `GET /api/nodes/{node}` for node identity and status
- `GET /api/nodes/{node}/memory` and `/relative` for process memory readings
- `GET /api/definitions` and `GET /api/all-configuration` for cluster definitions
- `GET /api/vhosts` for accessible virtual hosts and their metadata
- `GET /api/vhosts/{vhost}` for virtual-host status and topology message counts
- `PUT` and `DELETE /api/vhosts/{vhost}` for virtual-host lifecycle management
- Runtime parameter reads, writes, and removals under `/api/parameters` and `/api/global-parameters`
- `GET /api/vhost-limits` and `GET /api/vhost-limits/{vhost}` for configured virtual-host limits
- `PUT` and `DELETE /api/vhost-limits/{vhost}/{name}` for virtual-host limit changes
- `GET /api/connections`, connection details, connections by username, and connection channel lists
- `DELETE /api/connections/{name}` and `DELETE /api/connections/username/{username}` to close connections
- `GET /api/channels` and channel details
- `GET /api/vhosts/{vhost}/connections` and `GET /api/vhosts/{vhost}/channels`
- `GET /api/queues` summaries, `GET /api/queues/detailed`, `GET /api/queues/{vhost}`, and queue details with consumer details
- `GET /api/queues/quorum/{vhost}/{name}/status` for per-replica quorum Raft status
- `POST /api/queues/quorum/replicas/on/{node}/grow` and `DELETE /api/queues/quorum/replicas/on/{node}/shrink` for replica placement
- `GET /api/consumers` and `GET /api/consumers/{vhost}` for active AMQP consumers
- `GET /api/stream/connections`, connection details, and connection publisher and consumer lists
- `DELETE /api/stream/connections/{vhost}/{name}` to close a Stream connection
- `GET /api/stream/publishers`, publisher lists by virtual host, and publisher lists by stream
- `GET /api/stream/consumers` and `GET /api/stream/consumers/{vhost}` for active Stream consumers
- `PUT` and `DELETE /api/queues/{vhost}/{name}` for queue declarations and removal
- `DELETE /api/queues/{vhost}/{name}/contents` for ready-message purge
- `GET /api/exchanges` and `GET /api/exchanges/{vhost}`
- `PUT` and `DELETE /api/exchanges/{vhost}/{name}` for exchange declarations and removal
- `PUT /api/exchanges/{vhost}/{name}/publish` for message publishing
- `POST /api/queues/{vhost}/{name}/get` for message retrieval and settlement
- `GET /api/bindings` and `GET /api/bindings/{vhost}`
- Queue and exchange binding reads, declarations, and removals under `/api/bindings/{vhost}`
- Health checks under `/api/health/checks`, including readiness and listener checks
- `GET /api/health/checks/alarms` for cluster-wide resource alarms
- `GET /api/health/checks/local-alarms` for resource alarms on the serving node
- `GET /api/health/checks/port-listener/{port}` for active listener ports
- `GET /api/health/checks/protocol-listener/{protocols}` for active listener protocols
- `GET /api/health/checks/node-is-quorum-critical` for quorum safety during node shutdowns
- `GET /api/health/checks/reached-target-cluster-size` for configured cluster readiness
- `GET /api/health/checks/below-node-connection-limit` for AMQP connection capacity
- `/api/health/checks/metadata-store/initialized` and `/with-data` for metadata readiness
- `GET /api/health/checks/virtual-hosts` for visible virtual-host availability
- `GET /api/health/checks/certificate-expiration/{within}/{unit}` for TLS expiry windows

## Cluster name

`GET /api/cluster-name` returns the cluster's display name. `PUT /api/cluster-name`
accepts `{"name":"orders production"}` and updates the shared `cluster_name` global
runtime parameter. Until a name is configured, the current node name is used. The
Management API overview and definitions export use the same cluster name.

## Nodes

`GET /api/nodes` lists the configured broker nodes. `GET /api/nodes/{node}` returns
one node's name, type, running state, and drain state. Cluster node status is read
from each member over the authenticated cluster connection. Add `memory=true` or
`binary=true` to a node detail request to include process memory or external binary
memory. The memory endpoint reports RSS, heap, external, and array-buffer readings,
and its `relative` form returns percentages of RSS.

## Quorum queue status

`GET /api/queues/quorum/{vhost}/{name}/status` returns one status row for each quorum
queue member. Each row includes the node name, Raft state, membership, log and commit
indices, term, and machine version. Replica readings are collected over the authenticated
cluster connection. The endpoint also supports `OPTIONS`.

## Quorum replica operations

An administrator-tagged user can add quorum replicas to a running cluster node with
`POST /api/queues/quorum/replicas/on/{node}/grow`. The JSON body accepts regular
expression strings for `vhost_pattern` and `queue_pattern`, plus a `strategy` value of
`all` or `even`. The `even` strategy selects matching queues with an even current replica
count. The optional `membership` value is `promotable` by default and promotes a caught-up
learner to a voter. Set it to `voter` to add a voter directly.

```json
{
  "vhost_pattern": "^/$",
  "queue_pattern": "^orders-.*$",
  "strategy": "all"
}
```

`DELETE /api/queues/quorum/replicas/on/{node}/shrink` schedules removal of that node's
replicas from quorum queues and returns HTTP 202 while the membership updates complete.

## Quorum-critical health check

`GET /api/health/checks/node-is-quorum-critical` reports whether any visible quorum
queue has at most a majority of online replicas. It returns `status: "ok"` when each
queue has room for a node shutdown, and reports affected queues with HTTP 503 when an
additional shutdown would remove quorum. A single-node cluster returns `status: "ok"`
with a `single node cluster` reason.

## Cluster-size health check

`GET /api/health/checks/reached-target-cluster-size` returns `status: "ok"` after
every configured cluster member is online. While the cluster is forming, the endpoint
returns HTTP 503 with the online and target node counts.

## Node connection-limit health check

Set the server's `connectionMax` option to cap concurrent AMQP connections across its
AMQP listeners. When the cap is reached, new AMQP sockets are closed until an existing
connection ends. `GET /api/health/checks/below-node-connection-limit` returns `status:
"ok"` while capacity remains and HTTP 503 with a reason when the configured limit is
reached. The check is available without authentication. The unauthenticated
`GET /api/health/checks/ready-to-serve-clients` also checks that the node is in service,
has an AMQP listener, and has a connection slot available.

## Listener health checks

`GET /api/health/checks/port-listener/{port}` checks whether the requested port has an
active listener. `GET /api/health/checks/protocol-listener/{protocols}` checks a
comma-separated list of protocols and returns the active protocol names. The protocol
check accepts RabbitMQ aliases such as `amqps`, `amqp1.0`, and `management`. Both checks
use authenticated GET requests and support unauthenticated OPTIONS requests.

## Alarm health checks

`GET /api/health/checks/alarms` reports resource alarms from each reachable cluster
node. `GET /api/health/checks/local-alarms` reports alarms from the serving node.
Both endpoints use authenticated GET requests, support unauthenticated OPTIONS requests,
and include resource and node details in their HTTP 503 responses when alarms are active.

## Metadata-store health checks

`GET /api/health/checks/metadata-store/initialized` confirms that startup completed.
`GET /api/health/checks/metadata-store/initialized/with-data` also confirms that at
least one virtual host is present. Both endpoints use authenticated GET requests and
support unauthenticated OPTIONS requests.

## Virtual-host health check

`GET /api/health/checks/virtual-hosts` reports the availability of virtual hosts visible
to the authenticated user. It returns HTTP 503 with the affected virtual-host names when
a visible virtual host needs an active broker.

## Certificate-expiration health check

`GET /api/health/checks/certificate-expiration/{within}/{unit}` checks active TLS
listeners for certificates or CA certificates expiring within the requested window.
Units are `days`, `weeks`, `months`, and `years`. The endpoint uses authenticated GET
requests and supports unauthenticated OPTIONS requests.

## Quorum leader health checks

The health-check API can report quorum queues without an elected leader for every
visible virtual host or for one virtual host:

- `/api/health/checks/quorum-queues-without-elected-leaders/all-vhosts/`
- `/api/health/checks/quorum-queues-without-elected-leaders/vhost/{vhost}/`

Add `/pattern/{regular-expression}` to either route to match queue names. A successful
check returns `status: "ok"`. A check that finds leaderless queues returns HTTP 503,
`status: "failed"`, and the matching queue identifiers. These endpoints accept
authenticated GET requests and support unauthenticated OPTIONS requests.

## Virtual hosts

Administrators can create and update virtual hosts with `PUT /api/vhosts/{vhost}`. The
request accepts `description`, comma-separated `tags`, `default_queue_type`,
`protected_from_deletion`, and `tracing`. The default queue type applies to queues declared
after the update. Enabling `tracing` activates the node-local firehose for that virtual host.
Firehose copies are published through the `amq.rabbitmq.trace` topic exchange, and tracing
starts disabled after restart. Administrators can unprotect a virtual host through the same
endpoint before deleting it. Deletion closes active connections and removes the virtual
host's topology, permissions, policies, and persisted message state. A recreated virtual
host starts with empty topology. Virtual-host definitions are persisted with `dataDirectory`
and replicated across clustered nodes.

## Policies

Users tagged `policymaker` and `administrator` can manage policies with
`/api/policies` and operator policies with `/api/operator-policies`. Both resources support
listing all definitions, listing definitions for a virtual host, reading one definition,
creating or updating a definition with `PUT`, and removing one with `DELETE`. Virtual-host
path segments use URI encoding, so the default virtual host is `%2F`.

A `PUT` body provides `pattern`, `definition`, `priority`, and `apply-to`. The `apply-to`
value can be `all`, `exchanges`, `queues`, `classic_queues`, `quorum_queues`, or `streams`.
Queue declarations evaluate the highest-priority matching policy for their virtual host,
queue name, and queue type. Exchange declarations resolve matching `alternate-exchange`
definitions. The broker resolves `queue-leader-locator` and `member-placement-tag`
definitions using RabbitMQ policy precedence. Operator policies support RabbitMQ's queue
guardrail keys, including member placement, target group size, length and TTL limits,
delivery limits, and overflow behavior.

Policy definitions are stored with `dataDirectory` and replicated across clustered nodes.
Policy values are resolved when queues and exchanges are declared. Updates are also applied
to matching existing entities, including their active queue limits, dead-letter behavior,
queue expiry, message TTL, stream retention, and exchange alternate-exchange routing. Queue
declarations keep their original arguments alongside effective policy values, so removing or
changing a policy recomputes the entity's settings from its declaration and the remaining
matching policies.

## Runtime parameters and virtual-host limits

Users tagged `policymaker` or `administrator` can list and manage runtime parameters with
`/api/parameters/{component}/{vhost}/{name}`. Parameter values are stored as JSON and appear
in cluster definitions exports. Global parameters use `/api/global-parameters/{name}`.
Parameter and global-parameter changes persist with `dataDirectory` and replicate across
clustered nodes.

Administrators can configure the `max-connections` and `max-queues` limits for each virtual
host. Set a limit with `PUT /api/vhost-limits/{vhost}/{name}` and a body such as
`{"value": 100}`. A negative integer means unlimited, and `0` prevents new connections or
queue declarations for that limit. Use `DELETE /api/vhost-limits/{vhost}/{name}` to clear one
limit. Active connections are coordinated across clustered nodes, and queue limits apply to
new declarations through AMQP 0-9-1, AMQP 1.0, Stream, MQTT, and the Management HTTP API.

Definitions exports include per-vhost limits, runtime parameters, and global parameters.
Definitions imports restore these values alongside the corresponding virtual-host topology.

## Users and permissions

Administrators can manage internal users and their virtual-host permissions through the
Management HTTP API. User routes include `GET /api/users`, `GET`, `PUT`, and `DELETE`
`/api/users/{username}`, and `GET /api/users/{username}/permissions` or
`/api/users/{username}/topic-permissions`. A user update accepts `password` or
`password_hash`, `hashing_algorithm`, `tags`, and `limits`. The user response includes
`hashing_algorithm`, `has_password`, `limits`, and `tags`.

`POST /api/auth/hash_password` accepts `{"password":"secret"}` and returns a salted
hash in the `ok` field. The hash can be supplied as `password_hash` when creating a user.

User limits support integer `max-connections` and `max-channels` values. A negative value
sets that limit to unlimited. Administrators can list configured limits with
`GET /api/user-limits`, read one user's limits with `GET /api/user-limits/{username}`, and
set a limit with `PUT /api/user-limits/{username}/{name}` using `{"value": 10}`. Use
`DELETE /api/user-limits/{username}/{name}` to clear one limit or use `all` as the name to
clear every limit for the user. A user can read their own limits, and monitoring users can
read limits for other users.

Connection limits count AMQP 0-9-1, AMQP 1.0, Stream, and MQTT connections. Channel limits
count AMQP 0-9-1 channels and AMQP 1.0 sessions for the user. Clustered nodes coordinate
active connection and channel counts through the cluster Raft group. Limit updates include the
user's already-open connections and channels before new sessions are admitted.

Resource permissions are listed with `GET /api/permissions` and managed with `GET`,
`PUT`, or `DELETE /api/permissions/{vhost}/{username}`. A `PUT` body contains string
fields for `configure`, `write`, and `read`.

Topic permissions are listed with `GET /api/topic-permissions` and managed with `GET`,
`PUT`, or `DELETE /api/topic-permissions/{vhost}/{username}`. A `PUT` body contains an
exchange name and string `write` and `read` routing-key patterns. Administrators can
also list a user's topic permissions at `/api/users/{username}/topic-permissions` and
all topic permissions for a virtual host at `/api/vhosts/{vhost}/topic-permissions`.

Runtime user and permission changes take effect across AMQP, Stream, MQTT, and
Management API operations. When `dataDirectory` is configured, changes survive broker
restarts. Clustered brokers replicate changes through the cluster Raft group.

Virtual-host path segments use URI encoding. For the default virtual host, use `%2F`,
as in `/api/queues/%2F`.

Queue deletion accepts `if-empty=true` and `if-unused=true`. Exchange deletion accepts
`if-unused=true`. Binding declarations return a `Location` header that identifies the
binding for later inspection or removal. The API applies the configured resource and
topic permission patterns to topology changes.

Message publishing accepts `properties`, `routing_key`, `payload`, and `payload_encoding`.
Use `string` for UTF-8 text or `base64` for binary payloads. A successful response reports
whether the message reached at least one queue. Set `protocol` to `amqp` to publish AMQP 1.0
headers, properties, message annotations, and application properties.

Queue retrieval accepts a positive `count` up to 1000, an `ackmode`, and an `encoding` of
`auto` or `base64`. The four ack modes are `ack_requeue_true`, `reject_requeue_true`,
`ack_requeue_false`, and `reject_requeue_false`. Set `truncate` to a byte count to limit
returned payload data. Automatic encoding returns valid UTF-8 as text and other payloads
as base64. Set `protocol` to `amqp` to retrieve AMQP 1.0 sections. The `modify` ack mode
supports `delivery_failed`, `undeliverable_here`, and `annotations` fields, with annotation
keys beginning with `x-`.

Consumer lists accept `page` and `page_size` query parameters. The default page size is 100,
and page sizes range from 1 through 500. Management users see consumers on virtual hosts
accessible to their user and registered by that username. Monitoring and administrator
users can inspect all consumers on accessible virtual hosts.
MQTT consumers link directly to their connection through `channel_details`, with a channel
number of `0`.

Connection, channel, Stream connection, and Stream consumer lists use the same pagination
settings. Stream management reads include records from reachable configured cluster members.
Connection entries include AMQP 0-9-1, AMQP 1.0, RabbitMQ Stream, and MQTT connections.
MQTT records include the negotiated protocol version, client ID, network endpoint, TLS state,
and keepalive timeout. Overview connection totals include MQTT clients, and channel totals
include AMQP 0-9-1 channels and AMQP 1.0 sessions.
Connections can be closed individually or by username. Add an `X-Reason` header to include a
reason with the close request.

Stream management endpoints are available when the `stream` server option is configured.
Stream connection records are visible on the authenticated user's accessible virtual hosts.
Monitoring and administrator users can inspect connections from all users on those virtual
hosts. The connection delete route returns `204` after the owning node closes the connection.

Each request body uses the fields for its selected operation. Queue and exchange arguments,
message headers, and AMQP annotation maps preserve their JSON entries.

```json
{
  "count": 1,
  "ackmode": "ack_requeue_false",
  "encoding": "auto",
  "truncate": 50000
}
```

```sh
curl -u guest:guest http://127.0.0.1:15672/api/overview
curl -u guest:guest http://127.0.0.1:15672/api/queues/%2F
curl -u guest:guest -H 'content-type: application/json' -X POST \
  http://127.0.0.1:15672/api/queues/%2F/my-queue/get \
  -d '{"count":1,"ackmode":"ack_requeue_false","encoding":"auto"}'
curl http://127.0.0.1:15672/api/health/checks/ready-to-serve-clients
```
