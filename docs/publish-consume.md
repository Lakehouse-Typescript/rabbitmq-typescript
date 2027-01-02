# Publish and consume

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](usage.md)

Start the [local broker](../README.md#quick-start), then use a second terminal
in the same project to install the AMQP client.

```sh
npm install amqplib
```

Save this as `publish-consume.mjs`.

```js
import amqp from 'amqplib';

const connection = await amqp.connect('amqp://guest:guest@127.0.0.1:5672');
try {
  const channel = await connection.createChannel();
  const { queue } = await channel.assertQueue('', { exclusive: true });
  const received = Promise.withResolvers();

  await channel.consume(queue, (message) => {
    if (message) {
      channel.ack(message);
      received.resolve(message.content.toString());
    }
  });

  channel.sendToQueue(queue, Buffer.from('Hello from RabbitMQ'));
  console.log(await received.promise);
  await channel.close();
} finally {
  await connection.close();
}
```

Run the client.

```sh
node publish-consume.mjs
```

The client prints `Hello from RabbitMQ`. The exclusive queue belongs to this
connection and is removed when the connection closes. See [broker core](broker.md)
for named queues, routing, and durable messages.

## Replay uncertain publications

The replay client uses `amqp.connect(url, { noDelay: true })`. It acknowledges each delivery before requesting the next one with `channel.get()`. Disabling Nagle’s algorithm on the client lets the next request leave immediately even when the previous acknowledgment is still in flight.

Copy [replay.mjs](replay.mjs) next to your installed `amqplib` package and
start the local broker. Use a dedicated demo queue and directory. The script
keeps a SQLite ledger in `restock-demo.sqlite` across runs.

```sh
node replay.mjs
node replay.mjs
```

On a fresh run the script publishes 144 restocks and records 144 units.
The second run reports zero new publications and the same 144 units.
Set `AMQP_URL` to use another broker. For broker restarts, configure a
persistent [data directory](broker.md) and keep the SQLite file.

The publisher saves each event before sending it. A durable queue, persistent
messages, mandatory routing and publisher confirms let it mark a batch confirmed
after the broker accepts it. If the connection closes before that point, rerun
the script with the same IDs. For example, if 18 events already took effect,
replaying all 144 adds just the remaining 126.

The consumer inserts the ID and updates inventory in one transaction, then
acknowledges the delivery. A crash between commit and acknowledgement is safe
to replay. A failed transaction leaves the message for redelivery on connection
close. Investigate a conflicting ID or invalid payload before restarting.
Use a shared transactional store for multiple consumer hosts and pass the event
ID as an idempotency key to any external service that supports one.
