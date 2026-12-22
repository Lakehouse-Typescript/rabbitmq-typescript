# Publish and consume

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
