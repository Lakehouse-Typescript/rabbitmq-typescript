import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import amqp from 'amqplib';
import { createRabbitMqServer } from '../dist/index.js';
import { applyDelivery, openLedger, reconcile } from '../docs/replay.mjs';

test('replaying 144 uncertain publications after 18 commits applies only 126 new effects', async t => {
  const root = await mkdtemp(join(tmpdir(), 'restock-'));
  const server = createRabbitMqServer({ host: '127.0.0.1', port: 0, dataDirectory: join(root, 'broker') });
  const { port } = await server.listen();
  const url = `amqp://127.0.0.1:${port}`;
  const queue = 'restock-test';
  const path = join(root, 'ledger.sqlite');
  let db = openLedger(path);
  t.after(async () => {
    db.close();
    await server.close();
    await rm(root, { recursive: true, force: true });
  });

  // The broker received 18 messages before the publisher lost its confirmation state.
  const connection = await amqp.connect(url);
  try {
    const channel = await connection.createConfirmChannel();
    await channel.assertQueue(queue, { durable: true });
    for (let i = 1; i <= 18; i++) {
      channel.sendToQueue(queue, Buffer.from('{"units":1}'), { persistent: true, messageId: `restock-${i}` });
    }
    await channel.waitForConfirms();
    for (let i = 1; i <= 18; i++) {
      const message = await channel.get(queue, { noAck: false });
      assert.ok(message);
      assert.equal(applyDelivery(db, message), true);
      channel.ack(message);
    }
    await channel.close();
  } finally {
    await connection.close();
  }
  db.close();
  db = openLedger(path);
  assert.deepEqual(await reconcile(db, url, queue), { published: 144, applied: 126, duplicates: 18, units: 144 });
  assert.deepEqual(await reconcile(db, url, queue), { published: 0, applied: 0, duplicates: 0, units: 144 });
  assert.throws(() => applyDelivery(db, {
    properties: { messageId: 'restock-1' }, content: Buffer.from('{"units":2}'),
  }), /Conflicting payload/);
  assert.equal(db.prepare('SELECT units FROM inventory').get().units, 144);
});

test('an inventory failure rolls back the event ID so redelivery can apply it', () => {
  const db = openLedger(':memory:');
  try {
    const message = { properties: { messageId: 'restock-1' }, content: Buffer.from('{"units":1}') };
    db.exec("CREATE TRIGGER fail_update BEFORE UPDATE ON inventory BEGIN SELECT RAISE(ABORT, 'unavailable'); END");
    assert.throws(() => applyDelivery(db, message), /unavailable/);
    assert.equal(db.prepare('SELECT COUNT(*) AS count FROM applied').get().count, 0);
    db.exec('DROP TRIGGER fail_update');
    assert.equal(applyDelivery(db, message), true);
    assert.equal(applyDelivery(db, message), false);
    assert.equal(db.prepare('SELECT units FROM inventory').get().units, 1);
  } finally {
    db.close();
  }
});
