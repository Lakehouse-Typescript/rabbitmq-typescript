import { DatabaseSync } from 'node:sqlite';
import { pathToFileURL } from 'node:url';
import amqp from 'amqplib';

export function openLedger(path) {
  const db = new DatabaseSync(path);
  db.exec(`
    CREATE TABLE IF NOT EXISTS outbox (id TEXT PRIMARY KEY, units INTEGER NOT NULL, confirmed INTEGER DEFAULT 0);
    CREATE TABLE IF NOT EXISTS applied (id TEXT PRIMARY KEY, units INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS inventory (item TEXT PRIMARY KEY, units INTEGER NOT NULL);
    INSERT OR IGNORE INTO inventory VALUES ('sample', 0);
  `);
  const enqueue = db.prepare('INSERT OR IGNORE INTO outbox(id, units) VALUES (?, ?)');
  for (let i = 1; i <= 144; i++) enqueue.run(`restock-${i}`, 1);
  return db;
}

// Confirming publication and committing the business effect are independent operations.
export async function publishPending(db, channel, queue) {
  const pending = db.prepare('SELECT id, units FROM outbox WHERE confirmed = 0 ORDER BY rowid').all();
  let returned = false;
  const onReturn = () => { returned = true; };
  channel.on('return', onReturn);
  try {
    for (const { id, units } of pending) {
      channel.sendToQueue(queue, Buffer.from(JSON.stringify({ units })), {
        messageId: id, persistent: true, mandatory: true,
      });
    }
    await channel.waitForConfirms();
    if (returned) throw new Error('A message was returned. Check the queue and replay the batch.');
    const confirm = db.prepare('UPDATE outbox SET confirmed = 1 WHERE id = ?');
    for (const { id } of pending) confirm.run(id);
    return pending.length;
  } finally {
    channel.off('return', onReturn);
  }
}

export function applyDelivery(db, message) {
  const id = message.properties.messageId;
  const { units } = JSON.parse(message.content.toString());
  if (!id || !Number.isSafeInteger(units) || units <= 0) throw new Error('Invalid restock event');
  db.exec('BEGIN IMMEDIATE');
  try {
    const previous = db.prepare('SELECT units FROM applied WHERE id = ?').get(id);
    if (previous && previous.units !== units) throw new Error(`Conflicting payload for ${id}`);
    if (!previous) {
      db.prepare('INSERT INTO applied VALUES (?, ?)').run(id, units);
      db.prepare("UPDATE inventory SET units = units + ? WHERE item = 'sample'").run(units);
    }
    db.exec('COMMIT');
    return !previous;
  } catch (error) {
    db.exec('ROLLBACK');
    throw error;
  }
}

export async function reconcile(db, url, queue = 'restock-replay-demo') {
  const connection = await amqp.connect(url, { noDelay: true });
  connection.on('error', error => console.error(error.message));
  try {
    const channel = await connection.createConfirmChannel();
    channel.on('error', error => console.error(error.message));
    await channel.assertQueue(queue, { durable: true });
    const published = await publishPending(db, channel, queue);
    let applied = 0;
    let duplicates = 0;
    for (;;) {
      const message = await channel.get(queue, { noAck: false });
      if (!message) break;
      // On failure, closing the connection returns the unacknowledged delivery to the queue.
      if (applyDelivery(db, message)) applied++;
      else duplicates++;
      channel.ack(message);
    }
    await channel.close();
    const { units } = db.prepare("SELECT units FROM inventory WHERE item = 'sample'").get();
    return { published, applied, duplicates, units };
  } finally {
    await connection.close();
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const db = openLedger('restock-demo.sqlite');
  try {
    console.log(await reconcile(db, process.env.AMQP_URL ?? 'amqp://127.0.0.1:5672'));
  } finally {
    db.close();
  }
}
