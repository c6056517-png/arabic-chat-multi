'use strict';

// تخزين دائم في Postgres (Neon) بدل الملفات اللي بتتمسح مع كل deploy.
// لو DATABASE_URL مش موجود، بيرجع null وبنكمل على الملفات المحلية.

let pool = null;
let ready = false;

function connectionString() {
  return String(process.env.DATABASE_URL || '').trim();
}

function enabled() {
  return Boolean(connectionString());
}

function getPool() {
  if (pool) return pool;
  const { Pool } = require('pg');
  pool = new Pool({
    connectionString: connectionString(),
    ssl: { rejectUnauthorized: false },
    max: 3,
    idleTimeoutMillis: 30000,
  });
  return pool;
}

async function init() {
  if (!enabled() || ready) return enabled();
  const db = getPool();
  await db.query(`
    CREATE TABLE IF NOT EXISTS messages (
      id BIGSERIAL PRIMARY KEY,
      owner TEXT NOT NULL,
      role TEXT NOT NULL,
      content TEXT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  await db.query(`CREATE INDEX IF NOT EXISTS messages_owner_idx ON messages (owner, id);`);
  await db.query(`
    CREATE TABLE IF NOT EXISTS reminders (
      id TEXT PRIMARY KEY,
      owner TEXT NOT NULL,
      text TEXT NOT NULL,
      due_at BIGINT NOT NULL,
      created_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
  `);
  ready = true;
  return true;
}

function ownerOf(req) {
  const user = (req && req.mikiUser) || null;
  return (user && user.sub) || 'guest';
}

async function addMessage(owner, role, content) {
  if (!enabled()) return;
  await init();
  await getPool().query('INSERT INTO messages (owner, role, content) VALUES ($1, $2, $3)', [owner, role, String(content || '')]);
}

async function recentMessages(owner, limit = 40) {
  if (!enabled()) return [];
  await init();
  const res = await getPool().query(
    'SELECT role, content FROM (SELECT role, content, id FROM messages WHERE owner = $1 ORDER BY id DESC LIMIT $2) t ORDER BY id ASC',
    [owner, limit]
  );
  return res.rows;
}

async function clearMessages(owner) {
  if (!enabled()) return;
  await init();
  await getPool().query('DELETE FROM messages WHERE owner = $1', [owner]);
}

async function saveReminder(owner, item) {
  if (!enabled()) return;
  await init();
  await getPool().query(
    'INSERT INTO reminders (id, owner, text, due_at) VALUES ($1, $2, $3, $4) ON CONFLICT (id) DO UPDATE SET text = $3, due_at = $4',
    [item.id, owner, item.text, item.dueAt]
  );
}

async function listReminders(owner) {
  if (!enabled()) return [];
  await init();
  const res = await getPool().query('SELECT id, text, due_at FROM reminders WHERE owner = $1 ORDER BY due_at ASC', [owner]);
  return res.rows.map((row) => ({ id: row.id, text: row.text, dueAt: Number(row.due_at) }));
}

async function clearReminders(owner) {
  if (!enabled()) return 0;
  await init();
  const res = await getPool().query('DELETE FROM reminders WHERE owner = $1', [owner]);
  return res.rowCount || 0;
}

async function deleteReminder(owner, id) {
  if (!enabled()) return;
  await init();
  await getPool().query('DELETE FROM reminders WHERE owner = $1 AND id = $2', [owner, id]);
}

module.exports = {
  enabled,
  init,
  ownerOf,
  addMessage,
  recentMessages,
  clearMessages,
  saveReminder,
  listReminders,
  deleteReminder,
  clearReminders,
};
