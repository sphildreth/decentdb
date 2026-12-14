'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { Database } = require('..');

const SEED = [
  'CREATE TABLE teams (id INT64 PRIMARY KEY, name TEXT)',
  'CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT, team_id INT64)',
  "INSERT INTO teams VALUES (1, 'alpha'), (2, 'beta')",
  "INSERT INTO users VALUES (1, 'Ada', 1), (2, 'Grace', 2), (3, 'Linus', 1)",
];
const CONFORMANCE_SQL =
  'SELECT u.id, u.name FROM users u JOIN teams t ON t.id = u.team_id ' +
  'WHERE u.id <= 3 ORDER BY u.id';

function fixture() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'decentdb-node-streaming-'));
  return { dir, path: path.join(dir, 'stream.ddb') };
}

test('async row iterator and early finalize', async (t) => {
  const { dir, path: dbPath } = fixture();
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const db = new Database({ path: dbPath });
  for (const statement of SEED) {
    db.exec(statement);
  }
  const stmt = db.prepare('SELECT id, name FROM users ORDER BY id');
  const seen = [];
  for await (const row of stmt.rows()) {
    seen.push(row);
    if (seen.length === 2) {
      break;
    }
  }
  stmt.finalize();
  assert.deepEqual(seen, [
    [1n, 'Ada'],
    [2n, 'Grace'],
  ]);
  assert.equal(db.exec('SELECT COUNT(*) FROM users').rows[0][0], 3n);
});

test('cross-binding cursor conformance rows', async (t) => {
  const { dir, path: dbPath } = fixture();
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const db = new Database({ path: dbPath });
  for (const statement of SEED) {
    db.exec(statement);
  }
  const stmt = db.prepare(CONFORMANCE_SQL);
  const rows = await stmt.allAsync();
  stmt.finalize();
  assert.deepEqual(rows, [
    [1n, 'Ada'],
    [2n, 'Grace'],
    [3n, 'Linus'],
  ]);
});
