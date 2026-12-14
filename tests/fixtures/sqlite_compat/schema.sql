PRAGMA foreign_keys = ON;
PRAGMA journal_size_limit = 1000;
CREATE TABLE users (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  email TEXT NOT NULL COLLATE NOCASE,
  created_at TEXT DEFAULT (datetime('now')),
  payload TEXT
);
CREATE UNIQUE INDEX idx_users_email ON users(email);
CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER REFERENCES users(id));
SELECT id, email, json_extract(payload, '$.name') FROM users ORDER BY email;
