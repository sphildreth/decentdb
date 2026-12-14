"""Cursor streaming, early close, and cross-binding conformance rows."""

import os

import pytest

import decentdb


SEED = [
    "CREATE TABLE teams (id INT64 PRIMARY KEY, name TEXT)",
    "CREATE TABLE users (id INT64 PRIMARY KEY, name TEXT, team_id INT64)",
    "INSERT INTO teams VALUES (1, 'alpha'), (2, 'beta')",
    "INSERT INTO users VALUES (1, 'Ada', 1), (2, 'Grace', 2), (3, 'Linus', 1)",
]
CONFORMANCE_SQL = (
    "SELECT u.id, u.name FROM users u JOIN teams t ON t.id = u.team_id "
    "WHERE u.id <= 3 ORDER BY u.id"
)


def test_cursor_fetchmany_and_early_close(tmp_path):
    db = decentdb.connect(str(tmp_path / "stream.ddb"))
    for statement in SEED:
        db.execute(statement)
    cursor = db.cursor()
    cursor.execute("SELECT id, name FROM users ORDER BY id")
    first = cursor.fetchmany(2)
    assert first == [(1, "Ada"), (2, "Grace")]
    cursor.close()
    # Closing early must not poison the connection.
    cursor = db.cursor()
    cursor.execute("SELECT COUNT(*) FROM users")
    assert cursor.fetchone() == (3,)
    db.close()


def test_cross_binding_cursor_conformance_rows(tmp_path):
    db = decentdb.connect(str(tmp_path / "conformance.ddb"))
    for statement in SEED:
        db.execute(statement)
    cursor = db.cursor()
    cursor.execute(CONFORMANCE_SQL)
    rows = cursor.fetchall()
    assert rows == [(1, "Ada"), (2, "Grace"), (3, "Linus")]
    cursor.close()
    db.close()
