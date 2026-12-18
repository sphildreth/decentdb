import decentdb


def _cache_code(cur):
    current_sql = cur._last_sql
    for entry in cur._fast_repeat_cache.values():
        frc, operation, cached_sql = entry[0], entry[1], entry[2]
        if cached_sql == current_sql and operation is not None:
            return frc
    return None


def test_parameterized_fast_repeat_preserves_cursor_metadata(db_path):
    conn = decentdb.connect(db_path)
    cur = conn.cursor()
    cur.execute("CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT)")
    for item_id, name in [(1, "alpha"), (2, "beta"), (3, "gamma")]:
        cur.execute("INSERT INTO items VALUES (?, ?)", (item_id, name))
    conn.commit()

    sql = "SELECT id, name FROM items WHERE name >= ? AND id <= ? ORDER BY id"
    params = ("a", 3)
    cur.execute(sql, params)
    first_rows = cur.fetchall()
    first_description = cur.description
    assert first_rows == [(1, "alpha"), (2, "beta"), (3, "gamma")]
    assert _cache_code(cur) == 10

    cur.execute(sql, params)
    assert cur.fetchall() == first_rows
    assert cur.description == first_description
    assert cur._col_count == 2

    # A different parameter set still uses the cached path and keeps metadata.
    cur.execute(sql, ("b", 3))
    assert cur.fetchall() == [(2, "beta"), (3, "gamma")]
    assert cur.description == first_description
    assert cur._col_count == 2

    # Switching queries still updates the metadata when the cached path falls back.
    other = "SELECT name FROM items WHERE id = ?"
    cur.execute(other, (1,))
    assert cur.fetchall() == [("alpha",)]
    assert tuple(entry[0] for entry in cur.description) == ("name",)
    conn.close()


def test_zero_parameter_fast_repeat_preserves_cursor_metadata(db_path):
    conn = decentdb.connect(db_path)
    cur = conn.cursor()
    cur.execute("CREATE TABLE items (id INT64 PRIMARY KEY, name TEXT)")
    for item_id, name in [(1, "alpha"), (2, "beta")]:
        cur.execute("INSERT INTO items VALUES (?, ?)", (item_id, name))
    conn.commit()

    sql = "SELECT id, name FROM items ORDER BY id"
    cur.execute(sql, ())
    first_rows = cur.fetchall()
    first_description = cur.description
    assert first_rows == [(1, "alpha"), (2, "beta")]
    assert _cache_code(cur) == 5

    cur.execute(sql, ())
    assert cur.fetchall() == first_rows
    assert cur.description == first_description
    assert cur._col_count == 2
    conn.close()


def test_alternating_dml_statements_populate_and_hit_fast_repeat_cache(db_path):
    conn = decentdb.connect(db_path)
    cur = conn.cursor()
    cur.execute("CREATE TABLE orders (id INT64 PRIMARY KEY)")
    cur.execute("CREATE TABLE items (order_id INT64 NOT NULL REFERENCES orders(id))")
    cur.execute("CREATE TABLE payments (order_id INT64 NOT NULL REFERENCES orders(id))")
    for oid in (1, 2, 3):
        cur.execute("INSERT INTO orders VALUES (?)", (oid,))
        cur.execute("INSERT INTO items VALUES (?)", (oid,))
        cur.execute("INSERT INTO payments VALUES (?)", (oid,))
    conn.commit()

    del_items = "DELETE FROM items WHERE order_id = ?"
    del_payments = "DELETE FROM payments WHERE order_id = ?"
    del_orders = "DELETE FROM orders WHERE id = ?"

    cur.execute("BEGIN")
    cur.execute(del_items, (3,))
    cur.execute(del_payments, (3,))
    cur.execute(del_orders, (3,))
    cur.execute("ROLLBACK")

    for op in (del_items, del_payments, del_orders):
        entry = cur._fast_repeat_cache.get(id(op))
        assert entry is not None, f"missing fast-repeat entry for {op}"
        assert len(entry) == 4
        assert entry[0] == 1

    for oid in (3, 2):
        cur.execute("BEGIN")
        cur.execute(del_items, (oid,))
        cur.execute(del_payments, (oid,))
        cur.execute(del_orders, (oid,))
        cur.execute("COMMIT")

    cur.execute("SELECT COUNT(*) FROM orders")
    assert cur.fetchone() == (1,)
    conn.close()
