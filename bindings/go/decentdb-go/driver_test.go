package decentdb

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDecimalArithmeticAndTimestampTypeInspection(t *testing.T) {
	db, err := sql.Open("decentdb", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var amount interface{}
	var timestamp time.Time
	var typeName string
	err = db.QueryRow("SELECT CAST('0.1' AS NUMERIC) + CAST('0.2' AS NUMERIC), TO_TIMESTAMP(1711929600123456 / 1000000.0), PG_TYPEOF(TO_TIMESTAMP(0))").Scan(&amount, &timestamp, &typeName)
	if err != nil {
		t.Fatal(err)
	}
	if amount != (Decimal{Unscaled: 3, Scale: 1}) {
		t.Fatalf("expected exact decimal 0.3, got %#v", amount)
	}
	if !timestamp.Equal(time.UnixMicro(1711929600123456).UTC()) {
		t.Fatalf("unexpected timestamp %v", timestamp)
	}
	if typeName != "timestamp with time zone" {
		t.Fatalf("unexpected timestamp type %q", typeName)
	}
}

func TestDriver(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "test.ddb")
	dsn := fmt.Sprintf("file:%s", dbPath)

	db, err := sql.Open("decentdb", dsn)
	if err != nil {
		t.Fatalf("failed to open: %v", err)
	}
	defer db.Close()

	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 1. Create table
	_, err = conn.ExecContext(context.Background(), "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, age INT, score FLOAT)")
	if err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	// 2. Insert with parameters
	res, err := conn.ExecContext(context.Background(), "INSERT INTO users (id, name, age, score) VALUES ($1, $2, $3, $4)", 1, "Alice", 30, 95.5)
	if err != nil {
		t.Fatalf("INSERT failed: %v", err)
	}
	aff, err := res.RowsAffected()
	if err != nil {
		t.Fatal(err)
	}
	if aff != 1 {
		t.Fatalf("expected RowsAffected=1 for insert, got %d", aff)
	}

	res, err = conn.ExecContext(context.Background(), "INSERT INTO users (id, name, age, score) VALUES ($1, $2, $3, $4)", 2, "Bob", 25, 88.0)
	if err != nil {
		t.Fatalf("INSERT 2 failed: %v", err)
	}
	aff, err = res.RowsAffected()
	if err != nil {
		t.Fatal(err)
	}
	if aff != 1 {
		t.Fatalf("expected RowsAffected=1 for insert 2, got %d", aff)
	}

	// 2b. Update/Delete rows affected
	res, err = conn.ExecContext(context.Background(), "UPDATE users SET age = age + 1 WHERE age > $1", 20)
	if err != nil {
		t.Fatalf("UPDATE failed: %v", err)
	}
	aff, err = res.RowsAffected()
	if err != nil {
		t.Fatal(err)
	}
	if aff != 2 {
		t.Fatalf("expected RowsAffected=2 for update, got %d", aff)
	}

	res, err = conn.ExecContext(context.Background(), "DELETE FROM users WHERE id = $1", 2)
	if err != nil {
		t.Fatalf("DELETE failed: %v", err)
	}
	aff, err = res.RowsAffected()
	if err != nil {
		t.Fatal(err)
	}
	if aff != 1 {
		t.Fatalf("expected RowsAffected=1 for delete, got %d", aff)
	}

	// 3. Query
	rows, err := conn.QueryContext(context.Background(), "SELECT id, name, age, score FROM users WHERE age > $1 ORDER BY id", 20)
	if err != nil {
		t.Fatalf("Query failed: %v", err)
	}
	defer rows.Close()

	var id int
	var name string
	var age int
	var score float64

	if !rows.Next() {
		t.Fatal("expected first row")
	}
	if err := rows.Scan(&id, &name, &age, &score); err != nil {
		t.Fatal(err)
	}
	if id != 1 || name != "Alice" || age != 31 || score != 95.5 {
		t.Errorf("unexpected row 1: %v %v %v %v", id, name, age, score)
	}

	if rows.Next() {
		// We deleted Bob above.
		t.Error("unexpected second row")
	}

	if rows.Next() {
		t.Error("unexpected third row")
	}

	// 4. Transactions
	tx, err := conn.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.ExecContext(context.Background(), "INSERT INTO users (id, name, age, score) VALUES ($1, $2, $3, $4)", 3, "Charlie", 40, 70.0)
	if err != nil {
		t.Fatal(err)
	}
	tx.Rollback()

	// Verify Charlie is not there
	var count int
	err = conn.QueryRowContext(context.Background(), "SELECT COUNT(*) FROM users WHERE name = $1", "Charlie").Scan(&count)
	if err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Errorf("Charlie should not exist after rollback, count=%d", count)
	}

	tx, err = conn.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = tx.ExecContext(context.Background(), "INSERT INTO users (id, name, age, score) VALUES ($1, $2, $3, $4)", 4, "Dave", 35, 80.0)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	err = conn.QueryRowContext(context.Background(), "SELECT id FROM users WHERE name = $1", "Dave").Scan(&id)
	if err != nil {
		// Debug: list all users
		fmt.Println("Dave not found! listing all users:")
		rows, _ := conn.QueryContext(context.Background(), "SELECT id, name FROM users")
		for rows.Next() {
			var rid int
			var rname string
			rows.Scan(&rid, &rname)
			fmt.Printf("id=%d name=%q\n", rid, rname)
		}
		rows.Close()
		t.Fatal(err)
	}
	if id != 4 {
		t.Errorf("Dave should exist after commit, id=%d", id)
	}

	// 5. Prepared statement reuse
	stmt, err := conn.PrepareContext(context.Background(), "SELECT name FROM users WHERE id = $1")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	var got string
	if err := stmt.QueryRowContext(context.Background(), 1).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != "Alice" {
		t.Fatalf("expected Alice, got %q", got)
	}
	if err := stmt.QueryRowContext(context.Background(), 4).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != "Dave" {
		t.Fatalf("expected Dave, got %q", got)
	}

	// 6. Reject unsupported parameter styles
	if _, err := conn.PrepareContext(context.Background(), "SELECT id FROM users WHERE id = ?"); err == nil {
		t.Fatalf("expected error for '?' parameters")
	}
}

func TestDriverErrorDiagnostic(t *testing.T) {
	db, err := sql.Open("decentdb", ":memory:")
	if err != nil {
		t.Fatalf("failed to open: %v", err)
	}
	defer db.Close()

	_, err = db.ExecContext(context.Background(), "SELECT * FROM nonexistent")
	if err == nil {
		t.Fatal("expected missing table error")
	}
	var dbErr *DecentDBError
	if !errors.As(err, &dbErr) {
		t.Fatalf("expected DecentDBError, got %T: %v", err, err)
	}
	if dbErr.CodeName != "ERR_SQL" {
		t.Fatalf("expected ERR_SQL code name, got %q", dbErr.CodeName)
	}
	if dbErr.Subcode != "sql.relation_not_found" {
		t.Fatalf("expected relation-not-found subcode, got %q", dbErr.Subcode)
	}
	if dbErr.Diagnostic["relation"] != "nonexistent" {
		t.Fatalf("unexpected diagnostic relation: %#v", dbErr.Diagnostic)
	}
}

func TestDriver_WriteQueue_DSNOptionsAndDirectHelpers(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-write-queue-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "queue.ddb")
	dsn := fmt.Sprintf(
		"file:%s?write_queue_enabled=true&write_queue_default_timeout_ms=5000&write_queue_capacity=64",
		dbPath,
	)

	db, err := sql.Open("decentdb", dsn)
	if err != nil {
		t.Fatalf("failed to open with write queue options: %v", err)
	}
	defer db.Close()

	sqlConn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sqlConn.Close()

	err = sqlConn.Raw(func(raw any) error {
		c, ok := raw.(*conn)
		if !ok {
			return errors.New("unexpected underlying connection type")
		}
		if !c.useWriteQueue {
			return errors.New("write queue not enabled from DSN options")
		}
		if c.writeQueueDefaultMs == nil || *c.writeQueueDefaultMs != 5000 {
			return fmt.Errorf("unexpected queue default timeout: %#v", c.writeQueueDefaultMs)
		}

		if _, err := c.ExecContext(context.Background(), "CREATE TABLE queued_users (id INT PRIMARY KEY, name TEXT)", nil); err != nil {
			return fmt.Errorf("queued create table failed: %w", err)
		}
		if _, err := c.execQueuedDriverValues(
			context.Background(),
			"INSERT INTO queued_users (id, name) VALUES ($1, $2)",
			[]driver.Value{int64(1), "Ada"},
		); err != nil {
			return fmt.Errorf("queued insert failed: %w", err)
		}

		metrics, err := c.writeQueueMetrics()
		if err != nil {
			return fmt.Errorf("fetching queue metrics failed: %w", err)
		}
		if metrics.Admitted == 0 {
			return errors.New("expected admitted queue metrics to be > 0")
		}
		if metrics.Committed == 0 {
			return errors.New("expected committed queue metrics to be > 0")
		}
		if metrics.CurrentDepth != 0 {
			return errors.New("expected queue to drain to depth 0")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("write queue dsn/options helpers failed: %v", err)
	}
}

func TestDriver_Decimal(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-decimal-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "decimal.ddb")
	dsn := fmt.Sprintf("file:%s", dbPath)

	db, err := sql.Open("decentdb", dsn)
	if err != nil {
		t.Fatalf("failed to open: %v", err)
	}
	defer db.Close()

	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// Create table
	_, err = conn.ExecContext(context.Background(), "CREATE TABLE t (d DECIMAL(18, 9))")
	if err != nil {
		t.Fatalf("CREATE TABLE failed: %v", err)
	}

	// Insert using custom struct
	val := Decimal{Unscaled: 123456789012, Scale: 9}
	_, err = conn.ExecContext(context.Background(), "INSERT INTO t VALUES ($1)", val)
	if err != nil {
		t.Fatalf("INSERT failed: %v", err)
	}

	// Query
	var v interface{}
	err = conn.QueryRowContext(context.Background(), "SELECT d FROM t").Scan(&v)
	if err != nil {
		t.Fatalf("QueryRow failed: %v", err)
	}

	got, ok := v.(Decimal)
	if !ok {
		t.Fatalf("expected Decimal, got %T", v)
	}
	if got.Unscaled != 123456789012 || got.Scale != 9 {
		t.Errorf("expected %v, got %v", val, got)
	}
}

func TestSemanticDecodeHelpers(t *testing.T) {
	t.Run("semantic tags", func(t *testing.T) {
		enumVal := decodeSemanticTag(valueTagEnum, 42, 7, 0, 0, [16]byte{}, 0, 0, 0, 0, 0, 0)
		gotEnum, ok := enumVal.(EnumValue)
		if !ok {
			t.Fatalf("expected EnumValue, got %T", enumVal)
		}
		if gotEnum.TypeID != 42 || gotEnum.LabelID != 7 {
			t.Fatalf("unexpected enum value: %+v", gotEnum)
		}

		intervalVal := decodeSemanticTag(valueTagInterval, 0, 0, 0, 0, [16]byte{}, 0, 0, 0, 2, -3, 456)
		gotInterval, ok := intervalVal.(IntervalValue)
		if !ok {
			t.Fatalf("expected IntervalValue, got %T", intervalVal)
		}
		if gotInterval.Months != 2 || gotInterval.Days != -3 || gotInterval.Micros != 456 {
			t.Fatalf("unexpected interval value: %+v", gotInterval)
		}

		macBytes := [16]byte{0x08, 0x00, 0x2b, 0x01, 0x02, 0x03}
		if got := decodeSemanticTag(valueTagMACAddr, 0, 0, 6, 0, macBytes, 0, 0, 0, 0, 0, 0); got != "08:00:2b:01:02:03" {
			t.Fatalf("expected MACADDR string, got %v", got)
		}
	})

	t.Run("ipaddr v4 and v6", func(t *testing.T) {
		v4 := [16]byte{127, 0, 0, 1}
		if got := decodeIPAddrString(4, v4); got != "127.0.0.1" {
			t.Fatalf("expected 127.0.0.1, got %v", got)
		}

		v6 := [16]byte{0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}
		if got := decodeIPAddrString(6, v6); got != "2001:db8::1" {
			t.Fatalf("expected 2001:db8::1, got %v", got)
		}

		if got := decodeIPAddrString(9, v4); got != nil {
			t.Fatalf("expected nil for unknown family, got %v", got)
		}
	})

	t.Run("cidr v4 and v6", func(t *testing.T) {
		v4 := [16]byte{192, 168, 10, 0}
		if got := decodeCIDRString(4, 24, v4); got != "192.168.10.0/24" {
			t.Fatalf("expected 192.168.10.0/24, got %v", got)
		}
		if got := decodeCIDRString(4, 40, v4); got != nil {
			t.Fatalf("expected nil for invalid v4 prefix, got %v", got)
		}

		v6 := [16]byte{0x20, 0x01, 0x0d, 0xb8}
		if got := decodeCIDRString(6, 32, v6); got != "2001:db8::/32" {
			t.Fatalf("expected 2001:db8::/32, got %v", got)
		}
	})

	t.Run("date time timestamptz", func(t *testing.T) {
		gotDate := decodeDateDaysValue(2)
		wantDate := time.Date(1970, 1, 3, 0, 0, 0, 0, time.UTC)
		if !gotDate.Equal(wantDate) {
			t.Fatalf("expected %v, got %v", wantDate, gotDate)
		}

		gotTime := decodeTimeMicrosValue(3_723_004_005)
		wantTime := 1*time.Hour + 2*time.Minute + 3*time.Second + 4*time.Millisecond + 5*time.Microsecond
		if gotTime != wantTime {
			t.Fatalf("expected %v, got %v", wantTime, gotTime)
		}

		gotTS := decodeTimestampMicrosValue(-1)
		wantTS := time.UnixMicro(-1).UTC()
		if !gotTS.Equal(wantTS) {
			t.Fatalf("expected %v, got %v", wantTS, gotTS)
		}
	})
}

func TestDriver_Bool(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-bool-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "bool.ddb")
	dsn := fmt.Sprintf("file:%s", dbPath)

	db, err := sql.Open("decentdb", dsn)
	if err != nil {
		t.Fatalf("failed to open: %v", err)
	}
	defer db.Close()

	_, err = db.Exec("CREATE TABLE t (b BOOL)")
	if err != nil {
		t.Fatal(err)
	}

	_, err = db.Exec("INSERT INTO t VALUES ($1)", true)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec("INSERT INTO t VALUES ($1)", false)
	if err != nil {
		t.Fatal(err)
	}

	rows, err := db.Query("SELECT b FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	var b bool
	if !rows.Next() {
		t.Fatal("expected row 1")
	}
	if err := rows.Scan(&b); err != nil {
		t.Fatal(err)
	}
	if !b {
		t.Error("expected true")
	}

	if !rows.Next() {
		t.Fatal("expected row 2")
	}
	if err := rows.Scan(&b); err != nil {
		t.Fatal(err)
	}
	if b {
		t.Error("expected false")
	}
}

func TestDriver_UUID(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-uuid-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "uuid.ddb")
	dsn := fmt.Sprintf("file:%s", dbPath)

	db, err := sql.Open("decentdb", dsn)
	if err != nil {
		t.Fatalf("failed to open: %v", err)
	}
	defer db.Close()

	_, err = db.Exec("CREATE TABLE t (u UUID)")
	if err != nil {
		t.Fatal(err)
	}

	// Test binding 16 bytes
	u1 := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	_, err = db.Exec("INSERT INTO t VALUES ($1)", u1)
	if err != nil {
		t.Fatal(err)
	}

	var u2 []byte
	err = db.QueryRow("SELECT u FROM t").Scan(&u2)
	if err != nil {
		t.Fatal(err)
	}
	if len(u2) != 16 {
		t.Errorf("expected 16 bytes, got %d", len(u2))
	}
	for i := range u1 {
		if u1[i] != u2[i] {
			t.Errorf("byte mismatch at %d", i)
		}
	}
}

func TestDriver_Blob(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-blob-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "blob.ddb")
	dsn := fmt.Sprintf("file:%s", dbPath)

	db, err := sql.Open("decentdb", dsn)
	if err != nil {
		t.Fatalf("failed to open: %v", err)
	}
	defer db.Close()

	_, err = db.Exec("CREATE TABLE t (id INT PRIMARY KEY, data BLOB)")
	if err != nil {
		t.Fatal(err)
	}

	blobs := [][]byte{
		{},
		{0x00},
		{0xDE, 0xAD, 0xBE, 0xEF},
		make([]byte, 256),
	}
	for i := range blobs[3] {
		blobs[3][i] = byte(i)
	}

	for i, b := range blobs {
		_, err = db.Exec("INSERT INTO t (id, data) VALUES ($1, $2)", i, b)
		if err != nil {
			t.Fatalf("INSERT blob[%d] failed: %v", i, err)
		}
	}

	rows, err := db.Query("SELECT data FROM t ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	for i, expected := range blobs {
		if !rows.Next() {
			t.Fatalf("expected row %d", i)
		}
		var got []byte
		if err := rows.Scan(&got); err != nil {
			t.Fatal(err)
		}
		if len(got) != len(expected) {
			t.Errorf("blob[%d]: expected len %d, got %d", i, len(expected), len(got))
		} else {
			for j := range expected {
				if got[j] != expected[j] {
					t.Errorf("blob[%d] byte mismatch at %d", i, j)
					break
				}
			}
		}
	}
}

func TestBindLargeBlob_NoCgoPointerViolation(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-large-blob-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "large-blob.ddb")
	dsn := fmt.Sprintf("file:%s", dbPath)

	db, err := sql.Open("decentdb", dsn)
	if err != nil {
		t.Fatalf("failed to open: %v", err)
	}
	defer db.Close()

	if _, err := db.Exec("CREATE TABLE t (id INT PRIMARY KEY, data BLOB)"); err != nil {
		t.Fatal(err)
	}

	// Regression guard for the cgo pointer-rule fix when binding Go byte slices.
	blob := make([]byte, 1<<20)
	for i := range blob {
		blob[i] = byte(i % 251)
	}

	stmt, err := db.Prepare("INSERT INTO t (id, data) VALUES ($1, $2)")
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()

	if _, err := stmt.Exec(1, blob); err != nil {
		t.Fatalf("insert large blob failed: %v", err)
	}

	var got []byte
	if err := db.QueryRow("SELECT data FROM t WHERE id = 1").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, blob) {
		t.Fatal("large blob round-trip mismatch")
	}
}

func TestDriver_Null(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-null-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "null.ddb")
	dsn := fmt.Sprintf("file:%s", dbPath)

	db, err := sql.Open("decentdb", dsn)
	if err != nil {
		t.Fatalf("failed to open: %v", err)
	}
	defer db.Close()

	_, err = db.Exec("CREATE TABLE t (id INT PRIMARY KEY, i INT, t TEXT, b BOOL, f FLOAT)")
	if err != nil {
		t.Fatal(err)
	}

	_, err = db.Exec("INSERT INTO t (id, i, t, b, f) VALUES ($1, $2, $3, $4, $5)", 1, nil, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}

	var ni sql.NullInt64
	var nt sql.NullString
	var nb sql.NullBool
	var nf sql.NullFloat64

	err = db.QueryRow("SELECT i, t, b, f FROM t WHERE id = 1").Scan(&ni, &nt, &nb, &nf)
	if err != nil {
		t.Fatal(err)
	}

	if ni.Valid {
		t.Error("expected NULL int")
	}
	if nt.Valid {
		t.Error("expected NULL text")
	}
	if nb.Valid {
		t.Error("expected NULL bool")
	}
	if nf.Valid {
		t.Error("expected NULL float")
	}
}

func TestDriver_Float64Precision(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-float-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "float.ddb")
	dsn := fmt.Sprintf("file:%s", dbPath)

	db, err := sql.Open("decentdb", dsn)
	if err != nil {
		t.Fatalf("failed to open: %v", err)
	}
	defer db.Close()

	_, err = db.Exec("CREATE TABLE t (id INT PRIMARY KEY, v FLOAT)")
	if err != nil {
		t.Fatal(err)
	}

	values := []float64{0.0, 1.0, -1.0, 3.141592653589793, 1.7976931348623157e+308, 5e-324}
	for i, v := range values {
		_, err = db.Exec("INSERT INTO t (id, v) VALUES ($1, $2)", i, v)
		if err != nil {
			t.Fatalf("INSERT float[%d] failed: %v", i, err)
		}
	}

	rows, err := db.Query("SELECT v FROM t ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	for i, expected := range values {
		if !rows.Next() {
			t.Fatalf("expected row %d", i)
		}
		var got float64
		if err := rows.Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != expected {
			t.Errorf("float[%d]: expected %v, got %v", i, expected, got)
		}
	}
}

func TestOpenDirect_Checkpoint(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "test.ddb")
	db, err := OpenDirect(dbPath)
	if err != nil {
		t.Fatalf("OpenDirect failed: %v", err)
	}
	defer db.Close()

	if _, err := db.Exec("CREATE TABLE chk (id INTEGER PRIMARY KEY, v TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO chk (v) VALUES ($1)", "hello"); err != nil {
		t.Fatal(err)
	}

	err = db.Checkpoint()
	if err != nil {
		t.Fatalf("Checkpoint failed: %v", err)
	}
}

func TestOpenDirect_BranchCreateListDeleteAndExecuteOnBranch(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-branch-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "test.ddb")
	db, err := OpenDirect(dbPath)
	if err != nil {
		t.Fatalf("OpenDirect failed: %v", err)
	}
	defer db.Close()

	if _, err := db.Exec("CREATE TABLE items (id INT PRIMARY KEY, label TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO items (id, label) VALUES (1, 'main')"); err != nil {
		t.Fatal(err)
	}

	branch, err := db.CreateBranch("feature")
	if err != nil {
		t.Fatalf("CreateBranch failed: %v", err)
	}
	if branch.Name != "feature" {
		t.Fatalf("CreateBranch returned %q, want feature", branch.Name)
	}

	branches, err := db.ListBranches()
	if err != nil {
		t.Fatal(err)
	}
	foundMain := false
	foundFeature := false
	for _, item := range branches {
		switch item.Name {
		case "main":
			foundMain = true
		case "feature":
			foundFeature = true
		}
	}
	if !foundMain || !foundFeature {
		t.Fatalf("ListBranches missing expected names: %+v", branches)
	}

	if _, err := db.ExecuteOnBranch("feature", "INSERT INTO items (id, label) VALUES ($1, $2)", 2, "branch"); err != nil {
		t.Fatalf("ExecuteOnBranch failed: %v", err)
	}

	mainDB, err := sql.Open("decentdb", fmt.Sprintf("file:%s", dbPath))
	if err != nil {
		t.Fatalf("failed to open SQL handle: %v", err)
	}
	defer mainDB.Close()

	var mainCount int
	if err := mainDB.QueryRow("SELECT COUNT(*) FROM items").Scan(&mainCount); err != nil {
		t.Fatal(err)
	}
	if mainCount != 1 {
		t.Fatalf("main branch expected 1 row, got %d", mainCount)
	}

	branchCount, err := db.QueryOnBranchInt64("feature", "SELECT COUNT(*) FROM items")
	if err != nil {
		t.Fatalf("QueryOnBranchInt64 failed: %v", err)
	}
	if branchCount != 2 {
		t.Fatalf("feature branch expected 2 rows, got %d", branchCount)
	}

	if _, err := db.QueryOnBranchInt64("feature", "SELECT 1.25"); err == nil || !strings.Contains(err.Error(), "non-integer") {
		t.Fatalf("QueryOnBranchInt64 should reject non-integer scalar values, got %v", err)
	}

	_, branchErr := db.DeleteBranch("main")
	if branchErr == nil {
		t.Fatal("DeleteBranch(main) should fail")
	}
	var branchErrTyped *DecentDBError
	if !errors.As(branchErr, &branchErrTyped) {
		t.Fatalf("DeleteBranch(main) error type %T", branchErr)
	}
	if branchErrTyped.CodeName != "ERR_SQL" {
		t.Fatalf("DeleteBranch(main) expected ERR_SQL, got %q", branchErrTyped.CodeName)
	}

	var unknownBranchErr error
	if _, unknownBranchErr = db.QueryOnBranchInt64("not-a-branch", "SELECT 1"); unknownBranchErr == nil {
		t.Fatal("QueryOnBranchInt64 on unknown branch should fail")
	}
	var unknownErr *DecentDBError
	if !errors.As(unknownBranchErr, &unknownErr) {
		t.Fatalf("expected DecentDBError for unknown branch execute, got %T %v", unknownBranchErr, unknownBranchErr)
	}
	if unknownErr.CodeName == "" {
		t.Fatal("expected code name for unknown branch error")
	}

	deleted, err := db.DeleteBranch("feature")
	if err != nil {
		t.Fatalf("DeleteBranch failed: %v", err)
	}
	if !deleted {
		t.Fatalf("expected branch delete to report true for feature")
	}

	branches, err = db.ListBranches()
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range branches {
		if item.Name == "feature" {
			t.Fatal("feature branch still exists after delete")
		}
	}
}

func TestOpenDirect_ListTables(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "test.ddb")
	db, err := OpenDirect(dbPath)
	if err != nil {
		t.Fatalf("OpenDirect failed: %v", err)
	}
	defer db.Close()

	tables, err := db.ListTables()
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 0 {
		t.Fatalf("expected 0 tables, got %d", len(tables))
	}

	if _, err := db.Exec("CREATE TABLE alpha (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE TABLE beta (id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatal(err)
	}

	tables, err = db.ListTables()
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 2 {
		t.Fatalf("expected 2 tables, got %d", len(tables))
	}
}

func TestOpenDirect_GetTableColumns(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "test.ddb")
	db, err := OpenDirect(dbPath)
	if err != nil {
		t.Fatalf("OpenDirect failed: %v", err)
	}
	defer db.Close()

	if _, err := db.Exec("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT)"); err != nil {
		t.Fatal(err)
	}

	cols, err := db.GetTableColumns("users")
	if err != nil {
		t.Fatal(err)
	}
	if len(cols) != 3 {
		t.Fatalf("expected 3 columns, got %d", len(cols))
	}
	if cols[0].Name != "id" {
		t.Errorf("expected first column 'id', got '%s'", cols[0].Name)
	}
	if !cols[0].PrimaryKey {
		t.Error("expected id to be primary key")
	}
	if cols[1].Name != "name" || !cols[1].NotNull {
		t.Error("expected name to be NOT NULL")
	}
}

func TestOpenDirect_ListIndexes(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "test.ddb")
	db, err := OpenDirect(dbPath)
	if err != nil {
		t.Fatalf("OpenDirect failed: %v", err)
	}
	defer db.Close()

	if _, err := db.Exec("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, price REAL)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE INDEX idx_items_name ON items (name)"); err != nil {
		t.Fatal(err)
	}

	indexes, err := db.ListIndexes()
	if err != nil {
		t.Fatal(err)
	}
	if len(indexes) < 1 {
		t.Fatalf("expected at least 1 index, got %d", len(indexes))
	}
	found := false
	for _, idx := range indexes {
		if idx.Name == "idx_items_name" {
			found = true
			if idx.Table != "items" {
				t.Errorf("expected table 'items', got '%s'", idx.Table)
			}
		}
	}
	if !found {
		t.Error("expected to find idx_items_name index")
	}
}

func TestOpenDirect_AutoIncrement(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "test.ddb")
	db, err := OpenDirect(dbPath)
	if err != nil {
		t.Fatalf("OpenDirect failed: %v", err)
	}
	defer db.Close()

	if _, err := db.Exec("CREATE TABLE auto (id INTEGER PRIMARY KEY, val TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO auto (val) VALUES ($1)", "a"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO auto (val) VALUES ($1)", "b"); err != nil {
		t.Fatal(err)
	}

	// Use sql.Open for query since OpenDirect.Exec doesn't return rows
	sqlDB, err := sql.Open("decentdb", fmt.Sprintf("file:%s", dbPath))
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()

	rows, err := sqlDB.Query("SELECT id, val FROM auto ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	var ids []int64
	for rows.Next() {
		var id int64
		var val string
		if err := rows.Scan(&id, &val); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if len(ids) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(ids))
	}
	if ids[0] >= ids[1] {
		t.Errorf("auto-increment IDs should be increasing: %d, %d", ids[0], ids[1])
	}
}

func TestExplainAnalyze(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "decentdb-explain-analyze-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tmpDir)

	dbPath := filepath.Join(tmpDir, "test.ddb")
	dsn := fmt.Sprintf("file:%s", dbPath)

	db, err := sql.Open("decentdb", dsn)
	if err != nil {
		t.Fatalf("failed to open: %v", err)
	}
	defer db.Close()

	conn, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ctx := context.Background()
	if _, err := conn.ExecContext(ctx, "CREATE TABLE t (id INT, name TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "INSERT INTO t VALUES (1, 'Alice')"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "INSERT INTO t VALUES (2, 'Bob')"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "INSERT INTO t VALUES (3, 'Charlie')"); err != nil {
		t.Fatal(err)
	}

	rows, err := conn.QueryContext(ctx, "EXPLAIN ANALYZE SELECT * FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, line)
	}

	planText := ""
	for _, l := range lines {
		planText += l + "\n"
	}

	if len(lines) == 0 {
		t.Fatal("expected plan output, got 0 lines")
	}

	if !strings.Contains(planText, "Project") {
		t.Errorf("expected 'Project' in plan output, got: %s", planText)
	}
	if !strings.Contains(planText, "Actual Rows: 3") {
		t.Errorf("expected 'Actual Rows: 3' in plan output, got: %s", planText)
	}
	if !strings.Contains(planText, "Actual Time:") {
		t.Errorf("expected 'Actual Time:' in plan output, got: %s", planText)
	}
}

func TestSaveAs_ExportsMemoryToDisk(t *testing.T) {
	db, err := OpenDirect(":memory:")
	if err != nil {
		t.Fatalf("OpenDirect(:memory:) failed: %v", err)
	}
	defer db.Close()

	if _, err := db.Exec("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO items (id, name) VALUES ($1, $2)", 1, "alpha"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO items (id, name) VALUES ($1, $2)", 2, "beta"); err != nil {
		t.Fatal(err)
	}

	destPath := filepath.Join(t.TempDir(), "exported.ddb")
	if err := db.SaveAs(destPath); err != nil {
		t.Fatalf("SaveAs failed: %v", err)
	}

	sqlDB, err := sql.Open("decentdb", fmt.Sprintf("file:%s", destPath))
	if err != nil {
		t.Fatalf("failed to reopen: %v", err)
	}
	defer sqlDB.Close()

	rows, err := sqlDB.Query("SELECT id, name FROM items ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	type row struct {
		id   int
		name string
	}
	var got []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.name); err != nil {
			t.Fatal(err)
		}
		got = append(got, r)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(got))
	}
	if got[0].id != 1 || got[0].name != "alpha" {
		t.Errorf("row 0: expected (1, alpha), got (%d, %s)", got[0].id, got[0].name)
	}
	if got[1].id != 2 || got[1].name != "beta" {
		t.Errorf("row 1: expected (2, beta), got (%d, %s)", got[1].id, got[1].name)
	}
}

func TestSaveAs_PreservesSchema(t *testing.T) {
	db, err := OpenDirect(":memory:")
	if err != nil {
		t.Fatalf("OpenDirect(:memory:) failed: %v", err)
	}
	defer db.Close()

	if _, err := db.Exec("CREATE TABLE products (id INT PRIMARY KEY, name TEXT, price FLOAT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("CREATE INDEX idx_products_name ON products (name)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("INSERT INTO products (id, name, price) VALUES ($1, $2, $3)", 1, "Widget", 9.99); err != nil {
		t.Fatal(err)
	}

	destPath := filepath.Join(t.TempDir(), "schema.ddb")
	if err := db.SaveAs(destPath); err != nil {
		t.Fatalf("SaveAs failed: %v", err)
	}

	db2, err := OpenDirect(destPath)
	if err != nil {
		t.Fatalf("failed to reopen: %v", err)
	}
	defer db2.Close()

	tables, err := db2.ListTables()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, tbl := range tables {
		if tbl == "products" {
			found = true
		}
	}
	if !found {
		t.Errorf("expected 'products' table, got %v", tables)
	}

	indexes, err := db2.ListIndexes()
	if err != nil {
		t.Fatal(err)
	}
	idxFound := false
	for _, idx := range indexes {
		if idx.Name == "idx_products_name" && idx.Table == "products" {
			idxFound = true
		}
	}
	if !idxFound {
		t.Errorf("expected idx_products_name index, got %v", indexes)
	}

	sqlDB, err := sql.Open("decentdb", fmt.Sprintf("file:%s", destPath))
	if err != nil {
		t.Fatal(err)
	}
	defer sqlDB.Close()

	var name string
	var price float64
	if err := sqlDB.QueryRow("SELECT name, price FROM products WHERE id = 1").Scan(&name, &price); err != nil {
		t.Fatal(err)
	}
	if name != "Widget" || price != 9.99 {
		t.Errorf("expected (Widget, 9.99), got (%s, %v)", name, price)
	}
}

func TestSaveAs_ErrorsIfDestExists(t *testing.T) {
	db, err := OpenDirect(":memory:")
	if err != nil {
		t.Fatalf("OpenDirect(:memory:) failed: %v", err)
	}
	defer db.Close()

	destPath := filepath.Join(t.TempDir(), "existing.ddb")
	if err := os.WriteFile(destPath, []byte("placeholder"), 0644); err != nil {
		t.Fatal(err)
	}

	err = db.SaveAs(destPath)
	if err == nil {
		t.Fatal("expected error when destination file already exists, got nil")
	}
}

func TestSaveAs_EmptyDatabase(t *testing.T) {
	db, err := OpenDirect(":memory:")
	if err != nil {
		t.Fatalf("OpenDirect(:memory:) failed: %v", err)
	}
	defer db.Close()

	destPath := filepath.Join(t.TempDir(), "empty.ddb")
	if err := db.SaveAs(destPath); err != nil {
		t.Fatalf("SaveAs failed: %v", err)
	}

	db2, err := OpenDirect(destPath)
	if err != nil {
		t.Fatalf("failed to reopen empty database: %v", err)
	}
	defer db2.Close()

	tables, err := db2.ListTables()
	if err != nil {
		t.Fatal(err)
	}
	if len(tables) != 0 {
		t.Errorf("expected 0 tables in empty db, got %d", len(tables))
	}
}

func TestDoubleClose_IsIdempotent(t *testing.T) {
	db, err := OpenDirect(":memory:")
	if err != nil {
		t.Fatalf("OpenDirect(:memory:) failed: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
}

func TestExplicitCloseDetachesFinalizer(t *testing.T) {
	var closeCount atomic.Uint32
	hook := closeHook(func() {
		closeCount.Add(1)
	})
	dbCloseHook.Store(&hook)
	defer dbCloseHook.Store(nil)

	db, err := OpenDirect(":memory:")
	if err != nil {
		t.Fatalf("OpenDirect(:memory:) failed: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	db = nil

	runtime.GC()
	runtime.GC()

	if got := closeCount.Load(); got != 1 {
		t.Fatalf("expected close hook to run once, got %d", got)
	}
}

func TestSplitDSNWindowsDriveAndQuery(t *testing.T) {
	path, query := splitDSN(`file:C:\tmp\demo.ddb?write_queue_enabled=true`)
	if path != `C:\tmp\demo.ddb` {
		t.Fatalf("unexpected path %q", path)
	}
	if query != "write_queue_enabled=true" {
		t.Fatalf("unexpected query %q", query)
	}
}
