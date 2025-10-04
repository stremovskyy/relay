//go:build cgo && relay_sqlite_test

// Package testsqlite is a deliberately tiny TEST-ONLY database/sql driver.
// Do not use it in applications. It exists to validate SQL transactions in an
// offline test environment. Production examples use maintained upstream drivers.
package testsqlite

/*
#cgo LDFLAGS: -lsqlite3
#include <sqlite3.h>
#include <stdlib.h>
static int relay_bind_text(sqlite3_stmt *s, int n, const char *p, int len) {
 return sqlite3_bind_text(s,n,p,len,SQLITE_TRANSIENT);
}
static int relay_bind_blob(sqlite3_stmt *s, int n, const void *p, int len) {
 return sqlite3_bind_blob(s,n,p,len,SQLITE_TRANSIENT);
}
*/
import "C"

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"unsafe"
)

func init() { sql.Register("relay_test_sqlite", sqliteDriver{}) }

type sqliteDriver struct{}

func (sqliteDriver) Open(name string) (driver.Conn, error) {
	c := C.CString(name)
	defer C.free(unsafe.Pointer(c))

	var db *C.sqlite3
	rc := C.sqlite3_open_v2(c, &db, C.SQLITE_OPEN_READWRITE|C.SQLITE_OPEN_CREATE|C.SQLITE_OPEN_FULLMUTEX, nil)

	if rc != C.SQLITE_OK {
		msg := C.GoString(C.sqlite3_errmsg(db))
		C.sqlite3_close(db)

		return nil, errors.New(msg)
	}

	C.sqlite3_busy_timeout(db, 5000)

	return &conn{db: db}, nil
}

type conn struct{ db *C.sqlite3 }

func (c *conn) Close() error {
	if rc := C.sqlite3_close(c.db); rc != C.SQLITE_OK {
		return c.err()
	}

	return nil
}

func (c *conn) err() error {
	return fmt.Errorf("sqlite test driver: %s", C.GoString(C.sqlite3_errmsg(c.db)))
}
func (c *conn) Prepare(q string) (driver.Stmt, error) { return &stmt{c: c, q: q}, nil }
func (c *conn) Begin() (driver.Tx, error)             { return c.BeginTx(context.Background(), driver.TxOptions{}) }

func (c *conn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if _, err := c.ExecContext(ctx, "BEGIN IMMEDIATE", nil); err != nil {
		return nil, err
	}

	return transaction{c}, nil
}

type transaction struct{ c *conn }

func (t transaction) Commit() error {
	_, e := t.c.ExecContext(context.Background(), "COMMIT", nil)

	return e
}

func (t transaction) Rollback() error {
	_, e := t.c.ExecContext(context.Background(), "ROLLBACK", nil)

	return e
}

func (c *conn) prepare(ctx context.Context, q string, args []driver.NamedValue) (*C.sqlite3_stmt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	text := C.CString(q)
	defer C.free(unsafe.Pointer(text))

	var s *C.sqlite3_stmt

	if C.sqlite3_prepare_v2(c.db, text, -1, &s, nil) != C.SQLITE_OK {
		return nil, c.err()
	}

	for i, a := range args {
		var rc C.int
		n := C.int(i + 1)

		switch v := a.Value.(type) {
		case nil:
			rc = C.sqlite3_bind_null(s, n)
		case int64:
			rc = C.sqlite3_bind_int64(s, n, C.sqlite3_int64(v))
		case float64:
			rc = C.sqlite3_bind_double(s, n, C.double(v))

		case bool:
			var x C.int

			if v {
				x = 1
			}

			rc = C.sqlite3_bind_int(s, n, x)

		case string:
			p := C.CString(v)
			rc = C.relay_bind_text(s, n, p, C.int(len(v)))
			C.free(unsafe.Pointer(p))

		case []byte:
			if len(v) == 0 {
				rc = C.sqlite3_bind_zeroblob(s, n, 0)
			} else {
				p := C.CBytes(v)
				rc = C.relay_bind_blob(s, n, p, C.int(len(v)))
				C.free(p)
			}

		default:
			C.sqlite3_finalize(s)

			return nil, fmt.Errorf("test driver: unsupported parameter %T", v)
		}

		if rc != C.SQLITE_OK {
			C.sqlite3_finalize(s)

			return nil, c.err()
		}
	}

	return s, nil
}

type result struct{ changes, id int64 }

func (r result) LastInsertId() (int64, error) { return r.id, nil }
func (r result) RowsAffected() (int64, error) { return r.changes, nil }

func (c *conn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	s, err := c.prepare(ctx, q, args)
	if err != nil {
		return nil, err
	}

	defer C.sqlite3_finalize(s)

	for {
		rc := C.sqlite3_step(s)

		if rc == C.SQLITE_ROW {
			continue
		}

		if rc != C.SQLITE_DONE {
			return nil, c.err()
		}

		break
	}

	return result{int64(C.sqlite3_changes(c.db)), int64(C.sqlite3_last_insert_rowid(c.db))}, nil
}

func (c *conn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	s, err := c.prepare(ctx, q, args)
	if err != nil {
		return nil, err
	}

	return &rows{c: c, s: s}, nil
}

type rows struct {
	c      *conn
	s      *C.sqlite3_stmt
	closed bool
}

func (r *rows) Columns() []string {
	n := int(C.sqlite3_column_count(r.s))
	out := make([]string, n)

	for i := range out {
		out[i] = C.GoString(C.sqlite3_column_name(r.s, C.int(i)))
	}

	return out
}

func (r *rows) Close() error {
	if !r.closed {
		r.closed = true
		C.sqlite3_finalize(r.s)
	}

	return nil
}

func (r *rows) Next(dest []driver.Value) error {
	if r.closed {
		return io.EOF
	}

	rc := C.sqlite3_step(r.s)

	if rc == C.SQLITE_DONE {
		return io.EOF
	}

	if rc != C.SQLITE_ROW {
		return r.c.err()
	}

	for i := range dest {
		col := C.int(i)

		switch C.sqlite3_column_type(r.s, col) {
		case C.SQLITE_NULL:
			dest[i] = nil
		case C.SQLITE_INTEGER:
			dest[i] = int64(C.sqlite3_column_int64(r.s, col))
		case C.SQLITE_FLOAT:
			dest[i] = float64(C.sqlite3_column_double(r.s, col))

		case C.SQLITE_TEXT:
			dest[i] = C.GoStringN(
				(*C.char)(unsafe.Pointer(C.sqlite3_column_text(r.s, col))),
				C.int(C.sqlite3_column_bytes(r.s, col)),
			)

		case C.SQLITE_BLOB:
			dest[i] = C.GoBytes(C.sqlite3_column_blob(r.s, col), C.int(C.sqlite3_column_bytes(r.s, col)))
		}
	}

	return nil
}

type stmt struct {
	c *conn
	q string
}

func (s *stmt) Close() error  { return nil }
func (s *stmt) NumInput() int { return -1 }
func values(args []driver.Value) []driver.NamedValue {
	out := make([]driver.NamedValue, len(args))

	for i, v := range args {
		out[i] = driver.NamedValue{Ordinal: i + 1, Value: v}
	}

	return out
}

func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.c.ExecContext(context.Background(), s.q, values(args))
}

func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.c.QueryContext(context.Background(), s.q, values(args))
}
