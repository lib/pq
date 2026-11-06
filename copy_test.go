package pq

import (
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq/internal/pqtest"
	"github.com/lib/pq/pqerror"
)

func TestCopyInError(t *testing.T) {
	tests := []struct {
		query   string
		wantErr string
	}{
		{`copy tbl (num) from stdin with binary`, `only text format supported for COPY`},
		{"-- comment\n  /* comment */  copy tbl (num) to stdout", `COPY TO is not supported`},
		{`copy syntax error`, `or:syntax error at or near "error" at column 13|at or near "error": syntax error`},
	}

	for _, tt := range tests {
		t.Run("", func(t *testing.T) {
			t.Parallel()
			tx := pqtest.Begin(t, pqtest.MustDB(t))
			pqtest.Exec(t, tx, `create temp table tbl (num integer)`)

			_, err := tx.Prepare(tt.query)
			if !pqtest.ErrorContains(err, tt.wantErr) {
				t.Errorf("wrong error:\nhave: %s\nwant: %s", err, tt.wantErr)
			}
			// Check that the protocol is in a valid state
			if err := tx.Rollback(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCopyInErrorWrongType(t *testing.T) {
	t.Parallel()
	db := pqtest.MustDB(t)
	tx := pqtest.Begin(t, db)
	pqtest.Exec(t, tx, `create temp table tbl (num integer)`)

	stmt := pqtest.Prepare(t, tx, `copy tbl (num) from stdin`, db)
	stmt.MustExec(t, "Héllö\n ☃!\r\t\\")
	_, err := stmt.Exec()
	mustAs(t, err, pqerror.InvalidTextRepresentation)
}

func TestCopyInErrorOutsideTransaction(t *testing.T) {
	t.Parallel()
	db := pqtest.MustDB(t)

	_, err := db.Prepare(`copy tbl (num) from stdin`)
	if err != errCopyNotSupportedOutsideTxn {
		t.Errorf("wrong error: %v", err)
	}
}

func TestCopyInNull(t *testing.T) {
	tests := []struct {
		query string
		cols  [2]any
		want  [2]any
	}{
		{`copy tbl (i, t) from stdin`, [2]any{nil, nil}, [2]any{nil, nil}},        // nil is null.
		{`copy tbl (i, t) from stdin`, [2]any{`1`, `\N`}, [2]any{int64(1), `\N`}}, // We (correctly) escape \N.
		// Can set "with null".
		{`copy tbl (i, t) from stdin with null 'NULL'`, [2]any{`NULL`, `null`}, [2]any{nil, `null`}},
		{`copy tbl (i, t) from stdin with null '\\N'`, [2]any{`\N`, `\n`}, [2]any{nil, `\n`}},
		{`copy tbl (i, t) from stdin with null ''`, [2]any{``, ``}, [2]any{nil, nil}},
		// nil is always written as \N, so it won't work when using "with null".
		{`copy tbl (i, t) from stdin with null 'abc'`, [2]any{`abc`, nil}, [2]any{nil, `N`}},
		// sql.Null*
		{`copy tbl (i, t) from stdin`, [2]any{sql.NullInt16{}, sql.NullString{}}, [2]any{nil, nil}},
		{`copy tbl (i, t) from stdin`, [2]any{sql.NullInt16{Valid: false, Int16: 5}, sql.NullString{Valid: false, String: "a"}}, [2]any{nil, nil}},
		{`copy tbl (i, t) from stdin`, [2]any{sql.NullInt16{Valid: true, Int16: 5}, sql.NullString{Valid: true, String: "a"}}, [2]any{int64(5), "a"}},
		// sql.Null[T]
		{`copy tbl (i, t) from stdin`, [2]any{sql.Null[int]{}, sql.Null[string]{}}, [2]any{nil, nil}},
		{`copy tbl (i, t) from stdin`, [2]any{sql.Null[int]{Valid: false, V: 5}, sql.Null[string]{Valid: false, V: "a"}}, [2]any{nil, nil}},
		// TODO: doesn't work in Go 1.23, but does in 1.27? Guess database/sql fixed something?
		//{`copy tbl (i, t) from stdin`, [2]any{sql.Null[int]{Valid: true, V: 5}, sql.Null[string]{Valid: true, V: "a"}}, [2]any{int64(5), "a"}},
	}

	for _, tt := range tests {
		t.Run("", func(t *testing.T) {
			t.Parallel()
			db := pqtest.MustDB(t)
			tx := pqtest.Begin(t, db)

			pqtest.Exec(t, tx, `create temp table tbl (i int, t text)`)
			stmt := pqtest.Prepare(t, tx, tt.query, db)
			stmt.MustExec(t, tt.cols[0], tt.cols[1])
			stmt.MustExec(t)
			stmt.MustClose(t)

			have := pqtest.QueryRow[any](t, tx, `select * from tbl`)
			want := map[string]any{"i": tt.want[0], "t": tt.want[1]}
			if !reflect.DeepEqual(have, want) {
				t.Errorf("\nhave: %#v\nwant: %#v", have, want)
			}
		})
	}
}

func TestCopyInMultipleValues(t *testing.T) {
	tests := []struct {
		query string
	}{
		{`copy tbl (a, b) from stdin`},
		{`copy tbl from stdin`},
	}

	for _, tt := range tests {
		t.Run("", func(t *testing.T) {
			t.Parallel()
			db := pqtest.MustDB(t)
			tx := pqtest.Begin(t, db)
			pqtest.Exec(t, tx, `create temp table tbl (a int, b varchar)`)

			stmt := pqtest.Prepare(t, tx, tt.query, db)
			for i := range 500 {
				stmt.MustExec(t, int64(i), strings.Repeat("#", 500))
			}

			res := stmt.MustExec(t)
			rows, err := res.RowsAffected()
			if err != nil || rows != 500 {
				t.Fatalf("\nerr: %v\nrows: %v", err, rows)
			}

			n, err := res.LastInsertId()
			if n != 0 || err == nil || err.Error() != `LastInsertId is not supported by this driver` {
				t.Errorf("n=%d; err=%v", n, err)
			}

			stmt.MustClose(t)

			num := pqtest.Query[int](t, tx, `select count(*) from tbl`)[0]["count"]
			if num != 500 {
				t.Fatalf("expected 500 items, not %d", num)
			}
		})
	}
}

func TestCopyInRaiseStmtTrigger(t *testing.T) {
	pqtest.SkipCockroach(t) // "unimplemented: cannot create user-defined functions under a temporary schema"
	t.Parallel()
	db := pqtest.MustDB(t)
	tx := pqtest.Begin(t, db)
	pqtest.Exec(t, tx, `create temp table tbl (a int, b varchar)`)
	pqtest.Exec(t, tx, `
		create or replace function pg_temp.temptest()
		returns trigger as
		$BODY$ begin
			raise notice 'Hello world';
			return new;
		end $BODY$
		language plpgsql
	`)
	pqtest.Exec(t, tx, `
		create trigger temptest_trigger
		before insert on tbl
		for each row execute procedure pg_temp.temptest()
	`)

	stmt := pqtest.Prepare(t, tx, `copy tbl (a, b) from stdin`, db)
	stmt.MustExec(t, int64(1), strings.Repeat("#", 500))
	stmt.MustExec(t)
	stmt.MustClose(t)

	rows := pqtest.Query[any](t, tx, `select * from tbl`)
	want := []map[string]any{{
		"a": int64(1),
		"b": strings.Repeat("#", 500),
	}}
	if !reflect.DeepEqual(rows, want) {
		t.Errorf("\nhave: %#v\nwant: %#v", rows, want)
	}
}

func TestCopyInTypes(t *testing.T) {
	pqtest.SkipCockroach(t) // https://github.com/cockroachdb/cockroach/issues/167309
	t.Parallel()
	db := pqtest.MustDB(t)
	tx := pqtest.Begin(t, db)
	pqtest.Exec(t, tx, `create temp table tbl (num integer, text varchar, blob bytea, nothing varchar)`)

	stmt := pqtest.Prepare(t, tx, `copy tbl (num, text, blob, nothing) from stdin`, db)
	stmt.MustExec(t, int64(1234567890), "Héllö\n ☃!\r\t\\", []byte{0, 255, 9, 10, 13}, nil)
	stmt.MustExec(t)
	stmt.MustClose(t)

	rows := pqtest.Query[any](t, tx, `select * from tbl`)
	want := []map[string]any{{
		"num":     int64(1234567890),
		"text":    "Héllö\n ☃!\r\t\\",
		"blob":    []byte{0, 255, 9, 10, 13},
		"nothing": nil,
	}}
	if !reflect.DeepEqual(rows, want) {
		t.Errorf("\nhave: %#v\nwant: %#v", rows, want)
	}
}

// Tests for connection errors in copyin.resploop()
func TestCopyInRespLoopConnectionError(t *testing.T) {
	pqtest.SkipCockroach(t) // Doesn't implement pg_terminate_backend()

	// Executes f in a backoff loop until it doesn't return an error. If this
	// doesn't happen within duration, t.Fatal is called with the latest error.
	retry := func(t *testing.T, duration time.Duration, f func() error) {
		start := time.Now()
		next := time.Millisecond * 100
		for {
			err := f()
			if err == nil {
				return
			}
			if time.Since(start) > duration {
				t.Fatal(err)
			}
			time.Sleep(next)
			next *= 2
		}
	}

	t.Parallel()
	db := pqtest.MustDB(t)
	tx := pqtest.Begin(t, db)

	pid := pqtest.Query[int64](t, tx, `select pg_backend_pid() as pid`)
	pqtest.Exec(t, tx, "create temp table tbl (a int)")
	stmt := pqtest.Prepare(t, tx, `copy tbl (a) from stdin`, db)
	pqtest.Exec(t, db, `select pg_terminate_backend($1)`, pid[0]["pid"])

	var err error
	retry(t, time.Second*5, func() error {
		_, err = stmt.Exec()
		if err == nil {
			return fmt.Errorf("expected error")
		}
		return nil
	})
	switch pge := err.(type) {
	case *Error:
		if pge.Code.Name() != "admin_shutdown" {
			t.Fatalf("expected admin_shutdown, got %s", pge.Code.Name())
		}
	case *net.OpError:
		// ignore
	default:
		if errors.Is(err, driver.ErrBadConn) {
			// likely an EPIPE
		} else if err == errCopyInClosed {
			// ignore
		} else {
			t.Fatalf("unexpected error: %v", err)
		}
	}
}

func TestAppendEncodedText(t *testing.T) {
	must := func(buf []byte, x any) []byte {
		t.Helper()
		buf, err := appendEncodedText(buf, x)
		if err != nil {
			t.Fatal(err)
		}
		return buf
	}

	buf := must(nil, int64(10))
	buf = append(buf, '\t')
	buf = must(buf, 42.0000000001)
	buf = append(buf, '\t')
	buf = must(buf, "hello\tworld")
	buf = append(buf, '\t')
	buf = must(buf, []byte{0, 128, 255})
	if string(buf) != "10\t42.0000000001\thello\\tworld\t\\\\x0080ff" {
		t.Fatal(string(buf))
	}
}

func TestAppendEscapedText(t *testing.T) {
	buf := appendEscapedText(nil, "hallo\tescape")
	buf = appendEscapedText(buf, "hallo\\tescape\n")
	buf = appendEscapedText(buf, "\n\r\t\f")
	if string(buf) != "hallo\\tescapehallo\\\\tescape\\n\\n\\r\\t\f" {
		t.Fatal(string(buf))
	}
}

func BenchmarkCopyIn(b *testing.B) {
	db := pqtest.MustDB(b)
	tx := pqtest.Begin(b, db)

	pqtest.Exec(b, tx, `create temp table tbl (a int, b varchar)`)
	stmt := pqtest.Prepare(b, tx, `copy tbl (a, b) from stdin`, db)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stmt.MustExec(b, int64(i), "hello world!")
	}

	stmt.MustExec(b)
	stmt.MustClose(b)

	rows := pqtest.Query[int](b, tx, `select count(*) from tbl`)
	if rows[0]["count"] != b.N {
		b.Fatalf("expected %d items, not %d", b.N, rows[0]["count"])
	}
}

// endTx fails the test if end, which commits or rolls back a transaction, does
// not return.
func endTx(t *testing.T, tx *sql.Tx, end func(*sql.Tx) error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- end(tx) }()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("transaction did not end")
		return nil
	}
}

func TestCopyInEndTxDuringCopy(t *testing.T) {
	tests := []struct {
		name    string
		end     func(*sql.Tx) error
		wantErr error
	}{
		{"rollback", (*sql.Tx).Rollback, nil},
		{"commit", (*sql.Tx).Commit, ErrInFailedTransaction},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			tx := pqtest.Begin(t, pqtest.MustDB(t))
			pqtest.Exec(t, tx, `create temp table tbl (a int)`)
			if _, err := tx.Prepare(`copy tbl (a) from stdin`); err != nil {
				t.Fatal(err)
			}
			if err := endTx(t, tx, tt.end); !errors.Is(err, tt.wantErr) {
				t.Fatalf("wrong error\nhave: %v\nwant: %v", err, tt.wantErr)
			}
		})
	}
}

// The server ends the COPY by itself on an error, so its reply can be in flight
// when the transaction is rolled back.
func TestCopyRollbackAfterError(t *testing.T) {
	t.Parallel()
	db := pqtest.MustDB(t)
	for i := range 100 {
		tx := pqtest.Begin(t, db)
		pqtest.Exec(t, tx, `create temp table tbl (a int)`)
		stmt, err := tx.Prepare(`copy tbl (a) from stdin`)
		if err != nil {
			t.Fatal(err)
		}
		// Not an int, and large enough to be sent right away.
		if _, err := stmt.Exec(strings.Repeat("x", ciBufferSize)); err != nil {
			t.Fatal(err)
		}
		if err := endTx(t, tx, (*sql.Tx).Rollback); err != nil {
			t.Fatalf("iteration %d: %v", i, err)
		}
	}
}
