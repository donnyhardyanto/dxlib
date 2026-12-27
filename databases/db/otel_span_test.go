package db_test

import (
	"context"
	"database/sql/driver"
	"fmt"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"

	"github.com/donnyhardyanto/dxlib/core"
	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/databases/db/query/base"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	dxlibOtel "github.com/donnyhardyanto/dxlib/otel"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jmoiron/sqlx"
	mssql "github.com/microsoft/go-mssqldb"
	"github.com/sijms/go-ora/v2/network"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// spanSecret is a value of a row. It must not be in any part of a span.
const spanSecret = "alice.private@example.org"

// recordSpans turns tracing on for one test and returns the recorder.
func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	savedTP := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	savedEnabled := core.IsOtelEnabled
	core.IsOtelEnabled = true
	t.Cleanup(func() {
		otel.SetTracerProvider(savedTP)
		core.IsOtelEnabled = savedEnabled
	})
	if dxlibOtel.DBQueryDuration == nil {
		if err := dxlibOtel.InitMetrics(); err != nil {
			t.Fatal(err)
		}
	}
	return rec
}

// spanText is everything a span carries, as one text.
func spanText(s sdktrace.ReadOnlySpan) string {
	var b strings.Builder
	fmt.Fprintln(&b, s.Name(), s.Status().Code, s.Status().Description)
	for _, a := range s.Attributes() {
		fmt.Fprintln(&b, a.Key, a.Value.Emit())
	}
	for _, e := range s.Events() {
		fmt.Fprintln(&b, e.Name)
		for _, a := range e.Attributes {
			fmt.Fprintln(&b, a.Key, a.Value.Emit())
		}
	}
	return b.String()
}

func spanAttribute(s sdktrace.ReadOnlySpan, key string) string {
	for _, a := range s.Attributes() {
		if string(a.Key) == key {
			return a.Value.Emit()
		}
	}
	return ""
}

type dbCall struct {
	name string
	run  func(ctx context.Context, d *sqlx.DB, query string) error
}

func inTx(ctx context.Context, d *sqlx.DB, fn func(tx *sqlx.Tx) error) error {
	tx, err := d.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	return fn(tx)
}

// dbCalls are all the functions that write a span of the tracer dxlib.db.
func dbCalls() []dbCall {
	return []dbCall{
		{"RawExec", func(ctx context.Context, d *sqlx.DB, q string) error {
			_, err := db.RawExec(ctx, d, q, nil)
			return err
		}},
		{"RawTxExec", func(ctx context.Context, d *sqlx.DB, q string) error {
			return inTx(ctx, d, func(tx *sqlx.Tx) error { _, err := db.RawTxExec(ctx, tx, q, nil); return err })
		}},
		{"RawQueryRows", func(ctx context.Context, d *sqlx.DB, q string) error {
			_, _, err := db.RawQueryRows(ctx, d, nil, q, nil)
			return err
		}},
		{"RawTxQueryRows", func(ctx context.Context, d *sqlx.DB, q string) error {
			return inTx(ctx, d, func(tx *sqlx.Tx) error { _, _, err := db.RawTxQueryRows(ctx, tx, nil, q, nil); return err })
		}},
		{"BaseQueryRows2", func(ctx context.Context, d *sqlx.DB, q string) error {
			_, _, err := base.BaseQueryRows2(ctx, d, q, []any{}, nil)
			return err
		}},
		{"TxBaseQueryRows2", func(ctx context.Context, d *sqlx.DB, q string) error {
			return inTx(ctx, d, func(tx *sqlx.Tx) error {
				_, _, err := base.TxBaseQueryRows2(ctx, &databases.DXDatabaseTx{Tx: tx}, q, []any{}, nil)
				return err
			})
		}},
	}
}

// lastSpan runs fn, which must write one span, and returns that span.
func lastSpan(t *testing.T, rec *tracetest.SpanRecorder, fn func()) sdktrace.ReadOnlySpan {
	t.Helper()
	before := len(rec.Ended())
	fn()
	spans := rec.Ended()[before:]
	if len(spans) != 1 {
		t.Fatalf("%d spans, want 1", len(spans))
	}
	return spans[0]
}

// BUG-166: a failed database call wrote the text of its error into the status
// of its span. A server quotes the value of a row in that text, and dxlib adds
// the SQL text.
func TestAFailedDatabaseCallPutsNoValueIntoTheSpan(t *testing.T) {
	rec := recordSpans(t)
	duplicate := "Duplicate entry '" + spanSecret + "' for key 'users.email'"
	for _, tc := range []struct {
		engine string // the driver name
		name   string
		err    error
		reason string // in the status
	}{
		{"mysql", "a duplicate key of MariaDB", &mysql.MySQLError{Number: 1062, SQLState: [5]byte{'2', '3', '0', '0', '0'}, Message: duplicate}, "error 1062, SQLSTATE 23000"},
		{"postgres", "a duplicate key of PostgreSQL", &pgconn.PgError{Severity: "ERROR", Code: "23505", Message: "duplicate key value violates unique constraint", Detail: "Key (email)=(" + spanSecret + ") already exists."}, "SQLSTATE 23505"},
		{"postgres", "a value PostgreSQL cannot read", &pgconn.PgError{Severity: "ERROR", Code: "22P02", Message: `invalid input syntax for type integer: "` + spanSecret + `"`}, "SQLSTATE 22P02"},
		{"sqlserver", "a duplicate key of SQL Server", mssql.Error{Number: 2627, Message: "Violation of UNIQUE KEY constraint. The duplicate key value is (" + spanSecret + ")."}, "error 2627"},
		{"oracle", "a duplicate key of Oracle", &network.OracleError{ErrCode: 1, ErrMsg: "ORA-00001: unique constraint violated for value " + spanSecret}, "ORA-00001"},
		{"postgres", "an error that is not known", fmt.Errorf("cannot write %s", spanSecret), "text is left out"},
		{"postgres", "a server that is gone", &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNRESET)}, "connection reset"},
		{"postgres", "a cancelled context", context.Canceled, "context canceled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, _ := fakesql.Open(tc.engine, func(string, []driver.NamedValue) fakesql.Result { return fakesql.Result{Err: tc.err} })
			defer func() { _ = d.Close() }()
			for _, c := range dbCalls() {
				var err error
				s := lastSpan(t, rec, func() { err = c.run(context.Background(), d, "update users set email = 'x' where id = 1") })
				if err == nil {
					t.Fatalf("%s succeeded, want an error", c.name)
				}
				// The caller still gets the text of the driver and the SQL text.
				if !strings.Contains(err.Error(), tc.err.Error()) || !strings.Contains(err.Error(), "update users set email") {
					t.Errorf("%s: the returned error lost its detail: %v", c.name, err)
				}
				if text := spanText(s); strings.Contains(text, spanSecret) {
					t.Errorf("%s: the span holds the value:\n%s", c.name, text)
				}
				st := s.Status()
				if st.Code != codes.Error || !strings.HasPrefix(st.Description, "database UPDATE: ") || !strings.Contains(st.Description, tc.reason) {
					t.Errorf("%s: span status %v %q, want Error with the operation UPDATE and %q", c.name, st.Code, st.Description, tc.reason)
				}
				if strings.Contains(st.Description, "users") {
					t.Errorf("%s: span status %q holds SQL text", c.name, st.Description)
				}
			}
		})
	}
}

// BUG-166: the SQL text can hold values too, and the attribute db.statement
// had it as it was, for a call that fails and for a call that succeeds.
func TestTheStatementOfASpanHasNoValue(t *testing.T) {
	rec := recordSpans(t)
	query := "select id from users where email = '" + spanSecret + "' and pin = 471100 limit 7"
	for _, failed := range []bool{true, false} {
		d, _ := fakesql.Open("postgres", func(string, []driver.NamedValue) fakesql.Result {
			if failed {
				return fakesql.Result{Err: &pgconn.PgError{Severity: "ERROR", Code: "42P01", Message: "relation does not exist"}}
			}
			return fakesql.Result{Columns: []string{"id"}}
		})
		for _, c := range dbCalls() {
			s := lastSpan(t, rec, func() {
				if err := c.run(context.Background(), d, query); (err != nil) != failed {
					t.Fatalf("%s: error %v, want an error: %v", c.name, err, failed)
				}
			})
			if text := spanText(s); strings.Contains(text, spanSecret) || strings.Contains(text, "471100") {
				t.Errorf("%s: the span holds a value of the SQL text:\n%s", c.name, text)
			}
			if got, want := spanAttribute(s, "db.statement"), "select id from users where email = ? and pin = ? limit ?"; got != want {
				t.Errorf("%s: db.statement %q, want %q", c.name, got, want)
			}
			if got := spanAttribute(s, "db.sql.table"); got != "users" {
				t.Errorf("%s: db.sql.table %q, want users", c.name, got)
			}
			if got := spanAttribute(s, "code.filepath"); got != "otel_span_test.go" {
				t.Errorf("%s: code.filepath %q, want the file of the caller", c.name, got)
			}
		}
		_ = d.Close()
	}
}

// BUG-166: the table name was read from the SQL text with its values, so the
// word after "from" in a value became the name of the table.
func TestTheTableOfASpanIsNotTakenFromAValue(t *testing.T) {
	rec := recordSpans(t)
	d, _ := fakesql.Open("postgres", nil)
	defer func() { _ = d.Close() }()
	s := lastSpan(t, rec, func() {
		if _, _, err := db.RawQueryRows(context.Background(), d, nil, "select 'a letter from Alice' as note from letters", nil); err != nil {
			t.Fatal(err)
		}
	})
	if got := spanAttribute(s, "db.sql.table"); got != "letters" {
		t.Errorf("db.sql.table %q, want letters", got)
	}
}

// BUG-166: sqlx puts all the arguments into the error of a named parameter
// that is missing.
func TestAMissingNamedParameterPutsNoArgumentIntoTheSpan(t *testing.T) {
	rec := recordSpans(t)
	d, _ := fakesql.Open("postgres", nil)
	defer func() { _ = d.Close() }()
	var err error
	s := lastSpan(t, rec, func() {
		_, _, err = base.BaseQueryRows2(context.Background(), d, "select id from users where email = :email and id = :id", utils.JSON{"email": spanSecret}, nil)
	})
	if err == nil || !strings.Contains(err.Error(), "could not find name id") {
		t.Fatalf("error %v, want the missing name", err)
	}
	if text := spanText(s); strings.Contains(text, spanSecret) {
		t.Errorf("the span holds an argument:\n%s", text)
	}
	if got, want := spanAttribute(s, "db.statement"), "select id from users where email = :email and id = :id"; got != want {
		t.Errorf("db.statement %q, want %q", got, want)
	}
}

// A call that succeeds leaves the status unset.
func TestADatabaseCallThatSucceedsHasNoStatus(t *testing.T) {
	rec := recordSpans(t)
	d, _ := fakesql.Open("postgres", nil)
	defer func() { _ = d.Close() }()
	for _, c := range dbCalls() {
		s := lastSpan(t, rec, func() {
			if err := c.run(context.Background(), d, "select id from users"); err != nil {
				t.Fatalf("%s: %v", c.name, err)
			}
		})
		if st := s.Status(); st.Code != codes.Unset || st.Description != "" {
			t.Errorf("%s: span status %v %q, want none", c.name, st.Code, st.Description)
		}
	}
}

// BUG-166: some statements take a word without quotes, or a text in double
// quotes, as a value.
func TestAValueWithoutSingleQuotesIsNotInTheSpan(t *testing.T) {
	rec := recordSpans(t)
	for _, tc := range []struct{ engine, query string }{
		{"postgres", "SET app.user_email = alice"},
		{"postgres", "SET app.user_email TO alice"},
		{"postgres", "SET SESSION AUTHORIZATION alice"},
		{"mysql", "SET @user_email = alice"},
		{"oracle", "ALTER SESSION SET x = alice"},
		{"sqlserver", "p alice"},
		{"sqlserver", `select id from users where email = "alice"`},
	} {
		d, _ := fakesql.Open(tc.engine, func(string, []driver.NamedValue) fakesql.Result {
			return fakesql.Result{Err: fmt.Errorf("refused: %s", tc.query)}
		})
		for _, c := range dbCalls() {
			s := lastSpan(t, rec, func() {
				if err := c.run(context.Background(), d, tc.query); err == nil {
					t.Fatalf("%s: %q succeeded, want an error", c.name, tc.query)
				}
			})
			if text := spanText(s); strings.Contains(text, "alice") {
				t.Errorf("%s of %s: the span holds the value of %q:\n%s", c.name, tc.engine, tc.query, text)
			}
		}
		_ = d.Close()
	}
}
