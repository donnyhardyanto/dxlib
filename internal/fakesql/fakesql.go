// Package fakesql is a database/sql driver for tests. It runs no SQL: it
// records every statement and its arguments, and answers each one from a
// handler the test supplies. Tests use it to check the SQL a builder emits and
// the values it binds, per dialect, without a live database.
package fakesql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"sync"

	"github.com/jmoiron/sqlx"
)

// Call is one statement the driver received.
type Call struct {
	Query string
	Args  []driver.NamedValue
}

// ArgValues returns the bound values in order.
func (c Call) ArgValues() []any {
	out := make([]any, len(c.Args))
	for i, a := range c.Args {
		out[i] = a.Value
	}
	return out
}

// Result is what the handler answers for one statement.
type Result struct {
	Columns []string
	Rows    [][]driver.Value
	// RowsErr is returned by the result set after Rows are read, as a broken
	// connection mid-stream would be.
	RowsErr error
	// Err fails the statement itself.
	Err          error
	RowsAffected int64
	LastInsertID int64
}

// Handler answers a statement.
type Handler func(query string, args []driver.NamedValue) Result

// Recorder holds the calls and the transaction outcome settings.
type Recorder struct {
	mu        sync.Mutex
	calls     []Call
	Handler   Handler
	CommitErr error
	Commits   int
	Rollbacks int
}

// Calls returns a copy of the recorded statements.
func (r *Recorder) Calls() []Call {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Call(nil), r.calls...)
}

func (r *Recorder) record(q string, args []driver.NamedValue) Result {
	r.mu.Lock()
	r.calls = append(r.calls, Call{Query: q, Args: append([]driver.NamedValue(nil), args...)})
	h := r.Handler
	r.mu.Unlock()
	if h == nil {
		return Result{}
	}
	return h(q, args)
}

// Open returns an sqlx.DB on a fresh recorder. driverName is the name sqlx
// reports from DriverName(), which selects the dialect: "postgres", "oracle",
// "sqlserver" or "mysql".
func Open(driverName string, h Handler) (*sqlx.DB, *Recorder) {
	r := &Recorder{Handler: h}
	return sqlx.NewDb(sql.OpenDB(connector{r}), driverName), r
}

type connector struct{ r *Recorder }

func (c connector) Connect(context.Context) (driver.Conn, error) { return &conn{r: c.r}, nil }
func (c connector) Driver() driver.Driver                        { return drv{} }

type drv struct{}

func (drv) Open(string) (driver.Conn, error) { return nil, driver.ErrSkip }

type conn struct{ r *Recorder }

func (c *conn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *conn) Close() error                        { return nil }
func (c *conn) Begin() (driver.Tx, error)           { return &tx{r: c.r}, nil }
func (c *conn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return &tx{r: c.r}, nil
}

// CheckNamedValue accepts every value as it is, so tests see exactly what the
// code under test bound.
func (c *conn) CheckNamedValue(*driver.NamedValue) error { return nil }

func (c *conn) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	res := c.r.record(q, args)
	if res.Err != nil {
		return nil, res.Err
	}
	return &rows{res: res}, nil
}

func (c *conn) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	res := c.r.record(q, args)
	if res.Err != nil {
		return nil, res.Err
	}
	return execResult{res}, nil
}

type execResult struct{ res Result }

func (r execResult) LastInsertId() (int64, error) { return r.res.LastInsertID, nil }
func (r execResult) RowsAffected() (int64, error) { return r.res.RowsAffected, nil }

type tx struct{ r *Recorder }

func (t *tx) Commit() error {
	t.r.mu.Lock()
	defer t.r.mu.Unlock()
	t.r.Commits++
	return t.r.CommitErr
}

func (t *tx) Rollback() error {
	t.r.mu.Lock()
	defer t.r.mu.Unlock()
	t.r.Rollbacks++
	return nil
}

type rows struct {
	res Result
	i   int
}

func (r *rows) Columns() []string { return r.res.Columns }
func (r *rows) Close() error      { return nil }
func (r *rows) Next(dest []driver.Value) error {
	if r.i < len(r.res.Rows) {
		copy(dest, r.res.Rows[r.i])
		r.i++
		return nil
	}
	if r.res.RowsErr != nil {
		return r.res.RowsErr
	}
	return io.EOF
}
