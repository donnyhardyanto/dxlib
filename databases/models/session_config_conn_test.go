package models

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
)

// sessionDriver is a database/sql driver that records each statement with
// the connection it ran on, so a test can see which connection a setting was
// made on and which one read it (BUG-146).
type sessionDriver struct {
	mu        sync.Mutex
	opened    int
	closed    map[int]bool
	calls     []sessionCall
	failClear bool
	// nullRead makes every query read one NULL, as SESSION_CONTEXT reads a
	// setting the session does not hold.
	nullRead bool
}

type sessionCall struct {
	conn  int
	query string
	args  []any
}

func (d *sessionDriver) Open(string) (driver.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.opened++
	return &sessionConn{d: d, id: d.opened}, nil
}

func (d *sessionDriver) record(conn int, q string, args []driver.NamedValue) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	c := sessionCall{conn: conn, query: q}
	for _, a := range args {
		c.args = append(c.args, a.Value)
	}
	d.calls = append(d.calls, c)
	if d.failClear && len(c.args) > 0 && c.args[len(c.args)-1] == nil {
		return errors.New("clear refused")
	}
	return nil
}

type sessionConn struct {
	d  *sessionDriver
	id int
}

func (c *sessionConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not used") }
func (c *sessionConn) Begin() (driver.Tx, error)           { return nil, errors.New("not used") }
func (c *sessionConn) Close() error {
	c.d.mu.Lock()
	defer c.d.mu.Unlock()
	if c.d.closed == nil {
		c.d.closed = map[int]bool{}
	}
	c.d.closed[c.id] = true
	return nil
}
func (c *sessionConn) ExecContext(_ context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	if err := c.d.record(c.id, q, args); err != nil {
		return nil, err
	}
	return driver.RowsAffected(0), nil
}
func (c *sessionConn) QueryContext(_ context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	if err := c.d.record(c.id, q, args); err != nil {
		return nil, err
	}
	return &sessionRows{null: c.d.nullRead}, nil
}

type sessionRows struct{ done, null bool }

func (r *sessionRows) Columns() []string { return []string{"v"} }
func (r *sessionRows) Close() error      { return nil }
func (r *sessionRows) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	if r.null {
		dest[0] = nil
		return nil
	}
	dest[0] = "value"
	return nil
}

var sessionDriverSeq int

func openSessionDB(t *testing.T, d *sessionDriver) *sql.DB {
	t.Helper()
	sessionDriverSeq++
	name := fmt.Sprintf("dxlib-models-session-%d", sessionDriverSeq)
	sql.Register(name, d)
	db, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// BUG-146: the settings, every statement fn runs and the clearing all run on
// one connection, while the pool has others; the clearing binds NULL.
func TestWithSessionConfigHoldsOneConnection(t *testing.T) {
	ctx := context.Background()
	for _, dbType := range []base.DXDatabaseType{base.DXDatabaseTypePostgreSQL, base.DXDatabaseTypeSQLServer, base.DXDatabaseTypeMariaDB, base.DXDatabaseTypeOracle} {
		t.Run(dbType.String(), func(t *testing.T) {
			d := &sessionDriver{}
			db := openSessionDB(t, d)
			// The pool has a connection open and idle, which
			// WithSessionConfig takes.
			idle, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := idle.Close(); err != nil {
				t.Fatal(err)
			}

			settings := map[string]string{"app.hash_salt": "salt", "app.encryption_key": "key"}
			var read string
			err = WithSessionConfig(ctx, db, dbType, settings, func(conn *sql.Conn) error {
				// A statement on db meanwhile takes another connection.
				if _, err := db.ExecContext(ctx, "SELECT 1"); err != nil {
					return err
				}
				var err error
				read, err = GetSessionConfig(ctx, conn, dbType, "app.encryption_key")
				return err
			})
			if err != nil {
				t.Fatalf("WithSessionConfig: %v", err)
			}
			if read != "value" {
				t.Errorf("GetSessionConfig read %q; want the driver's row", read)
			}

			var held int
			var sets, clears, gets int
			for _, c := range d.calls {
				if c.query == "SELECT 1" {
					continue
				}
				if held == 0 {
					held = c.conn
				}
				if c.conn != held {
					t.Errorf("%q ran on connection %d; want every session statement on %d", c.query, c.conn, held)
				}
				switch {
				case strings.Contains(c.query, "SESSION_CONTEXT") || strings.Contains(c.query, "current_setting") || strings.Contains(c.query, "SYS_CONTEXT") || strings.HasPrefix(c.query, "SELECT @"):
					gets++
				case c.args[len(c.args)-1] == nil:
					clears++
				default:
					sets++
				}
			}
			if sets != 2 || gets != 1 || clears != 2 {
				t.Errorf("sets %d, reads %d, clears %d; want 2, 1, 2: %+v", sets, gets, clears, d.calls)
			}
			for _, c := range d.calls {
				if c.query == "SELECT 1" && c.conn == held {
					t.Errorf("a statement on db ran on the held connection %d", held)
				}
			}
			if d.closed[held] {
				t.Errorf("connection %d was closed; want it back in the pool once cleared", held)
			}
		})
	}
}

// BUG-146: when clearing fails the connection is closed, never given back to
// the pool still holding the settings, and the error says so; an error of fn
// is returned and the settings are still cleared.
func TestWithSessionConfigDiscardsAConnectionItCannotClear(t *testing.T) {
	ctx := context.Background()
	d := &sessionDriver{failClear: true}
	db := openSessionDB(t, d)
	err := WithSessionConfig(ctx, db, base.DXDatabaseTypePostgreSQL, map[string]string{"app.encryption_key": "key"}, func(*sql.Conn) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "could not be cleared") || !strings.Contains(err.Error(), "clear refused") {
		t.Fatalf("err = %v; want the clearing failure named", err)
	}
	if !d.closed[1] {
		t.Errorf("connection 1 was not closed after clearing failed")
	}

	d = &sessionDriver{}
	db = openSessionDB(t, d)
	fnErr := errors.New("fn failed")
	err = WithSessionConfig(ctx, db, base.DXDatabaseTypeMariaDB, map[string]string{"app.encryption_key": "key"}, func(*sql.Conn) error { return fnErr })
	if !errors.Is(err, fnErr) {
		t.Fatalf("err = %v; want fn's error", err)
	}
	if n := len(d.calls); n != 2 || d.calls[1].args[0] != nil {
		t.Errorf("calls %+v; want the set and then the clear to NULL", d.calls)
	}
}

// An invalid key or an unknown engine is refused before a connection is
// taken.
func TestWithSessionConfigRefusesBeforeTakingAConnection(t *testing.T) {
	ctx := context.Background()
	d := &sessionDriver{}
	db := openSessionDB(t, d)
	called := false
	fn := func(*sql.Conn) error { called = true; return nil }
	if err := WithSessionConfig(ctx, db, base.DXDatabaseTypeMariaDB, map[string]string{"app key; DROP": "v"}, fn); err == nil {
		t.Errorf("an invalid key was accepted")
	}
	if err := WithSessionConfig(ctx, db, base.DXDatabaseType(99), map[string]string{"app.key": "v"}, fn); err == nil {
		t.Errorf("an unknown engine was accepted")
	}
	if called || d.opened != 0 {
		t.Errorf("fn called %v, connections opened %d; want neither", called, d.opened)
	}
}
