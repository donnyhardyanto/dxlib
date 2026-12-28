package databases

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
)

// pgServer speaks enough of the PostgreSQL protocol to sign in, answer a ping
// and run an empty transaction.
type pgServer struct {
	net.Listener
	accepted atomic.Int32
	// onPing, when set, is called before a ping is answered.
	onPing atomic.Pointer[func()]
	hangUp bool // close each connection 500 ms after it is accepted
}

func newPGServer(t *testing.T, hangUp bool) *pgServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &pgServer{Listener: listener, hangUp: hangUp}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			c, err := listener.Accept()
			if err != nil {
				return
			}
			s.accepted.Add(1)
			go s.serve(c)
		}
	}()
	return s
}

func (s *pgServer) serve(c net.Conn) {
	defer func() { _ = c.Close() }()
	if s.hangUp {
		time.Sleep(500 * time.Millisecond)
		return
	}
	backend := pgproto3.NewBackend(c, c)
	if _, err := backend.ReceiveStartupMessage(); err != nil {
		return
	}
	backend.Send(&pgproto3.AuthenticationOk{})
	status := byte('I')
	for {
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: status})
		if backend.Flush() != nil {
			return
		}
		message, err := backend.Receive()
		if err != nil {
			return
		}
		query, ok := message.(*pgproto3.Query)
		if !ok {
			return
		}
		switch query.String {
		case "begin":
			status = 'T'
			backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("BEGIN")})
		case "commit":
			status = 'I'
			backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("COMMIT")})
		default:
			if f := s.onPing.Load(); f != nil {
				(*f)()
			}
			backend.Send(&pgproto3.EmptyQueryResponse{})
		}
	}
}

func pgDatabase(t *testing.T, address string) *DXDatabase {
	t.Helper()
	d := &DXDatabase{NameId: "reconnect", DatabaseType: base.DXDatabaseTypePostgreSQL, Address: address,
		UserName: "u", UserPassword: "p", DatabaseName: "d", ConnectionOptions: "sslmode=disable connect_timeout=5"}
	var err error
	if d.ConnectionString, err = d.GetConnectionString(); err != nil {
		t.Fatal(err)
	}
	return d
}

// connected is a handle with an open pool. Its Connected is set to false by
// the tests, as a failed ping does.
func connected(t *testing.T, s *pgServer) *DXDatabase {
	t.Helper()
	d := pgDatabase(t, s.Addr().String())
	if err := d.Connect(); err != nil {
		t.Fatal(err)
	}
	return d
}

func waitClosed(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); pool.Ping(context.Background()) == nil; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the pool of before is still open")
		}
	}
}

func inTime(t *testing.T, what string, f func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s does not return", what)
	}
}

// BUG-191: nothing refers to the replaced pool any more, so Connect closes it.
func TestConnectClosesThePoolItReplaces(t *testing.T) {
	d := connected(t, newPGServer(t, false))
	old := d.PgxPool
	d.Connected = false
	if err := d.Connect(); err != nil {
		t.Fatal(err)
	}
	if d.PgxPool == old {
		t.Fatal("the pool was not replaced")
	}
	waitClosed(t, old)
	if err := d.CheckConnection(); err != nil {
		t.Errorf("the new pool: %v", err)
	}
}

// A request that holds a transaction of the old pool can be the one that
// connects again. pgxpool closes only when that connection is back, so Connect
// must not wait for it.
func TestConnectDoesNotWaitForATransactionOfTheOldPool(t *testing.T) {
	d := connected(t, newPGServer(t, false))
	old := d.PgxPool
	tx, err := d.Connection.BeginTxx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	d.Connected = false
	inTime(t, "Connect", func() {
		if err := d.Connect(); err != nil {
			t.Error(err)
		}
	})
	if err := tx.Commit(); err != nil {
		t.Errorf("the transaction that was open: %v", err)
	}
	waitClosed(t, old)
}

// A failed attempt leaves the pool of before in place, so another request that
// uses it does not find a closed pool or none.
func TestAFailedConnectKeepsThePoolOfBefore(t *testing.T) {
	s := newPGServer(t, false)
	d := connected(t, s)
	defer func() { _ = d.Disconnect() }()
	oldConnection, oldPool := d.Connection, d.PgxPool
	_ = s.Close()
	d.Connected = false
	if err := d.Connect(); err == nil {
		t.Fatal("Connect to a closed port succeeded")
	}
	if d.Connection != oldConnection || d.PgxPool != oldPool {
		t.Fatal("the failed attempt replaced the pool")
	}
	if err := oldPool.Ping(context.Background()); err != nil {
		t.Errorf("the pool of before: %v", err)
	}
}

// BUG-191: many requests see the lost connection at the same time. One of them
// connects and the others take its result; each does not open its own pool.
func TestCallersThatConnectAtTheSameTimeShareOneAttempt(t *testing.T) {
	const callers = 20
	for name, hangUp := range map[string]bool{"connects": false, "fails": true} {
		t.Run(name, func(t *testing.T) {
			s := newPGServer(t, hangUp)
			d := pgDatabase(t, s.Addr().String())
			var wg sync.WaitGroup
			start := make(chan struct{})
			for range callers {
				wg.Go(func() {
					<-start
					if err := d.Connect(); (err != nil) != hangUp {
						t.Errorf("Connect: %v", err)
					}
				})
			}
			close(start)
			wg.Wait()
			// database/sql tries a connection that breaks at most three times.
			if n := s.accepted.Load(); n > 3 {
				t.Errorf("%d callers made %d connections, want those of one attempt (at most 3)", callers, n)
			}
		})
	}
}

// OnCannotConnect may call Connect again, for example after it changed the
// address.
func TestOnCannotConnectCanConnectAgain(t *testing.T) {
	d := pgDatabase(t, "127.0.0.1:1")
	calls := 0
	d.OnCannotConnect = func(d *DXDatabase, _ error) {
		if calls++; calls == 1 {
			_ = d.Connect()
		}
	}
	inTime(t, "Connect", func() { _ = d.Connect() })
	if calls != 2 {
		t.Errorf("OnCannotConnect calls: got %d, want 2", calls)
	}
}

// BUG-191: a ping of the replaced pool that fails late says nothing about the
// new pool. If it marked the handle as lost, the next request would close a
// good pool.
func TestALatePingOfTheOldPoolDoesNotMarkTheNewOneAsLost(t *testing.T) {
	s := newPGServer(t, false)
	d := connected(t, s)
	pinged, replaced := make(chan struct{}), make(chan struct{})
	var once sync.Once
	hold := func() {
		first := false
		once.Do(func() { first = true; close(pinged) })
		if first {
			<-replaced
		}
	}
	s.onPing.Store(&hold)
	result := make(chan error, 1)
	go func() { result <- d.CheckConnection() }()
	<-pinged
	d.Connected = false
	if err := d.Connect(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond) // the ping waits one second at most
	close(replaced)
	if err := <-result; err == nil {
		t.Fatal("the ping of the old pool did not fail; the test does not reach the case")
	}
	if !d.Connected {
		t.Error("the new pool is marked as lost")
	}
}

// BUG-191: Disconnect also closes the pool when the last ping failed.
func TestDisconnectAfterALostConnectionClosesThePool(t *testing.T) {
	d := connected(t, newPGServer(t, false))
	old := d.PgxPool
	d.Connected = false
	if err := d.Disconnect(); err != nil {
		t.Fatal(err)
	}
	if d.Connection != nil || d.PgxPool != nil {
		t.Error("the handle still refers to the pool")
	}
	waitClosed(t, old)
}

// BUG-191: a request that took the pool just before it was replaced gets one
// of these errors before anything was sent, so its statement can run again.
func TestAClosedPoolIsAConnectionError(t *testing.T) {
	d := connected(t, newPGServer(t, false))
	connection, pool := d.Connection, d.PgxPool
	pool.Close()
	poolErr := connection.Ping()
	_ = connection.Close()
	for name, err := range map[string]error{"pgxpool": poolErr, "database/sql": connection.Ping()} {
		if err == nil || !db.IsConnectionError(err) {
			t.Errorf("%s: a closed pool is no connection error: %v", name, err)
		}
	}
	if db.IsConnectionError(errors.New("ERROR: relation \"closed_pools\" does not exist")) {
		t.Error("an error of a statement counts as a connection error")
	}
}
