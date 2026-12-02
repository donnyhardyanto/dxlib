package databases

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/base"
)

// closedAddress is a loopback address nothing listens on.
func closedAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func TestCredentialProviderAskedForEachConnectionAndErrorsHoldNoSecret(t *testing.T) {
	var calls atomic.Int32
	d := &DXDatabase{
		NameId:            "provider-test",
		IsConfigured:      true,
		DatabaseType:      base.DXDatabaseTypePostgreSQL,
		Address:           closedAddress(t),
		DatabaseName:      "app",
		ConnectionOptions: "sslmode=disable connect_timeout=2",
		CredentialProvider: func(ctx context.Context) (string, string, error) {
			calls.Add(1)
			return "", "", fmt.Errorf("lease not ready")
		},
	}
	d.NonSensitiveConnectionString = d.GetNonSensitiveConnectionString()
	err := d.Connect()
	if err == nil {
		t.Fatal("Connect succeeded with a provider that fails")
	}
	if calls.Load() == 0 {
		t.Fatal("the provider was not asked for the connection's credentials")
	}
	if !strings.Contains(err.Error(), "credential provider") || !strings.Contains(err.Error(), "provider-test") {
		t.Fatalf("error does not name the database and the provider: %v", err)
	}
	if strings.Contains(d.ConnectionString, "user=") || strings.Contains(d.ConnectionString, "password=") {
		t.Fatalf("connection string holds credentials although a provider supplies them: %q", d.ConnectionString)
	}
	_ = d.Disconnect()
	if d.PgxPool != nil {
		d.PgxPool.Close()
	}

	// A provider that returns a password: the failure (nothing listens)
	// must not carry it.
	d2 := &DXDatabase{
		NameId:            "provider-test-2",
		IsConfigured:      true,
		DatabaseType:      base.DXDatabaseTypePostgreSQL,
		Address:           closedAddress(t),
		DatabaseName:      "app",
		ConnectionOptions: "sslmode=disable connect_timeout=2",
		CredentialProvider: func(ctx context.Context) (string, string, error) {
			return "app-user", "pw-never-in-errors", nil
		},
	}
	err = d2.Connect()
	if err == nil {
		t.Fatal("Connect succeeded with nothing listening")
	}
	if strings.Contains(err.Error(), "pw-never-in-errors") {
		t.Fatalf("error holds the password: %v", err)
	}
	if d2.PgxPool != nil {
		d2.PgxPool.Close()
	}
}

func TestCredentialProviderRefusedForOtherEngines(t *testing.T) {
	d := &DXDatabase{
		NameId:       "mariadb-test",
		IsConfigured: true,
		DatabaseType: base.DXDatabaseTypeMariaDB,
		Address:      "127.0.0.1:3306",
		DatabaseName: "app",
		CredentialProvider: func(ctx context.Context) (string, string, error) {
			return "u", "p", nil
		},
	}
	err := d.Connect()
	if err == nil || !strings.Contains(err.Error(), "PostgreSQL only") {
		t.Fatalf("want a refusal naming PostgreSQL only, got %v", err)
	}
}

func TestRotateCredentialsNeedsAProviderAndIsANoOpBeforeConnect(t *testing.T) {
	d := &DXDatabase{NameId: "x", DatabaseType: base.DXDatabaseTypePostgreSQL}
	if err := d.RotateCredentials(); err == nil {
		t.Fatal("RotateCredentials without a provider succeeded")
	}
	d.CredentialProvider = func(ctx context.Context) (string, string, error) { return "u", "p", nil }
	if err := d.RotateCredentials(); err != nil {
		t.Fatalf("RotateCredentials before Connect: %v", err)
	}
}

// The PostgreSQL test runs only when DXLIB_PG_IT=1. It starts postgres:18.7
// in a container, connects with a provider that hands out role a, keeps a
// query running on a's connection, makes a unable to log in (a lease that
// ended), switches the provider to role b and rotates. The running query must
// finish, and the next connection must be b's. DXLIB_PG_PODMAN names the
// podman command (default "podman"; it may hold several words).
const postgresImage = "docker.io/library/postgres:18.7"

func pgPodman(t *testing.T, args ...string) string {
	t.Helper()
	cmd := strings.Fields(os.Getenv("DXLIB_PG_PODMAN"))
	if len(cmd) == 0 {
		cmd = []string{"podman"}
	}
	out, err := exec.Command(cmd[0], append(cmd[1:], args...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", strings.Join(cmd, " "), strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestPostgresCredentialRotationKeepsRequestsInFlight(t *testing.T) {
	if os.Getenv("DXLIB_PG_IT") != "1" {
		t.Skip("DXLIB_PG_IT=1 runs the PostgreSQL container test")
	}
	name := fmt.Sprintf("dxlib-pg-rotate-%d", os.Getpid())
	pgPodman(t, "run", "-d", "--rm", "--name", name, "-p", "127.0.0.1::5432",
		"-e", "POSTGRES_PASSWORD=admin-test-only", postgresImage)
	t.Cleanup(func() { pgPodman(t, "rm", "-f", name) })
	addr := strings.TrimSpace(strings.Split(pgPodman(t, "port", name, "5432/tcp"), "\n")[0])

	admin := func(q string) {
		t.Helper()
		pgPodman(t, "exec", name, "psql", "-v", "ON_ERROR_STOP=1", "-U", "postgres", "-c", q)
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		cmd := strings.Fields(os.Getenv("DXLIB_PG_PODMAN"))
		if len(cmd) == 0 {
			cmd = []string{"podman"}
		}
		err := exec.Command(cmd[0], append(cmd[1:], "exec", name, "psql", "-U", "postgres", "-c", "select 1")...).Run()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("postgres did not answer within 60s: %v\n%s", err, pgPodman(t, "logs", name))
		}
		time.Sleep(500 * time.Millisecond)
	}
	admin("CREATE ROLE role_a LOGIN PASSWORD 'pw-a'")
	admin("CREATE ROLE role_b LOGIN PASSWORD 'pw-b'")

	var mu sync.Mutex
	user, pass := "role_a", "pw-a"
	d := &DXDatabase{
		NameId:            "rotate-it",
		IsConfigured:      true,
		DatabaseType:      base.DXDatabaseTypePostgreSQL,
		Address:           addr,
		DatabaseName:      "postgres",
		ConnectionOptions: "sslmode=disable",
		PoolMaxOpenConns:  4,
		CredentialProvider: func(ctx context.Context) (string, string, error) {
			mu.Lock()
			defer mu.Unlock()
			return user, pass, nil
		},
	}
	d.NonSensitiveConnectionString = d.GetNonSensitiveConnectionString()
	if err := d.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = d.Disconnect() })

	currentUser := func() string {
		t.Helper()
		var u string
		if err := d.Connection.QueryRow("SELECT current_user").Scan(&u); err != nil {
			t.Fatalf("SELECT current_user: %v", err)
		}
		return u
	}
	if u := currentUser(); u != "role_a" {
		t.Fatalf("first connection is %q, want role_a", u)
	}

	// A transaction in flight on role_a's connection.
	tx, err := d.Connection.BeginTx(context.Background(), &sql.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var inTx string
	if err := tx.QueryRow("SELECT current_user").Scan(&inTx); err != nil || inTx != "role_a" {
		t.Fatalf("in the transaction: %q, %v", inTx, err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := tx.Exec("SELECT pg_sleep(1.5)")
		if err == nil {
			err = tx.Commit()
		}
		done <- err
	}()
	time.Sleep(300 * time.Millisecond)

	// The lease of role_a ends: it can no longer log in. The provider hands
	// out role_b and the pool is told.
	admin("ALTER ROLE role_a NOLOGIN")
	mu.Lock()
	user, pass = "role_b", "pw-b"
	mu.Unlock()
	if err := d.RotateCredentials(); err != nil {
		t.Fatal(err)
	}

	if u := currentUser(); u != "role_b" {
		t.Fatalf("connection after rotation is %q, want role_b", u)
	}
	if err := <-done; err != nil {
		t.Fatalf("the transaction in flight during the rotation failed: %v", err)
	}
	for i := 0; i < 5; i++ {
		if u := currentUser(); u != "role_b" {
			t.Fatalf("query %d after rotation ran as %q, want role_b", i, u)
		}
	}
}
