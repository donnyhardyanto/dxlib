package redis

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// fakeACLServer speaks enough RESP for these tests: AUTH (password, or user
// and password), SELECT, PING, GET and SET. Every command but AUTH needs an
// authenticated connection, as a server with ACL users does. RemoveUser drops
// the user's connections, as ACL DELUSER does.
type fakeACLServer struct {
	ln    net.Listener
	mu    sync.Mutex
	users map[string]string // user -> password; "default" for password-only AUTH
	conns map[net.Conn]string
	data  map[string]string // "db/key" -> value
	log   []string          // "<conn id> <user> <COMMAND> <first arg>"
	wg    sync.WaitGroup
}

func newFakeACLServer(t *testing.T, users map[string]string) *fakeACLServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeACLServer{ln: ln, users: users, conns: map[net.Conn]string{}, data: map[string]string{}}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		id := 0
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			id++
			s.mu.Lock()
			s.conns[c] = ""
			s.mu.Unlock()
			s.wg.Add(1)
			go func(c net.Conn, id int) { defer s.wg.Done(); s.serve(c, id) }(c, id)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		s.mu.Lock()
		for c := range s.conns {
			_ = c.Close()
		}
		s.mu.Unlock()
		s.wg.Wait()
	})
	return s
}

func (s *fakeACLServer) addr() string { return s.ln.Addr().String() }

func (s *fakeACLServer) SetUser(user, password string) {
	s.mu.Lock()
	s.users[user] = password
	s.mu.Unlock()
}

func (s *fakeACLServer) RemoveUser(user string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.users, user)
	for c, u := range s.conns {
		if u == user {
			_ = c.Close()
		}
	}
}

func (s *fakeACLServer) Log() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.log...)
}

func readCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("not an array: %q", line)
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		h, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		l, err := strconv.Atoi(strings.TrimRight(h, "\r\n")[1:])
		if err != nil {
			return nil, err
		}
		b := make([]byte, l+2)
		if _, err := io.ReadFull(r, b); err != nil {
			return nil, err
		}
		args = append(args, string(b[:l]))
	}
	return args, nil
}

func (s *fakeACLServer) serve(c net.Conn, id int) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		_ = c.Close()
	}()
	r := bufio.NewReader(c)
	db := 0
	for {
		args, err := readCommand(r)
		if err != nil {
			return
		}
		cmd := strings.ToUpper(args[0])
		s.mu.Lock()
		user := s.conns[c]
		first := ""
		if len(args) > 1 && cmd != "AUTH" {
			first = args[1]
		}
		if cmd == "AUTH" && len(args) == 3 {
			first = args[1]
		}
		s.log = append(s.log, fmt.Sprintf("%d %s %s %s", id, user, cmd, first))
		var reply string
		switch {
		case cmd == "AUTH":
			u, p := "default", args[len(args)-1]
			if len(args) == 3 {
				u = args[1]
			}
			if want, ok := s.users[u]; ok && want == p {
				s.conns[c] = u
				reply = "+OK\r\n"
			} else {
				reply = "-WRONGPASS invalid username-password pair or user is disabled.\r\n"
			}
		case user == "":
			reply = "-NOAUTH Authentication required.\r\n"
		case cmd == "SELECT":
			db, _ = strconv.Atoi(args[1])
			reply = "+OK\r\n"
		case cmd == "PING":
			reply = "+PONG\r\n"
		case cmd == "SET":
			s.data[fmt.Sprintf("%d/%s", db, args[1])] = args[2]
			reply = "+OK\r\n"
		case cmd == "GET":
			if v, ok := s.data[fmt.Sprintf("%d/%s", db, args[1])]; ok {
				reply = fmt.Sprintf("$%d\r\n%s\r\n", len(v), v)
			} else {
				reply = "$-1\r\n"
			}
		default:
			reply = "-ERR unknown command\r\n"
		}
		s.mu.Unlock()
		if _, err := io.WriteString(c, reply); err != nil {
			return
		}
	}
}

// Each connection authenticates with what the provider returns at that
// moment, then selects the database; when the old user is removed (its lease
// ended), the next command runs on a new connection with the new user and
// does not fail.
func TestRedisCredentialProviderAuthThenSelectAndSwapOnRevocation(t *testing.T) {
	srv := newFakeACLServer(t, map[string]string{"user-a": "pw-a"})
	var mu sync.Mutex
	user, pass := "user-a", "pw-a"
	r := &DXRedis{
		NameId: "provider", IsConfigured: true, Address: srv.addr(), DatabaseIndex: 2,
		Context: context.Background(),
		CredentialProvider: func(ctx context.Context) (string, string, error) {
			mu.Lock()
			defer mu.Unlock()
			return user, pass, nil
		},
	}
	if err := r.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = r.Disconnect() })
	ctx := context.Background()
	if err := r.Connection.Set(ctx, "k", "v1", 0).Err(); err != nil {
		t.Fatalf("SET as user-a: %v", err)
	}

	// Per connection: AUTH first, then SELECT 2, before anything else.
	seen := map[string][]string{}
	for _, l := range srv.Log() {
		f := strings.Fields(l)
		seen[f[0]] = append(seen[f[0]], strings.Join(f[1:], " "))
	}
	for id, cmds := range seen {
		if len(cmds) < 2 || cmds[0] != "AUTH user-a" || cmds[1] != "user-a SELECT 2" {
			t.Fatalf("connection %s did not start with AUTH user-a then SELECT 2: %v", id, cmds)
		}
	}

	srv.SetUser("user-b", "pw-b")
	mu.Lock()
	user, pass = "user-b", "pw-b"
	mu.Unlock()
	srv.RemoveUser("user-a")

	got, err := r.Connection.Get(ctx, "k").Result()
	if err != nil {
		t.Fatalf("GET after user-a was removed: %v", err)
	}
	if got != "v1" {
		t.Fatalf("GET = %q, want v1 (same database 2)", got)
	}
	ranAsB := false
	for _, l := range srv.Log() {
		if strings.HasSuffix(l, "user-b GET k") {
			ranAsB = true
		}
	}
	if !ranAsB {
		t.Fatalf("the GET did not run as user-b:\n%s", strings.Join(srv.Log(), "\n"))
	}
}

func TestRedisCredentialProviderPasswordOnlyAndFailures(t *testing.T) {
	srv := newFakeACLServer(t, map[string]string{"default": "only-pw"})
	r := &DXRedis{
		NameId: "pwonly", IsConfigured: true, Address: srv.addr(), Context: context.Background(),
		CredentialProvider: func(ctx context.Context) (string, string, error) { return "", "only-pw", nil },
	}
	if err := r.Connect(); err != nil {
		t.Fatalf("Connect with a password-only credential: %v", err)
	}
	_ = r.Disconnect()

	wrong := &DXRedis{
		NameId: "wrong", IsConfigured: true, Address: srv.addr(), Context: context.Background(),
		CredentialProvider: func(ctx context.Context) (string, string, error) { return "", "pw-never-in-errors", nil },
	}
	err := wrong.Connect()
	if err == nil {
		t.Fatal("Connect with a wrong password succeeded")
	}
	if strings.Contains(err.Error(), "pw-never-in-errors") {
		t.Fatalf("error holds the password: %v", err)
	}
	if !strings.Contains(err.Error(), "AUTH") || !strings.Contains(err.Error(), "wrong") {
		t.Fatalf("error does not name the AUTH and the Redis: %v", err)
	}

	failing := &DXRedis{
		NameId: "failing", IsConfigured: true, Address: srv.addr(), Context: context.Background(),
		CredentialProvider: func(ctx context.Context) (string, string, error) { return "", "", fmt.Errorf("lease not ready") },
	}
	err = failing.Connect()
	if err == nil || !strings.Contains(err.Error(), "credential provider") {
		t.Fatalf("want an error naming the credential provider, got %v", err)
	}
}

func TestRedisCredentialProviderRefusedWithSentinel(t *testing.T) {
	r := &DXRedis{
		NameId: "sentinel", IsConfigured: true, Context: context.Background(),
		HasSentinel: true, SentinelMasterName: "m", SentinelAddresses: []string{"127.0.0.1:1"},
		CredentialProvider: func(ctx context.Context) (string, string, error) { return "u", "p", nil },
	}
	err := r.Connect()
	if err == nil || !strings.Contains(err.Error(), "single node only") {
		t.Fatalf("want a refusal naming single node only, got %v", err)
	}
}
