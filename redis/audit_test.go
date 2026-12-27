package redis

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-098: an error from Set, Get, GetEx or MustGet names the Redis and the
// key, never the stored value. The trace span gets another text, without the key
// (span_status_test.go).
func TestRedisErrorsCarryNoValue(t *testing.T) {
	const secret = "session-secret-4711"
	ctx := context.Background()

	srv := newFakeACLServer(t, map[string]string{"user-a": "pw-a"})
	var mu sync.Mutex
	providerErr := error(nil)
	r := &DXRedis{
		NameId: "values", IsConfigured: true, Address: srv.addr(), Context: ctx,
		CredentialProvider: func(ctx context.Context) (string, string, error) {
			mu.Lock()
			defer mu.Unlock()
			return "user-a", "pw-a", providerErr
		},
	}
	if err := r.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = r.Disconnect() })

	// A value that cannot be marshalled: the error used to print the map.
	err := r.Set(ctx, "k", utils.JSON{"token": secret, "bad": make(chan int)}, 0)
	if err == nil {
		t.Fatal("Set of a value holding a channel succeeded")
	}
	if strings.Contains(err.Error(), secret) {
		t.Errorf("Set's marshal error holds the value: %v", err)
	}
	if !strings.Contains(err.Error(), "values") || !strings.Contains(err.Error(), "k") {
		t.Errorf("Set's marshal error does not name the Redis and the key: %v", err)
	}

	// A stored value that is not a JSON object: the error used to print its bytes.
	stored := `"` + secret + `"`
	if err := r.Connection.Set(ctx, "raw", stored, 0).Err(); err != nil {
		t.Fatalf("raw SET: %v", err)
	}
	asBytes := strings.Trim(fmt.Sprint([]byte(stored)), "[]")[:16]
	for name, get := range map[string]func() (utils.JSON, error){
		"Get":     func() (utils.JSON, error) { return r.Get(ctx, "raw") },
		"MustGet": func() (utils.JSON, error) { return r.MustGet(ctx, "raw") },
	} {
		_, err := get()
		if err == nil {
			t.Fatalf("%s of a JSON string as an object succeeded", name)
		}
		if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), asBytes) {
			t.Errorf("%s's decode error holds the value: %v", name, err)
		}
		if !strings.Contains(err.Error(), "raw") {
			t.Errorf("%s's decode error does not name the key: %v", name, err)
		}
	}

	// A failed SET on the server side: the error used to print the value too.
	mu.Lock()
	providerErr = context.DeadlineExceeded
	mu.Unlock()
	srv.RemoveUser("user-a")
	err = r.Set(ctx, "k2", utils.JSON{"token": secret}, 0)
	if err == nil {
		t.Fatal("Set after the user was removed and the provider fails succeeded")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("Set's server error holds the value: %v", err)
	}
}

// BUG-100: an operation on a Redis that is not connected returned a nil
// pointer panic; it returns an error naming the Redis.
func TestRedisOperationsWhenNotConnected(t *testing.T) {
	r := &DXRedis{NameId: "never-connected"}
	ctx := context.Background()
	ops := map[string]func() error{
		"Ping":    func() error { return r.Ping(ctx) },
		"Set":     func() error { return r.Set(ctx, "k", utils.JSON{"a": 1}, 0) },
		"Get":     func() error { _, err := r.Get(ctx, "k"); return err },
		"GetEx":   func() error { _, err := r.GetEx(ctx, "k", 0); return err },
		"MustGet": func() error { _, err := r.MustGet(ctx, "k"); return err },
		"Delete":  func() error { return r.Delete(ctx, "k") },
	}
	for name, op := range ops {
		func() {
			defer func() {
				if p := recover(); p != nil {
					t.Fatalf("%s on a Redis that is not connected panicked: %v", name, p)
				}
			}()
			err := op()
			if err == nil || !strings.Contains(err.Error(), "REDIS_NOT_CONNECTED") || !strings.Contains(err.Error(), "never-connected") {
				t.Fatalf("%s: want REDIS_NOT_CONNECTED naming the Redis, got %v", name, err)
			}
		}()
	}
}
