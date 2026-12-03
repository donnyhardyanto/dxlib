package simple

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	dxRedis "github.com/donnyhardyanto/dxlib/redis"
	"github.com/donnyhardyanto/dxlib/utils"
	goredis "github.com/go-redis/redis/v8"
)

type commandRecorder struct {
	mu       sync.Mutex
	commands []string
}

var errAnsweredByHook = errors.New("answered by the test hook")

func (h *commandRecorder) BeforeProcess(ctx context.Context, cmd goredis.Cmder) (context.Context, error) {
	h.mu.Lock()
	h.commands = append(h.commands, cmd.String())
	h.mu.Unlock()
	return ctx, errAnsweredByHook
}

func (h *commandRecorder) AfterProcess(ctx context.Context, cmd goredis.Cmder) error {
	if c, ok := cmd.(*goredis.StringCmd); ok {
		c.SetErr(nil)
		c.SetVal(`{"key":"svc","data":{}}`)
		return nil
	}
	return nil
}

func (h *commandRecorder) BeforeProcessPipeline(ctx context.Context, cmds []goredis.Cmder) (context.Context, error) {
	return ctx, nil
}

func (h *commandRecorder) AfterProcessPipeline(ctx context.Context, cmds []goredis.Cmder) error {
	return nil
}

func newRecordingRedis(t *testing.T) (*dxRedis.DXRedis, *commandRecorder) {
	client := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 100 * time.Millisecond})
	t.Cleanup(func() { _ = client.Close() })
	recorder := &commandRecorder{}
	client.AddHook(recorder)
	return &dxRedis.DXRedis{NameId: "test", Connection: client}, recorder
}

// Authenticate takes only a session key of the form Login makes (64 hex
// characters). It read, and set a TTL on, any key of the Redis the caller
// named, so a caller could sign in with any JSON value kept there under a
// known name, and put an expiry on a key that must not expire (BUG-056).
func TestAuthenticateRefusesAKeyLoginDidNotMake(t *testing.T) {
	r, recorder := newRecordingRedis(t)
	for _, session := range []string{"config:main", "", "*", "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdeZ"} {
		ok, data, err := Authenticate(context.Background(), r, session, 60)
		if ok || data != nil || err != nil {
			t.Errorf("Authenticate(%q) = %v, %v, %v; want a refusal", session, ok, data, err)
		}
	}
	if len(recorder.commands) != 0 {
		t.Errorf("Redis was sent %q for keys Login never makes", recorder.commands)
	}
	good := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	if ok, _, err := Authenticate(context.Background(), r, good, 60); !ok || err != nil {
		t.Errorf("Authenticate(a Login-shaped key) = %v, %v; want it read", ok, err)
	}
}

// A credential without a string secret is skipped. Login asserted it and
// panicked, taking the request down (BUG-059).
func TestLoginSkipsACredentialWithoutASecret(t *testing.T) {
	r, _ := newRecordingRedis(t)
	credentials := []utils.JSON{{"key": "svc"}, {"key": "svc", "secret": 42}}
	ok, session, err := Login(context.Background(), r, credentials, "svc", "anything", nil, 60)
	if ok || session != "" || err != nil {
		t.Errorf("Login = %v, %q, %v; want a refusal", ok, session, err)
	}
}
