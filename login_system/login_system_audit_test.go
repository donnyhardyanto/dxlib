package login_system

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/log"
	goredis "github.com/go-redis/redis/v8"
)

const userIdPast2Pow53 = int64(9007199254740993)

// sessionHook answers GET and HGET with a stored session, records what HSET
// writes, and fails HSET when failHSET is set.
type sessionHook struct {
	mu       sync.Mutex
	session  string
	failHSET bool
	written  []string
}

func (h *sessionHook) BeforeProcess(ctx context.Context, cmd goredis.Cmder) (context.Context, error) {
	return ctx, errHookAnswered
}

func (h *sessionHook) AfterProcess(ctx context.Context, cmd goredis.Cmder) error {
	switch c := cmd.(type) {
	case *goredis.StringCmd:
		c.SetErr(nil)
		if c.Name() == "hget" {
			c.SetVal(h.session)
		} else {
			c.SetVal("1")
		}
		return nil
	case *goredis.IntCmd:
		if c.Name() == "hset" {
			if h.failHSET {
				c.SetErr(errors.New("HSET refused by the test hook"))
				return c.Err()
			}
			h.mu.Lock()
			h.written = append(h.written, string(c.Args()[3].([]byte)))
			h.mu.Unlock()
		}
		c.SetErr(nil)
		c.SetVal(1)
		return nil
	case *goredis.BoolCmd:
		c.SetErr(nil)
		c.SetVal(true)
		return nil
	case *goredis.StatusCmd:
		c.SetErr(nil)
		c.SetVal("OK")
		return nil
	}
	return nil
}

func (h *sessionHook) BeforeProcessPipeline(ctx context.Context, cmds []goredis.Cmder) (context.Context, error) {
	return ctx, nil
}

func (h *sessionHook) AfterProcessPipeline(ctx context.Context, cmds []goredis.Cmder) error {
	return nil
}

func newHookedLoginSystem(t *testing.T, storage StorageType, hook *sessionHook) *LoginSystem {
	t.Helper()
	l := newDownRedisLoginSystem(t, 7)
	l.Storage = storage
	l.RedisClient.AddHook(hook)
	return l
}

// A user id past 2^53 comes back with every digit, from a read and after an
// update. The session JSON was decoded into float64, so 9007199254740993
// came back as 9007199254740992 (another user's id), and an update wrote the
// rounded id back (BUG-060).
func TestSessionUserIdPast2Pow53KeepsEveryDigit(t *testing.T) {
	stored := `{"session_key":"k","usermanagement_user_id":9007199254740993,"device_id":"d","nested":{"n":1.5}}`
	hook := &sessionHook{session: stored}
	l := newHookedLoginSystem(t, RedisOnly, hook)

	got, err := l.InstanceGet("k")
	if err != nil {
		t.Fatalf("InstanceGet: %v", err)
	}
	if got["usermanagement_user_id"] != userIdPast2Pow53 {
		t.Errorf("user id = %v (%T), want %d", got["usermanagement_user_id"], got["usermanagement_user_id"], userIdPast2Pow53)
	}
	if nested, _ := got["nested"].(map[string]any); nested["n"] != 1.5 {
		t.Errorf("a nested number = %v (%T), want float64 1.5 as before", nested["n"], nested["n"])
	}

	if err := l.InstanceUpdateSessionData("k", map[string]any{"x": 1}); err != nil {
		t.Fatalf("InstanceUpdateSessionData: %v", err)
	}
	if len(hook.written) != 1 || !strings.Contains(hook.written[0], `"usermanagement_user_id":9007199254740993`) {
		t.Errorf("the update wrote %q, want the user id unchanged", hook.written)
	}
}

// Register with nil sessionData stores the system fields alone. It wrote
// into the nil map and panicked (BUG-061).
func TestInstanceRegisterTakesNilSessionData(t *testing.T) {
	l := newHookedLoginSystem(t, RedisOnly, &sessionHook{session: `{}`})
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("InstanceRegister(nil sessionData) panicked: %v", r)
		}
	}()
	_ = l.InstanceRegister("k", 1, "d", nil)
}

// A negative tenant id gets a key prefix of its own. Only ids above zero got
// one, so tenant -5 read and wrote tenant 0's sessions (BUG-062).
func TestNegativeTenantHasItsOwnKeyPrefix(t *testing.T) {
	zero := NewLoginSystem(0, MultipleDeviceMultipleInstancePerDevice, ShortLived, time.Minute, time.Minute, "", "", "", 0, nil, nil, log.DXLog{})
	negative := NewLoginSystem(-5, MultipleDeviceMultipleInstancePerDevice, ShortLived, time.Minute, time.Minute, "", "", "", 0, nil, nil, log.DXLog{})
	if negative.hashKey() == zero.hashKey() {
		t.Errorf("tenant -5 and tenant 0 share the session hash %q", zero.hashKey())
	}
}

// RedisWithDB: an update that Redis or the database refused is reported. The
// function logged both failures and returned nil, so the caller believed a
// change was saved that was not (BUG-063).
func TestRedisWithDBUpdateReportsAFailedWrite(t *testing.T) {
	stored := `{"session_key":"k","usermanagement_user_id":1,"device_id":"d"}`
	for name, c := range map[string]struct {
		failHSET bool
		dbErr    error
	}{
		"redis refused": {failHSET: true},
		"db refused":    {dbErr: errors.New("db write refused by the test")},
	} {
		t.Run(name, func(t *testing.T) {
			l := newHookedLoginSystem(t, RedisWithDB, &sessionHook{session: stored, failHSET: c.failHSET})
			conn, _ := fakesql.Open("postgres", func(q string, args []driver.NamedValue) fakesql.Result {
				return fakesql.Result{Err: c.dbErr, RowsAffected: 1}
			})
			t.Cleanup(func() { _ = conn.Close() })
			l.Db = &databases.DXDatabase{NameId: "fake", Connected: true, Connection: conn}
			if err := l.InstanceUpdateSessionData("k", map[string]any{"x": json.Number("1")}); err == nil {
				t.Error("InstanceUpdateSessionData returned nil after a failed write")
			}
		})
	}
}
