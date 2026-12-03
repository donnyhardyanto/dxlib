package endpoint_rate_limiter

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	dxRedis "github.com/donnyhardyanto/dxlib/redis"
	goredis "github.com/go-redis/redis/v8"
)

type scanRecorder struct {
	mu       sync.Mutex
	patterns []string
}

var errAnsweredByHook = errors.New("answered by the test hook")

func (h *scanRecorder) BeforeProcess(ctx context.Context, cmd goredis.Cmder) (context.Context, error) {
	return ctx, errAnsweredByHook
}

func (h *scanRecorder) AfterProcess(ctx context.Context, cmd goredis.Cmder) error {
	if c, ok := cmd.(*goredis.ScanCmd); ok {
		args := c.Args()
		for i := 0; i+1 < len(args); i++ {
			if s, _ := args[i].(string); strings.EqualFold(s, "match") {
				h.mu.Lock()
				h.patterns = append(h.patterns, args[i+1].(string))
				h.mu.Unlock()
			}
		}
		c.SetErr(nil)
		c.SetVal(nil, 0)
		return nil
	}
	return nil
}

func (h *scanRecorder) BeforeProcessPipeline(ctx context.Context, cmds []goredis.Cmder) (context.Context, error) {
	return ctx, nil
}

func (h *scanRecorder) AfterProcessPipeline(ctx context.Context, cmds []goredis.Cmder) error {
	return nil
}

// redisGlobMatch matches key against a Redis glob pattern (*, ?, [...] and
// backslash escapes), where '*' also matches '/' and ':'.
func redisGlobMatch(pattern, key string) bool {
	var b strings.Builder
	b.WriteString("^")
	for i := 0; i < len(pattern); i++ {
		switch c := pattern[i]; c {
		case '\\':
			if i+1 < len(pattern) {
				i++
				b.WriteString(regexp.QuoteMeta(string(pattern[i])))
			}
		case '*':
			b.WriteString(".*")
		case '?':
			b.WriteString(".")
		case '[':
			j := strings.IndexByte(pattern[i:], ']')
			if j < 0 {
				b.WriteString(`\[`)
				continue
			}
			b.WriteString(pattern[i : i+j+1])
			i += j
		default:
			b.WriteString(regexp.QuoteMeta(string(c)))
		}
	}
	b.WriteString("$")
	return regexp.MustCompile(b.String()).MatchString(key)
}

// ResetAll for one group deletes that group's keys of this limiter only. Its
// pattern "<prefix>:*:<group>:*" let the first '*' run across colons, so it
// also deleted the keys of a limiter whose prefix starts with this one's
// ("rl:x" for "rl"), and a group name holding '*', '?' or '[' was read as a
// glob (BUG-055).
func TestResetAllReachesOnlyItsOwnKeys(t *testing.T) {
	client := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 100 * time.Millisecond})
	t.Cleanup(func() { _ = client.Close() })
	recorder := &scanRecorder{}
	client.AddHook(recorder)
	r := &dxRedis.DXRedis{Connection: client}
	limiter := NewEndpointRateLimiter(&r, "rl", RateLimitConfig{MaxAttempts: 3, TimeWindow: time.Minute, BlockDuration: time.Minute})

	for _, group := range []string{"/api/login", "/api/*"} {
		recorder.patterns = nil
		if err := limiter.ResetAll(context.Background(), group); err != nil {
			t.Fatalf("ResetAll(%q): %v", group, err)
		}
		if len(recorder.patterns) == 0 {
			t.Fatalf("ResetAll(%q) scanned nothing", group)
		}
		own := []string{limiter.getAttemptKey(group, "10.0.0.1"), limiter.getBlockKey(group, "10.0.0.1")}
		foreign := []string{
			"rl:x:attempts:" + group + ":10.0.0.1",
			"rl:other:" + group + ":10.0.0.1",
			"rl:attempts:/api/other:10.0.0.1",
		}
		for _, key := range own {
			if !anyMatch(recorder.patterns, key) {
				t.Errorf("ResetAll(%q) misses its own key %q (patterns %q)", group, key, recorder.patterns)
			}
		}
		for _, key := range foreign {
			if anyMatch(recorder.patterns, key) {
				t.Errorf("ResetAll(%q) reaches %q (patterns %q)", group, key, recorder.patterns)
			}
		}
	}
}

func anyMatch(patterns []string, key string) bool {
	for _, p := range patterns {
		if redisGlobMatch(p, key) {
			return true
		}
	}
	return false
}

// Manager.Get returned nil whatever was initialised, so a caller that used it
// panicked on the first call (BUG-058).
func TestManagerGetReturnsTheLimiter(t *testing.T) {
	m := DXDEndpointRateLimiterManager{}
	m.Init("rl", RateLimitConfig{MaxAttempts: 1}, &dxRedis.DXRedis{})
	if m.Get("any") == nil {
		t.Fatal("Get returned nil after Init")
	}
}
