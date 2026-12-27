package redis

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/core"
	dxlibOtel "github.com/donnyhardyanto/dxlib/otel"
	"github.com/donnyhardyanto/dxlib/utils"
	"github.com/go-redis/redis/v8"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

const (
	spanTestKey   = "session:0a1b2c3d4e5f-secret-key"
	spanTestValue = "stored-secret-4711"
)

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
	if dxlibOtel.RedisOpDuration == nil {
		if err := dxlibOtel.InitMetrics(); err != nil {
			t.Fatal(err)
		}
	}
	return rec
}

// connectToReplies connects a DXRedis to a server that answers PING with PONG
// and each call of DXRedis with what reply returns; "" closes the connection.
func connectToReplies(t *testing.T, reply func(args []string) string) *DXRedis {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	serve := func(c net.Conn) {
		defer wg.Done()
		defer func() { _ = c.Close() }()
		rd := bufio.NewReader(c)
		for {
			args, err := readCommand(rd)
			if err != nil {
				return
			}
			var out string
			switch strings.ToUpper(args[0]) {
			case "PING":
				out = "+PONG\r\n"
			case "COMMAND": // the Ring asks once where each command has its key
				out = "-ERR unknown command\r\n"
			default:
				out = reply(args)
			}
			if out == "" {
				return
			}
			if _, err := io.WriteString(c, out); err != nil {
				return
			}
		}
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go serve(c)
		}
	}()
	r := &DXRedis{NameId: "spans", IsConfigured: true, Address: ln.Addr().String(), Context: context.Background()}
	t.Cleanup(func() {
		_ = r.Disconnect()
		_ = ln.Close()
		wg.Wait()
	})
	if err := r.Connect(); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	return r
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

type redisCall struct {
	name string // the DXRedis method
	op   string // the operation in the span
	run  func(ctx context.Context, r *DXRedis) error
}

func redisCalls() []redisCall {
	return []redisCall{
		{"Set", "SET", func(ctx context.Context, r *DXRedis) error {
			return r.Set(ctx, spanTestKey, utils.JSON{"token": spanTestValue}, time.Minute)
		}},
		{"Get", "GET", func(ctx context.Context, r *DXRedis) error { _, err := r.Get(ctx, spanTestKey); return err }},
		{"GetEx", "GETEX", func(ctx context.Context, r *DXRedis) error {
			_, err := r.GetEx(ctx, spanTestKey, time.Minute)
			return err
		}},
		{"MustGet", "GET", func(ctx context.Context, r *DXRedis) error { _, err := r.MustGet(ctx, spanTestKey); return err }},
		{"Delete", "DEL", func(ctx context.Context, r *DXRedis) error { return r.Delete(ctx, spanTestKey) }},
	}
}

// checkFailedSpan runs one call that must fail. Its span must have the status
// Error with the operation and the reason, and neither the key nor the value.
// The returned error still names the key.
func checkFailedSpan(t *testing.T, rec *tracetest.SpanRecorder, r *DXRedis, c redisCall, ctx context.Context, reason string) {
	t.Helper()
	before := len(rec.Ended())
	err := c.run(ctx, r)
	if err == nil {
		t.Fatalf("%s succeeded, want an error", c.name)
	}
	if !strings.Contains(err.Error(), spanTestKey) {
		t.Errorf("%s: the returned error does not name the key: %v", c.name, err)
	}
	spans := rec.Ended()[before:]
	if len(spans) != 1 {
		t.Fatalf("%s: %d spans, want 1", c.name, len(spans))
	}
	s := spans[0]
	text := spanText(s)
	for what, secret := range map[string]string{"key": spanTestKey, "value": spanTestValue} {
		if strings.Contains(text, secret) {
			t.Errorf("%s: the span holds the %s:\n%s", c.name, what, text)
		}
	}
	if s.Status().Code != codes.Error {
		t.Errorf("%s: span status %v, want Error", c.name, s.Status().Code)
	}
	d := s.Status().Description
	if !strings.HasPrefix(d, "redis "+c.op+": ") || !strings.Contains(d, reason) {
		t.Errorf("%s: span status %q, want the operation %s and %q", c.name, d, c.op, reason)
	}
}

// BUG-165: a failed call wrote the text of its error, with the key in it, into
// the status of its span. The key of a session is enough to take the session.
func TestAFailedCallPutsNoKeyIntoTheSpan(t *testing.T) {
	rec := recordSpans(t)
	for _, tc := range []struct {
		name   string
		reply  func(args []string) string
		reason string
	}{
		{"a server error", func([]string) string {
			return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
		}, "WRONGTYPE"},
		// What a server answers to a command it does not know, as GETEX before
		// Redis 6.2: the arguments are in the text.
		{"a server error that repeats the arguments", func(args []string) string {
			return fmt.Sprintf("-ERR unknown command `%s`, with args beginning with: `%s`, \r\n", args[0], strings.Join(args[1:], "`, `"))
		}, "ERR unknown command"},
		{"a server error without a code", func(args []string) string {
			return "-" + args[1] + " is refused\r\n"
		}, "the server refused it"},
		// go-redis quotes a reply it cannot read.
		{"a reply that is not RESP", func(args []string) string {
			return "?" + args[1] + " " + spanTestValue + "\r\n"
		}, "text is left out"},
		{"a closed connection", func([]string) string { return "" }, "EOF"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := connectToReplies(t, tc.reply)
			for _, c := range redisCalls() {
				checkFailedSpan(t, rec, r, c, context.Background(), tc.reason)
			}
		})
	}

	t.Run("a cancelled context", func(t *testing.T) {
		r := connectToReplies(t, func([]string) string { return "+OK\r\n" })
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		for _, c := range redisCalls() {
			checkFailedSpan(t, rec, r, c, ctx, "context canceled")
		}
	})

	t.Run("a server that is gone", func(t *testing.T) {
		r := connectToReplies(t, func([]string) string { return "+OK\r\n" })
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		gone := ln.Addr().String()
		_ = ln.Close()
		_ = r.Disconnect()
		r.Address = gone
		r.Connection = redis.NewRing(r.ringOptions())
		r.Connected = true
		for _, c := range redisCalls() {
			checkFailedSpan(t, rec, r, c, context.Background(), gone)
		}
	})

	t.Run("a value that cannot be written as JSON", func(t *testing.T) {
		r := connectToReplies(t, func([]string) string { return "+OK\r\n" })
		set := redisCall{"Set", "SET", func(ctx context.Context, r *DXRedis) error {
			return r.Set(ctx, spanTestKey, utils.JSON{"token": spanTestValue, "bad": make(chan int)}, 0)
		}}
		checkFailedSpan(t, rec, r, set, context.Background(), "*json.UnsupportedTypeError")
	})

	t.Run("a stored value that is not a JSON object", func(t *testing.T) {
		stored := `"` + spanTestValue + `"`
		r := connectToReplies(t, func([]string) string { return fmt.Sprintf("$%d\r\n%s\r\n", len(stored), stored) })
		for _, c := range redisCalls()[1:4] {
			checkFailedSpan(t, rec, r, c, context.Background(), "*json.UnmarshalTypeError")
		}
	})

	t.Run("a key that is not there", func(t *testing.T) {
		r := connectToReplies(t, func([]string) string { return "$-1\r\n" })
		checkFailedSpan(t, rec, r, redisCalls()[3], context.Background(), "redis: nil")
	})
}

// The status of a call on a Redis that is not connected names that Redis.
func TestTheSpanOfACallWhenNotConnectedNamesTheRedis(t *testing.T) {
	rec := recordSpans(t)
	r := &DXRedis{NameId: "never-connected"}
	for _, c := range append(redisCalls(), redisCall{"Ping", "PING", func(ctx context.Context, r *DXRedis) error { return r.Ping(ctx) }}) {
		before := len(rec.Ended())
		if err := c.run(context.Background(), r); err == nil {
			t.Fatalf("%s succeeded, want an error", c.name)
		}
		s := rec.Ended()[before]
		if want := "redis " + c.op + ": REDIS_NOT_CONNECTED:never-connected"; s.Status().Description != want {
			t.Errorf("%s: span status %q, want %q", c.name, s.Status().Description, want)
		}
	}
}

// A call that succeeds, and a Get of a key that is not there, leave the status
// unset.
func TestTheSpanOfACallThatSucceedsHasNoStatus(t *testing.T) {
	rec := recordSpans(t)
	r := connectToReplies(t, func(args []string) string {
		if strings.EqualFold(args[0], "SET") {
			return "+OK\r\n"
		}
		return "$-1\r\n"
	})
	for _, c := range redisCalls()[:3] {
		before := len(rec.Ended())
		if err := c.run(context.Background(), r); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if s := rec.Ended()[before].Status(); s.Code != codes.Unset || s.Description != "" {
			t.Errorf("%s: span status %v %q, want none", c.name, s.Code, s.Description)
		}
	}
}
