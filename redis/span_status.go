package redis

import (
	"fmt"
	"net"
	"slices"
	"strings"

	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/go-redis/redis/v8"
)

// A span goes to a trace collector, which more people can read than the Redis.
// The key of a session or a token is enough to use it, so the status of a span
// is built only from texts that cannot hold a key or a value. The cause of an
// error is not such a text: a server answers a command it does not know with
// the arguments of the command, and go-redis quotes a reply it cannot read.

// spanFixedErrorTexts are the errors whose text never changes. go-redis does
// not export all of them, so they are compared by text.
var spanFixedErrorTexts = []string{
	"redis: nil", // MustGet of a key that is not there
	"redis: client is closed",
	"redis: connection pool timeout",
	"redis: all ring shards are down",
	"redis: all sentinels specified in configuration are unreachable",
	"context canceled",
	"context deadline exceeded",
	"EOF",
	"unexpected EOF",
}

// spanFixedServerReasons are the starts of server errors with the code ERR
// that are kept, since ERR alone does not say what is wrong.
var spanFixedServerReasons = []string{
	"ERR unknown command",
	"ERR max number of clients reached",
	"ERR invalid expire time",
}

// spanErrorText is the status text of the span of a failed operation: the
// operation and the reason, never the key or the value. An error that is not
// known to be free of them gives its Go type. The caller of the operation
// still gets the whole error.
func (r *DXRedis) spanErrorText(opName string, err error) string {
	return "redis " + opName + ": " + r.spanErrorReason(err)
}

func (r *DXRedis) spanErrorReason(err error) string {
	cause := errors.Cause(err)
	text := cause.Error()
	if text == r.notConnectedText() || slices.Contains(spanFixedErrorTexts, text) {
		return text
	}

	// The text of these two has the addresses and the system's own error.
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return opErr.Error()
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return dnsErr.Error()
	}

	var serverErr redis.Error
	if errors.As(err, &serverErr) {
		return spanServerErrorReason(serverErr.Error())
	}
	return fmt.Sprintf("error of type %T; its text is left out, it can hold the key or the value", cause)
}

// spanServerErrorReason keeps the code of an error reply (WRONGTYPE, NOAUTH,
// ERR), or one of spanFixedServerReasons.
func spanServerErrorReason(text string) string {
	for _, reason := range spanFixedServerReasons {
		if strings.HasPrefix(text, reason) {
			return reason + " (error of the server)"
		}
	}
	code, _, _ := strings.Cut(text, " ")
	if code == "" || strings.Trim(code, "ABCDEFGHIJKLMNOPQRSTUVWXYZ") != "" {
		return "the server refused it with an error that has no code; its text is left out, it can hold the key or the value"
	}
	return code + " (error of the server; the rest of its text is left out, it can hold the key or the value)"
}
