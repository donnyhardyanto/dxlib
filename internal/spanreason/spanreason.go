// Package spanreason gives the texts of errors that may go into a trace span.
//
// A span goes to a trace collector, which more people can read than the data.
// The text of most errors is not safe there: a database quotes the value of a
// row in it, and an HTTP client the path of the object.
package spanreason

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"net"
	"syscall"

	"github.com/donnyhardyanto/dxlib/errors"
)

// fixed are the errors whose text never changes.
var fixed = []error{
	context.Canceled,
	context.DeadlineExceeded,
	sql.ErrNoRows,
	sql.ErrTxDone,
	sql.ErrConnDone,
	driver.ErrBadConn,
	io.ErrUnexpectedEOF,
	io.EOF,
}

// Of returns the reason of err when its text is one of the system or of the Go
// library that holds no value of the caller: a context error, a closed or
// broken connection, a network error with its addresses, an error number of the
// system. For any other error it returns false.
func Of(err error) (string, bool) {
	for _, f := range fixed {
		if errors.Is(err, f) {
			return f.Error(), true
		}
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return opErr.Error(), true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return dnsErr.Error(), true
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno.Error(), true
	}
	return "", false
}
