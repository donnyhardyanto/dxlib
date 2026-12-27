package spanreason

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"net"
	"net/url"
	"os"
	"syscall"
	"testing"

	"github.com/donnyhardyanto/dxlib/errors"
)

func TestOf(t *testing.T) {
	address := &net.TCPAddr{IP: net.IPv4(10, 0, 0, 1), Port: 5432}
	refused := &net.OpError{Op: "dial", Net: "tcp", Addr: address, Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	const refusedText = "dial tcp 10.0.0.1:5432: connect: connection refused"
	for _, tc := range []struct {
		err  error
		want string // "" for an error whose text is not safe
	}{
		{context.Canceled, "context canceled"},
		{context.DeadlineExceeded, "context deadline exceeded"},
		{sql.ErrNoRows, "sql: no rows in result set"},
		{sql.ErrTxDone, "sql: transaction has already been committed or rolled back"},
		{sql.ErrConnDone, "sql: connection is already closed"},
		{driver.ErrBadConn, "driver: bad connection"},
		{io.ErrUnexpectedEOF, "unexpected EOF"},
		{io.EOF, "EOF"},
		{refused, refusedText},
		{&net.DNSError{Err: "no such host", Name: "db.example"}, "lookup db.example: no such host"},
		{&os.PathError{Op: "write", Path: "/tmp/secret", Err: syscall.ENOSPC}, "no space left on device"},
		{&url.Error{Op: "Put", URL: "http://storage/secret", Err: refused}, refusedText},
		{errors.New("EOF of a secret"), ""},
	} {
		for _, err := range []error{tc.err, errors.Wrap(tc.err, "NAME_OF_THE_WRAPPER:secret")} {
			if got, ok := Of(err); got != tc.want || ok != (tc.want != "") {
				t.Errorf("Of(%v) = %q, %v, want %q", err, got, ok, tc.want)
			}
		}
	}
}
