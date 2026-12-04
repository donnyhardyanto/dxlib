package databases

import (
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/sijms/go-ora/v2/network"
)

// BUG-115: CheckDatabaseError relabels a connection or duplicate-key error
// with ReplaceErrorMessage, which, for an error that carries no stack trace
// (every driver error, io.EOF), returned errors.New of the new text: the
// driver error was gone, so errors.Is and errors.As on the result failed.
func TestCheckDatabaseErrorKeepsTheDriverError(t *testing.T) {
	if err := CheckDatabaseError(io.EOF); !errors.Is(err, io.EOF) {
		t.Errorf("CheckDatabaseError(io.EOF) = %v; errors.Is(io.EOF) is false", err)
	}
	dup := &pgconn.PgError{Code: "23505", Message: "duplicate key value violates unique constraint"}
	err := CheckDatabaseError(dup)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
		t.Errorf("CheckDatabaseError(PgError 23505) = %v; errors.As finds no *pgconn.PgError", err)
	}
	if !strings.Contains(err.Error(), "ERROR_DB_DUPLICATE_KEY") {
		t.Errorf("CheckDatabaseError(PgError 23505) = %v; want the ERROR_DB_DUPLICATE_KEY label", err)
	}
	if !strings.Contains(fmt.Sprintf("%+v", err), "duplicate key value") {
		t.Errorf("%%+v of the relabelled error does not show the driver message: %+v", err)
	}
}

// BUG-116: IsConnectionError had no typed check for Oracle, so an Oracle
// error fell through to the text match, where "timeout" or "socket" in a
// table or column name made a missing table a connection error, which the
// callers retry and report as ERROR_DB_NOT_CONNECTED.
func TestIsConnectionErrorReadsOracleErrorsByCode(t *testing.T) {
	missing := &network.OracleError{ErrCode: 942, ErrMsg: `ORA-00942: table or view "APP"."SESSION_TIMEOUT" does not exist`}
	if IsConnectionError(missing) {
		t.Errorf("IsConnectionError(%v) = true; a missing table is not a connection error", missing)
	}
	if IsConnectionError(errors.Wrap(missing, "select")) {
		t.Errorf("IsConnectionError(wrapped ORA-00942) = true")
	}
	lost := &network.OracleError{ErrCode: 3113, ErrMsg: "ORA-03113: end-of-file on communication channel"}
	if !IsConnectionError(lost) {
		t.Errorf("IsConnectionError(%v) = false; want true", lost)
	}
}

// BUG-117: IsErrorType matched on err.Error() containing target.Error(), and
// every text contains the empty string, so a target with an empty message
// matched every error.
func TestIsErrorTypeWithAnEmptyTarget(t *testing.T) {
	if IsErrorType(errors.New("anything"), fmt.Errorf("")) {
		t.Error("IsErrorType(err, error with empty text) = true; want false")
	}
	target := errors.New("ROW_NOT_FOUND")
	if !IsErrorType(errors.Wrap(target, "select"), target) {
		t.Error("IsErrorType(wrapped target, target) = false; want true")
	}
}

// BUG-118: NewDatabaseScript wrote the Scripts map without the manager's
// lock, so two goroutines registering scripts raced (a fatal error in Go).
func TestNewDatabaseScriptConcurrent(t *testing.T) {
	dm := newTestDatabaseManager()
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			dm.NewDatabaseScript(fmt.Sprintf("s%d", i), nil)
		}(i)
	}
	wg.Wait()
	if n := len(dm.Scripts); n != 20 {
		t.Fatalf("registered %d scripts, want 20", n)
	}
}

// BUG-119: ConnectAll and ConnectAllAtStart replaced the configuration
// error with "Cannot configure to databases X to connect", so the reason
// (which key was missing or wrong) was lost; and LoadFromConfiguration
// panicked on a configuration name that is not loaded.
func TestManagerErrorsKeepTheirReason(t *testing.T) {
	probe := &DXDatabase{NameId: "bug119-not-configured"}
	reason := probe.ApplyFromConfiguration()
	if reason == nil {
		t.Fatal("precondition: ApplyFromConfiguration of an unknown database succeeded")
	}
	for name, run := range map[string]func(*DXDatabaseManager) error{
		"ConnectAll":        func(dm *DXDatabaseManager) error { return dm.ConnectAll("") },
		"ConnectAllAtStart": func(dm *DXDatabaseManager) error { return dm.ConnectAllAtStart() },
	} {
		dm := newTestDatabaseManager()
		dm.NewDatabase("bug119-not-configured", true, false)
		err := run(dm)
		if err == nil || !strings.Contains(err.Error(), reason.Error()) {
			t.Errorf("%s = %v; want it to carry %q", name, err, reason)
		}
	}

	dm := newTestDatabaseManager()
	var err error
	func() {
		defer func() {
			if p := recover(); p != nil {
				t.Errorf("LoadFromConfiguration of a missing configuration panicked: %v", p)
			}
		}()
		err = dm.LoadFromConfiguration("bug119-no-such-configuration")
	}()
	if err == nil || !strings.Contains(err.Error(), "bug119-no-such-configuration") {
		t.Errorf("LoadFromConfiguration(missing) = %v; want an error naming it", err)
	}
}
