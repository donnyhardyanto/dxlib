package utils

import (
	"database/sql/driver"
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

var identifiedBy = regexp.MustCompile(`IDENTIFIED BY "([^"]*)"`)

// BUG-031: CreateDatabase on Oracle created the schema user with the fixed
// password "TemporaryPassword123!", published in this source, so anyone who
// reached the listener could sign in as it. It now gets a random password from
// crypto/rand and ACCOUNT LOCK, and the password never appears in an error.
func TestCreateDatabaseOracleUsesARandomPasswordAndLocksTheUser(t *testing.T) {
	passwordOf := func() string {
		t.Helper()
		db, rec := fakesql.Open("oracle", nil)
		defer db.Close()
		if err := CreateDatabase(db, "APPSCHEMA"); err != nil {
			t.Fatalf("CreateDatabase: %v", err)
		}
		calls := rec.Calls()
		if len(calls) != 1 {
			t.Fatalf("CreateDatabase sent %d statements; want 1", len(calls))
		}
		q := calls[0].Query
		if strings.Contains(q, "TemporaryPassword123") {
			t.Errorf("statement holds the published password: %q", q)
		}
		if !strings.Contains(q, `" ACCOUNT LOCK'`) {
			t.Errorf("statement does not lock the user: %q", q)
		}
		m := identifiedBy.FindStringSubmatch(q)
		if m == nil {
			t.Fatalf("no IDENTIFIED BY in %q", q)
		}
		pw := m[1]
		if len(pw) < 20 || len(pw) > 30 {
			t.Errorf("password length %d; want 20 to 30 bytes", len(pw))
		}
		if strings.ContainsAny(pw, `'"`) {
			t.Errorf("password %q holds a quote", pw)
		}
		for _, class := range []string{"ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz", "0123456789", "#_$"} {
			if !strings.ContainsAny(pw, class) {
				t.Errorf("password %q has no character of %q", pw, class)
			}
		}
		return pw
	}
	a, b := passwordOf(), passwordOf()
	if a == b {
		t.Errorf("two calls gave the same password %q", a)
	}

	// A driver error that echoes the statement must not carry the password out.
	var sent string
	db, _ := fakesql.Open("oracle", func(q string, _ []driver.NamedValue) fakesql.Result {
		sent = q
		return fakesql.Result{Err: errors.New("ORA-01920: user name conflicts, statement: " + q)}
	})
	defer db.Close()
	err := CreateDatabase(db, "APPSCHEMA")
	if err == nil {
		t.Fatal("CreateDatabase reported success on a driver error")
	}
	m := identifiedBy.FindStringSubmatch(sent)
	if m == nil {
		t.Fatalf("no IDENTIFIED BY in %q", sent)
	}
	if strings.Contains(err.Error(), m[1]) {
		t.Errorf("error holds the password: %v", err)
	}
	if !strings.Contains(err.Error(), "ORA-01920") {
		t.Errorf("error lost the driver's reason: %v", err)
	}
}
