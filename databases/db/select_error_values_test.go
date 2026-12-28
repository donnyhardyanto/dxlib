package db

import (
	"context"
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

// The error of a failed SELECT is logged, so it may name the columns of the
// WHERE but not hold the values: a session token is looked up by its value.
func TestAFailedSelectNamesNoWhereValue(t *testing.T) {
	const secret = "hunter2-very-secret"
	refused := errors.New("relation does not exist")
	for _, driverName := range []string{"postgres", "mysql", "sqlserver", "oracle"} {
		db, _ := fakesql.Open(driverName, func(string, []driver.NamedValue) fakesql.Result {
			return fakesql.Result{Err: refused}
		})
		_, _, err := Select(context.Background(), db, "t", nil, []string{"id"},
			utils.JSON{"token": secret}, nil, nil, nil, nil, nil, nil, nil)
		_ = db.Close()
		if err == nil {
			t.Fatalf("%s: the driver refused the statement, but Select gave no error", driverName)
		}
		if !strings.Contains(err.Error(), refused.Error()) {
			t.Errorf("%s: %q does not hold the reason of the driver", driverName, err)
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("%s: the error holds the value of the WHERE: %q", driverName, err)
		}
	}
}

// The error of a failed raw count names its arguments and holds no value.
func TestAFailedRawCountNamesNoArgumentValue(t *testing.T) {
	const secret, email = "hunter2-very-secret", "ani@example.com"
	refused := errors.New("relation does not exist")
	for _, driverName := range []string{"postgres", "mysql", "sqlserver", "oracle"} {
		db, _ := fakesql.Open(driverName, func(string, []driver.NamedValue) fakesql.Result {
			return fakesql.Result{Err: refused}
		})
		_, err := RawCount(context.Background(), db, "from t where token=:token and email=:email",
			utils.JSON{"token": secret, "email": email})
		_ = db.Close()
		if err == nil {
			t.Fatalf("%s: the driver refused the statement, but RawCount gave no error", driverName)
		}
		if !strings.Contains(err.Error(), refused.Error()) || !strings.Contains(err.Error(), "[email token]") {
			t.Errorf("%s: %q does not hold the reason of the driver and the names of the arguments", driverName, err)
		}
		if strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), email) {
			t.Errorf("%s: the error holds the value of an argument: %q", driverName, err)
		}
	}
}
