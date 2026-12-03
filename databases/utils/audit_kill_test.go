package utils

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/go-sql-driver/mysql"
)

// BUG-030: on MariaDB, KillConnections skipped rows it could not read, ignored
// every KILL that failed and never checked the listing for an error raised
// mid-stream, so it reported success with connections still open, and
// DropDatabase went on to fail with a less useful error, or not at all.
func TestKillConnectionsMariaDBReportsWhatItCouldNotKill(t *testing.T) {
	cases := map[string]fakesql.Handler{
		"listing broke mid-stream": func(q string, _ []driver.NamedValue) fakesql.Result {
			return fakesql.Result{Columns: []string{"k"}, Rows: [][]driver.Value{{"KILL 7;"}}, RowsErr: errors.New("connection reset by peer")}
		},
		// Review of BUG-030: a refusal whose message holds the digits 1094
		// (the thread id) was taken for "unknown thread" and skipped.
		"kill of thread 1094 refused with 1095": func(q string, _ []driver.NamedValue) fakesql.Result {
			if strings.HasPrefix(q, "KILL") {
				return fakesql.Result{Err: &mysql.MySQLError{Number: 1095, SQLState: [5]byte{'H', 'Y', '0', '0', '0'}, Message: "You are not owner of thread 1094"}}
			}
			return fakesql.Result{Columns: []string{"k"}, Rows: [][]driver.Value{{"KILL 1094;"}}}
		},
		"kill refused": func(q string, _ []driver.NamedValue) fakesql.Result {
			if strings.HasPrefix(q, "KILL") {
				return fakesql.Result{Err: &mysql.MySQLError{Number: 1095, SQLState: [5]byte{'H', 'Y', '0', '0', '0'}, Message: "You are not owner of thread 7"}}
			}
			return fakesql.Result{Columns: []string{"k"}, Rows: [][]driver.Value{{"KILL 7;"}}}
		},
	}
	for name, h := range cases {
		db, _ := fakesql.Open("mariadb", h)
		if err := KillConnections(db, "appdb"); err == nil {
			t.Errorf("%s: KillConnections reported success", name)
		}
		_ = db.Close()
	}
	ok := func(q string, _ []driver.NamedValue) fakesql.Result {
		if strings.HasPrefix(q, "KILL") {
			return fakesql.Result{Err: &mysql.MySQLError{Number: 1094, SQLState: [5]byte{'H', 'Y', '0', '0', '0'}, Message: "Unknown thread id: 7"}}
		}
		return fakesql.Result{Columns: []string{"k"}, Rows: [][]driver.Value{{"KILL 7;"}}}
	}
	db, rec := fakesql.Open("mariadb", ok)
	defer db.Close()
	if err := KillConnections(db, "appdb"); err != nil {
		t.Errorf("a session that ended on its own is not a failure: %v (%v)", err, rec.Calls())
	}
}
