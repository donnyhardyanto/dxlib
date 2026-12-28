package api

import (
	"context"
	"database/sql/driver"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/utils"
)

// The 500 of a failed SELECT or raw count names the reason of the database and
// shows the caller none of the values that were searched for.
func TestAFailedSelectShowsTheCallerNoSearchedValue(t *testing.T) {
	where := utils.JSON{"token": "hunter2-very-secret", "email": "ani@example.com", "nik": "3174000000000001"}
	fake, _ := fakesql.Open("postgres", func(string, []driver.NamedValue) fakesql.Result {
		return fakesql.Result{Err: errors.New("too many connections")}
	})
	defer fake.Close()
	for name, query := range map[string]func() error{
		"select": func() error {
			_, _, err := db.Select(context.Background(), fake, "person", nil, []string{"id"}, where, nil, nil, nil, nil, nil, nil, nil)
			return err
		},
		"raw count": func() error {
			_, err := db.RawCount(context.Background(), fake, "from person where token=:token and email=:email and nik=:nik", where)
			return err
		},
	} {
		rec := routeOnce(&DXAPI{NameId: "select-test"}, &DXAPIEndPoint{OnExecute: func(*DXAPIEndPointRequest) error { return query() }}, `{}`)
		body := rec.Body.String()
		if rec.Code != http.StatusInternalServerError || !strings.Contains(body, "too many connections") {
			t.Errorf("%s: answered %d %q, want 500 with the reason of the database", name, rec.Code, body)
		}
		for key, value := range where {
			if strings.Contains(body, value.(string)) {
				t.Errorf("%s: the answer shows the value of %s: %s", name, key, body)
			}
		}
	}
}
