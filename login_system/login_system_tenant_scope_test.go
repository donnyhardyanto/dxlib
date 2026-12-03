package login_system

import (
	"database/sql/driver"
	"strings"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
)

// sessionTableDB answers every SELECT on the session table with one live
// session and every other statement with one row affected, and records them.
func sessionTableDB(t *testing.T) (*databases.DXDatabase, *fakesql.Recorder) {
	t.Helper()
	conn, rec := fakesql.Open("postgres", func(q string, args []driver.NamedValue) fakesql.Result {
		if strings.HasPrefix(strings.TrimSpace(strings.ToUpper(q)), "SELECT") {
			return fakesql.Result{
				Columns: []string{"session_key", "session_data", "expired_at"},
				Rows: [][]driver.Value{{
					"k",
					`{"session_key":"k","usermanagement_user_id":1,"device_id":"d"}`,
					time.Now().UTC().Add(time.Hour),
				}},
			}
		}
		return fakesql.Result{RowsAffected: 1}
	})
	t.Cleanup(func() { _ = conn.Close() })
	return &databases.DXDatabase{NameId: "fake", Connected: true, Connection: conn}, rec
}

// assertTenantScoped fails for every statement that finds a session by its key
// without the instance's tenant column beside it.
func assertTenantScoped(t *testing.T, rec *fakesql.Recorder, tenantId int64) {
	t.Helper()
	keyed := 0
	for _, c := range rec.Calls() {
		if !strings.Contains(c.Query, "session_key") || !strings.Contains(strings.ToUpper(c.Query), "WHERE") {
			continue
		}
		keyed++
		if !strings.Contains(c.Query, "appmanagement_appinstance_id") {
			t.Errorf("a session is found by its key alone, so another tenant's instance reaches it: %s %v", c.Query, c.ArgValues())
			continue
		}
		bound := false
		for _, v := range c.ArgValues() {
			if n, ok := v.(int64); ok && n == tenantId {
				bound = true
			}
		}
		if !bound {
			t.Errorf("the tenant column is in the query but tenant %d is not bound: %s %v", tenantId, c.Query, c.ArgValues())
		}
	}
	if keyed == 0 {
		t.Fatal("no statement found a session by its key; the test reached none of the paths it covers")
	}
}

// Every database statement that finds a session by its key also names the
// instance's tenant. The lookups filtered on session_key alone, so a
// LoginSystem for one tenant read, renewed, changed and removed another
// tenant's session whenever it was given that session's key; only the key's
// randomness kept them apart.
func TestDBOnlySessionLookupsAreTenantScoped(t *testing.T) {
	l := newDownRedisLoginSystem(t, 7)
	l.Storage = DBOnly
	l.TokenLifetime = ShortLived
	db, rec := sessionTableDB(t)
	l.Db = db

	if _, err := l.InstanceGet("k"); err != nil {
		t.Fatalf("InstanceGet: %v", err)
	}
	if err := l.InstanceUpdateSessionData("k", map[string]any{"x": 1}); err != nil {
		t.Fatalf("InstanceUpdateSessionData: %v", err)
	}
	if err := l.InstanceUnregister("k", LoggedOut, nil); err != nil {
		t.Fatalf("InstanceUnregister: %v", err)
	}
	assertTenantScoped(t, rec, 7)
}

func TestRedisWithDBSessionLookupsAreTenantScoped(t *testing.T) {
	stored := `{"session_key":"k","usermanagement_user_id":1,"device_id":"d"}`
	l := newHookedLoginSystem(t, RedisWithDB, &sessionHook{session: stored})
	db, rec := sessionTableDB(t)
	l.Db = db

	if err := l.InstanceUpdateSessionData("k", map[string]any{"x": 1}); err != nil {
		t.Fatalf("InstanceUpdateSessionData: %v", err)
	}
	if err := l.InstanceUnregister("k", LoggedOut, nil); err != nil {
		t.Fatalf("InstanceUnregister: %v", err)
	}
	l.redisWithDBExpirationCallback("k", LoggedOut)
	assertTenantScoped(t, rec, 7)
}

// A logout or an expiry in a database mode removes the row and fires the
// unregister callback once. DXDatabaseTx.TxDelete handed back a nil result
// for a delete that succeeded, so txFireUnregister panicked on it inside the
// transaction for every one of them (BUG-068).
func TestDBModeUnregisterFiresTheCallback(t *testing.T) {
	stored := `{"session_key":"k","usermanagement_user_id":1,"device_id":"d"}`
	for name, storage := range map[string]StorageType{"DBOnly": DBOnly, "RedisWithDB": RedisWithDB} {
		t.Run(name, func(t *testing.T) {
			l := newHookedLoginSystem(t, storage, &sessionHook{session: stored})
			db, _ := sessionTableDB(t)
			l.Db = db
			fired := 0
			l.OnSessionUnregistered = func(string, TokenRemoveReasonType, any, map[string]any) { fired++ }

			var err error
			func() {
				defer func() {
					if r := recover(); r != nil {
						t.Fatalf("InstanceUnregister panicked: %v", r)
					}
				}()
				err = l.InstanceUnregister("k", LoggedOut, nil)
			}()
			if err != nil {
				t.Fatalf("InstanceUnregister: %v", err)
			}
			if fired != 1 {
				t.Errorf("the unregister callback fired %d times, want 1", fired)
			}
		})
	}
}
