package databases

import (
	"database/sql/driver"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/databases/models"
	"github.com/donnyhardyanto/dxlib/internal/fakesql"
	"github.com/donnyhardyanto/dxlib/secure_memory"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-200: TxSetSessionKey gave the database an empty key or salt when the
// configuration or the secure memory held an empty value, with a warning only,
// so the rows of the transaction were encrypted with an empty key.
func TestTxSetSessionKeyRefusesAnEmptyKey(t *testing.T) {
	const name = "empty-session-key-test"
	if err := secure_memory.Manager.Store(name, nil); err != nil {
		t.Fatal(err)
	}
	if err := secure_memory.Manager.Store(name+"-set", []byte("a key")); err != nil {
		t.Fatal(err)
	}
	data := utils.JSON{"empty": "", "set": "a key"}
	configuration.Manager.Configurations[name] = &configuration.DXConfiguration{Data: &data}
	t.Setenv("DXLIB_EMPTY_SESSION_KEY_TEST", "")
	t.Cleanup(func() {
		secure_memory.Manager.Delete(name)
		secure_memory.Manager.Delete(name + "-set")
		delete(configuration.Manager.Configurations, name)
	})

	for _, c := range []struct {
		name    string
		source  models.ModelDBKeySource
		value   string
		refused bool
	}{
		{"secure memory, empty", models.ModelDBKeySourceSecureMemory, name, true},
		{"configuration, empty", models.ModelDBKeySourceConfig, name + ".empty", true},
		{"environment, empty", models.ModelDBKeySourceEnv, "DXLIB_EMPTY_SESSION_KEY_TEST", true},
		{"secure memory", models.ModelDBKeySourceSecureMemory, name + "-set", false},
		{"configuration", models.ModelDBKeySourceConfig, name + ".set", false},
		{"raw, empty: the caller clears the setting", models.ModelDBKeySourceRaw, "", false},
	} {
		connection, rec := fakesql.Open("postgres", func(string, []driver.NamedValue) fakesql.Result { return fakesql.Result{RowsAffected: 1} })
		tx, err := connection.Beginx()
		if err != nil {
			t.Fatal(err)
		}
		err = (&DXDatabaseTx{Tx: tx}).TxSetSessionKey(base.DXDatabaseTypePostgreSQL, c.source, c.value, "app.encryption_key")
		sent := false
		for _, call := range rec.Calls() {
			sent = sent || strings.Contains(call.Query, "set_config")
		}
		if (err != nil) != c.refused || sent == c.refused {
			t.Errorf("%s: err = %v, sent to the database = %v, want refused = %v", c.name, err, sent, c.refused)
		}
		if err != nil && !strings.Contains(err.Error(), "app.encryption_key") {
			t.Errorf("%s: the error does not name the setting: %v", c.name, err)
		}
		_ = tx.Rollback()
		_ = connection.Close()
	}
}
