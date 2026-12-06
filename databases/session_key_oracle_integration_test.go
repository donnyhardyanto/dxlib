//go:build integration

package databases

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/models"
	"github.com/donnyhardyanto/dxlib/secure_memory"
)

// BUG-150 on a live Oracle, as the application user dxapp: TxSetSessionKey
// sets the key in the transaction's session, where the encrypted statements
// read it (SYS_CONTEXT('APP_CTX', 'encryption_key', 4000)). Only the package
// a context is bound to may set it; an anonymous DBMS_SESSION.SET_CONTEXT
// fails with ORA-01031.
func TestDatabasesOracleTxSetSessionKeyOnLive(t *testing.T) {
	const ora = base.DXDatabaseTypeOracle
	app, _ := oracleITSetup(t)

	const entry = "dxlib-it-databases-tx-key"
	longKey := strings.Repeat("k", 300) // longer than SYS_CONTEXT's default 256 bytes
	if err := secure_memory.Manager.Store(entry, []byte(longKey)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { secure_memory.Manager.Delete(entry) })

	for _, c := range []struct {
		name string
		set  func(dtx *DXDatabaseTx) error
		want string
	}{
		{"raw", func(dtx *DXDatabaseTx) error {
			return dtx.TxSetSessionKey(ora, models.ModelDBKeySourceRaw, "test key one", "app.encryption_key")
		}, "test key one"},
		{"secure memory", func(dtx *DXDatabaseTx) error {
			return dtx.TxSetSessionKeyFromSecureMemory(entry, "app.encryption_key")
		}, longKey},
	} {
		t.Run(c.name, func(t *testing.T) {
			dtx := oracleITTx(t, app)
			if err := c.set(dtx); err != nil {
				t.Fatalf("set the session key: %v", err)
			}
			var got string
			if err := dtx.Tx.QueryRow("SELECT " + sessionKeyExpr(ora, "app.encryption_key") + " FROM dual").Scan(&got); err != nil {
				t.Fatalf("read the session key back: %v", err)
			}
			if got != c.want {
				t.Errorf("the session holds a %d-byte key; want the %d-byte key set", len(got), len(c.want))
			}
		})
	}
}
