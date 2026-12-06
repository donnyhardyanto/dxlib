package models

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
)

// BUG-032: the model DDL read a DB-session salt on Oracle from
// SYS_CONTEXT('CLIENTCONTEXT', 'app.hash_salt'), not from the APP_CTX context
// TxSetSessionKey writes, so the salted hash was the hash of the bare value.
func TestModelOracleSessionSaltIsReadFromTheAppContext(t *testing.T) {
	tbl := &ModelDBTable{}
	got, err := tbl.hashExpression(base.DXDatabaseTypeOracle, newModelArgs(base.DXDatabaseTypeOracle), "name_encrypted", ModelDBKeySourceDbSessionCurrentSetting, "app.hash_salt", "v")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "SYS_CONTEXT('APP_CTX', 'hash_salt', 4000)") || strings.Contains(got, "CLIENTCONTEXT") {
		t.Errorf("hashExpression = %q; want the salt read as SYS_CONTEXT('APP_CTX', 'hash_salt', 4000)", got)
	}
	got, err = tbl.keyExpression(base.DXDatabaseTypeOracle, newModelArgs(base.DXDatabaseTypeOracle), "name_encrypted", ModelDBKeySourceDbSessionCurrentSetting, "app.encryption_key")
	if err != nil {
		t.Fatal(err)
	}
	if got != "SYS_CONTEXT('APP_CTX', 'encryption_key', 4000)" {
		t.Errorf("keyExpression = %q; want SYS_CONTEXT('APP_CTX', 'encryption_key', 4000)", got)
	}
}
