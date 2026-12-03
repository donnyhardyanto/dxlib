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
	got := tbl.hashExpression(base.DXDatabaseTypeOracle, 1, ModelDBKeySourceDbSessionCurrentSetting, "app.hash_salt")
	if !strings.Contains(got, "SYS_CONTEXT('APP_CTX', 'hash_salt')") || strings.Contains(got, "CLIENTCONTEXT") {
		t.Errorf("hashExpression = %q; want the salt read as SYS_CONTEXT('APP_CTX', 'hash_salt')", got)
	}
	got = tbl.keyExpression(base.DXDatabaseTypeOracle, ModelDBKeySourceDbSessionCurrentSetting, "app.encryption_key")
	if got != "SYS_CONTEXT('APP_CTX', 'encryption_key')" {
		t.Errorf("keyExpression = %q; want SYS_CONTEXT('APP_CTX', 'encryption_key')", got)
	}
}
