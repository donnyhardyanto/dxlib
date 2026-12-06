package tables

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
)

// BUG-153: on Oracle the tables package wrote UTL_RAW.CAST_TO_RAW(value), the
// plain value, and read it through db.DecryptExpression (BUG-151); both now use
// the package of databases/models with the key read from the session.
func TestOracleEncryptExpressionUsesTheModelsPackage(t *testing.T) {
	got := encryptExpression(base.DXDatabaseTypeOracle, 3, "app.encryption_key")
	want := "DXLIB_CRYPTO.ENCRYPT(:3, " + db.OracleSessionKeyExpression("app.encryption_key") + ")"
	if got != want {
		t.Errorf("encryptExpression(Oracle):\n got  %s\n want %s", got, want)
	}
	if strings.Contains(got, "UTL_RAW") {
		t.Errorf("encryptExpression(Oracle) = %s still casts the plain value", got)
	}
}
