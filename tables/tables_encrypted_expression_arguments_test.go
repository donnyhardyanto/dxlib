package tables

import (
	"context"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-024: an expression in the encrypted select's where map brings its
// Arguments into the statement; the encrypted update binds by position and
// cannot, so it refuses one before anything is sent.
func TestEncryptedStatementsAndExpressionArguments(t *testing.T) {
	pg := base.DXDatabaseTypePostgreSQL
	hostile := `\' OR 1=1 -- `
	expr := db.SQLExpression{Expression: `"code" = :code_0`, Arguments: utils.JSON{"code_0": hostile}}

	dtx, rec := encryptedNamesTestTx(t)
	if _, _, err := executeEncryptedSelect(context.Background(), dtx, "t", nil, pg, []string{"id"}, nil,
		utils.JSON{"code": expr}, nil, nil, nil, nil); err != nil {
		t.Fatalf("select: %v", err)
	}
	calls := rec.Calls()
	c := calls[len(calls)-1]
	if strings.Contains(c.Query, "OR 1=1") || strings.Contains(c.Query, ":code_0") {
		t.Errorf("select: %s", c.Query)
	}
	bound := false
	for _, v := range c.ArgValues() {
		if v == hostile {
			bound = true
		}
	}
	if !bound {
		t.Errorf("select %s bound %v; want the expression's argument", c.Query, c.ArgValues())
	}

	dtx, rec = encryptedNamesTestTx(t)
	_, _, err := executeEncryptedUpdate(dtx, "t", pg, utils.JSON{"a": 1}, nil, utils.JSON{"code": expr}, nil)
	if err == nil || !strings.Contains(err.Error(), "ENCRYPTED_UPDATE_SQL_EXPRESSION_ARGUMENTS_NOT_SUPPORTED:code") {
		t.Errorf("update: %v; want the expression with Arguments refused", err)
	}
	if n := len(rec.Calls()); n != 0 {
		t.Errorf("update: %d statements sent", n)
	}
}
