package tables

import (
	"testing"

	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/tables/query_builder"
)

// BUG-203: TxSelectWithBuilderAuto on a table with encrypted columns read the
// connection of the table before it was looked up, so it panicked when it was
// the first call on that table.
func TestTxSelectWithBuilderAutoAsTheFirstCall(t *testing.T) {
	d, _ := builtInFieldsDB(t)
	d.NameId = "builder-first-call-test"
	databases.Manager.Databases[d.NameId] = d
	t.Cleanup(func() { delete(databases.Manager.Databases, d.NameId) })
	for _, name := range []string{d.NameId, "a-database-that-is-not-configured"} {
		raw := builtInFieldsEncryptedRaw(t, d)
		raw.Database, raw.DatabaseNameId = nil, name
		err := inTx(t, d, func(dtx *databases.DXDatabaseTx) (err error) {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("%s: panic: %v", name, r)
				}
			}()
			_, _, err = raw.TxSelectWithBuilderAuto(dtx, query_builder.NewTableSelectQueryBuilder(d.DatabaseType, &raw))
			return err
		})
		if (err == nil) != (name == d.NameId) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}
