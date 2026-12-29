package tables

import (
	"fmt"

	"github.com/donnyhardyanto/dxlib/databases"
	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
)

// The where of the check of ValidationUniqueFieldNameGroups. One value gives
// another ciphertext at each write, so the field of an encrypted column is
// compared by its hash column.

func (t *DXRawTable) encryptionColumnDefOf(dataFieldName string) *databases.EncryptionColumnDef {
	for i := range t.EncryptionColumnDefs {
		if t.EncryptionColumnDefs[i].DataFieldName == dataFieldName {
			return &t.EncryptionColumnDefs[i]
		}
	}
	return nil
}

// uniqueGroupWhere is the where that finds the rows with the values of data in
// the fields of group. shown is the values for an error text, with those of an
// encrypted column masked. id is the row of an update, nil for an insert.
// missing is the first field that has no value.
func (t *DXRawTable) uniqueGroupWhere(dtx *databases.DXDatabaseTx, group []string, data utils.JSON, id any) (where utils.JSON, shown utils.JSON, missing string, err error) {
	where, shown = utils.JSON{}, utils.JSON{}
	for i, f := range group {
		val, ok := data[f]
		def := t.encryptionColumnDefOf(f)
		if !ok && (def == nil || id == nil) {
			return nil, nil, f, nil
		}
		if def == nil {
			where[f], shown[f] = val, val
			continue
		}
		if def.HashFieldName == "" {
			return nil, nil, "", errors.Errorf("UNIQUE_GROUP_NEEDS_HASH_FIELD_NAME:TABLE=%s,GROUP=%v,FIELD=%s: the column is encrypted, so equal values are found only by a hash; set HashFieldName in its EncryptionColumnDef, or take the field out of ValidationUniqueFieldNameGroups",
				t.GetFullTableName(), group, f)
		}
		name := fmt.Sprintf("unique_hash_%d", i)
		condition := db.SQLExpression{
			// The update has no new value: the stored hash of its own row.
			Expression: fmt.Sprintf("%s = (SELECT stored.%s FROM %s stored WHERE stored.%s = :%s)", def.HashFieldName, def.HashFieldName, t.GetFullTableName(), t.FieldNameForRowId, name),
			Arguments:  utils.JSON{name: id},
		}
		if ok {
			if condition, err = t.hashCondition(dtx, def, name, val); err != nil {
				return nil, nil, "", err
			}
		}
		where[def.HashFieldName], shown[f] = condition, utils.MaskRedactedMarker
	}
	return where, shown, "", nil
}

// hashCondition compares the hash column of def with the hash of val, bound as
// name. It sets the salt, which the write sets only later.
func (t *DXRawTable) hashCondition(dtx *databases.DXDatabaseTx, def *databases.EncryptionColumnDef, name string, val any) (db.SQLExpression, error) {
	if err := t.EnsureDatabase(); err != nil {
		return db.SQLExpression{}, err
	}
	if def.HashSaltMemoryKey != "" && def.HashSaltSessionKey != "" {
		if err := dtx.TxSetSessionKeyFromSecureMemory(def.HashSaltMemoryKey, def.HashSaltSessionKey); err != nil {
			return db.SQLExpression{}, errors.Wrapf(err, "SET_ENCRYPTION_SESSION_KEY_ERROR:%s", def.HashSaltSessionKey)
		}
	}
	return db.SQLExpression{
		Expression: def.HashFieldName + " = " + hashExpressionOf(t.Database.DatabaseType, ":"+name, def.HashSaltSessionKey),
		Arguments:  utils.JSON{name: val},
	}, nil
}

// mergedForUniqueCheck is row with the new values of data. The value that row
// has for an encrypted column is left out: it can be masked or encrypted, and
// the check reads the stored hash instead.
func (t *DXRawTable) mergedForUniqueCheck(row utils.JSON, data utils.JSON) utils.JSON {
	merged := utils.JSON{}
	for k, v := range row {
		if t.encryptionColumnDefOf(k) == nil {
			merged[k] = v
		}
	}
	for k, v := range data {
		merged[k] = v
	}
	return merged
}
