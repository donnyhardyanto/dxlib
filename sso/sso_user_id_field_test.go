package sso

import (
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

func dbPasswordOrganization(extra utils.JSON) utils.JSON {
	d := utils.JSON{
		"nameid": "org", "name": "Org", "hmac_secret": "s", "redis_nameid": "r",
		"authentication_method":                 "db_password",
		"database_nameid":                       "db",
		"database_table_user":                   "user",
		"database_table_user_field_user_login":  "login",
		"database_table_password":               "password",
		"database_table_password_field_user_id": "user_id",
		"database_table_password_field_value":   "value",
		"applications":                          utils.JSON{},
		"access_token_timeout_duration_sec":     int64(3600),
	}
	for k, v := range extra {
		d[k] = v
	}
	return d
}

// The user table's id column comes from database_table_user_field_user_id.
// ApplyData read it from the login column's key, so DatabaseTableUserFieldUserId
// always named the login column whatever the configuration said.
func TestApplyDataReadsTheUserIdColumnFromItsOwnKey(t *testing.T) {
	o := &DXOrganization{}
	if err := o.ApplyData(dbPasswordOrganization(utils.JSON{"database_table_user_field_user_id": "id"})); err != nil {
		t.Fatalf("ApplyData: %v", err)
	}
	if o.DatabaseTableUserFieldUserId != "id" {
		t.Errorf("DatabaseTableUserFieldUserId = %q, want %q from database_table_user_field_user_id", o.DatabaseTableUserFieldUserId, "id")
	}
	if o.DatabaseTableUserFieldUserLogin != "login" {
		t.Errorf("DatabaseTableUserFieldUserLogin = %q, want %q", o.DatabaseTableUserFieldUserLogin, "login")
	}
}

// A configuration written before the key existed still loads, with the login
// column as the id column, as every release before the fix gave it.
func TestApplyDataFallsBackToTheLoginColumnForTheUserId(t *testing.T) {
	o := &DXOrganization{}
	if err := o.ApplyData(dbPasswordOrganization(nil)); err != nil {
		t.Fatalf("ApplyData without database_table_user_field_user_id: %v", err)
	}
	if o.DatabaseTableUserFieldUserId != "login" {
		t.Errorf("DatabaseTableUserFieldUserId = %q, want the login column %q", o.DatabaseTableUserFieldUserId, "login")
	}
}

// A user id key of the wrong type is an error naming it, as for every other field.
func TestApplyDataRefusesAUserIdColumnOfTheWrongType(t *testing.T) {
	err := (&DXOrganization{}).ApplyData(dbPasswordOrganization(utils.JSON{"database_table_user_field_user_id": 7}))
	if err == nil {
		t.Fatal("ApplyData took a number as the user id column")
	}
}
