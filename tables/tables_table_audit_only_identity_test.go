package tables

import (
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-042: DXTableAuditOnly's audit setters wrote "0"/"SYSTEM" over an
// identity the caller had already set whenever they ran without a request, so
// a handler that set the user's identity and then called Insert or Upsert
// (which run the setter again with no request) recorded the row as SYSTEM's.
// DXTable keeps the identity the caller set.
func TestAuditOnlyKeepsTheIdentityTheCallerSet(t *testing.T) {
	tbl := &DXTableAuditOnly{}
	insert := utils.JSON{"created_by_user_id": "7", "created_by_user_nameid": "alice",
		"last_modified_by_user_id": "7", "last_modified_by_user_nameid": "alice"}
	tbl.SetInsertAuditFields(nil, insert)
	update := utils.JSON{"last_modified_by_user_id": "7", "last_modified_by_user_nameid": "alice"}
	tbl.SetUpdateAuditFields(nil, update)
	for name, data := range map[string]utils.JSON{"insert": insert, "update": update} {
		for k, v := range data {
			if k == "created_at" || k == "last_modified_at" {
				continue
			}
			if v != "7" && v != "alice" {
				t.Errorf("%s: %s = %v; want the identity the caller set", name, k, v)
			}
		}
	}
	empty := utils.JSON{}
	tbl.SetInsertAuditFields(nil, empty)
	if empty["created_by_user_nameid"] != "SYSTEM" {
		t.Errorf("no identity set: %v; want SYSTEM", empty)
	}
}

// A request without a signed-in user (an endpoint open to anyone) must not
// let its body name who created or changed the row: the setters drop it and
// write -1/ANONYMOUS (BUG-044), never 0/SYSTEM, which only internal code with
// no request writes.
func TestAuditOnlyAnonymousRequestCannotSetTheIdentity(t *testing.T) {
	tbl := &DXTableAuditOnly{}
	aepr, _ := newCreateRequest()
	insert := utils.JSON{"created_by_user_id": "7", "created_by_user_nameid": "alice",
		"last_modified_by_user_id": "7", "last_modified_by_user_nameid": "alice"}
	tbl.SetInsertAuditFields(aepr, insert)
	update := utils.JSON{"last_modified_by_user_id": "7", "last_modified_by_user_nameid": "alice"}
	tbl.SetUpdateAuditFields(aepr, update)
	want := map[string]any{
		"created_by_user_id": "-1", "created_by_user_nameid": "ANONYMOUS",
		"last_modified_by_user_id": "-1", "last_modified_by_user_nameid": "ANONYMOUS",
	}
	for name, data := range map[string]utils.JSON{"insert": insert, "update": update} {
		for k, v := range data {
			if k == "created_at" || k == "last_modified_at" {
				continue
			}
			if w, ok := want[k]; !ok || v != w {
				t.Errorf("%s: %s = %v; want %v for a request without a user", name, k, v, w)
			}
		}
	}
}
