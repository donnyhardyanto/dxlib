package tables

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/base"
	"github.com/donnyhardyanto/dxlib/databases"
	dxlibTypes "github.com/donnyhardyanto/dxlib/types"
)

// BUG-007: a paging list answered only the table's OrderByFieldNames.

func listEndPoint(columns ...string) *api.DXAPIEndPoint {
	var children []api.DXAPIEndPointParameter
	for _, c := range columns {
		children = append(children, api.DXAPIEndPointParameter{NameId: c, Type: dxlibTypes.APIParameterTypeString})
	}
	return &api.DXAPIEndPoint{Method: "POST", Uri: "/v1/thing/list", ResponsePossibilities: &api.DXAPIEndPointResponsePossibilities{
		"success": {StatusCode: 200, DataTemplate: []*api.DXAPIEndPointParameter{
			{NameId: "list", Type: dxlibTypes.APIParameterTypeJSON, Children: []api.DXAPIEndPointParameter{
				{NameId: "rows", Type: dxlibTypes.APIParameterTypeArrayJSONTemplate, Children: children},
			}},
		}},
	}}
}

func TestDeclaredListColumnsAreOptIn(t *testing.T) {
	tbl := &DXRawTable{OrderByFieldNames: []string{"id", "name"}}
	ep := listEndPoint("id", "name", "status", "owner_name")

	got, err := tbl.declaredListColumns(ep, tbl.NewTableSelectQueryBuilder())
	if err != nil || got != nil {
		t.Fatalf("off: %v, %v", got, err)
	}

	tbl.AnswerDeclaredListColumns = true
	got, err = tbl.declaredListColumns(ep, tbl.NewTableSelectQueryBuilder())
	if err != nil || strings.Join(got, ",") != "id,name,status,owner_name" {
		t.Fatalf("on: %v, %v", got, err)
	}

	// What a caller set on the builder wins.
	qb := tbl.NewTableSelectQueryBuilder()
	qb.OutFields = []string{"id"}
	if got, _ := tbl.declaredListColumns(ep, qb); got != nil {
		t.Fatalf("OutFields set: %v", got)
	}

	// An operation that declares no row properties (the standard List
	// template has untyped rows) keeps OrderByFieldNames.
	std := &api.DXAPIEndPoint{ResponsePossibilities: &DXAPIEndPointResponsePossibilityList}
	if got, err := tbl.declaredListColumns(std, tbl.NewTableSelectQueryBuilder()); got != nil || err != nil {
		t.Fatalf("standard template: %v, %v", got, err)
	}
}

func TestDeclaredListColumnMustBeAColumnName(t *testing.T) {
	tbl := &DXRawTable{AnswerDeclaredListColumns: true}
	_, err := tbl.declaredListColumns(listEndPoint("id", "name; DROP TABLE x"), tbl.NewTableSelectQueryBuilder())
	if err == nil || !strings.Contains(err.Error(), "INVALID_FIELD_NAME") || !strings.Contains(err.Error(), "/v1/thing/list") {
		t.Fatalf("err = %v", err)
	}
}

// The declared columns get the same decryption mapping OrderByFieldNames
// always had, so an encrypted column is not answered as ciphertext.
func TestListOutFieldsDecryptsDeclaredColumns(t *testing.T) {
	tbl := &DXRawTable{EncryptionColumnDefs: []databases.EncryptionColumnDef{
		{FieldName: "phone_encrypted", AliasName: "phone", EncryptionKeyDef: &databases.EncryptionKeyDef{SessionKey: "app.k"}},
		{FieldName: "email_encrypted", AliasName: "email", EncryptionKeyDef: &databases.EncryptionKeyDef{SessionKey: "app.k"}, ViewHasDecrypt: true},
	}}
	got := tbl.listOutFields(base.DXDatabaseTypePostgreSQL, []string{"id", "phone", "email"})
	if len(got) != 3 || got[0] != "id" || !strings.HasPrefix(got[1], "pgp_sym_decrypt(phone_encrypted") || !strings.HasSuffix(got[1], " AS phone") || got[2] != "email" {
		t.Fatalf("out fields = %v", got)
	}
	plain := (&DXRawTable{}).listOutFields(base.DXDatabaseTypePostgreSQL, []string{"id", "phone"})
	if strings.Join(plain, ",") != "id,phone" {
		t.Fatalf("plain = %v", plain)
	}
}
