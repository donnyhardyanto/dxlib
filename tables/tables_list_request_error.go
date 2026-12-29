package tables

import (
	"net/http"
	"strings"

	"github.com/donnyhardyanto/dxlib/api"
	"github.com/donnyhardyanto/dxlib/errors"
	tableQueryBuilder "github.com/donnyhardyanto/dxlib/tables/query_builder"
)

// ListRequestRefusedCode is the reason code of a list or download request with
// a filter, a search column or a sort order that the table does not accept.
const ListRequestRefusedCode = "LIST_REQUEST_NOT_ACCEPTED"

// applyListParameter runs apply, which puts the request parameter name onto
// qb, and answers what it refuses with 422: the value is the client's. An error
// that qb had before is the service's own, and is returned as it is, and so is
// every error of a builder with no table. The answer does not name the table.
func applyListParameter(qb *tableQueryBuilder.TableSelectQueryBuilder, name string, apply func() error) error {
	if qb.Error != nil {
		return qb.Error
	}
	err := apply()
	if err == nil {
		err = qb.Error
	}
	if err == nil {
		return nil
	}
	if qb.TableInterface == nil {
		return err
	}
	if text, found := strings.CutPrefix(err.Error(), "SHOULD_NOT_HAPPEN:INVALID_FIELD_NAME_IN_TABLE:"+qb.TableInterface.GetFullTableName()+":"); found {
		err = errors.Errorf("INVALID_FIELD_NAME:%s", text)
	}
	return api.NewAPIError(http.StatusUnprocessableEntity, ListRequestRefusedCode, "reading the request parameter "+name, err,
		"correct the parameter "+name+": use only the field names, operators and values that this list accepts")
}
