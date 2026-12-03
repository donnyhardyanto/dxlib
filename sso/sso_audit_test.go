package sso

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

// A missing or mistyped field is an error naming the field. ApplyData asserted
// every field and panicked on the first one absent from the configuration
// (BUG-057).
func TestApplyDataNamesAMissingField(t *testing.T) {
	d := utils.JSON{
		"nameid": "org", "hmac_secret": "s", "redis_nameid": "r",
		"authentication_method": "url",
	}
	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("ApplyData panicked: %v", r)
			}
		}()
		err = (&DXOrganization{}).ApplyData(d)
	}()
	if err == nil || !strings.Contains(err.Error(), "name") {
		t.Errorf("ApplyData = %v, want an error naming the missing field", err)
	}
}
