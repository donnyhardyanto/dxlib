package configuration

import (
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-190: a second caller that adds data to a configuration names its own sensitive
// keys; they must be masked too, and those of the first caller stay.
func TestAnAddedConfigurationKeepsItsSensitiveKeys(t *testing.T) {
	m := DXConfigurationManager{Configurations: map[string]*DXConfiguration{}}
	m.NewIfNotExistConfiguration("c", "c.json", "json", false, false,
		utils.JSON{"dsn": filterSecret}, []string{"dsn"})
	for range 2 {
		c := m.NewIfNotExistConfiguration("c", "c.json", "json", false, false,
			utils.JSON{"upstream": utils.JSON{"dsn": filterSecret}}, []string{"upstream.dsn"})
		if got := dumpOf(t, c); strings.Contains(got, filterSecret) {
			t.Errorf("the dump holds a value its caller named sensitive: %s", got)
		}
		if len(c.SensitiveDataKey) != 2 {
			t.Errorf("sensitive keys: got %v, want dsn and upstream.dsn once each", c.SensitiveDataKey)
		}
	}
}
