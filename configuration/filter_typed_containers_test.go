package configuration

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

const filterSecret = "hunter2-very-secret"

func dumpOf(t *testing.T, c *DXConfiguration) string {
	t.Helper()
	b, err := json.Marshal(c.FilterSensitiveData())
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// BUG-189: a program can put typed maps in the data; the start-up dump must
// mask a password in them as it does in a map read from a file.
func TestFilterSensitiveDataWalksTypedContainers(t *testing.T) {
	for name, value := range map[string]any{
		"map[string]string": map[string]string{"password": filterSecret},
		"[]map[string]any":  []map[string]any{{"password": filterSecret}},
	} {
		m := DXConfigurationManager{Configurations: map[string]*DXConfiguration{}}
		c := m.NewConfiguration("c", "c.json", "json", false, false, utils.JSON{"upstream": value}, nil)
		if got := dumpOf(t, c); strings.Contains(got, filterSecret) {
			t.Errorf("%s: the dump holds the password: %s", name, got)
		}
	}
}

// BUG-189: a YAML map with a key that is not text is decoded as map[any]any.
func TestFilterSensitiveDataWalksAYAMLMapWithNumberKeys(t *testing.T) {
	c := &DXConfiguration{}
	data, err := c.ByteArrayYAMLToJSON([]byte("ports:\n  1: {name: a, password: " + filterSecret + "}\n  2: {name: b}\n"))
	if err != nil {
		t.Fatal(err)
	}
	c.Data = &data
	want := `{"ports":{"1":{"name":"a","password":"` + utils.MaskRedactedMarker + `"},"2":{"name":"b"}}}`
	if got := dumpOf(t, c); got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

// The values with no secret are printed as before, and the configuration
// itself keeps its values.
func TestFilterSensitiveDataKeepsPlainTypedValues(t *testing.T) {
	texts := map[string]string{"host": "h", "password": filterSecret}
	c := &DXConfiguration{Data: &utils.JSON{
		"texts": texts, "none": map[string]string(nil), "list": []string{"a"},
		"bytes": []byte("ab"), "numbers": map[string]int{"a": 1}, "lists": [][]int{{1}, {2}},
	}}
	dumpOf(t, c)
	if texts["password"] != filterSecret {
		t.Error("the configuration itself changed")
	}
	delete(texts, "password")
	want, err := json.Marshal(*c.Data)
	if err != nil {
		t.Fatal(err)
	}
	if got := dumpOf(t, c); got != string(want) {
		t.Errorf("got %s, want %s", got, want)
	}
}
