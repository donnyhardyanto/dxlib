package api

import (
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"

	dxlibConfiguration "github.com/donnyhardyanto/dxlib/configuration"
	"github.com/donnyhardyanto/dxlib/utils"
)

// corsConfigAPI applies a configuration whose API block is block to a new API.
// before, when not nil, runs before the configuration is applied.
func corsConfigAPI(t *testing.T, block utils.JSON, before func(a *DXAPI)) *DXAPI {
	t.Helper()
	const configurationNameId, name = "api-cors-test", "cors"
	data := utils.JSON{name: block}
	dxlibConfiguration.Manager.Configurations[configurationNameId] = &dxlibConfiguration.DXConfiguration{NameId: configurationNameId, Data: &data}
	a, err := Manager.NewAPI(name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		delete(dxlibConfiguration.Manager.Configurations, configurationNameId)
		delete(Manager.APIs, name)
	})
	if before != nil {
		before(a)
	}
	if err := a.ApplyConfigurations(configurationNameId); err != nil {
		t.Fatal(err)
	}
	return a
}

// ApplyConfigurations takes cors-allowed-origins as a text, and a block without
// the key keeps the list that the program set.
func TestApplyConfigurationsReadsCORSAllowedOrigins(t *testing.T) {
	const inCode = "https://code.example"
	for _, c := range []struct {
		name  string
		block utils.JSON
		want  string
	}{
		{"list", utils.JSON{"cors-allowed-origins": "https://a.example,https://b.example"}, "https://a.example,https://b.example"},
		{"bytes", utils.JSON{"cors-allowed-origins": []byte("https://a.example")}, "https://a.example"},
		{"star", utils.JSON{"cors-allowed-origins": "*"}, "*"},
		{"empty", utils.JSON{"cors-allowed-origins": ""}, ""},
		{"absent", utils.JSON{}, inCode},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.block["address"] = "127.0.0.1:0"
			a := corsConfigAPI(t, c.block, func(a *DXAPI) { a.CORSAllowedOrigins = inCode })
			if a.CORSAllowedOrigins != c.want {
				t.Errorf("CORSAllowedOrigins = %q, want %q", a.CORSAllowedOrigins, c.want)
			}
		})
	}
}

// A cors-allowed-origins that is not a text stops the process at the start.
// Dropped, it would leave the list empty, and an empty list allows every
// website. The check runs in a child process, because the fatal log exits.
func TestApplyConfigurationsRefusesCORSAllowedOriginsOfAnotherType(t *testing.T) {
	const flag = "DXLIB_API_CORS_CRASH_CHILD"
	const otherSetting = "value-of-another-key"
	cases := []struct {
		name     string
		value    any
		typeName string
	}{
		{"array", []any{"https://a.example"}, "[]interface {}"},
		{"array of texts", []string{"https://a.example"}, "[]string"},
		{"object", utils.JSON{"origin": "https://a.example"}, "map[string]interface {}"},
		{"number", float64(1), "float64"},
		{"bool", true, "bool"},
		{"null", nil, "<nil>"},
	}

	if child := os.Getenv(flag); child != "" {
		for _, c := range cases {
			if c.name == child {
				a := corsConfigAPI(t, utils.JSON{"address": "127.0.0.1:0", "another-key": otherSetting, "cors-allowed-origins": c.value}, nil)
				// Reaching here means the process did not exit; make that visible.
				t.Logf("APPLY_CONFIGURATIONS_RETURNED_INSTEAD_OF_EXITING:CORSAllowedOrigins=%q", a.CORSAllowedOrigins)
				os.Exit(3)
			}
		}
		t.Fatalf("no case %q", child)
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestApplyConfigurationsRefusesCORSAllowedOriginsOfAnotherType$", "-test.v")
			cmd.Env = append(os.Environ(), flag+"="+c.name)
			out, err := cmd.CombinedOutput()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				t.Fatalf("child did not exit with a failure status (err=%v); output:\n%s", err, out)
			}
			if code := exitErr.ExitCode(); code != 1 {
				t.Errorf("child exit code %d, want 1 (the fatal-log exit); output:\n%s", code, out)
			}
			want := "CORS_CONFIG_ERROR:api-cors-test.cors/cors-allowed-origins:WRONG_TYPE:" + c.typeName + ":EXPECTED_TEXT"
			if !strings.Contains(string(out), want) {
				t.Errorf("child output does not carry %q:\n%s", want, out)
			}
			if strings.Contains(string(out), otherSetting) {
				t.Errorf("child output prints another setting of the block:\n%s", out)
			}
		})
	}
}
