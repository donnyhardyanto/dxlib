package json

import (
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/donnyhardyanto/dxlib/utils"
)

// BUG-199: PrettyPrint wrote the data to the standard output when it could not
// be marshalled, and GetBool put the value in its error.
func TestPrettyPrintWritesNoDataToTheStandardOutput(t *testing.T) {
	read, write, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = write
	_, err = PrettyPrint(utils.JSON{"password": "hunter2", "c": make(chan int)})
	os.Stdout = stdout
	_ = write.Close()
	printed, _ := io.ReadAll(read)
	_ = read.Close()
	if len(printed) > 0 {
		t.Errorf("printed %q", printed)
	}
	var unsupported *json.UnsupportedTypeError
	if !errors.As(err, &unsupported) || strings.Contains(err.Error(), "hunter2") {
		t.Errorf("err = %v", err)
	}
}

func TestGetBoolErrorHoldsNoValue(t *testing.T) {
	for _, value := range []any{"hunter2", []string{"hunter2"}} {
		_, err := GetBool(utils.JSON{"password": value}, "password")
		if err == nil || strings.Contains(err.Error(), "hunter2") || !strings.Contains(err.Error(), `"password"`) {
			t.Errorf("%T: err = %v, want the key and no value", value, err)
		}
	}
}
