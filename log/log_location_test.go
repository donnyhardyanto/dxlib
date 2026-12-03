package log

import (
	"errors"
	"testing"
)

// A location the caller names is kept when an error is logged with it.
// LogText replaced it with the prefix whenever err was not nil, so
// Panic(location, err) never logged its location (BUG-051).
func TestLogTextKeepsTheCallersLocationWithAnError(t *testing.T) {
	prev := OnError
	t.Cleanup(func() { OnError = prev })
	var got string
	OnError = func(l *DXLog, errPrev error, severity DXLogLevel, location string, text string, stack string) error {
		got = location
		return nil
	}
	l := DXLog{Prefix: "svc"}
	l.LogText(errors.New("boom"), DXLogLevelError, "orders.Create", "failed")
	if got != "orders.Create" {
		t.Errorf("location = %q, want the caller's %q", got, "orders.Create")
	}
	l.LogText(errors.New("boom"), DXLogLevelWarn, "", "")
	if got != "svc" {
		t.Errorf("an empty location = %q, want the prefix %q", got, "svc")
	}
}
