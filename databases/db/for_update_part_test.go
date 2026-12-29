package db

import (
	"strings"
	"testing"
)

// BUG-202: only the value true locked the rows. The text "FOR UPDATE", which
// the select of a table with encrypted columns takes, was left out with no
// error, so the caller went on with rows that were not locked.
func TestSelectLocksTheRowsForATextToo(t *testing.T) {
	build := func(driver string, part any) (string, error) {
		return SQLPartConstructSelect(driver, "account", []string{"id"}, nil, nil, nil, nil, nil, part, nil, nil, "")
	}
	for driver, lock := range map[string]string{
		"postgres": " for update", "mariadb": " for update", "oracle": " for update", "sqlserver": " WITH (UPDLOCK, ROWLOCK)",
	} {
		for _, part := range []any{true, "FOR UPDATE", "for update", " For  Update "} {
			if s, err := build(driver, part); err != nil || !strings.Contains(s, lock) {
				t.Errorf("%s, %#v: %q, %v, want a lock", driver, part, s, err)
			}
		}
		for _, part := range []any{nil, false, ""} {
			if s, err := build(driver, part); err != nil || strings.Contains(s, lock) {
				t.Errorf("%s, %#v: %q, %v, want no lock", driver, part, s, err)
			}
		}
		for _, part := range []any{"FOR SHARE", "FOR UPDATE SKIP LOCKED", "FOR UPDATE; DROP TABLE account", " ", 1} {
			if s, err := build(driver, part); err == nil || !strings.Contains(err.Error(), "FOR_UPDATE_NOT_SUPPORTED") {
				t.Errorf("%s, %#v: %q, %v, want an error", driver, part, s, err)
			}
		}
	}
	if s, err := build("oracle", "FOR UPDATE"); err != nil || strings.Contains(s, "fetch next") {
		t.Errorf("oracle: %q, %v", s, err)
	}
	if _, err := SQLPartConstructSelect("oracle", "account", nil, nil, nil, nil, 1, 5, "FOR UPDATE", nil, nil, ""); err == nil {
		t.Error("oracle: an offset under a lock is not refused for the text")
	}
}
