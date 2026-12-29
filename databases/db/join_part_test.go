package db

import (
	"strings"
	"testing"
)

// BUG-203: a select took its join as a string without a check, so a join of
// another type ended in a panic.
func TestSelectRefusesAJoinOfAnotherType(t *testing.T) {
	const text = "INNER JOIN branch ON account.branch_id = branch.id"
	build := func(join any) (s string, err error) {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("%T: panic: %v", join, r)
			}
		}()
		return SQLPartConstructSelect("postgres", "account", []string{"id"}, nil, join, nil, nil, nil, nil, nil, nil, "")
	}
	for _, join := range []any{[]string{text}, []struct{ Table string }{{"branch"}}, 5, []byte(text)} {
		if s, err := build(join); err == nil || !strings.Contains(err.Error(), "JOIN_TYPE_NOT_SUPPORTED") {
			t.Errorf("%T: %q, %v, want JOIN_TYPE_NOT_SUPPORTED", join, s, err)
		}
	}
	for _, join := range []any{nil, "", text} {
		s, err := build(join)
		if err != nil || join == text && !strings.Contains(s, text) {
			t.Errorf("%#v: %q, %v", join, s, err)
		}
	}
}
