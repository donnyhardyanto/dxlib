// Package jsonlist reads a list of values that a request gives to a filter.
package jsonlist

import (
	"fmt"

	"github.com/donnyhardyanto/dxlib/internal/jsonnumber"
)

// Read gives the values of a list as texts or as whole numbers. A value that is
// neither is given as its text, for example a boolean. All values must be of
// one kind: refused names the first value that does not fit, and is empty for a
// list that can be used. A caller must not leave a value out: the rows would be
// other ones than those asked for.
func Read[T any](values []T) (texts []string, numbers []int64, refused string) {
	firstKind := ""
	for i, value := range values {
		kind := ""
		switch v := any(value).(type) {
		case string:
			kind, texts = "text", append(texts, v)
		case int:
			kind, numbers = "number", append(numbers, int64(v))
		case int64:
			kind, numbers = "number", append(numbers, v)
		case float64:
			n, ok := jsonnumber.Whole(v)
			if !ok {
				return nil, nil, fmt.Sprintf("list item %d is a number that is not whole, or is past 2^53-1", i)
			}
			kind, numbers = "number", append(numbers, n)
		case nil:
			return nil, nil, fmt.Sprintf("list item %d is a null", i)
		case map[string]any, []any:
			return nil, nil, fmt.Sprintf("list item %d is a value of type %T", i, v)
		default:
			kind, texts = fmt.Sprintf("%T", v), append(texts, fmt.Sprintf("%v", v))
		}
		if i == 0 {
			firstKind = kind
		}
		if kind != firstKind {
			return nil, nil, fmt.Sprintf("list item %d is a %s in a list that starts with a %s", i, kind, firstKind)
		}
	}
	return texts, numbers, ""
}
