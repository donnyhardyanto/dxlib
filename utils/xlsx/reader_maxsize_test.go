package xlsx

import (
	"bytes"
	"math"
	"testing"
)

// The largest MaxFileSize a caller can set reads the stream as any other:
// OpenReader reads one byte past the limit to tell a file over it, and that
// byte must not overflow the limit into a negative count that reads nothing.
func TestOpenReaderMaxFileSizeAtInt64Max(t *testing.T) {
	data := pkg(t, `<row><c t="s"><v>0</v></c></row>`, nil)
	x, err := OpenReader(bytes.NewReader(data), &ReaderLimits{MaxFileSize: math.MaxInt64})
	if err != nil {
		t.Fatalf("OpenReader with MaxFileSize = MaxInt64: %v", err)
	}
	rows, err := x.GetRows("S")
	if err != nil || !sameRows(rows, [][]string{{"a"}}) {
		t.Fatalf("rows %q, %v", rows, err)
	}
}
