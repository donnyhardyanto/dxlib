package language

import (
	"strings"
	"testing"
)

// ParseDictionary read lines with a bufio.Scanner and ignored its error: a
// line past 64 KiB stopped the scan, and every entry after it was dropped
// without a word (BUG-083).
func TestParseDictionaryKeepsTheLinesAfterALongOne(t *testing.T) {
	content := "first=1\nlong=" + strings.Repeat("x", 70*1024) + "\r\nlast=2\r\n# comment\n"
	dict := ParseDictionary(content)
	if dict["first"] != "1" || dict["last"] != "2" {
		t.Fatalf("got first=%q last=%q", dict["first"], dict["last"])
	}
	if len(dict["long"]) != 70*1024 {
		t.Fatalf("long value has %d bytes", len(dict["long"]))
	}
}
