package sqlfile

import (
	"reflect"
	"testing"
)

// BUG-113: the splitter wrote every byte of the file as a rune of its own, so
// each byte of a multi-byte UTF-8 character became a character: 'é' was stored
// as 'Ã©', inside literals and identifiers alike.
func TestSplitKeepsNonASCIIText(t *testing.T) {
	got := loadFromContent("INSERT INTO t (name) VALUES ('café — 東京');\nSELECT 'ñ';")
	want := []string{"INSERT INTO t (name) VALUES ('café — 東京');", "SELECT 'ñ';"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// BUG-114: a dollar-quote tag was read as '$' followed by any run of letters,
// digits and '$', so "$$BEGIN" (a body that starts right after the tag) was not
// taken for a quote, and the ';' inside the body ended the statement there.
// A positional parameter such as $1 is not a quote.
func TestSplitDollarQuotedBodies(t *testing.T) {
	for _, c := range []struct {
		name string
		in   string
		want []string
	}{
		{
			"body right after $$",
			"CREATE FUNCTION f() RETURNS int AS $$BEGIN RETURN 1; END$$ LANGUAGE plpgsql;\nSELECT 1;",
			[]string{"CREATE FUNCTION f() RETURNS int AS $$BEGIN RETURN 1; END$$ LANGUAGE plpgsql;", "SELECT 1;"},
		},
		{
			"named tag with body right after",
			"DO $body$BEGIN PERFORM 1; END$body$;\nSELECT 2;",
			[]string{"DO $body$BEGIN PERFORM 1; END$body$;", "SELECT 2;"},
		},
		{
			"named tag with a space",
			"DO $fn$ BEGIN PERFORM 1; END $fn$;",
			[]string{"DO $fn$ BEGIN PERFORM 1; END $fn$;"},
		},
		{
			"positional parameters",
			"PREPARE p AS SELECT $1 + $2;\nSELECT 3;",
			[]string{"PREPARE p AS SELECT $1 + $2;", "SELECT 3;"},
		},
	} {
		if got := loadFromContent(c.in); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
}
