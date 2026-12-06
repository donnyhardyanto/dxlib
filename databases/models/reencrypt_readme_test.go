package models

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// BUG-133: the README's one-time re-encrypt steps are the files the
// integration test runs (TestModelReencryptOnLiveEngines), byte for byte.
func TestReadmeHoldsTheTestedReencryptSQL(t *testing.T) {
	readme, err := os.ReadFile(filepath.Join("..", "..", "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join("testdata", "reencrypt", "*.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 4 {
		t.Fatalf("testdata/reencrypt holds %d .sql files; want mariadb, oracle, postgres and sqlserver", len(files))
	}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(readme), strings.TrimSpace(string(b))) {
			t.Errorf("README.md does not hold %s as it is", f)
		}
	}
}

// BUG-145: the README's one-time SQL Server step for a Raw key and salt is the
// file TestModelReencryptRawKeyOnLiveSQLServer runs, byte for byte.
func TestReadmeHoldsTheTestedRawKeySQL(t *testing.T) {
	readme, err := os.ReadFile(filepath.Join("..", "..", "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join("testdata", "rehash", "sqlserver-raw.sql"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(readme), strings.TrimSpace(string(b))) {
		t.Errorf("README.md does not hold testdata/rehash/sqlserver-raw.sql as it is")
	}
}
