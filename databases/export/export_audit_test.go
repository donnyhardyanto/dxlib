package export

import (
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/donnyhardyanto/dxlib/databases/db"
	"github.com/donnyhardyanto/dxlib/errors"
	"github.com/donnyhardyanto/dxlib/utils"
)

// failingFile accepts the first few bytes, then every write fails, as a full
// disk does; Close fails too.
type failingFile struct{ written int }

func (f *failingFile) Write(p []byte) (int, error) {
	if f.written+len(p) > 8 {
		return 0, errors.New("no space left on device")
	}
	f.written += len(p)
	return len(p), nil
}

func (f *failingFile) Close() error { return errors.New("no space left on device") }

// BUG-124: the CSV export to a file flushed and closed in defers whose
// errors were dropped. csv.Writer buffers 4 KiB, so for a small export every
// byte is written by the deferred Flush: a full disk left an empty or cut
// file and ExportQueryResults returned nil.
func TestExportCSVReportsAWriteFailure(t *testing.T) {
	saved := createExportFile
	t.Cleanup(func() { createExportFile = saved })
	createExportFile = func(string) (io.WriteCloser, error) { return &failingFile{}, nil }

	rowsInfo := &db.DXDatabaseTableRowsInfo{Columns: []string{"name"}}
	rows := []utils.JSON{{"name": "a fairly long value that does not fit"}}
	path := filepath.Join(t.TempDir(), "out.csv")
	if err := ExportQueryResults(rowsInfo, rows, ExportOptions{Format: CSV, FilePath: path}); err == nil {
		t.Errorf("CSV export to a file whose writes fail returned nil")
	}
}

// BUG-124: a CSV export that fails part way leaves no file behind.
func TestExportCSVRemovesAPartialFile(t *testing.T) {
	saved := createExportFile
	t.Cleanup(func() { createExportFile = saved })
	dir := t.TempDir()
	path := filepath.Join(dir, "out.csv")
	createExportFile = func(name string) (io.WriteCloser, error) {
		f, err := os.Create(name)
		if err != nil {
			return nil, err
		}
		return &closeFails{File: f}, nil
	}
	rowsInfo := &db.DXDatabaseTableRowsInfo{Columns: []string{"name"}}
	if err := ExportQueryResults(rowsInfo, []utils.JSON{{"name": "x"}}, ExportOptions{Format: CSV, FilePath: path}); err == nil {
		t.Fatalf("CSV export whose Close fails returned nil")
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Errorf("the partial file %s is left behind (stat: %v)", path, err)
	}
}

type closeFails struct{ *os.File }

func (c *closeFails) Close() error {
	_ = c.File.Close()
	return errors.New("input/output error")
}

// BUG-125: an unknown Timezone was ignored without a word, so timestamps
// were written in their original zone while the caller asked for another.
func TestExportUnknownTimezone(t *testing.T) {
	rowsInfo := &db.DXDatabaseTableRowsInfo{Columns: []string{"at"}}
	rows := []utils.JSON{{"at": time.Date(2026, 12, 4, 1, 0, 0, 0, time.UTC)}}
	for _, f := range []ExportFormat{CSV, XLSX} {
		if _, _, err := ExportToStream(rowsInfo, rows, ExportOptions{Format: f, SheetName: "S", Timezone: "Mars/Olympus"}); err == nil {
			t.Errorf("%s stream with an unknown timezone: no error", f)
		}
		path := filepath.Join(t.TempDir(), "out")
		if err := ExportQueryResults(rowsInfo, rows, ExportOptions{Format: f, SheetName: "S", FilePath: path, Timezone: "Mars/Olympus"}); err == nil {
			t.Errorf("%s file with an unknown timezone: no error", f)
		}
	}
	if data, _, err := ExportToStream(rowsInfo, rows, ExportOptions{Format: CSV, Timezone: "Asia/Jakarta"}); err != nil || string(data) != "at\n2026-12-04 08:00:00\n" {
		t.Errorf("known timezone: data=%q err=%v", data, err)
	}
}
