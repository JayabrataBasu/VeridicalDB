package catalog

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// A scan must reach every page, however large the table is.
func TestScanReadsMoreThanTenThousandPages(t *testing.T) {
	dir := t.TempDir()
	const pageSize, pages = 512, 10_050
	open := func() *MVCCTableManager {
		tm, err := NewTableManager(dir, pageSize, nil)
		if err != nil {
			t.Fatal(err)
		}
		mgr := txn.NewManager()
		mgr.RestoreCommitted(map[txn.TxID]bool{2: true})
		mgr.RestoreNextTxID(3)
		return NewMVCCTableManager(tm, mgr, nil)
	}

	mtm := open()
	if err := mtm.CreateTable("t", []Column{{Name: "id", Type: TypeInt32}}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := mtm.Insert("t", []Value{NewInt32(1)}, &txn.Transaction{ID: 2}); err != nil {
		t.Fatal(err)
	}
	files, _ := filepath.Glob(filepath.Join(dir, "tables", "*.tbl"))
	if len(files) != 1 {
		t.Fatalf("table files = %v", files)
	}
	page, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(files[0], bytes.Repeat(page[:pageSize], pages), 0o644); err != nil {
		t.Fatal(err)
	}

	mtm = open()
	rows := 0
	err = mtm.Scan("t", mtm.TxnManager().Begin(), func(*MVCCRow) (bool, error) {
		rows++
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if rows != pages {
		t.Fatalf("scan returned %d rows, want %d", rows, pages)
	}
}
