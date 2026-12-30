package catalog

import (
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
	"github.com/JayabrataBasu/VeridicalDB/pkg/wal"
)

// TestLogIsDurableBeforeDataPage is a regression test for AUDIT_2026-10.md
// finding S3: a change must be in the log on disk before it is in its page on
// disk, and at the latest when its transaction commits.
func TestLogIsDurableBeforeDataPage(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	walDir := filepath.Join(dir, "wal")

	w, err := wal.Open(walDir)
	if err != nil {
		t.Fatalf("Open WAL: %v", err)
	}
	defer func() { _ = w.Close() }()

	txnMgr := txn.NewManager()
	txnLogger := wal.NewTxnLogger(w, txnMgr)

	tm, err := NewTableManager(dataDir, 4096, w)
	if err != nil {
		t.Fatalf("NewTableManager: %v", err)
	}
	mtm := NewMVCCTableManager(tm, txnMgr, txnLogger)

	cols := []Column{
		{Name: "id", Type: TypeInt32, NotNull: true},
		{Name: "val", Type: TypeText, NotNull: false},
	}
	if err := tm.CreateTable("t", cols, nil); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}

	tx, _ := txnLogger.Begin()

	check := func(what string) {
		t.Helper()
		page, err := os.ReadFile(filepath.Join(dataDir, "tables", tm.catalog.AllTables()[0].StorageName()+".tbl"))
		if err != nil {
			t.Fatal(err)
		}
		if lsn := wal.LSN(binary.LittleEndian.Uint64(page)); lsn > 0 && lsn >= w.FlushedLSN() {
			t.Errorf("%s: the page on disk has LSN %d, but the log ends at %d", what, lsn, w.FlushedLSN())
		}
	}
	rid, err := mtm.Insert("t", []Value{NewInt32(1), NewText("a")}, tx)
	if err != nil {
		t.Fatalf("Insert: %v", err)
	}
	check("insert")
	if err := mtm.MarkDeleted(rid, tx); err != nil {
		t.Fatalf("MarkDeleted: %v", err)
	}
	check("delete")

	if err := txnLogger.Commit(tx.ID); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if w.FlushedLSN() != w.CurrentLSN() {
		t.Errorf("after the commit the log on disk ends at %d, want %d", w.FlushedLSN(), w.CurrentLSN())
	}
	if err := tm.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	check("checkpoint")
}
