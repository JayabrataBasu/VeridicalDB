package catalog

import (
	"path/filepath"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
	"github.com/JayabrataBasu/VeridicalDB/pkg/wal"
)

// TestInsertFlushesWALBeforeDataPage is a regression test for
// AUDIT_2026-10.md finding S3: MVCCTableManager.Insert must log its WAL
// record and durably flush it before the corresponding data page is
// written, not after. Previously the data page was written (and fsynced)
// first, so a crash between the two left a durable page with no
// corresponding WAL record. This is observed here via wal.WAL.FlushedLSN:
// a write-ahead-correct Insert must leave nothing buffered afterward.
func TestInsertFlushesWALBeforeDataPage(t *testing.T) {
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

	beforeInsert := w.FlushedLSN()
	rid, err := mtm.Insert("t", []Value{NewInt32(1), NewText("a")}, tx)
	if err != nil {
		t.Fatalf("Insert: %v", err)
	}
	afterInsert := w.FlushedLSN()
	if afterInsert <= beforeInsert {
		t.Fatalf("expected Insert to durably flush its WAL record (FlushedLSN %d -> %d), not defer it to commit", beforeInsert, afterInsert)
	}
	if afterInsert != w.CurrentLSN() {
		t.Fatalf("expected nothing left buffered after Insert: FlushedLSN=%d CurrentLSN=%d", afterInsert, w.CurrentLSN())
	}

	beforeDelete := w.FlushedLSN()
	if err := mtm.MarkDeleted(rid, tx); err != nil {
		t.Fatalf("MarkDeleted: %v", err)
	}
	afterDelete := w.FlushedLSN()
	if afterDelete <= beforeDelete {
		t.Fatalf("expected MarkDeleted to durably flush its WAL record (FlushedLSN %d -> %d), not defer it to commit", beforeDelete, afterDelete)
	}
	if afterDelete != w.CurrentLSN() {
		t.Fatalf("expected nothing left buffered after MarkDeleted: FlushedLSN=%d CurrentLSN=%d", afterDelete, w.CurrentLSN())
	}

	if err := txnLogger.Commit(tx.ID); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}
