package catalog

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
	"github.com/JayabrataBasu/VeridicalDB/pkg/wal"
)

// TestConcurrentMarkDeletedNoLostUpdate is a regression test for
// AUDIT_2026-10.md finding S2: MarkDeleted's Fetch -> CanModify -> SetXMax
// -> Update sequence must be serialized per row, or two concurrent callers
// can both pass CanModify before either writes back, silently losing one
// of their effects even though both report success.
func TestConcurrentMarkDeletedNoLostUpdate(t *testing.T) {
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

	cols := []Column{{Name: "id", Type: TypeInt32, NotNull: true}}
	if err := tm.CreateTable("t", cols, nil); err != nil {
		t.Fatalf("CreateTable: %v", err)
	}

	seedTx, _ := txnLogger.Begin()
	rid, err := mtm.Insert("t", []Value{NewInt32(1)}, seedTx)
	if err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	if err := txnLogger.Commit(seedTx.ID); err != nil {
		t.Fatalf("seed commit: %v", err)
	}

	// Two independent transactions race to mark the same row deleted
	// (modeling concurrent UPDATE/DELETE of the same row). Exactly one
	// must succeed; the other must see a real conflict error, never a
	// silent lost update where both think they succeeded.
	txA, _ := txnLogger.Begin()
	txB, _ := txnLogger.Begin()

	var wg sync.WaitGroup
	results := make([]error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		results[0] = mtm.MarkDeleted(rid, txA)
	}()
	go func() {
		defer wg.Done()
		results[1] = mtm.MarkDeleted(rid, txB)
	}()
	wg.Wait()

	successes := 0
	for _, err := range results {
		if err == nil {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("expected exactly 1 of 2 concurrent MarkDeleted calls to succeed, got %d (errors: %v)", successes, results)
	}

	// The row's final state must have exactly one of the two
	// transactions as XMax, not a corrupted mix — fetch and check its
	// MVCC header directly.
	row, err := mtm.FetchWithMVCC("t", rid)
	if err != nil {
		t.Fatalf("FetchWithMVCC: %v", err)
	}
	if row.Header.XMax != txA.ID && row.Header.XMax != txB.ID {
		t.Fatalf("expected XMax to be set by exactly one of the racing transactions (%d or %d), got %d", txA.ID, txB.ID, row.Header.XMax)
	}
}
