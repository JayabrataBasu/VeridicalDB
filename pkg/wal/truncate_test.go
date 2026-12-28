package wal

import (
	"os"
	"path/filepath"
	"testing"
)

func readTxIDs(t *testing.T, w *WAL, from LSN) (ids []uint64, lsns []LSN) {
	t.Helper()
	if err := w.Iterate(from, func(r *Record) error {
		ids, lsns = append(ids, r.TxID), append(lsns, r.LSN)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return ids, lsns
}

func TestTruncateKeepsLSNs(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	var lsns []LSN
	add := func(id uint64) {
		t.Helper()
		lsn, err := w.AppendAndFlush(&Record{Type: RecordInsert, TxID: id, TableName: "t", Data: []byte("data")})
		if err != nil {
			t.Fatal(err)
		}
		lsns = append(lsns, lsn)
	}
	for id := uint64(1); id <= 4; id++ {
		add(id)
	}
	before := w.Size()
	for i := 2; i <= 3; i++ { // truncate twice: the second starts from a rebased log
		if err := w.Truncate(lsns[i]); err != nil {
			t.Fatal(err)
		}
	}
	if w.Size() >= before {
		t.Errorf("log is still %d bytes (was %d)", w.Size(), before)
	}
	add(5)
	check := func() {
		t.Helper()
		ids, got := readTxIDs(t, w, 0)
		if len(ids) != 2 || ids[0] != 4 || ids[1] != 5 || got[0] != lsns[3] || got[1] != lsns[4] {
			t.Fatalf("records %v at %v, want 4 and 5 at %v", ids, got, lsns[3:])
		}
		if ids, _ := readTxIDs(t, w, lsns[4]); len(ids) != 1 || ids[0] != 5 {
			t.Fatalf("reading from LSN %d gave %v", lsns[4], ids)
		}
	}
	check()
	if err := w.Truncate(lsns[4] + 1); err == nil {
		t.Error("log cut in the middle of a record")
	}
	next := w.CurrentLSN()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// A torn tail must still be found and removed at the right place.
	path := filepath.Join(dir, FileName)
	data, _ := os.ReadFile(path)
	if err := os.WriteFile(path, append(data, 60, 0, 0, 0, 5), 0o644); err != nil {
		t.Fatal(err)
	}
	if w, err = Open(dir); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	if n, err := w.RepairTail(); err != nil || n != 5 {
		t.Fatalf("RepairTail = %d, %v; want 5", n, err)
	}
	if w.CurrentLSN() != next {
		t.Fatalf("next LSN %d, want %d", w.CurrentLSN(), next)
	}
	check()
}

// Logs written before LSNs were separate from file offsets have a shorter header.
func TestOldFormatLog(t *testing.T) {
	dir := t.TempDir()
	data := []byte(magicV1)
	for id := uint64(1); id <= 3; id++ {
		rec, err := (&Record{Type: RecordCommit, TxID: id}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		data = append(data, rec...)
	}
	if err := os.WriteFile(filepath.Join(dir, FileName), data, 0o644); err != nil {
		t.Fatal(err)
	}
	w, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = w.Close() }()
	ids, lsns := readTxIDs(t, w, 0)
	if len(ids) != 3 || lsns[0] != 8 || w.CurrentLSN() != LSN(len(data)) || w.Truncated() {
		t.Fatalf("records %v at %v, next LSN %d", ids, lsns, w.CurrentLSN())
	}
	if err := w.Truncate(lsns[1]); err != nil {
		t.Fatal(err)
	}
	if ids, got := readTxIDs(t, w, 0); len(ids) != 2 || got[0] != lsns[1] || !w.Truncated() {
		t.Fatalf("after truncation: records %v at %v", ids, got)
	}
}

func TestOpenRejectsForeignFile(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, FileName), []byte("this is not a log file"), 0o644); err != nil {
		t.Fatal(err)
	}
	if w, err := Open(dir); err == nil {
		_ = w.Close()
		t.Fatal("opened a file that is not a log")
	}
}
