package wal

import (
	"os"
	"path/filepath"
	"testing"
)

func updateRecord(size int) *Record {
	return &Record{TxID: 2, Type: RecordInsert, TableName: "t", Data: make([]byte, size)}
}

func countRecords(t *testing.T, dir string) (n int) {
	t.Helper()
	it, err := OpenReader(filepath.Join(dir, FileName), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = it.Close() }()
	for {
		record, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		if record == nil {
			return n
		}
		n++
	}
}

func TestBufferLimit(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(Config{DataDir: dir, BufferSize: 1000})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if _, err := w.Append(updateRecord(300)); err != nil {
			t.Fatal(err)
		}
		if len(w.buffer) > 1000 {
			t.Fatalf("%d bytes are buffered, over the limit of 1000", len(w.buffer))
		}
	}
	if w.FlushedLSN() == w.CurrentLSN() {
		t.Error("records count as durable without an fsync")
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if w.FlushedLSN() != w.CurrentLSN() {
		t.Error("not everything is durable after Flush")
	}
	if n := countRecords(t, dir); n != 20 {
		t.Errorf("%d records in the log, want 20", n)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// After a failed write it is not known what the file holds, and a commit was
// reported as failed. Writing the same buffer again could make it succeed.
func TestNothingIsWrittenAfterAFailure(t *testing.T) {
	dir := t.TempDir()
	w, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.AppendAndFlush(updateRecord(10)); err != nil {
		t.Fatal(err)
	}
	good := w.file
	readOnly, err := os.Open(filepath.Join(dir, FileName))
	if err != nil {
		t.Fatal(err)
	}
	w.file = readOnly
	if _, err := w.AppendAndFlush(updateRecord(10)); err == nil {
		t.Fatal("wrote to a read-only file")
	}
	w.file = good
	_ = readOnly.Close()
	if _, err := w.AppendAndFlush(updateRecord(10)); err == nil {
		t.Error("wrote to the log after a failure")
	}
	_ = w.Close()
	if n := countRecords(t, dir); n != 1 {
		t.Errorf("%d records in the log, want only the one before the failure", n)
	}
}
