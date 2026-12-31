package wal

import (
	"os"
	"testing"
	"time"
)

// TestIteratorNextHandlesShortReads is a regression test for
// AUDIT_2026-10.md finding S4: Iterator.Next must not treat a legitimate
// short Read (permitted by the io.Reader contract) as record corruption.
// It feeds a real, correctly-encoded record through an os.Pipe in small
// chunks, which reliably produces short reads on the pipe's read end.
func TestIteratorNextHandlesShortReads(t *testing.T) {
	rec := &Record{
		Type:      RecordInsert,
		TxID:      1,
		PrevLSN:   InvalidLSN,
		TableName: "t",
		PageID:    1,
		SlotID:    0,
		Data:      []byte("short-read-regression-payload"),
	}
	encoded, err := rec.Encode()
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe: %v", err)
	}
	defer func() { _ = r.Close() }()

	go func() {
		defer func() { _ = w.Close() }()
		for i := 0; i < len(encoded); i += 3 {
			end := i + 3
			if end > len(encoded) {
				end = len(encoded)
			}
			_, _ = w.Write(encoded[i:end])
			time.Sleep(time.Millisecond) // encourage the reader to see each chunk separately
		}
	}()

	it := &Iterator{file: r, offset: 0, size: int64(len(encoded))}
	got, err := it.Next()
	if err != nil {
		t.Fatalf("Next() returned an error on a chunked-but-valid record: %v", err)
	}
	if got == nil {
		t.Fatal("Next() returned nil record for a valid chunked record")
	}
	if got.TableName != "t" || string(got.Data) != "short-read-regression-payload" {
		t.Errorf("decoded record mismatch: table=%q data=%q", got.TableName, got.Data)
	}
}
