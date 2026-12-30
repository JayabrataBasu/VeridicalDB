package storage

import (
	"encoding/binary"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/wal"
)

func newLoggedStorage(t *testing.T, tables ...string) (*Storage, *wal.WAL) {
	t.Helper()
	dir := t.TempDir()
	w, err := wal.Open(wal.Config{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	s := NewStorage(dir, 4096, w)
	t.Cleanup(func() { _ = s.Close() })
	for _, table := range tables {
		if err := s.CreateTable(table); err != nil {
			t.Fatal(err)
		}
	}
	return s, w
}

func insertLogged(t *testing.T, s *Storage, w *wal.WAL, table, data string) RID {
	t.Helper()
	rid, err := s.InsertWithWAL(table, []byte(data), func(page uint32, slot int) (wal.LSN, error) {
		return w.Append(&wal.Record{TxID: 1, Type: wal.RecordInsert, TableName: table, PageID: page, SlotID: uint16(slot), Data: []byte(data)})
	})
	if err != nil {
		t.Fatal(err)
	}
	return rid
}

func fileSize(t *testing.T, s *Storage, table string) int64 {
	t.Helper()
	info, err := os.Stat(s.tablePath(table))
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

// The log makes changes durable, so pages wait in memory: writing each one at
// once made every row cost an fsync.
func TestLoggedPagesAreWrittenLater(t *testing.T) {
	s, w := newLoggedStorage(t, "a")
	row := strings.Repeat("x", 1000)
	var rids []RID
	for i := range 20 {
		rids = append(rids, insertLogged(t, s, w, "a", fmt.Sprint(i, row)))
	}
	if n := fileSize(t, s, "a"); n != 4096 {
		t.Errorf("the file has %d bytes before a flush, want only its first page", n)
	}
	check := func(s *Storage) {
		t.Helper()
		if n, err := s.PageCount("a"); err != nil || n != rids[len(rids)-1].Page+1 {
			t.Errorf("PageCount = %d, %v", n, err)
		}
		for i, rid := range rids {
			if data, err := s.Fetch(rid); err != nil || string(data) != fmt.Sprint(i, row) {
				t.Errorf("row %d: %.10s, %v", i, data, err)
			}
		}
	}
	check(s)
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	check(s)
	other := NewStorage(s.dataDir, 4096, nil)
	defer func() { _ = other.Close() }()
	check(other)
}

// A page may never reach the disk before the log records of its changes.
func TestLogIsWrittenBeforePages(t *testing.T) {
	s, w := newLoggedStorage(t, "a", "b")
	s.maxDirty = 3
	row := strings.Repeat("x", 1000)
	var rids []RID
	for i := range 200 {
		table := []string{"a", "b"}[i%2]
		rids = append(rids, insertLogged(t, s, w, table, fmt.Sprint(i, row)))
		if n := s.dirty.Load(); n > 4 {
			t.Fatalf("%d pages wait to be written", n)
		}
		file, err := os.ReadFile(s.tablePath(table))
		if err != nil {
			t.Fatal(err)
		}
		for off := 0; off < len(file); off += 4096 {
			if lsn := wal.LSN(binary.LittleEndian.Uint64(file[off:])); lsn >= w.FlushedLSN() && lsn > 0 {
				t.Fatalf("page %d of %s has LSN %d, but the log is only written up to %d", off/4096, table, lsn, w.FlushedLSN())
			}
		}
	}
	if fileSize(t, s, "a") < 10*4096 {
		t.Error("pages over the limit were not written")
	}
	if err := s.Close(); err != nil { // writes the rest
		t.Fatal(err)
	}
	other := NewStorage(s.dataDir, 4096, nil)
	defer func() { _ = other.Close() }()
	for i, rid := range rids {
		if data, err := other.Fetch(rid); err != nil || string(data) != fmt.Sprint(i, row) {
			t.Errorf("row %d: %.10s, %v", i, data, err)
		}
	}
}

// Changed pages must survive being pushed out of the cache.
func TestChangedPagesOutliveTheCache(t *testing.T) {
	s, w := newLoggedStorage(t, "a")
	s.bufferPool.SetMaxPages(2)
	row := strings.Repeat("x", 1000)
	var rids []RID
	for i := range 60 {
		rids = append(rids, insertLogged(t, s, w, "a", fmt.Sprint(i, row)))
	}
	for i, rid := range rids {
		if data, err := s.Fetch(rid); err != nil || string(data) != fmt.Sprint(i, row) {
			t.Errorf("row %d: %.10s, %v", i, data, err)
		}
	}
}

// If the log cannot be written, neither can the pages.
func TestPagesAreNotWrittenWithoutTheLog(t *testing.T) {
	s, w := newLoggedStorage(t, "a")
	insertLogged(t, s, w, "a", "x")
	before, err := os.ReadFile(s.tablePath("a"))
	if err != nil {
		t.Fatal(err)
	}
	_ = w.Close()
	if err := s.Flush(); err == nil {
		t.Error("no error")
	}
	after, err := os.ReadFile(s.tablePath("a"))
	if err != nil || string(after) != string(before) {
		t.Errorf("the page was written, %v", err)
	}
}

// Changes that are not logged are on disk when the call returns.
func TestUnloggedChangesAreWrittenAtOnce(t *testing.T) {
	s, w := newLoggedStorage(t, "a")
	insertLogged(t, s, w, "a", "logged")
	rid, err := s.Insert("a", []byte("not logged"))
	if err != nil {
		t.Fatal(err)
	}
	other := NewStorage(s.dataDir, 4096, nil)
	defer func() { _ = other.Close() }()
	if data, err := other.Fetch(rid); err != nil || string(data) != "not logged" {
		t.Errorf("%q, %v", data, err)
	}
	if w.FlushedLSN() != w.CurrentLSN() {
		t.Error("the page was written before the log")
	}
}
