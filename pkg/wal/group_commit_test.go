package wal

import (
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func openTestWAL(t *testing.T, bufferSize int) *WAL {
	t.Helper()
	w, err := Open(Config{DataDir: t.TempDir(), BufferSize: bufferSize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w
}

// Transactions that commit at the same time share an fsync, which is by far the
// slowest part of a commit. None may return before its own record is synced.
func TestConcurrentCommitsShareSyncs(t *testing.T) {
	w := openTestWAL(t, 0)
	var syncs atomic.Int32
	var synced atomic.Int64 // the size of the file when the last sync began
	w.sync = func(f *os.File) error {
		info, err := f.Stat()
		if err != nil {
			return err
		}
		syncs.Add(1)
		time.Sleep(2 * time.Millisecond)
		synced.Store(info.Size())
		return f.Sync()
	}
	const clients, each = 16, 20
	var wg sync.WaitGroup
	for range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				lsn, err := w.AppendAndFlush(&Record{TxID: 1, Type: RecordCommit})
				if err != nil {
					t.Error(err)
					return
				}
				if int64(lsn) >= synced.Load() {
					t.Errorf("record at %d returned, but only %d bytes are synced", lsn, synced.Load())
				}
			}
		}()
	}
	wg.Wait()
	if n := syncs.Load(); n > clients*each/3 {
		t.Errorf("%d syncs for %d commits", n, clients*each)
	}
}

// Nobody else has to wait for the disk while a commit does.
func TestAppendDoesNotWaitForSync(t *testing.T) {
	w := openTestWAL(t, 0)
	began, resume := make(chan bool), make(chan bool)
	w.sync = func(f *os.File) error {
		close(began)
		<-resume
		return f.Sync()
	}
	flushed := make(chan error, 1)
	go func() {
		_, err := w.AppendAndFlush(&Record{TxID: 1, Type: RecordCommit})
		flushed <- err
	}()
	<-began
	appended := make(chan error, 1)
	go func() {
		_, err := w.Append(&Record{TxID: 2, Type: RecordBegin})
		appended <- err
	}()
	select {
	case err := <-appended:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(5 * time.Second):
		t.Error("Append waits for the sync")
	}
	close(resume)
	if err := <-flushed; err != nil {
		t.Error(err)
	}
	if w.FlushedLSN() >= w.CurrentLSN() {
		t.Error("the later record counts as synced")
	}
	w.sync = (*os.File).Sync
}

// Everyone who waited for a sync that failed must hear of it.
func TestFailedSyncFailsAllWaiting(t *testing.T) {
	w := openTestWAL(t, 0)
	broken := errors.New("broken disk")
	w.sync = func(*os.File) error {
		time.Sleep(20 * time.Millisecond)
		return broken
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := w.AppendAndFlush(&Record{TxID: 1, Type: RecordCommit}); !errors.Is(err, broken) {
				t.Errorf("got %v", err)
			}
		}()
	}
	wg.Wait()
}

// Records that are written while the log is truncated must not get lost.
func TestTruncateWhileAppending(t *testing.T) {
	w := openTestWAL(t, 256)
	stop := make(chan bool)
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				rec := &Record{TxID: 1, Type: RecordInsert, TableName: "t", Data: []byte(strings.Repeat("x", 100))}
				if _, err := w.Append(rec); err != nil {
					t.Error(err)
					return
				}
				if i%50 == 0 {
					if err := w.Flush(); err != nil {
						t.Error(err)
						return
					}
				}
			}
		}()
	}
	var truncateErr error
	for deadline := time.Now().Add(time.Second); time.Now().Before(deadline) && truncateErr == nil; {
		at := w.FlushedLSN()
		time.Sleep(time.Millisecond)
		truncateErr = w.Truncate(at)
	}
	close(stop)
	wg.Wait()
	if truncateErr != nil {
		t.Fatal(truncateErr)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	it, err := w.NewIterator()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = it.Close() }()
	for {
		rec, err := it.Next()
		if err != nil {
			t.Fatalf("at LSN %d of %d: %v", it.LSN(), w.CurrentLSN(), err)
		}
		if rec == nil {
			break
		}
	}
	if it.LSN() != w.CurrentLSN() {
		t.Errorf("the log ends at %d, want %d", it.LSN(), w.CurrentLSN())
	}
}
