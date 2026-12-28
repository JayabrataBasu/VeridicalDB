package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func walSize(t *testing.T, dir string) int64 {
	t.Helper()
	info, err := os.Stat(filepath.Join(dir, "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

func TestCheckpointShrinksWAL(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	execAll(t, s, `BEGIN`, `INSERT INTO k (id, v) VALUES (9, 'rolled back')`, `ROLLBACK`)
	open := sessionOn(t, db, "d")
	execAll(t, open, `BEGIN`, `INSERT INTO k (id, v) VALUES (3, 'open')`)
	before := walSize(t, dir)
	for i := 0; i < 2; i++ {
		if err := db.Checkpoint(); err != nil {
			t.Fatal(err)
		}
	}
	if after := walSize(t, dir); after >= before {
		t.Fatalf("WAL is %d bytes after a checkpoint, %d before", after, before)
	}
	mustExec(t, open, `COMMIT`) // began before the checkpoint
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (4, 'later')`)
	unfinished := sessionOn(t, db, "d")
	execAll(t, unfinished, `BEGIN`, `DELETE FROM k`)
	for i := 0; i < 2; i++ { // the second crash follows a recovery that wrote nothing
		crash(t, db)
		db, s = reopen(t, dir)
		wantRows(t, s, "1=a", "2=b", "3=open", "4=later")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if size := walSize(t, dir); size > 200 {
		t.Errorf("WAL is %d bytes after a clean shutdown", size)
	}
	_, s = reopen(t, dir)
	wantRows(t, s, "1=a", "2=b", "3=open", "4=later")
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (5, 'new')`)
	wantRows(t, s, "1=a", "2=b", "3=open", "4=later", "5=new")
}

// A crash at any step of a checkpoint must lose nothing.
func TestCrashDuringCheckpoint(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	copies := map[string]string{}
	snapshot := func(step string) {
		to := t.TempDir()
		if err := os.CopyFS(to, os.DirFS(dir)); err != nil {
			t.Fatal(err)
		}
		copies[step] = to
	}
	db.checkpointer.SetPageFlusher(func() error {
		snapshot("after begin")
		// Commits after the checkpoint began are not in the saved status.
		mustExec(t, s, `INSERT INTO k (id, v) VALUES (3, 'c')`)
		return db.tm.Checkpoint()
	})
	db.checkpointer.SetStatusSaver(func(status []byte) error {
		snapshot("before status")
		err := db.tm.SaveTxnStatus(status)
		snapshot("after status")
		return err
	})
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	db.checkpointer.SetPageFlusher(db.tm.Checkpoint) // Close checkpoints too
	snapshot("done")
	for step, copyDir := range copies {
		t.Run(step, func(t *testing.T) {
			_, s := reopen(t, copyDir)
			want := []string{"1=a", "2=b", "3=c"}
			if step == "after begin" {
				want = want[:2]
			}
			wantRows(t, s, want...)
		})
	}
}

// Without the status file, committed rows would silently disappear.
func TestMissingTransactionStatusIsAnError(t *testing.T) {
	dir, db, _ := newRecoveryDB(t)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "txn_status")); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(Config{DataDir: dir, Durable: true}); err == nil {
		t.Fatal("opened without knowing which transactions committed")
	}
}

func TestDataDirectoryCanOnlyBeOpenedOnce(t *testing.T) {
	dir, db, _ := newRecoveryDB(t)
	if second, err := Open(Config{DataDir: dir, Durable: true}); err == nil {
		_ = second.Close()
		t.Fatal("opened a data directory that is in use")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	reopen(t, dir)
}

func TestCommitsDuringCheckpoints(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	stop, done := make(chan struct{}), make(chan error, 1)
	go func() {
		for {
			select {
			case <-stop:
				done <- nil
				return
			default:
				if err := db.Checkpoint(); err != nil {
					done <- err
					return
				}
			}
		}
	}()
	want := []string{"1=a", "2=b"}
	for i := 3; i < 60; i++ {
		mustExec(t, s, fmt.Sprintf(`INSERT INTO k (id, v) VALUES (%d, 'x')`, i))
		want = append(want, fmt.Sprintf("%d=x", i))
	}
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	crash(t, db)
	_, s = reopen(t, dir)
	wantRows(t, s, want...)
}
