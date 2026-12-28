package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
)

// These tests cover crash recovery across restarts, including restarts that
// follow a checkpoint, an earlier recovery, a torn WAL write, or a VACUUM.

func openDurable(t *testing.T, dir string) *DB {
	t.Helper()
	db, err := Open(Config{DataDir: dir, Durable: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// newRecoveryDB creates a durable database holding table k with rows 1=a, 2=b.
func newRecoveryDB(t *testing.T) (string, *DB, *exec.Session) {
	t.Helper()
	dir := t.TempDir()
	db := openDurable(t, dir)
	s := db.NewSession()
	for _, q := range []string{
		`CREATE DATABASE d`,
		`USE d`,
		`CREATE TABLE k (id INT PRIMARY KEY, v TEXT)`,
		`INSERT INTO k (id, v) VALUES (1, 'a')`,
		`INSERT INTO k (id, v) VALUES (2, 'b')`,
	} {
		mustExec(t, s, q)
	}
	return dir, db, s
}

// crash abandons db without ending open transactions. Every page and WAL
// record is already written through, so closing only the WAL leaves the files
// as a killed process would.
func crash(t *testing.T, db *DB) {
	t.Helper()
	db.checkpointer.StopBackground()
	if err := db.wal.Close(); err != nil {
		t.Fatalf("close WAL: %v", err)
	}
	db.closed = true
	_ = db.lock.Close()
}

func reopen(t *testing.T, dir string) (*DB, *exec.Session) {
	t.Helper()
	db := openDurable(t, dir)
	return db, sessionOn(t, db, "d")
}

func wantRows(t *testing.T, s *exec.Session, want ...string) {
	t.Helper()
	res, err := s.ExecuteSQL(`SELECT id, v FROM k ORDER BY id`)
	if err != nil {
		t.Fatalf("select: %v", err)
	}
	got := []string{}
	for _, r := range res.Rows {
		got = append(got, fmt.Sprintf("%d=%s", r[0].Int32, r[1].Text))
	}
	if !slices.Equal(got, want) {
		t.Fatalf("rows = %v, want %v", got, want)
	}
}

func TestCommitsBeforeCheckpointSurviveReopen(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	if err := db.checkpointer.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (3, 'c')`)
	crash(t, db)

	_, s = reopen(t, dir)
	wantRows(t, s, "1=a", "2=b", "3=c")
}

// With nothing logged after the checkpoint, recovery must still learn the
// highest TxID used, or new transactions would reuse old ones.
func TestTxIDsNotReusedAfterCheckpointAndReopen(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	mustExec(t, s, `BEGIN`)
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (3, 'rolled back')`)
	used := s.CurrentTxID()
	mustExec(t, s, `ROLLBACK`)
	if err := db.checkpointer.Checkpoint(); err != nil {
		t.Fatalf("checkpoint: %v", err)
	}
	crash(t, db)

	db, _ = reopen(t, dir)
	if next := db.txnMgr.Begin().ID; next <= used {
		t.Fatalf("first TxID after reopen = %d, want > %d", next, used)
	}
}

func TestTornWALTailDoesNotBlockOpen(t *testing.T) {
	for name, tail := range map[string][]byte{
		"partial length": {60, 0},
		"partial record": {60, 0, 0, 0, 1, 2, 3},
		"zero filled":    make([]byte, 100),
		"bad checksum":   append([]byte{40, 0, 0, 0}, make([]byte, 40)...),
	} {
		t.Run(name, func(t *testing.T) {
			dir, db, _ := newRecoveryDB(t)
			crash(t, db)
			f, err := os.OpenFile(filepath.Join(dir, "wal.log"), os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Write(tail); err != nil {
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}

			db, s := reopen(t, dir)
			wantRows(t, s, "1=a", "2=b")

			// Records appended after the repair must be readable next time.
			mustExec(t, s, `INSERT INTO k (id, v) VALUES (3, 'c')`)
			crash(t, db)
			_, s = reopen(t, dir)
			wantRows(t, s, "1=a", "2=b", "3=c")
		})
	}
}

// Damage with intact records after it is not a torn write. Discarding the rest
// would silently drop committed transactions, so Open must refuse.
func TestMidLogCorruptionIsReported(t *testing.T) {
	dir, db, _ := newRecoveryDB(t)
	crash(t, db)
	path := filepath.Join(dir, "wal.log")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[8+10] ^= 0xff // inside the first record, after the 8-byte file header
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	if db, err := Open(Config{DataDir: dir, Durable: true}); err == nil {
		_ = db.Close()
		t.Fatal("Open succeeded on a WAL with a corrupt record before valid ones")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(b, after) {
		t.Fatal("Open modified a WAL it refused to recover")
	}
}

func TestLoserIsNotUndoneAgainOnLaterReopen(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	mustExec(t, s, `BEGIN`)
	mustExec(t, s, `DELETE FROM k WHERE id = 1`)
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (9, 'loser')`)
	crash(t, db)

	db, s = reopen(t, dir)
	wantRows(t, s, "1=a", "2=b")
	mustExec(t, s, `DELETE FROM k WHERE id = 1`)
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (5, 'e')`)
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (9, 'reused key')`)
	crash(t, db)

	for i := 0; i < 2; i++ {
		db, s = reopen(t, dir)
		wantRows(t, s, "2=b", "5=e", "9=reused key")
		crash(t, db)
	}
}

func TestVacuumedPagesSurviveReopen(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	var last string
	for i := 0; i < 12; i++ {
		last = strings.Repeat("x", 500+20*i)
		mustExec(t, s, `DELETE FROM k WHERE id = 1`)
		mustExec(t, s, `VACUUM k`)
		mustExec(t, s, fmt.Sprintf(`INSERT INTO k (id, v) VALUES (1, '%s')`, last))
	}
	crash(t, db)

	_, s = reopen(t, dir)
	wantRows(t, s, "1="+last, "2=b")
}

// A crash after the WAL flush but before the page write leaves the page behind
// the log. Redo must still apply those records.
func TestRedoAppliesRecordsMissingFromPage(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	files, err := filepath.Glob(filepath.Join(dir, "tables", "k.*.tbl"))
	if err != nil || len(files) != 1 {
		t.Fatalf("table file: %v %v", files, err)
	}
	before, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, s, `DELETE FROM k WHERE id = 1`)
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (3, 'c')`)
	crash(t, db)
	if err := os.WriteFile(files[0], before, 0o644); err != nil {
		t.Fatal(err)
	}

	_, s = reopen(t, dir)
	wantRows(t, s, "2=b", "3=c")
}

func mustTable(t *testing.T, db *DB, name string) *catalog.TableMeta {
	t.Helper()
	meta, err := db.Catalog().ForDatabase("d").GetTable(name)
	if err != nil {
		t.Fatal(err)
	}
	return meta
}
