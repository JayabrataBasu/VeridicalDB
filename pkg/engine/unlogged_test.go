package engine

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
)

// Early versions neither logged transactions nor saved their status.
func TestRowsOfUnloggedTransactions(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	mustExec(t, s, `DELETE FROM k WHERE id = 1`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"wal.log", catalog.TxnStatusFile} {
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	count := func(s *exec.Session, want int64) {
		t.Helper()
		for range 10 { // each takes a TxID, which must not be one of the old ones
			r, err := s.ExecuteSQL(`SELECT id FROM k`)
			if err != nil {
				t.Fatal(err)
			}
			if int64(len(r.Rows)) != want {
				t.Fatalf("%d rows, want %d", len(r.Rows), want)
			}
		}
	}

	db = openDurable(t, dir)
	s = db.NewSession()
	mustExec(t, s, `USE d`)
	count(s, 1)
	execAll(t, s, `INSERT INTO k VALUES (3, 'c')`, `BEGIN`, `INSERT INTO k VALUES (4, 'd')`)
	crash(t, db) // the open transaction is in the log, so it is known to be unfinished

	db = openDurable(t, dir)
	defer func() { _ = db.Close() }()
	s = db.NewSession()
	mustExec(t, s, `USE d`)
	count(s, 2)
}
