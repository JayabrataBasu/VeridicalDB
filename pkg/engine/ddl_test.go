package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
)

// These tests cover DDL that changes or removes stored rows, and the indexes
// that have to follow it.

// query returns the result rows as "a|b" strings, in the order returned.
func query(t *testing.T, s *exec.Session, sql string) []string {
	t.Helper()
	res, err := s.ExecuteSQL(sql)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	out := []string{}
	for _, r := range res.Rows {
		vals := make([]string, len(r))
		for i, v := range r {
			vals[i] = v.String()
		}
		out = append(out, strings.Join(vals, "|"))
	}
	return out
}

func wantQuery(t *testing.T, s *exec.Session, sql string, want ...string) {
	t.Helper()
	got := query(t, s, sql)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("%s\n got %v\nwant %v", sql, got, want)
	}
}

func execAll(t *testing.T, s *exec.Session, sqls ...string) {
	t.Helper()
	for _, q := range sqls {
		mustExec(t, s, q)
	}
}

func TestTruncateRemovesRows(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	res, err := s.ExecuteSQL(`TRUNCATE TABLE k`)
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsAffected != 2 {
		t.Errorf("RowsAffected = %d, want 2", res.RowsAffected)
	}
	wantRows(t, s)
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (1, 'new')`)
	crash(t, db)
	_, s = reopen(t, dir)
	wantRows(t, s, "1=new")
}

func TestTruncateCanBeRolledBack(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `BEGIN`, `TRUNCATE TABLE k`)
	wantRows(t, s)
	mustExec(t, s, `ROLLBACK`)
	wantRows(t, s, "1=a", "2=b")
}

func TestTruncateRefusesToOrphanForeignKeys(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s,
		`CREATE TABLE child (id INT, k_id INT REFERENCES k(id))`,
		`INSERT INTO child VALUES (1, 2)`)
	if _, err := s.ExecuteSQL(`TRUNCATE TABLE k`); err == nil {
		t.Fatal("TRUNCATE removed rows that another table references")
	}
	wantRows(t, s, "1=a", "2=b")
}

func TestRenamedTableKeepsRowsIndexesAndTriggers(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	execAll(t, s,
		`CREATE INDEX kv ON k (v)`,
		`CREATE TABLE child (id INT, k_id INT REFERENCES k(id))`,
		`ALTER TABLE k RENAME TO k2`,
		`INSERT INTO k2 (id, v) VALUES (3, 'c')`,
		`INSERT INTO child VALUES (1, 3)`)
	wantQuery(t, s, `SELECT id, v FROM k2 ORDER BY id`, "1|a", "2|b", "3|c")
	wantQuery(t, s, `SELECT id FROM k2 WHERE v = 'c'`, "3")
	if _, err := s.ExecuteSQL(`SELECT * FROM k`); err == nil {
		t.Error("old name still works")
	}
	// The old name is free again, and is a different, empty table.
	mustExec(t, s, `CREATE TABLE k (id INT PRIMARY KEY, v TEXT)`)
	wantRows(t, s)
	crash(t, db)
	_, s = reopen(t, dir)
	wantRows(t, s)
	wantQuery(t, s, `SELECT id, v FROM k2 ORDER BY id`, "1|a", "2|b", "3|c")
	wantQuery(t, s, `SELECT id FROM k2 WHERE v = 'b'`, "2")
}

func TestRecreatedTableStartsEmpty(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	execAll(t, s,
		`CREATE INDEX kv ON k (v)`,
		`DROP TABLE k`,
		`CREATE TABLE k (id INT PRIMARY KEY, v TEXT)`,
		`CREATE INDEX kv ON k (v)`) // the old index went with the table
	wantRows(t, s)
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (1, 'new')`)
	crash(t, db)
	// Redo must not apply the dropped table's records to the new one.
	_, s = reopen(t, dir)
	wantRows(t, s, "1=new")
}

func TestDropTableDeletesItsFile(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	mustExec(t, s, `DROP TABLE k`)
	crash(t, db)
	reopen(t, dir)
	left, _ := filepath.Glob(filepath.Join(dir, "tables", "*.tbl"))
	if len(left) != 0 {
		t.Fatalf("files left after DROP TABLE and reopen: %v", left)
	}
}

func TestDropColumnKeepsOtherColumns(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	execAll(t, s,
		`CREATE TABLE c (a INT, b TEXT, c INT, d TEXT)`,
		`INSERT INTO c VALUES (1, 'gone', 30, 'x')`,
		`ALTER TABLE c DROP COLUMN b`)
	wantQuery(t, s, `SELECT * FROM c`, "1|30|x")
	execAll(t, s,
		`INSERT INTO c VALUES (2, 40, 'y')`,
		`UPDATE c SET c = 31 WHERE a = 1`,
		`ALTER TABLE c ADD COLUMN b INT`,
		`INSERT INTO c VALUES (3, 50, 'z', 7)`)
	want := []string{"1|31|x|NULL", "2|40|y|NULL", "3|50|z|7"}
	wantQuery(t, s, `SELECT * FROM c ORDER BY a`, want...)
	crash(t, db)
	_, s = reopen(t, dir)
	wantQuery(t, s, `SELECT * FROM c ORDER BY a`, want...)
}

// A NULL in the last column must not be mistaken for a row written before that
// column existed, which would read as the column's default.
func TestExplicitNullIsNotReplacedByAddedColumnDefault(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s,
		`ALTER TABLE k ADD COLUMN n INT DEFAULT 9`,
		`UPDATE k SET n = NULL WHERE id = 1`)
	wantQuery(t, s, `SELECT id, n FROM k ORDER BY id`, "1|NULL", "2|9")
}

func TestIndexFollowsRenamedColumn(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s,
		`CREATE INDEX kv ON k (v)`,
		`ALTER TABLE k RENAME COLUMN v TO w`,
		`INSERT INTO k VALUES (3, 'c')`,
		`UPDATE k SET w = 'bb' WHERE id = 2`)
	wantQuery(t, s, `SELECT id FROM k WHERE w = 'c'`, "3")
	wantQuery(t, s, `SELECT id FROM k WHERE w = 'bb'`, "2")
}

func TestDropColumnDropsItsIndexes(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s,
		`CREATE INDEX kv ON k (v)`,
		`ALTER TABLE k DROP COLUMN v`,
		`INSERT INTO k VALUES (3)`)
	wantQuery(t, s, `SELECT id FROM k ORDER BY id`, "1", "2", "3")
}

func TestIndexFindsRowsAfterRollback(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s,
		`CREATE INDEX kv ON k (v)`,
		`BEGIN`, `DELETE FROM k WHERE id = 1`, `UPDATE k SET v = 'zz' WHERE id = 2`, `ROLLBACK`)
	wantQuery(t, s, `SELECT id FROM k WHERE v = 'a'`, "1")
	wantQuery(t, s, `SELECT id FROM k WHERE v = 'b'`, "2")
	wantQuery(t, s, `SELECT id FROM k WHERE v = 'zz'`)
}

// A transaction that began before a delete still sees the row, by index too.
func TestIndexServesOlderSnapshots(t *testing.T) {
	_, db, s := newRecoveryDB(t)
	mustExec(t, s, `CREATE INDEX kv ON k (v)`)
	old := sessionOn(t, db, "d")
	execAll(t, old, `BEGIN ISOLATION LEVEL REPEATABLE READ`, `SELECT 1`)
	mustExec(t, s, `DELETE FROM k WHERE id = 1`)
	wantQuery(t, old, `SELECT id FROM k WHERE v = 'a'`, "1")
	wantQuery(t, s, `SELECT id FROM k WHERE v = 'a'`)
}

func TestDeleteLeavesOtherRowsWithTheSameKeyIndexed(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s,
		`CREATE INDEX kv ON k (v)`,
		`INSERT INTO k (id, v) VALUES (3, 'a')`,
		`DELETE FROM k WHERE id = 3`)
	wantQuery(t, s, `SELECT id FROM k WHERE v = 'a'`, "1")
}

func TestIndexFindsEveryDuplicate(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	mustExec(t, s, `CREATE TABLE dup (id INT, g INT)`)
	mustExec(t, s, `CREATE INDEX dg ON dup (g)`)
	const n = 600
	for i := 0; i < n; i += 100 {
		var vals []string
		for j := i; j < i+100; j++ {
			vals = append(vals, fmt.Sprintf("(%d, 7)", j))
		}
		mustExec(t, s, `INSERT INTO dup VALUES `+strings.Join(vals, ","))
	}
	if got := len(query(t, s, `SELECT id FROM dup WHERE g = 7`)); got != n {
		t.Fatalf("found %d rows, want %d", got, n)
	}
}

func TestUniqueIndexIgnoresDeadRows(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE UNIQUE INDEX kv ON k (v)`, `DELETE FROM k WHERE id = 1`)
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (3, 'a')`)
	if _, err := s.ExecuteSQL(`INSERT INTO k (id, v) VALUES (4, 'a')`); err == nil {
		t.Fatal("unique index accepted a duplicate")
	}
	execAll(t, s, `BEGIN`, `INSERT INTO k (id, v) VALUES (5, 'e')`, `ROLLBACK`,
		`INSERT INTO k (id, v) VALUES (6, 'e')`, `UPDATE k SET v = 'e' WHERE id = 6`)
	wantRows(t, s, "2=b", "3=a", "6=e")
}

// Index pages are not logged, so a crash can leave them behind the table.
func TestIndexesMatchTableAfterCrash(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	mustExec(t, s, `CREATE INDEX kv ON k (v)`)
	idx, err := filepath.Glob(filepath.Join(dir, "idx_*kv.db"))
	if err != nil || len(idx) != 1 {
		t.Fatalf("index files = %v, %v", idx, err)
	}
	before, err := os.ReadFile(idx[0])
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (3, 'c')`)
	crash(t, db)
	if err := os.WriteFile(idx[0], before, 0o644); err != nil {
		t.Fatal(err)
	}
	_, s = reopen(t, dir)
	wantQuery(t, s, `SELECT id FROM k WHERE v = 'c'`, "3")
}

func TestVacuumedSlotsAreNotReturnedTwiceByIndex(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s,
		`CREATE INDEX kv ON k (v)`,
		`DELETE FROM k WHERE id = 1`,
		`VACUUM`,
		`INSERT INTO k (id, v) VALUES (3, 'a')`) // reuses the freed slot
	wantQuery(t, s, `SELECT id FROM k WHERE v = 'a'`, "3")
}
