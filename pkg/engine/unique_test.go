package engine

import (
	"fmt"
	"sync"
	"testing"
)

func TestUniqueSeesConcurrentInserts(t *testing.T) {
	for _, col := range []string{"id INT PRIMARY KEY", "id INT UNIQUE"} {
		_, db, s := newRecoveryDB(t)
		mustExec(t, s, `CREATE TABLE u (`+col+`, v TEXT)`)
		a, b := sessionOn(t, db, "d"), sessionOn(t, db, "d")
		execAll(t, a, `BEGIN`, `INSERT INTO u VALUES (1, 'a')`)
		execAll(t, b, `SET lock_timeout = '100ms'`, `BEGIN`)
		if _, err := b.ExecuteSQL(`INSERT INTO u VALUES (1, 'b')`); err == nil {
			t.Errorf("%s: inserted a key that another transaction is inserting", col)
		}
		mustExec(t, b, `ROLLBACK`)
		mustExec(t, a, `COMMIT`)

		// A row committed after the snapshot was taken counts too.
		mustExec(t, b, `BEGIN`)
		wantQuery(t, b, `SELECT v FROM u`, "a")
		mustExec(t, a, `INSERT INTO u VALUES (2, 'a')`)
		if _, err := b.ExecuteSQL(`INSERT INTO u VALUES (2, 'b')`); err == nil {
			t.Errorf("%s: inserted a key committed since the snapshot", col)
		}
		mustExec(t, b, `ROLLBACK`)

		// But not one that was rolled back, or deleted.
		execAll(t, a, `BEGIN`, `INSERT INTO u VALUES (3, 'a')`, `ROLLBACK`, `INSERT INTO u VALUES (3, 'b')`,
			`DELETE FROM u WHERE id = 3`, `INSERT INTO u VALUES (3, 'c')`,
			`UPDATE u SET v = 'd' WHERE id = 3`)
		wantQuery(t, a, `SELECT id, v FROM u ORDER BY id`, "1|a", "2|a", "3|d")
	}
}

func TestUniqueUnderLoad(t *testing.T) {
	_, db, s := newRecoveryDB(t)
	mustExec(t, s, `CREATE TABLE u (id INT PRIMARY KEY)`)
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		session := sessionOn(t, db, "d")
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				_, _ = session.ExecuteSQL(fmt.Sprintf(`INSERT INTO u VALUES (%d)`, i))
			}
		}()
	}
	wg.Wait()
	wantQuery(t, s, `SELECT COUNT(*) FROM u`, "40")
}

func TestMultiColumnUnique(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE m (a INT, b INT)`, `INSERT INTO m VALUES (1, 1), (1, 2)`,
		`ALTER TABLE m ADD CONSTRAINT m_ab UNIQUE (a, b)`, `INSERT INTO m VALUES (2, 1)`)
	if _, err := s.ExecuteSQL(`INSERT INTO m VALUES (1, 2)`); err == nil {
		t.Error("stored a duplicate pair")
	}
	execAll(t, s, `CREATE TABLE d (a INT, b INT)`, `INSERT INTO d VALUES (1, 1), (1, 1)`)
	for _, cols := range []string{"a, b", "a"} {
		if _, err := s.ExecuteSQL(`ALTER TABLE d ADD CONSTRAINT d_u UNIQUE (` + cols + `)`); err == nil {
			t.Errorf("added UNIQUE (%s) over duplicates", cols)
		}
	}
	mustExec(t, s, `INSERT INTO d VALUES (1, 1)`)
}
