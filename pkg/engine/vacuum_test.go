package engine

import (
	"context"
	"testing"
)

func TestVacuumRemovesRolledBackInserts(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE r (id INT, v TEXT)`, `CREATE INDEX r_id ON r (id)`, `INSERT INTO r VALUES (1, 'kept')`,
		`BEGIN`, `INSERT INTO r VALUES (2, 'gone'), (3, 'gone')`, `ROLLBACK`)
	open := sessionOn(t, db, "d")
	execAll(t, open, `BEGIN`, `INSERT INTO r VALUES (4, 'running')`)

	removed := func() (n int64) {
		results, _ := db.Vacuum(context.Background(), nil, false)
		for _, r := range results {
			if r.Error != nil {
				t.Fatal(r.Error)
			}
			n += r.TuplesRemoved
		}
		return n
	}
	if n := removed(); n != 2 {
		t.Errorf("removed %d row versions, want the 2 rolled back", n)
	}
	mustExec(t, open, `COMMIT`)
	execAll(t, s, `INSERT INTO r VALUES (5, 'new')`)
	wantQuery(t, s, `SELECT id FROM r ORDER BY id`, "1", "4", "5")
	wantQuery(t, s, `SELECT id FROM r WHERE id = 2`)
	crash(t, db)
	_, s = reopen(t, dir)
	wantQuery(t, s, `SELECT id FROM r ORDER BY id`, "1", "4", "5")
}
