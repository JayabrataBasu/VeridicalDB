package engine

import "testing"

func TestActivityIsCounted(t *testing.T) {
	_, db, s := newRecoveryDB(t)
	mustExec(t, s, `CREATE TABLE a (id INT, v INT)`)
	mustExec(t, s, `CREATE INDEX a_id ON a (id)`)
	before := db.Stats().Snapshot()
	execAll(t, s, `INSERT INTO a VALUES (1, 1), (2, 2), (3, 3)`, `UPDATE a SET v = 9 WHERE v > 1`, `DELETE FROM a WHERE v = 1`,
		`SELECT v FROM a WHERE id = 2`, `SELECT v FROM a WHERE id = 77`, `BEGIN`, `ROLLBACK`)
	for _, q := range []string{`SELECT nope FROM a`, `SELEC`} {
		if _, err := s.ExecuteSQL(q); err == nil {
			t.Fatalf("%s succeeded", q)
		}
	}
	after := db.Stats().Snapshot()
	for _, c := range []struct {
		name      string
		got, want int64
	}{
		{"queries", after.QueriesExecuted - before.QueriesExecuted, 9},
		{"failed queries", after.QueriesFailed - before.QueriesFailed, 2},
		{"inserts", after.RowsInserted - before.RowsInserted, 3},
		{"updates", after.RowsUpdated - before.RowsUpdated, 2},
		{"deletes", after.RowsDeleted - before.RowsDeleted, 1},
		{"index scans", after.IndexScans - before.IndexScans, 2},
		{"index hits", after.IndexHits - before.IndexHits, 1},
		{"commits", after.TransactionsCommitted - before.TransactionsCommitted, 5},
		{"aborts", after.TransactionsAborted - before.TransactionsAborted, 2},
	} {
		if c.got != c.want {
			t.Errorf("%s: %d, want %d", c.name, c.got, c.want)
		}
	}
	if after.RowsScanned == before.RowsScanned || after.TotalQueryTimeNs == before.TotalQueryTimeNs {
		t.Error("rows scanned or query time is not counted")
	}
}
