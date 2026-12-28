package engine

import "testing"

func TestFailedStatementLeavesTransactionUnchanged(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	mustExec(t, s, `CREATE INDEX kv ON k (v)`)
	mustExec(t, s, `BEGIN`)
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (3, 'c')`)
	if _, err := s.ExecuteSQL(`INSERT INTO k (id, v) VALUES (4, 'd'), (1, 'dup')`); err == nil {
		t.Fatal("duplicate accepted")
	}
	// Updates row 1, then collides on row 2.
	mustExec(t, s, `CREATE UNIQUE INDEX ku ON k (v)`)
	if _, err := s.ExecuteSQL(`UPDATE k SET v = 'same'`); err == nil {
		t.Fatal("duplicate accepted")
	}
	wantRows(t, s, "1=a", "2=b", "3=c")
	mustExec(t, s, `DELETE FROM k WHERE id = 1`) // the undone update must not block this
	mustExec(t, s, `COMMIT`)
	wantRows(t, s, "2=b", "3=c")
	wantQuery(t, s, `SELECT id FROM k WHERE v = 'd'`)
	crash(t, db)
	_, s = reopen(t, dir)
	wantRows(t, s, "2=b", "3=c")
}

// What a trigger writes belongs to the statement that fired it.
func TestTriggerWritesAreUndoneWithTheirStatement(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s,
		`CREATE TABLE lg (msg TEXT)`,
		`CREATE FUNCTION f() RETURNS INT AS $$ BEGIN INSERT INTO lg VALUES ('fired'); RETURN 1; END; $$ LANGUAGE plpgsql`,
		`CREATE TRIGGER tr AFTER INSERT ON k FOR EACH ROW EXECUTE FUNCTION f()`)
	for _, mode := range []string{"autocommit", "transaction"} {
		if mode == "transaction" {
			mustExec(t, s, `BEGIN`)
		}
		if _, err := s.ExecuteSQL(`INSERT INTO k (id, v) VALUES (4, 'd'), (1, 'dup')`); err == nil {
			t.Fatal("duplicate accepted")
		}
		wantQuery(t, s, `SELECT msg FROM lg`)
		wantRows(t, s, "1=a", "2=b")
	}
}
