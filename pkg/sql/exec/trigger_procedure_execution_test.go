package exec

import "testing"

// TestAfterInsertTriggerFires is a regression test for AUDIT_2026-10.md
// finding T4: trigger_test.go only ever exercised CREATE/DROP/SHOW TRIGGER
// parsing and catalog CRUD, never a trigger actually firing against a real
// INSERT. A completely no-op trigger engine would have been invisible to
// the whole suite.
func TestAfterInsertTriggerFires(t *testing.T) {
	tm := setupTestTableManager(t)
	s := newParitySession(t, tm)

	executeSQL(t, s, "CREATE TABLE main_t (id INT PRIMARY KEY, val TEXT);")
	executeSQL(t, s, "CREATE TABLE audit_log (msg TEXT);")
	executeSQL(t, s, `
		CREATE FUNCTION log_insert() RETURNS INT AS $$
			BEGIN
				INSERT INTO audit_log (msg) VALUES ('fired');
				RETURN 1;
			END
		$$ LANGUAGE plpgsql;
	`)
	executeSQL(t, s, `CREATE TRIGGER trg AFTER INSERT ON main_t FOR EACH ROW EXECUTE FUNCTION log_insert();`)

	executeSQL(t, s, "INSERT INTO main_t VALUES (1, 'x');")

	res := executeSQL(t, s, "SELECT msg FROM audit_log;")
	if len(res.Rows) != 1 {
		t.Fatalf("expected the AFTER INSERT trigger to fire exactly once, got %d audit rows: %v", len(res.Rows), res.Rows)
	}
	if res.Rows[0][0].Text != "fired" {
		t.Errorf("expected audit_log.msg = %q, got %q", "fired", res.Rows[0][0].Text)
	}

	// A second insert must fire the trigger again, not just once ever.
	executeSQL(t, s, "INSERT INTO main_t VALUES (2, 'y');")
	res2 := executeSQL(t, s, "SELECT COUNT(*) FROM audit_log;")
	if intOf(res2.Rows[0][0]) != 2 {
		t.Fatalf("expected 2 audit rows after 2 inserts, got %v", res2.Rows[0][0])
	}
}

// TestCallProcedureMutatesTable is a regression test for AUDIT_2026-10.md
// finding T4: procedure_test.go only ever exercised CREATE/DROP PROCEDURE
// parsing and catalog CRUD, never an actual CALL executing the body and
// producing a real side effect.
func TestCallProcedureMutatesTable(t *testing.T) {
	tm := setupTestTableManager(t)
	s := newParitySession(t, tm)

	executeSQL(t, s, "CREATE TABLE counters (name TEXT PRIMARY KEY, val INT);")
	executeSQL(t, s, "INSERT INTO counters VALUES ('hits', 0);")
	executeSQL(t, s, `
		CREATE PROCEDURE bump_hits() AS $$
			BEGIN
				UPDATE counters SET val = val + 1 WHERE name = 'hits';
			END
		$$ LANGUAGE plpgsql;
	`)

	executeSQL(t, s, "CALL bump_hits();")
	res := executeSQL(t, s, "SELECT val FROM counters WHERE name = 'hits';")
	if len(res.Rows) != 1 || intOf(res.Rows[0][0]) != 1 {
		t.Fatalf("expected val=1 after one CALL bump_hits(), got %v", res.Rows)
	}

	// A second CALL must mutate again, not just replay a cached effect.
	executeSQL(t, s, "CALL bump_hits();")
	res2 := executeSQL(t, s, "SELECT val FROM counters WHERE name = 'hits';")
	if intOf(res2.Rows[0][0]) != 2 {
		t.Fatalf("expected val=2 after two CALL bump_hits(), got %v", res2.Rows[0][0])
	}
}
