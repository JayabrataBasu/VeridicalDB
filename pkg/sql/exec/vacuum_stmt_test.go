package exec

import (
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/parse"
)

func TestParseVacuumStmt(t *testing.T) {
	cases := []struct {
		sql       string
		wantTable string
		wantFull  bool
	}{
		{"VACUUM", "", false},
		{"VACUUM;", "", false},
		{"VACUUM users", "users", false},
		{"VACUUM users;", "users", false},
		{"VACUUM FULL", "", true},
		{"VACUUM FULL users", "users", true},
	}

	for _, c := range cases {
		parser := parse.NewParser(c.sql)
		stmt, err := parser.Parse()
		if err != nil {
			t.Fatalf("parse %q: %v", c.sql, err)
		}
		vacuumStmt, ok := stmt.(*ast.VacuumStmt)
		if !ok {
			t.Fatalf("parse %q: expected *ast.VacuumStmt, got %T", c.sql, stmt)
		}
		if vacuumStmt.TableName != c.wantTable {
			t.Errorf("parse %q: TableName = %q, want %q", c.sql, vacuumStmt.TableName, c.wantTable)
		}
		if vacuumStmt.Full != c.wantFull {
			t.Errorf("parse %q: Full = %v, want %v", c.sql, vacuumStmt.Full, c.wantFull)
		}
	}
}

func TestSessionExecuteVacuumAllTables(t *testing.T) {
	session, _, cleanup := setupIndexTest(t)
	defer cleanup()

	if _, err := session.ExecuteSQL("CREATE TABLE users (id INT, email TEXT);"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := session.ExecuteSQL("INSERT INTO users (id, email) VALUES (1, 'a@example.com');"); err != nil {
		t.Fatalf("insert row: %v", err)
	}
	if _, err := session.ExecuteSQL("DELETE FROM users WHERE id = 1;"); err != nil {
		t.Fatalf("delete row: %v", err)
	}

	result, err := session.ExecuteSQL("VACUUM;")
	if err != nil {
		t.Fatalf("vacuum: %v", err)
	}
	if result == nil || len(result.Rows) != 1 {
		t.Fatalf("expected 1 result row for 1 table, got %v", result)
	}

	// AUDIT_2026-10.md finding T3: checking only the row count would still
	// pass for a no-op VACUUM that never actually reclaims the deleted
	// tuple. The SQL layer's only output is VacuumResult.String(), so
	// check it actually reports the one dead tuple being removed.
	msg := result.Rows[0][0].Text
	if !strings.Contains(msg, "1 tuples removed") {
		t.Errorf("expected VACUUM to report removing the 1 deleted tuple, got: %q", msg)
	}
}

func TestSessionExecuteVacuumSpecificTable(t *testing.T) {
	session, _, cleanup := setupIndexTest(t)
	defer cleanup()

	if _, err := session.ExecuteSQL("CREATE TABLE users (id INT);"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := session.ExecuteSQL("CREATE TABLE orders (id INT);"); err != nil {
		t.Fatalf("create table: %v", err)
	}

	result, err := session.ExecuteSQL("VACUUM FULL users;")
	if err != nil {
		t.Fatalf("vacuum full users: %v", err)
	}
	if result == nil || len(result.Rows) != 1 {
		t.Fatalf("expected exactly 1 result row for a single named table, got %v", result)
	}

	// Confirm it actually targeted "users" and not "orders" (or both).
	msg := result.Rows[0][0].Text
	if !strings.Contains(msg, "VACUUM users:") {
		t.Errorf("expected result to report vacuuming users specifically, got: %q", msg)
	}
}

func TestSessionExecuteVacuumUnknownTable(t *testing.T) {
	session, _, cleanup := setupIndexTest(t)
	defer cleanup()

	if _, err := session.ExecuteSQL("VACUUM nonexistent_table;"); err == nil {
		t.Fatal("expected error vacuuming a table that does not exist")
	}
}
