package exec

import (
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
)

// intOf extracts an int64 from a catalog.Value regardless of whether it
// was stored as Int32 or Int64.
func intOf(v catalog.Value) int64 {
	if v.Type == catalog.TypeInt32 {
		return int64(v.Int32)
	}
	return v.Int64
}

// TestSelectNoFromBasics is a regression test for AUDIT_2026-10.md finding
// Q6: SELECT with no FROM clause at all used to fail to parse outright
// ("SELECT 1;", "SELECT 1+1;" etc. all errored), even though this is core
// SELECT grammar, not an edge case.
func TestSelectNoFromBasics(t *testing.T) {
	session, _, cleanup := setupIndexTest(t)
	defer cleanup()

	r, err := session.ExecuteSQL("SELECT 1;")
	if err != nil {
		t.Fatalf("SELECT 1: %v", err)
	}
	if len(r.Rows) != 1 || intOf(r.Rows[0][0]) != 1 {
		t.Fatalf("SELECT 1: want [1], got %v", r.Rows)
	}

	r2, err := session.ExecuteSQL("SELECT 1+1 AS x;")
	if err != nil {
		t.Fatalf("SELECT 1+1 AS x: %v", err)
	}
	if intOf(r2.Rows[0][0]) != 2 {
		t.Fatalf("SELECT 1+1 AS x: want 2, got %v", r2.Rows[0][0])
	}
	if r2.Columns[0] != "x" {
		t.Fatalf("SELECT 1+1 AS x: want alias %q, got %q", "x", r2.Columns[0])
	}

	r3, err := session.ExecuteSQL("SELECT 1, 2, 3;")
	if err != nil {
		t.Fatalf("SELECT 1, 2, 3: %v", err)
	}
	if len(r3.Rows[0]) != 3 || intOf(r3.Rows[0][0]) != 1 || intOf(r3.Rows[0][1]) != 2 || intOf(r3.Rows[0][2]) != 3 {
		t.Fatalf("SELECT 1, 2, 3: want [1 2 3], got %v", r3.Rows[0])
	}

	// Clearly rejected, not silently wrong, per the fix's intentionally
	// narrow scope.
	if _, err := session.ExecuteSQL("SELECT *;"); err == nil {
		t.Error("expected SELECT * with no FROM to error")
	}
	if r, err := session.ExecuteSQL("SELECT COUNT(*);"); err != nil || len(r.Rows) != 1 || intOf(r.Rows[0][0]) != 1 {
		t.Errorf("SELECT COUNT(*) with no FROM: %v, %v, want 1", r, err)
	}
	if _, err := session.ExecuteSQL("SELECT some_column;"); err == nil {
		t.Error("expected a bare column reference with no FROM to error")
	}
}

// TestSelectColumnArithmeticWithFrom is a regression test for a bug found
// while verifying Q6: parseSelectColumns only parsed a single primary
// token for literal- or identifier-starting columns, so
// "SELECT a + b FROM t" silently truncated to the column "a", silently
// dropping "+ b" (and anything after it, including FROM) with no error —
// pre-existing, not introduced by the no-FROM fix, but reachable through
// the exact same code path.
func TestSelectColumnArithmeticWithFrom(t *testing.T) {
	session, _, cleanup := setupIndexTest(t)
	defer cleanup()

	if _, err := session.ExecuteSQL("CREATE TABLE nums (a INT, b INT);"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := session.ExecuteSQL("INSERT INTO nums VALUES (10, 3);"); err != nil {
		t.Fatalf("insert: %v", err)
	}

	r, err := session.ExecuteSQL("SELECT a + b AS total FROM nums;")
	if err != nil {
		t.Fatalf("SELECT a + b AS total FROM nums: %v", err)
	}
	if len(r.Rows) != 1 || intOf(r.Rows[0][0]) != 13 {
		t.Fatalf("SELECT a + b AS total FROM nums: want 13, got %v", r.Rows)
	}
	if r.Columns[0] != "total" {
		t.Fatalf("want alias %q, got %q", "total", r.Columns[0])
	}

	// A bare column (the overwhelmingly common case) must still work
	// exactly as before — this is the non-regression check for the fix.
	r2, err := session.ExecuteSQL("SELECT a FROM nums;")
	if err != nil {
		t.Fatalf("SELECT a FROM nums: %v", err)
	}
	if len(r2.Rows) != 1 || intOf(r2.Rows[0][0]) != 10 {
		t.Fatalf("SELECT a FROM nums: want 10, got %v", r2.Rows)
	}
}
