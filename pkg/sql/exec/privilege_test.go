package exec

import (
	"os"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
)

// TestSessionEnforcesTablePrivileges is a regression test for the pgwire
// auth bypass fixed alongside it: GRANT/REVOKE must actually gate
// SELECT/INSERT/UPDATE/DELETE once a session has an authenticated,
// non-superuser identity attached, not just update bookkeeping that nothing
// reads.
func TestSessionEnforcesTablePrivileges(t *testing.T) {
	session, _, cleanup := setupIndexTest(t)
	defer cleanup()

	userDir, err := os.MkdirTemp("", "privilege_test_users_*")
	if err != nil {
		t.Fatalf("mkdir temp: %v", err)
	}
	defer func() { _ = os.RemoveAll(userDir) }()

	t.Setenv("VERIDICALDB_DEFAULT_ADMIN_PASSWORD", "admin-pw")
	userCat, err := auth.NewUserCatalog(userDir)
	if err != nil {
		t.Fatalf("NewUserCatalog: %v", err)
	}
	if err := userCat.CreateUser("bob", "bob-pw", false); err != nil {
		t.Fatalf("create bob: %v", err)
	}
	session.SetUserCatalog(userCat)

	if _, err := session.ExecuteSQL("CREATE TABLE secrets (id INT PRIMARY KEY, data TEXT);"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := session.ExecuteSQL("INSERT INTO secrets (id, data) VALUES (1, 'classified');"); err != nil {
		t.Fatalf("seed insert: %v", err)
	}

	if err := session.Authenticate("bob", "bob-pw"); err != nil {
		t.Fatalf("authenticate bob: %v", err)
	}

	if _, err := session.ExecuteSQL("SELECT * FROM secrets;"); err == nil {
		t.Fatal("expected SELECT to be denied for bob with no privileges")
	}
	if _, err := session.ExecuteSQL("INSERT INTO secrets (id, data) VALUES (2, 'x');"); err == nil {
		t.Fatal("expected INSERT to be denied for bob with no privileges")
	}

	if err := session.Authenticate("admin", "admin-pw"); err != nil {
		t.Fatalf("authenticate admin: %v", err)
	}
	if _, err := session.ExecuteSQL("GRANT SELECT ON secrets TO bob;"); err != nil {
		t.Fatalf("grant select: %v", err)
	}

	if err := session.Authenticate("bob", "bob-pw"); err != nil {
		t.Fatalf("re-authenticate bob: %v", err)
	}
	result, err := session.ExecuteSQL("SELECT * FROM secrets;")
	if err != nil {
		t.Fatalf("expected SELECT to be allowed after GRANT, got error: %v", err)
	}
	if len(result.Rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(result.Rows))
	}
	if _, err := session.ExecuteSQL("INSERT INTO secrets (id, data) VALUES (2, 'x');"); err == nil {
		t.Fatal("expected INSERT to still be denied after only SELECT was granted")
	}

	if err := session.Authenticate("admin", "admin-pw"); err != nil {
		t.Fatalf("re-authenticate admin: %v", err)
	}
	if _, err := session.ExecuteSQL("REVOKE SELECT ON secrets FROM bob;"); err != nil {
		t.Fatalf("revoke select: %v", err)
	}
	if err := session.Authenticate("bob", "bob-pw"); err != nil {
		t.Fatalf("re-authenticate bob: %v", err)
	}
	if _, err := session.ExecuteSQL("SELECT * FROM secrets;"); err == nil {
		t.Fatal("expected SELECT to be denied again after REVOKE")
	}
}

// TestSessionWithoutAuthenticatedUserBypassesPrivilegeChecks documents the
// deliberate trust model for local access (REPL/TUI, or any session that
// never calls Authenticate/SetCurrentUser): with no authenticated identity
// attached, checkPrivilege is a no-op, matching the existing superuser
// checks on CREATE/DROP USER and GRANT/REVOKE.
func TestSessionWithoutAuthenticatedUserBypassesPrivilegeChecks(t *testing.T) {
	session, _, cleanup := setupIndexTest(t)
	defer cleanup()

	if _, err := session.ExecuteSQL("CREATE TABLE t (id INT PRIMARY KEY);"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := session.ExecuteSQL("INSERT INTO t (id) VALUES (1);"); err != nil {
		t.Fatalf("expected INSERT to be allowed with no user catalog attached: %v", err)
	}
	if _, err := session.ExecuteSQL("SELECT * FROM t;"); err != nil {
		t.Fatalf("expected SELECT to be allowed with no user catalog attached: %v", err)
	}
}

// TestCachedPlanSelectEnforcesPrivilege is a regression test for
// AUDIT_2026-10.md finding Q1: Session.ExecuteSQL's cached/planned-execution
// fast path (taken once ANALYZE has run) must not bypass checkPrivilege.
func TestCachedPlanSelectEnforcesPrivilege(t *testing.T) {
	session, _, cleanup := setupIndexTest(t)
	defer cleanup()

	userDir, err := os.MkdirTemp("", "privilege_test_cachedplan_*")
	if err != nil {
		t.Fatalf("mkdir temp: %v", err)
	}
	defer func() { _ = os.RemoveAll(userDir) }()

	t.Setenv("VERIDICALDB_DEFAULT_ADMIN_PASSWORD", "admin-pw")
	userCat, err := auth.NewUserCatalog(userDir)
	if err != nil {
		t.Fatalf("NewUserCatalog: %v", err)
	}
	if err := userCat.CreateUser("bob", "bob-pw", false); err != nil {
		t.Fatalf("create bob: %v", err)
	}
	session.SetUserCatalog(userCat)

	if _, err := session.ExecuteSQL("CREATE TABLE secrets (id INT PRIMARY KEY, data TEXT);"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := session.ExecuteSQL("INSERT INTO secrets (id, data) VALUES (1, 'classified');"); err != nil {
		t.Fatalf("seed insert: %v", err)
	}
	if _, err := session.ExecuteSQL("ANALYZE secrets;"); err != nil {
		t.Fatalf("analyze: %v", err)
	}

	if err := session.Authenticate("bob", "bob-pw"); err != nil {
		t.Fatalf("authenticate bob: %v", err)
	}

	// First call: cache miss, plans fresh via planSelectExecution.
	if _, err := session.ExecuteSQL("SELECT * FROM secrets;"); err == nil {
		t.Fatal("expected cache-miss planned SELECT to be denied for bob with no privileges")
	}
	// Second call: cache hit, reuses the cached plan.
	if _, err := session.ExecuteSQL("SELECT * FROM secrets;"); err == nil {
		t.Fatal("expected cache-hit planned SELECT to be denied for bob with no privileges")
	}

	if err := session.Authenticate("admin", "admin-pw"); err != nil {
		t.Fatalf("authenticate admin: %v", err)
	}
	if _, err := session.ExecuteSQL("GRANT SELECT ON secrets TO bob;"); err != nil {
		t.Fatalf("grant select: %v", err)
	}

	if err := session.Authenticate("bob", "bob-pw"); err != nil {
		t.Fatalf("re-authenticate bob: %v", err)
	}
	if _, err := session.ExecuteSQL("SELECT * FROM secrets;"); err != nil {
		t.Fatalf("expected planned SELECT to be allowed after GRANT: %v", err)
	}
}

// TestMergePrivilegeEnforced is a regression test for AUDIT_2026-10.md
// finding Q11: MERGE must be privilege-checked against its target table
// like other DML, not fall through Execute's dispatch unchecked.
func TestMergePrivilegeEnforced(t *testing.T) {
	session, _, cleanup := setupIndexTest(t)
	defer cleanup()

	userDir, err := os.MkdirTemp("", "privilege_test_merge_*")
	if err != nil {
		t.Fatalf("mkdir temp: %v", err)
	}
	defer func() { _ = os.RemoveAll(userDir) }()

	t.Setenv("VERIDICALDB_DEFAULT_ADMIN_PASSWORD", "admin-pw")
	userCat, err := auth.NewUserCatalog(userDir)
	if err != nil {
		t.Fatalf("NewUserCatalog: %v", err)
	}
	if err := userCat.CreateUser("bob", "bob-pw", false); err != nil {
		t.Fatalf("create bob: %v", err)
	}
	session.SetUserCatalog(userCat)

	if _, err := session.ExecuteSQL("CREATE TABLE inventory (product_id INT, quantity INT);"); err != nil {
		t.Fatalf("create inventory: %v", err)
	}
	if _, err := session.ExecuteSQL("CREATE TABLE shipment (product_id INT, quantity INT);"); err != nil {
		t.Fatalf("create shipment: %v", err)
	}
	if _, err := session.ExecuteSQL("INSERT INTO inventory VALUES (1, 100);"); err != nil {
		t.Fatalf("seed inventory: %v", err)
	}
	if _, err := session.ExecuteSQL("INSERT INTO shipment VALUES (1, 25);"); err != nil {
		t.Fatalf("seed shipment: %v", err)
	}

	mergeSQL := `
		MERGE INTO inventory AS i
		USING shipment AS s
		ON i.product_id = s.product_id
		WHEN MATCHED THEN UPDATE SET quantity = i.quantity + s.quantity
		WHEN NOT MATCHED THEN INSERT (product_id, quantity) VALUES (s.product_id, s.quantity);
	`

	if err := session.Authenticate("bob", "bob-pw"); err != nil {
		t.Fatalf("authenticate bob: %v", err)
	}
	if _, err := session.ExecuteSQL(mergeSQL); err == nil {
		t.Fatal("expected MERGE to be denied for bob with no privileges on inventory")
	}

	if err := session.Authenticate("admin", "admin-pw"); err != nil {
		t.Fatalf("authenticate admin: %v", err)
	}
	if _, err := session.ExecuteSQL("GRANT UPDATE ON inventory TO bob;"); err != nil {
		t.Fatalf("grant update: %v", err)
	}
	if _, err := session.ExecuteSQL("GRANT INSERT ON inventory TO bob;"); err != nil {
		t.Fatalf("grant insert: %v", err)
	}

	if err := session.Authenticate("bob", "bob-pw"); err != nil {
		t.Fatalf("re-authenticate bob: %v", err)
	}
	if _, err := session.ExecuteSQL(mergeSQL); err == nil {
		t.Fatal("expected MERGE to be denied without SELECT on its source table")
	}
	if err := userCat.Grant("bob", "shipment", auth.PrivSelect); err != nil {
		t.Fatalf("grant select: %v", err)
	}
	if _, err := session.ExecuteSQL(mergeSQL); err == nil {
		t.Fatal("expected MERGE to be denied without SELECT on its target, which its condition reads")
	}
	if err := userCat.Grant("bob", "inventory", auth.PrivSelect); err != nil {
		t.Fatalf("grant select: %v", err)
	}
	if _, err := session.ExecuteSQL(mergeSQL); err != nil {
		t.Fatalf("expected MERGE to be allowed after GRANT UPDATE+INSERT, and SELECT on both tables: %v", err)
	}
}
