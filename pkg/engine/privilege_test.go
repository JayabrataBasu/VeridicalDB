package engine

import (
	"errors"
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
)

// newPrivilegeDB has tables secret and open, both owned by nobody; bob may read
// and change open only.
func newPrivilegeDB(t *testing.T) (db *DB, root *exec.Session, bob *exec.Session) {
	t.Helper()
	db = openDurable(t, t.TempDir())
	root = db.NewSession()
	execAll(t, root,
		`CREATE DATABASE d`, `USE d`,
		`CREATE TABLE secret (id INT, data TEXT)`,
		`CREATE TABLE open (id INT PRIMARY KEY, data TEXT)`,
		`CREATE INDEX secret_idx ON secret (id)`,
		`INSERT INTO secret (id, data) VALUES (1, 'classified')`,
		`INSERT INTO open (id, data) VALUES (1, 'public')`,
		`CREATE USER bob WITH PASSWORD 'pw'`,
		`GRANT SELECT ON open TO bob`, `GRANT INSERT ON open TO bob`,
		`GRANT UPDATE ON open TO bob`, `GRANT DELETE ON open TO bob`,
	)
	bob = sessionOn(t, db, "d")
	bob.SetCurrentUser("bob")
	return db, root, bob
}

func wantDenied(t *testing.T, s *exec.Session, sql string) {
	t.Helper()
	res, err := s.ExecuteSQL(sql)
	switch {
	case err == nil:
		t.Errorf("allowed: %s (%d rows)", sql, len(res.Rows))
	case strings.Contains(err.Error(), "syntax error"):
		t.Errorf("does not parse: %s: %v", sql, err)
	case !errors.Is(err, auth.ErrAccessDenied) && !strings.Contains(err.Error(), "permission denied"):
		t.Errorf("failed for another reason: %s: %v", sql, err)
	}
}

func TestReadingATableNeedsPrivilegeHoweverItIsReached(t *testing.T) {
	_, _, bob := newPrivilegeDB(t)
	for _, q := range []string{
		`SELECT * FROM secret`,
		`SELECT s.data FROM open o JOIN secret s ON o.id = s.id`,
		`SELECT id FROM open WHERE id IN (SELECT id FROM secret)`,
		`SELECT id FROM open WHERE EXISTS (SELECT 1 FROM secret WHERE secret.id = open.id)`,
		`SELECT id FROM open WHERE id = (SELECT id FROM secret)`,
		`SELECT data FROM open UNION SELECT data FROM secret`,
		`WITH c AS (SELECT data FROM secret) SELECT data FROM c`,
		`WITH secret AS (SELECT id FROM open) SELECT id FROM open WHERE EXISTS (SELECT 1 FROM secret)`,
		`SELECT x.data FROM open o JOIN LATERAL (SELECT data FROM secret) x ON TRUE`,
		`INSERT INTO open (id, data) SELECT id, data FROM secret`,
		`UPDATE open SET data = (SELECT data FROM secret)`,
		`UPDATE open SET data = 'x' FROM secret WHERE open.id = secret.id`,
		`DELETE FROM open WHERE id IN (SELECT id FROM secret)`,
		`DELETE FROM open USING secret WHERE open.id = secret.id`,
		`MERGE INTO open USING secret ON open.id = secret.id WHEN MATCHED THEN UPDATE SET data = 'x'`,
		`CREATE VIEW v AS SELECT data FROM secret`,
		`EXPLAIN SELECT * FROM secret`,
		`EXPLAIN ANALYZE SELECT * FROM secret`,
	} {
		wantDenied(t, bob, q)
	}
	// The second run of a query uses a cached plan.
	mustExec(t, bob, `SELECT id FROM open`)
	mustExec(t, bob, `SELECT id FROM open`)
	mustExec(t, bob, `PREPARE p AS SELECT * FROM secret`)
	wantDenied(t, bob, `EXECUTE p`)
}

func TestChangingATableNeedsOwnership(t *testing.T) {
	_, _, bob := newPrivilegeDB(t)
	for _, q := range []string{
		`DROP TABLE open`,
		`ALTER TABLE open ADD COLUMN extra TEXT`,
		`ALTER TABLE open RENAME TO mine`,
		`CREATE INDEX i ON open (data)`,
		`DROP INDEX secret_idx`,
		`CREATE FULLTEXT INDEX f ON open (data)`,
		`VACUUM open`,
		`VACUUM`,
		`ANALYZE secret`,
		`TRUNCATE TABLE secret`,
		`CREATE TRIGGER t AFTER INSERT ON open FOR EACH ROW EXECUTE FUNCTION f()`,
		`DROP TRIGGER t ON open`,
		`CREATE FUNCTION f() RETURNS INT AS $$ BEGIN RETURN 1; END; $$ LANGUAGE plpgsql`,
		`DROP FUNCTION f`,
		`CREATE PROCEDURE p() AS $$ BEGIN RETURN; END; $$ LANGUAGE plpgsql`,
		`DROP PROCEDURE p`,
		`CREATE TABLE child (id INT REFERENCES secret(id))`,
		`CREATE DATABASE e`,
		`DROP DATABASE d`,
		`GRANT SELECT ON secret TO bob`,
		`CREATE USER eve WITH PASSWORD 'pw'`,
	} {
		wantDenied(t, bob, q)
	}
}

func TestConflictUpdateNeedsUpdatePrivilege(t *testing.T) {
	_, root, bob := newPrivilegeDB(t)
	upsert := `INSERT INTO open (id, data) VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET data = 'x'`
	mustExec(t, bob, upsert)
	mustExec(t, root, `REVOKE UPDATE ON open FROM bob`)
	wantDenied(t, bob, upsert)
	mustExec(t, bob, `INSERT INTO open (id, data) VALUES (1, 'x') ON CONFLICT (id) DO NOTHING`)
}

func TestOwnerHasAllRights(t *testing.T) {
	db, root, bob := newPrivilegeDB(t)
	execAll(t, bob,
		`CREATE TABLE mine (id INT, data TEXT)`,
		`INSERT INTO mine (id, data) VALUES (1, 'a')`,
		`UPDATE mine SET data = 'b'`,
		`SELECT m.data FROM mine m JOIN open o ON m.id = o.id`,
		`CREATE VIEW v AS SELECT data FROM mine`,
		`SELECT data FROM v`,
		`WITH c AS (SELECT data FROM mine) SELECT data FROM c`,
		`CREATE INDEX mine_idx ON mine (id)`,
		`DROP INDEX mine_idx`,
		`ALTER TABLE mine ADD COLUMN extra TEXT`,
		`ALTER TABLE mine RENAME TO still_mine`,
		`VACUUM still_mine`,
		`ANALYZE still_mine`,
		`DELETE FROM still_mine`,
		`SELECT table_name FROM information_schema.tables`,
		`SELECT 1`,
	)
	eve := sessionOn(t, db, "d")
	mustExec(t, root, `CREATE USER eve WITH PASSWORD 'pw'`)
	eve.SetCurrentUser("eve")
	wantDenied(t, eve, `SELECT * FROM still_mine`)
	wantDenied(t, eve, `DROP TABLE still_mine`)

	// A later user of the same name is someone else.
	execAll(t, root, `DROP USER bob`, `CREATE USER bob WITH PASSWORD 'pw'`)
	wantDenied(t, bob, `SELECT * FROM still_mine`)
}

// A view keeps working only as long as its creator may read its tables.
func TestViewStopsWorkingWhenAccessIsRevoked(t *testing.T) {
	_, root, bob := newPrivilegeDB(t)
	mustExec(t, bob, `CREATE VIEW v AS SELECT data FROM open`)
	mustExec(t, bob, `SELECT data FROM v`)
	mustExec(t, root, `REVOKE SELECT ON open FROM bob`)
	wantDenied(t, bob, `SELECT data FROM v`)
}
