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
		`DELETE FROM open USING open o JOIN secret s ON o.id = s.id WHERE open.id = s.id`,
		`WITH d AS (DELETE FROM secret RETURNING id) SELECT id FROM d`,
		`WITH d AS (INSERT INTO secret (id) VALUES (1)) SELECT 1`,
		`WITH d AS (SELECT id FROM open) DELETE FROM secret WHERE id IN (SELECT id FROM d)`,
		`SELECT id FROM secret FOR UPDATE`,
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

// The statements that administrators know from PostgreSQL.
func TestGrantAsInPostgreSQL(t *testing.T) {
	db, root, bob := newPrivilegeDB(t)
	mustExec(t, root, `CREATE USER eve WITH PASSWORD 'pw'`)
	eve := sessionOn(t, db, "d")
	eve.SetCurrentUser("eve")
	read, write := `SELECT * FROM secret`, `UPDATE secret SET data = 'x'`

	mustExec(t, root, `GRANT SELECT, INSERT, UPDATE ON secret TO bob, eve`)
	for _, s := range []*exec.Session{bob, eve} {
		execAll(t, s, read, write, `INSERT INTO secret (id) VALUES (2)`)
		wantDenied(t, s, `DELETE FROM secret`)
	}
	mustExec(t, root, `REVOKE INSERT, UPDATE ON TABLE public.secret, open FROM eve`)
	mustExec(t, eve, read)
	wantDenied(t, eve, write)

	// REVOKE removes a privilege however it was granted.
	mustExec(t, root, `REVOKE ALL PRIVILEGES ON secret FROM bob, eve`)
	wantDenied(t, bob, read)
	wantDenied(t, bob, write)
	wantDenied(t, eve, read)
	mustExec(t, root, `GRANT ALL ON secret TO bob`)
	mustExec(t, bob, `DELETE FROM secret WHERE id = 2`)
	mustExec(t, root, `REVOKE SELECT ON secret FROM bob`)
	wantDenied(t, bob, read)
	mustExec(t, bob, `INSERT INTO secret (id) VALUES (3)`)

	mustExec(t, root, `GRANT SELECT ON ALL TABLES IN SCHEMA public TO eve`)
	execAll(t, eve, read, `SELECT * FROM open`)
	mustExec(t, root, `REVOKE ALL ON ALL TABLES IN SCHEMA public FROM eve`)
	wantDenied(t, eve, `SELECT * FROM open`)

	// The owner of a table decides about it, and only about it.
	mustExec(t, bob, `CREATE TABLE mine (id INT)`)
	mustExec(t, bob, `GRANT SELECT ON mine TO eve`)
	mustExec(t, eve, `SELECT * FROM mine`)
	wantDenied(t, eve, `GRANT INSERT ON mine TO eve`)
	wantDenied(t, bob, `GRANT SELECT ON mine, secret TO eve`)
	wantDenied(t, bob, `GRANT SELECT ON ALL TABLES IN SCHEMA public TO eve`)

	// Everyone has these rights anyway, and they cannot be taken away.
	for _, q := range []string{`USAGE ON SCHEMA public`, `CONNECT ON DATABASE d`, `ALL PRIVILEGES ON DATABASE d`,
		`USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public`} {
		mustExec(t, root, `GRANT `+q+` TO eve`)
		wantError(t, root, `REVOKE `+q+` FROM eve`, "not supported")
	}
}

// What has no effect must not look as if it had.
func TestGrantErrors(t *testing.T) {
	_, root, bob := newPrivilegeDB(t)
	mustExec(t, root, `CREATE VIEW v AS SELECT data FROM secret`)
	for q, want := range map[string]string{
		`GRANT SELECT ON nosuch TO bob`:                      "does not exist",
		`GRANT SELECT ON secret, nosuch TO bob`:              "does not exist",
		`GRANT SELECT ON secret TO bob, nobody`:              `"nobody" does not exist`,
		`GRANT SELECT ON secret TO PUBLIC`:                   "not supported",
		`GRANT READ ON secret TO bob`:                        "READ",
		`GRANT TRUNCATE ON secret TO bob`:                    "not supported",
		`GRANT SELECT (id) ON secret TO bob`:                 "not supported",
		`GRANT SELECT ON secret TO bob WITH GRANT OPTION`:    "not supported",
		`GRANT SELECT ON v TO bob`:                           "view",
		`GRANT SELECT ON ALL TABLES IN SCHEMA nosuch TO bob`: "nosuch",
		`REVOKE SELECT ON nosuch FROM bob`:                   "does not exist",
		`REVOKE CREATE ON SCHEMA public FROM PUBLIC`:         "not supported",
	} {
		wantError(t, root, q, want)
	}
	wantDenied(t, bob, `SELECT * FROM secret`)
}

func wantError(t *testing.T, s *exec.Session, sql, want string) {
	t.Helper()
	if _, err := s.ExecuteSQL(sql); err == nil {
		t.Errorf("allowed: %s", sql)
	} else if !strings.Contains(err.Error(), want) {
		t.Errorf("%s: got %q, want something about %q", sql, err, want)
	}
}

func TestUserStatementsAsInPostgreSQL(t *testing.T) {
	db, root, bob := newPrivilegeDB(t)
	login := func(user, password string) bool { return db.NewSession().Authenticate(user, password) == nil }
	execAll(t, root,
		`CREATE USER a PASSWORD 'p1'`, `CREATE ROLE b LOGIN PASSWORD 'p2' NOSUPERUSER NOCREATEDB`,
		`CREATE ROLE c WITH SUPERUSER LOGIN ENCRYPTED PASSWORD 'p3'`,
		`ALTER ROLE a PASSWORD 'p4'`, `ALTER USER b WITH SUPERUSER PASSWORD 'p5'`, `ALTER USER b nosuperuser`)
	if !login("a", "p4") || login("a", "p1") || !login("b", "p5") || !login("c", "p3") {
		t.Error("wrong passwords")
	}
	b, c := sessionOn(t, db, "d"), sessionOn(t, db, "d")
	b.SetCurrentUser("b")
	c.SetCurrentUser("c")
	wantDenied(t, b, `SELECT * FROM secret`)
	mustExec(t, c, `SELECT * FROM secret`)
	execAll(t, root, `DROP ROLE b`, `DROP ROLE IF EXISTS b`)
	for q, want := range map[string]string{
		// They could log in without a password.
		`CREATE USER e`:                       "password",
		`CREATE USER e PASSWORD ''`:           "password",
		`ALTER USER a PASSWORD ''`:            "password",
		`CREATE ROLE e NOLOGIN PASSWORD 'x'`:  "not supported",
		`CREATE USER e PASSWORD 'x' CREATEDB`: "not supported",
		`CREATE USER a PASSWORD 'x'`:          "already exists",
		`DROP USER e`:                         "does not exist",
		`ALTER USER e PASSWORD 'x'`:           "does not exist",
	} {
		wantError(t, root, q, want)
	}
	wantDenied(t, bob, `ALTER USER a PASSWORD 'x'`)
	wantDenied(t, bob, `ALTER USER bob SUPERUSER`)
	mustExec(t, bob, `ALTER USER bob PASSWORD 'mine'`)
}

// The condition of a MERGE says something about the rows of its target.
func TestMergeNeedsToReadItsTarget(t *testing.T) {
	_, root, bob := newPrivilegeDB(t)
	wantDenied(t, bob, `MERGE INTO secret USING open ON 1/(CASE WHEN secret.data LIKE 'c%' THEN 0 ELSE 1 END) = 1 WHEN MATCHED THEN DO NOTHING`)
	execAll(t, root, `GRANT INSERT ON secret TO bob`, `GRANT UPDATE ON secret TO bob`)
	wantDenied(t, bob, `MERGE INTO secret USING open ON secret.id = open.id WHEN MATCHED THEN UPDATE SET data = 'x'`)
	wantDenied(t, bob, `MERGE INTO secret USING open ON secret.id = open.id WHEN NOT MATCHED THEN INSERT (id) VALUES (9)`)
	execAll(t, root, `GRANT SELECT ON secret TO bob`)
	mustExec(t, bob, `MERGE INTO secret USING open ON secret.id = open.id WHEN MATCHED THEN UPDATE SET data = 'x'`)
}

// As in PostgreSQL, the right to change rows is not one to find out what is in them.
func TestConditionsNeedToReadTheTable(t *testing.T) {
	_, root, bob := newPrivilegeDB(t)
	execAll(t, root, `CREATE UNIQUE INDEX secret_key ON secret (id)`, `GRANT INSERT ON secret TO bob`, `GRANT UPDATE ON secret TO bob`, `GRANT DELETE ON secret TO bob`)
	for _, q := range []string{
		`UPDATE secret SET id = 1 WHERE data LIKE 'c%'`,
		`UPDATE secret SET id = length(data)`,
		`DELETE FROM secret WHERE data LIKE 'x%'`,
		`DELETE FROM secret s WHERE EXISTS (SELECT 1 FROM open WHERE s.data LIKE 'c%')`,
		`UPDATE secret SET id = (SELECT max(secret.id) FROM open)`,
		`INSERT INTO secret VALUES (1, 'x') ON CONFLICT (id) DO UPDATE SET id = 1 WHERE secret.data LIKE 'c%'`,
	} {
		wantDenied(t, bob, q)
	}
	execAll(t, bob, `UPDATE secret SET data = 'x'`, `UPDATE secret SET data = (SELECT data FROM open WHERE id = 1)`, `DELETE FROM secret`, `INSERT INTO secret VALUES (2, 'y')`)
}
