package engine

import (
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Endless recursion is an error, not the end of the server.
func TestEndlessRecursion(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE FUNCTION f(n INT) RETURNS INT AS $$ BEGIN RETURN f(n + 1); END; $$ LANGUAGE plpgsql`,
		`CREATE TABLE r (id INT)`,
		`CREATE FUNCTION g() RETURNS TRIGGER AS $$ BEGIN INSERT INTO r VALUES (1); RETURN NEW; END; $$ LANGUAGE plpgsql`,
		`CREATE TRIGGER tg AFTER INSERT ON r FOR EACH ROW EXECUTE FUNCTION g()`)
	for _, query := range []string{`SELECT f(1)`, `INSERT INTO r VALUES (1)`} {
		if _, err := s.ExecuteSQL(query); sqlstate.Of(err) != "54001" {
			t.Errorf("%s: %v", query, err)
		}
	}
	checkQueries(t, s, []sqlCase{{`SELECT COUNT(*) FROM r`, "0"}})
	// Views of each other.
	execAll(t, s, `CREATE VIEW v1 AS SELECT 1 AS a`, `CREATE VIEW v2 AS SELECT a FROM v1`)
	if _, err := s.ExecuteSQL(`CREATE OR REPLACE VIEW v1 AS SELECT a FROM v2`); sqlstate.Of(err) != "42P17" {
		t.Errorf("views of each other: %v", err)
	}
	// Recursion that ends is fine.
	execAll(t, s, `CREATE FUNCTION down(n INT) RETURNS INT AS $$ BEGIN IF n <= 0 THEN RETURN 0; END IF; RETURN down(n - 1); END; $$ LANGUAGE plpgsql`)
	checkQueries(t, s, []sqlCase{{`SELECT down(100)`, "0"}})
}
