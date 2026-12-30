package engine

import (
	"strings"
	"testing"
)

func TestAggregatesAgreeOnEveryPath(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE p (g INT, n INT, d DATE)`,
		`INSERT INTO p VALUES (1, 1, '2026-01-01'), (1, 2, '2026-01-01'), (1, 8, '2026-01-02'), (2, 5, NULL)`)
	const avg = "3.6666666666666665"
	for q, want := range map[string][]string{
		`SELECT AVG(n) FROM p WHERE g = 1`:                                             {avg},
		`SELECT g, AVG(n) FROM p GROUP BY g ORDER BY g`:                                {"1|" + avg, "2|5"},
		`SELECT g, AVG(n) FROM p GROUP BY g HAVING AVG(n) > 3.6 AND AVG(n) < 4`:        {"1|" + avg},
		`SELECT g, AVG(n) FROM p GROUP BY GROUPING SETS ((g)) ORDER BY g`:              {"1|" + avg, "2|5"},
		`WITH c AS (SELECT g, n FROM p) SELECT g, AVG(n) FROM c GROUP BY g ORDER BY g`: {"1|" + avg, "2|5"},
		`SELECT DISTINCT AVG(n) OVER (PARTITION BY g) AS a FROM p WHERE g = 1`:         {avg},
		`SELECT n, COUNT(*) OVER (PARTITION BY d) AS c FROM p ORDER BY n`:              {"1|2", "2|2", "5|1", "8|1"},
		`SELECT d, COUNT(*) FROM p WHERE g = 1 GROUP BY d ORDER BY d`:                  {"2026-01-01|2", "2026-01-02|1"},
		`SELECT MIN(d), MAX(d) FROM p`:                                                 {"2026-01-01|2026-01-02"},
	} {
		t.Run(q, func(t *testing.T) { wantQuery(t, s, q, want...) })
	}
	mustExec(t, s, `CREATE TABLE words (w TEXT, g INT)`)
	mustExec(t, s, `INSERT INTO words VALUES ('a', 1)`)
	for _, q := range []string{
		`SELECT g, SUM(nope) FROM p GROUP BY g`, `SELECT SUM(nope) FROM p`,
		`SELECT SUM(w) FROM words`, `SELECT g, AVG(w) FROM words GROUP BY g`,
	} {
		if _, err := s.ExecuteSQL(q); err == nil {
			t.Errorf("%s succeeded", q)
		}
	}
}

func TestDistinctValuesStayDistinct(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE v (a TEXT, b TEXT, d DATE, f FLOAT)`,
		`INSERT INTO v VALUES ('x|y', 'z', '2026-01-01', 1.5), ('x', 'y|z', '2026-01-02', 2.5), (NULL, 'q', NULL, NULL), ('NULL', 'q', NULL, NULL)`)
	for q, n := range map[string]int{
		`SELECT DISTINCT a, b FROM v`:                                   4,
		`SELECT a, b, COUNT(*) FROM v GROUP BY a, b`:                    4,
		`SELECT a, b, COUNT(*) FROM v GROUP BY GROUPING SETS ((a, b))`:  4,
		`SELECT DISTINCT d FROM v`:                                      3,
		`SELECT DISTINCT f FROM v`:                                      3,
		`SELECT d FROM v UNION SELECT d FROM v`:                         3,
		`SELECT d FROM v INTERSECT SELECT d FROM v WHERE d IS NOT NULL`: 2,
	} {
		if got := query(t, s, q); len(got) != n {
			t.Errorf("%s: %d rows, want %d: %v", q, len(got), n, got)
		}
	}
}

func TestGroupedQueriesInFull(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE o (a INT, b INT, n INT)`,
		`INSERT INTO o VALUES (1, 10, 5), (2, 20, 7), (2, 10, 1), (3, 30, NULL)`)
	for q, want := range map[string][]string{
		`SELECT a, SUM(n) AS t FROM o GROUP BY a ORDER BY a DESC`:                    {"3|NULL", "2|8", "1|5"},
		`SELECT a, SUM(n) AS t FROM o GROUP BY a ORDER BY t DESC LIMIT 1`:            {"3|NULL"},
		`SELECT a, COUNT(*) AS c FROM o GROUP BY a ORDER BY a LIMIT 1 OFFSET 1`:      {"2|2"},
		`SELECT DISTINCT COUNT(*) AS c FROM o GROUP BY a ORDER BY c`:                 {"1", "2"},
		`SELECT COUNT(*), a FROM o GROUP BY a HAVING a > 2`:                          {"1|3"},
		`SELECT b, a FROM o GROUP BY a, b HAVING a = 1`:                              {"10|1"},
		`SELECT a FROM o GROUP BY a HAVING SUM(n) > 6`:                               {"2"},
		`SELECT a FROM o GROUP BY a HAVING COUNT(*) = 1 ORDER BY a`:                  {"1", "3"},
		`SELECT a FROM o GROUP BY a HAVING NOT (SUM(n) > 6)`:                         {"1"},
		`SELECT a FROM o GROUP BY a HAVING SUM(n) IS NULL`:                           {"3"},
		`SELECT a FROM o GROUP BY a HAVING a IN (1, 3) AND COUNT(n) BETWEEN 1 AND 2`: {"1"},
		`SELECT COUNT(*) FROM o LIMIT 0`:                                             nil,
	} {
		t.Run(q, func(t *testing.T) { wantQuery(t, s, q, want...) })
	}
}

// Joins, CTEs and views are grouped, sorted and limited like tables are.
func TestQueriesOverEverySource(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE o (a INT, n INT)`, `INSERT INTO o VALUES (1, 5), (2, 7), (2, 1), (3, NULL)`,
		`CREATE TABLE names (id INT, name TEXT)`, `INSERT INTO names VALUES (1, 'x'), (2, 'y'), (3, 'x')`,
		`CREATE VIEW ov AS SELECT a, n FROM o`)
	for source, with := range map[string][2]string{
		"table": {``, `o`},
		"view":  {``, `ov`},
		"cte":   {`WITH c AS (SELECT a, n FROM o) `, `c`},
		"join":  {``, `o JOIN names ON o.a = names.id`},
	} {
		for q, want := range map[string][]string{
			`SELECT a, SUM(n) AS t FROM % GROUP BY a ORDER BY t DESC LIMIT 1`: {"3|NULL"},
			`SELECT a FROM % GROUP BY a HAVING SUM(n) > 6`:                    {"2"},
			`SELECT a, COUNT(*) AS c FROM % GROUP BY a ORDER BY a DESC`:       {"3|1", "2|2", "1|1"},
			`SELECT COUNT(*) FROM %`:                                          {"4"},
			`SELECT COUNT(*) FROM % WHERE a > 5`:                              {"0"},
			`SELECT SUM(n) FROM % WHERE a > 5`:                                {"NULL"},
			`SELECT DISTINCT a FROM % ORDER BY a LIMIT 2`:                     {"1", "2"},
			`SELECT n FROM % WHERE NOT (n = 5) ORDER BY n DESC`:               {"7", "1"},
			`SELECT n FROM % ORDER BY a DESC, n LIMIT 2`:                      {"NULL", "1"},
			`SELECT a * 10 AS d, COUNT(*) AS c FROM % GROUP BY a ORDER BY a`:  {"10|1", "20|2", "30|1"},
		} {
			q = with[0] + strings.ReplaceAll(q, "%", with[1])
			t.Run(source+"/"+q, func(t *testing.T) { wantQuery(t, s, q, want...) })
		}
	}
	wantQuery(t, s, `SELECT names.name, SUM(o.n) AS t FROM o JOIN names ON o.a = names.id GROUP BY names.name ORDER BY t`, "x|5", "y|8")
	wantQuery(t, s, `SELECT o.a, names.name FROM o JOIN names ON o.a = names.id WHERE o.n > 1 ORDER BY names.name DESC, o.a`, "2|y", "1|x")
	wantQuery(t, s, `SELECT names.name FROM o JOIN names ON o.a = names.id WHERE o.a IN (1, 3) AND names.name LIKE 'x%' ORDER BY o.a`, "x", "x")
}

func TestAggregateExpressionsAndDistinct(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE o (a INT, n INT)`, `INSERT INTO o VALUES (1, 5), (1, 5), (2, 7), (2, NULL)`,
		`CREATE TABLE names (id INT, name TEXT)`, `INSERT INTO names VALUES (1, 'x'), (2, 'y')`,
		`CREATE TABLE tags (id INT, tag TEXT)`, `INSERT INTO tags VALUES (1, 'p'), (2, 'q')`)
	for q, want := range map[string][]string{
		`SELECT COUNT(DISTINCT n), SUM(DISTINCT n), COUNT(n) FROM o`:                                                                     {"2|12|3"},
		`SELECT SUM(n) + 1 AS x FROM o`:                                                                                                  {"18"},
		`SELECT a, SUM(n) * 1.5 AS x FROM o GROUP BY a ORDER BY x`:                                                                       {"2|10.5", "1|15.0"},
		`SELECT a FROM o GROUP BY a HAVING COUNT(DISTINCT n) = 1 AND SUM(n) > 8`:                                                         {"1"},
		`SELECT o.a, names.name, tags.tag FROM o JOIN names ON o.a = names.id JOIN tags ON tags.id = names.id ORDER BY o.a DESC LIMIT 1`: {"2|y|q"},
		`SELECT * FROM names JOIN tags ON names.id = tags.id AND tags.tag IN ('q')`:                                                      {"2|y|2|q"},
	} {
		t.Run(q, func(t *testing.T) { wantQuery(t, s, q, want...) })
	}
	for _, q := range []string{`SELECT a, n FROM o GROUP BY a`, `SELECT a, COUNT(*) FROM o`, `SELECT * FROM o GROUP BY a`} {
		if _, err := s.ExecuteSQL(q); err == nil {
			t.Errorf("%s: accepted", q)
		}
	}
	execAll(t, s, `PREPARE p AS SELECT a FROM o WHERE n IN ($1, 9)`)
	wantQuery(t, s, `EXECUTE p (7)`, "2")
}
