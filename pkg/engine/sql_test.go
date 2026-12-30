package engine

import (
	"strings"
	"testing"
)

func TestDecimalLiterals(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	for expr, want := range map[string]string{
		`3.7`:               "3.7",
		`-0.5`:              "-0.5",
		`ROUND(3.7)`:        "4",
		`ROUND(-2.5)`:       "-3",
		`ROUND(3.14159, 2)`: "3.14",
		`ROUND(1234, -2)`:   "1200",
		`FLOOR(3.7)`:        "3",
		`FLOOR(-3.2)`:       "-4",
		`CEIL(3.2)`:         "4",
		`CEILING(3.2)`:      "4",
		`ABS(-1.5)`:         "1.5",
		`SQRT(2.25)`:        "1.5",
		`POWER(1.5, 2)`:     "2.25",
		`MOD(5.5, 2)`:       "1.5",
		`1 + 0.5`:           "1.5",
		`7 / 2`:             "3",
		`7 / 2.0`:           "3.5000000000000000",
		`10 - 2.5 * 2`:      "5.0",
	} {
		t.Run(expr, func(t *testing.T) { wantQuery(t, s, `SELECT `+expr, want) })
	}
	for _, bad := range []string{`SELECT 1 / 0.0`, `SELECT SQRT(-1.5)`, `SELECT MOD(1.5, 0)`} {
		if _, err := s.ExecuteSQL(bad); err == nil {
			t.Errorf("%s succeeded", bad)
		}
	}
	wantQuery(t, s, `SELECT id FROM k WHERE id > 1.5`, "2")
	wantQuery(t, s, `SELECT id FROM k WHERE id * 1.5 < 2`, "1")
	mustExec(t, s, `CREATE INDEX k_id ON k (id)`)
	wantQuery(t, s, `SELECT id FROM k WHERE id > 1.5`, "2")
	wantQuery(t, s, `SELECT id FROM k WHERE id = 1.5`)
	wantQuery(t, s, `SELECT id FROM k WHERE id = 1.0`, "1")
	if _, err := s.ExecuteSQL(`INSERT INTO k (id, v) VALUES (2.5, 'x')`); err == nil {
		t.Error("stored 2.5 in an INT column")
	}
}

func TestJSONColumns(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	execAll(t, s,
		`CREATE TABLE docs (id INT PRIMARY KEY, doc JSON)`,
		`INSERT INTO docs (id, doc) VALUES (1, '{"name": "ann", "age": 30}')`,
		`INSERT INTO docs VALUES (2, '[1, 2]'), (3, NULL)`,
		`UPDATE docs SET doc = '{"name": "bob"}' WHERE id = 2`,
		`INSERT INTO docs (id, doc) VALUES (3, 'null') ON CONFLICT (id) DO UPDATE SET doc = '{"name": "eve"}'`,
	)
	crash(t, db)
	_, s = reopen(t, dir)
	wantQuery(t, s, `SELECT id, doc->>'name' FROM docs ORDER BY id`, "1|ann", "2|bob", "3|eve")
	for _, q := range []string{
		`INSERT INTO docs (id, doc) VALUES (4, '{not json')`,
		`UPDATE docs SET doc = '' WHERE id = 1`,
	} {
		if _, err := s.ExecuteSQL(q); err == nil || !strings.Contains(err.Error(), "invalid JSON") {
			t.Errorf("%s: %v, want an invalid JSON error", q, err)
		}
	}
}

func TestKeywordsAsAliases(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	wantQuery(t, s, `SELECT v, RANK() OVER (ORDER BY id) AS rank FROM k ORDER BY rank`, "a|1", "b|2")
	wantQuery(t, s, `SELECT *, RANK() OVER (ORDER BY id DESC) AS rank FROM k ORDER BY rank`, "2|b|1", "1|a|2")
	wantQuery(t, s, `SELECT v, ROW_NUMBER() OVER (ORDER BY id) AS n FROM k ORDER BY id DESC`, "b|2", "a|1")
	for _, expr := range []string{`id`, `COUNT(*)`, `SUM(id)`, `1`, `UPPER('x')`, `NOW()`,
		`CASE WHEN id = 1 THEN 1 ELSE 2 END`, `SUM(id) OVER ()`} {
		for _, alias := range []string{"rank", "count", "key", "Value", "year"} {
			res, err := s.ExecuteSQL(`SELECT ` + expr + ` AS ` + alias + ` FROM k`)
			if err != nil {
				t.Errorf("%s AS %s: %v", expr, alias, err)
			} else if res.Columns[0] != alias {
				t.Errorf("%s AS %s: column is called %q", expr, alias, res.Columns[0])
			}
		}
	}
	for _, bad := range []string{`SELECT id AS FROM k`, `SELECT id AS 'x' FROM k`, `SELECT id AS 5 FROM k`,
		`SELECT id FROM k ORDER BY LIMIT 1`} {
		if _, err := s.ExecuteSQL(bad); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}
