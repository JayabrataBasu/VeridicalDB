package engine

import "testing"

func TestDateAndTimestampColumnsSurvive(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE ev (id INT PRIMARY KEY, d DATE, ts TIMESTAMP, note TEXT)`,
		`INSERT INTO ev VALUES (1, '2026-03-04', '2026-03-04 05:06:07', 'x')`,
		`INSERT INTO ev VALUES (2, NULL, NULL, 'y')`)
	crash(t, db)
	_, s = reopen(t, dir)
	res, err := s.ExecuteSQL(`SELECT id, d, ts, note FROM ev ORDER BY id`)
	if err != nil || len(res.Rows) != 2 {
		t.Fatalf("%v, %+v", err, res)
	}
	t.Logf("%v", res.Rows)
	wantQuery(t, s, `SELECT id FROM ev WHERE d = '2026-03-04'`, "1")
	wantQuery(t, s, `SELECT id FROM ev WHERE d > '2026-01-01'`, "1")
}

func TestLargeIntegersCompareExactly(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE big (n BIGINT)`, `INSERT INTO big VALUES (9007199254740992), (9007199254740993)`)
	wantQuery(t, s, `SELECT n FROM big WHERE n = 9007199254740993`, "9007199254740993")
	wantQuery(t, s, `SELECT n FROM big WHERE n > 9007199254740992`, "9007199254740993")
}

func TestFloatColumns(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	execAll(t, s,
		`CREATE TABLE m (id INT PRIMARY KEY, x FLOAT, y DOUBLE PRECISION DEFAULT 1.5, z REAL CHECK (z > 0.5))`,
		`INSERT INTO m (id, x, z) VALUES (1, 2.5, 1)`,
		`INSERT INTO m VALUES (2, 3, 4.25, 0.75), (3, NULL, NULL, NULL), (4, -1.5, 0, 2)`,
		`UPDATE m SET x = x * 2 WHERE id = 4`)
	if _, err := s.ExecuteSQL(`INSERT INTO m VALUES (5, 1, 1, 0.25)`); err == nil {
		t.Error("CHECK (z > 0.5) accepted 0.25")
	}
	crash(t, db)
	_, s = reopen(t, dir)
	for q, want := range map[string][]string{
		`SELECT id, x, y, z FROM m ORDER BY id`:                              {"1|2.5|1.5|1", "2|3|4.25|0.75", "3|NULL|NULL|NULL", "4|-3|0|2"},
		`SELECT id FROM m WHERE x IS NOT NULL ORDER BY x DESC`:               {"2", "1", "4"},
		`SELECT id FROM m WHERE x = 3`:                                       {"2"},
		`SELECT id FROM m WHERE x BETWEEN 2.25 AND 2.75`:                     {"1"},
		`SELECT id FROM m WHERE x IN (2.5, 7) `:                              {"1"},
		`SELECT SUM(x), AVG(y), MIN(x), MAX(z), COUNT(x) FROM m`:             {"2.5|1.9166666666666667|-3|2|3"},
		`SELECT id > 2 AS g, SUM(x) FROM m GROUP BY id HAVING SUM(x) > 2.75`: nil,
		`SELECT id, SUM(x) OVER (ORDER BY id) AS r FROM m ORDER BY id`:       {"1|2.5", "2|5.5", "3|5.5", "4|2.5"},
		`SELECT CAST('2.5' AS FLOAT)`:                                        {"2.5"},
		`SELECT CAST(3 AS FLOAT) / 2`:                                        {"1.5"},
		`SELECT CAST(2.7 AS INT)`:                                            {"3"},
		`SELECT CAST(x AS TEXT) FROM m WHERE id = 1`:                         {"2.5"},
		`WITH c AS (SELECT x FROM m) SELECT SUM(x) FROM c`:                   {"2.5"},
		`SELECT x, COUNT(*) FROM m WHERE id < 3 GROUP BY x ORDER BY x`:       {"2.5|1", "3|1"},
		`SELECT a.id, b.id FROM m a JOIN m b ON a.x = b.x ORDER BY a.id`:     {"1|1", "2|2", "4|4"},
	} {
		if want != nil {
			t.Run(q, func(t *testing.T) { wantQuery(t, s, q, want...) })
		}
	}
	wantQuery(t, s, `SELECT id FROM m GROUP BY id HAVING SUM(x) > 2.75`, "2")
	execAll(t, s, `ALTER TABLE m ADD COLUMN w FLOAT DEFAULT 9.5`)
	wantQuery(t, s, `SELECT w FROM m WHERE id = 1`, "9.5")
	for _, q := range []string{`CREATE TABLE bad (x DECIMAL(10, 2))`, `CREATE TABLE bad (x NUMERIC)`} {
		if _, err := s.ExecuteSQL(q); err == nil {
			t.Errorf("%s: accepted, though values would not be exact", q)
		}
	}
	execAll(t, s, `CREATE INDEX m_x ON m (x)`)
	wantQuery(t, s, `SELECT id FROM m WHERE x = 3`, "2")
	wantQuery(t, s, `SELECT id FROM m WHERE x = -3`, "4")
	wantQuery(t, s, `SELECT id FROM m WHERE x < 2.75 ORDER BY id`, "1", "4")
	wantQuery(t, s, `SELECT id FROM m WHERE x > 2 ORDER BY id`, "1", "2")
}

func TestColumnTablesStoreEveryType(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE c (id INT, d DATE, j JSON, f FLOAT, ts TIMESTAMP) USING COLUMN`,
		`INSERT INTO c VALUES (1, '2026-03-04', '{"a":1}', 2.5, '2026-03-04 05:06:07')`)
	wantQuery(t, s, `SELECT id, d, j, f, ts FROM c`, `1|2026-03-04|{"a":1}|2.5|2026-03-04T05:06:07Z`)
}

// A condition on NULL is neither true nor false: WHERE drops the row, with or
// without NOT, and CHECK lets it through.
func TestConditionsOnNull(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE n (id INT, x INT)`, `INSERT INTO n VALUES (1, 5), (2, 6), (3, NULL)`)
	for where, want := range map[string][]string{
		`NOT (x = 5)`:                 {"2"},
		`NOT (x = 5 AND id > 0)`:      {"2"},
		`NOT (x = 5 AND id = 1)`:      {"2", "3"},
		`NOT (x = 5 OR id = 9)`:       {"2"},
		`NOT NOT (x = 5)`:             {"1"},
		`x NOT IN (5, 7)`:             {"2"},
		`x NOT IN (5, NULL)`:          nil,
		`NOT (x IN (5))`:              {"2"},
		`x NOT BETWEEN 1 AND 5`:       {"2"},
		`x NOT BETWEEN 1 AND NULL`:    nil,
		`x NOT BETWEEN 7 AND NULL`:    {"1", "2"},
		`NOT (x IS NULL)`:             {"1", "2"},
		`x NOT IN (SELECT x FROM n)`:  nil,
		`id NOT IN (SELECT x FROM n)`: nil,
	} {
		q := `SELECT id FROM n WHERE ` + where + ` ORDER BY id`
		t.Run(where, func(t *testing.T) { wantQuery(t, s, q, want...) })
	}
	execAll(t, s, `CREATE TABLE c (x INT CHECK (x > 0), y INT CHECK (NOT (y = 3)), z INT CHECK (z IS NOT NULL))`,
		`INSERT INTO c VALUES (NULL, NULL, 1)`)
	for _, row := range []string{"0, 1, 1", "1, 3, 1", "1, 1, NULL"} {
		if _, err := s.ExecuteSQL(`INSERT INTO c VALUES (` + row + `)`); err == nil {
			t.Errorf("CHECK accepted (%s)", row)
		}
	}
}

func TestExplicitNullIsNotTheDefault(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE f (id INT, v INT DEFAULT 7)`, `INSERT INTO f VALUES (1, NULL)`, `INSERT INTO f (id) VALUES (2)`)
	wantQuery(t, s, `SELECT id, v FROM f ORDER BY id`, "1|NULL", "2|7")
}

func TestChecksReadBackAsWritten(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE ck (a INT CHECK (a / 2.0 > 1), b TEXT CHECK (b <> 'it''s'), c INT CHECK (NOT (c = 1 OR c = 2)))`,
		`INSERT INTO ck VALUES (3, 'x', 3)`)
	for _, row := range []string{"2, 'x', 3", "3, 'it''s', 3", "3, 'x', 2"} {
		if _, err := s.ExecuteSQL(`INSERT INTO ck VALUES (` + row + `)`); err == nil {
			t.Errorf("CHECK accepted (%s)", row)
		}
	}
	if _, err := s.ExecuteSQL(`CREATE TABLE bad (a INT CHECK (a IN (SELECT a FROM ck)))`); err == nil {
		t.Error("accepted a CHECK that cannot be stored")
	}
}
