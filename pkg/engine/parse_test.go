package engine

import "testing"

func TestLeftoverTextIsAnError(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE kv (id INT PRIMARY KEY, v INT)`, `INSERT INTO kv VALUES (1, 1), (2, 2)`, `CREATE TABLE kv2 (id INT)`)
	for _, q := range []string{
		`DELETE FROM kv WHER id = 1`,
		`DELETE FROM kv id = 1`,
		`UPDATE kv SET v = 9 WHER id = 1`,
		`UPDATE kv SET v = 9 id = 1`,
		`SELECT id FROM kv LIMIT 1 garbage`,
		`SELECT id FROM kv WHERE id = 1 id = 2`,
		`INSERT INTO kv VALUES (3, 3) (4, 4)`,
		`DROP TABLE kv2 k`,
		`TRUNCATE TABLE kv2 WHERE id = 1`,
		`BEGIN garbage`,
		`SELECT 1; SELECT 2`,
	} {
		if _, err := s.ExecuteSQL(q); err == nil {
			t.Errorf("%s: accepted", q)
		}
	}
	wantQuery(t, s, `SELECT id, v FROM kv ORDER BY id`, "1|1", "2|2")
	mustExec(t, s, `SELECT id FROM kv2;`)
}

func TestQuotesInStrings(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE q (id INT, v TEXT)`, `INSERT INTO q VALUES (1, 'it''s'), (2, ''''), (3, ''), (4, 'a'''), (5, '; -- x')`)
	wantQuery(t, s, `SELECT v FROM q ORDER BY id`, "it's", "'", "", "a'", "; -- x")
	wantQuery(t, s, `SELECT id FROM q WHERE v = 'it''s'`, "1")
	if _, err := s.ExecuteSQL(`SELECT id FROM q WHERE v = 'open`); err == nil {
		t.Error("accepted a string that does not end")
	}
}

// PostgreSQL clients escape a quote by doubling it, and nothing else. If a
// backslash were special, a value ending in one could break out of its quotes.
func TestBackslashIsAnOrdinaryCharacter(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE q (id INT, v TEXT)`, `INSERT INTO q VALUES (1, 'C:\'), (2, 'a\nb')`)
	wantQuery(t, s, `SELECT v FROM q ORDER BY id`, `C:\`, `a\nb`)
	wantQuery(t, s, `SELECT id FROM q WHERE v = '\'' OR id > 0 OR v = '''`)
}

func TestMinusWithoutSpaces(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	execAll(t, s, `CREATE TABLE q (n INT)`, `INSERT INTO q VALUES (5), (-2)`)
	for q, want := range map[string][]string{
		`SELECT 5-1`:                           {"4"},
		`SELECT n-1 AS m FROM q ORDER BY m`:    {"-3", "4"},
		`SELECT n - -1 AS m FROM q ORDER BY m`: {"-1", "6"},
		`SELECT n FROM q WHERE n-1 = 4`:        {"5"},
		`SELECT n FROM q WHERE n=-2`:           {"-2"},
		`SELECT n FROM q WHERE n IN (-2,-3)`:   {"-2"},
		`SELECT n*-1 AS m FROM q ORDER BY m`:   {"-5", "2"},
		`SELECT 2.5-1.5`:                       {"1"},
		`SELECT (5)-1`:                         {"4"},
		`SELECT -n AS m FROM q ORDER BY m`:     {"-5", "2"},
	} {
		t.Run(q, func(t *testing.T) { wantQuery(t, s, q, want...) })
	}
}

func TestTransactionStatementsOfClients(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	for _, q := range []string{`BEGIN`, `BEGIN TRANSACTION`, `BEGIN WORK`, `START TRANSACTION`,
		`BEGIN ISOLATION LEVEL READ COMMITTED`, `begin transaction isolation level repeatable read, read write`} {
		execAll(t, s, q, `COMMIT`)
		execAll(t, s, q, `ROLLBACK TRANSACTION`)
	}
	execAll(t, s, `BEGIN`, `COMMIT WORK`, `BEGIN`, `COMMIT TRANSACTION`, `BEGIN`, `ROLLBACK WORK`)
	// What cannot be provided is refused, not ignored.
	for _, q := range []string{`BEGIN ISOLATION LEVEL SERIALIZABLE`, `BEGIN READ ONLY`, `ROLLBACK TO SAVEPOINT x`} {
		if _, err := s.ExecuteSQL(q); err == nil {
			t.Errorf("%s: accepted", q)
		}
	}
}
