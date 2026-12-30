package engine

import (
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

func plFunction(name, params, returns, body string) string {
	return "CREATE FUNCTION " + name + "(" + params + ") RETURNS " + returns + " AS $$ " + body + " $$ LANGUAGE plpgsql"
}

func TestFunctions(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s,
		`CREATE TABLE acc (id INT PRIMARY KEY, name TEXT, balance NUMERIC(10,2))`,
		`INSERT INTO acc VALUES (1, 'ann', 10.50), (2, 'bob', 20), (3, 'cy', NULL)`,
		plFunction("add_tax", "price NUMERIC, rate NUMERIC DEFAULT 0.2", "NUMERIC", `BEGIN RETURN price * (1 + rate); END;`),
		plFunction("big", "n BIGINT", "BIGINT", `BEGIN RETURN n * 3000000000; END;`),
		plFunction("fact", "n INT", "BIGINT", `BEGIN IF n <= 1 THEN RETURN 1; END IF; RETURN n * fact(n - 1); END;`),
		plFunction("balance_of", "who TEXT", "NUMERIC", `DECLARE b NUMERIC; BEGIN SELECT balance INTO b FROM acc WHERE name = who; RETURN COALESCE(b, -1); END`),
		plFunction("total", "", "NUMERIC", `DECLARE r RECORD; t NUMERIC := 0; n INT := 0;
			BEGIN FOR r IN SELECT id, balance FROM acc ORDER BY id LOOP
				n := n + 1;
				CONTINUE WHEN r.balance IS NULL;
				t := t + r.balance * r.id;
			END LOOP; RETURN t + n; END`),
		plFunction("evens", "upto INT", "TEXT", `DECLARE out TEXT := ''; BEGIN
			FOR i IN 1..upto LOOP IF i % 2 = 1 THEN CONTINUE; END IF; EXIT WHEN i > 8; out := out || i || ','; END LOOP;
			FOR i IN REVERSE 3..1 BY 2 LOOP out := out || i; END LOOP; RETURN out; END`),
		plFunction("grade", "n INT", "TEXT", `BEGIN CASE WHEN n > 89 THEN RETURN 'A'; WHEN n > 79 THEN RETURN 'B'; ELSE RETURN 'C'; END CASE; END`),
		plFunction("safe_div", "a INT, b INT", "INT", `BEGIN RETURN a / b; EXCEPTION WHEN division_by_zero THEN RETURN NULL; END`),
		plFunction("typed", "", "TEXT", `DECLARE n acc.name%TYPE; a acc%ROWTYPE; BEGIN SELECT * INTO a FROM acc WHERE id = 2; n := a.name; RETURN n || a.balance; END`),
		plFunction("nested", "", "INT", `DECLARE x INT := 1; BEGIN DECLARE x INT := 5; BEGIN x := x + 1; END; <<o>> LOOP LOOP x := x + 1; EXIT o WHEN x > 3; END LOOP; END LOOP; RETURN x; END`),
		`CREATE FUNCTION sq(n INT) RETURNS INT LANGUAGE sql IMMUTABLE AS $$ SELECT n * n $$`,
		`CREATE FUNCTION sq1(INT) RETURNS INT AS 'SELECT $1 + 1' LANGUAGE sql STRICT`,
		plFunction("dyn", "tab TEXT", "BIGINT", `DECLARE n BIGINT; BEGIN EXECUTE 'SELECT count(*) FROM ' || quote_ident(tab) || ' WHERE id > $1' INTO n USING 1; RETURN n; END`),
		plFunction("add_acc", "i INT, n TEXT", "INT", `DECLARE got INT; BEGIN INSERT INTO acc (id, name) VALUES (i, n) RETURNING id INTO got; IF NOT FOUND THEN RETURN 0; END IF; RETURN got; END`),
	)
	checkQueries(t, s, []sqlCase{
		{`SELECT add_tax(100), add_tax(100, 0.5)`, "120.0,150.0"},
		{`SELECT big(3000000000 / 3)`, "3000000000000000000"},
		{`SELECT fact(15)`, "1307674368000"},
		{`SELECT name, balance_of(name) FROM acc ORDER BY id`, "ann,10.50|bob,20.00|cy,-1"},
		{`SELECT total()`, "53.50"},
		{`SELECT evens(20)`, "2,4,6,8,31"},
		{`SELECT grade(95), grade(85), grade(1)`, "A,B,C"},
		{`SELECT safe_div(7, 2), safe_div(1, 0)`, "3,NULL"},
		{`SELECT typed(), nested()`, "bob20.00,4"},
		{`SELECT sq(7), sq1(1), sq1(NULL)`, "49,2,NULL"},
		{`SELECT id FROM acc WHERE sq(id) = 4`, "2"},
		{`SELECT dyn('acc')`, "2"},
		{`SELECT add_acc(10, 'x')`, "10"},
		{`SELECT add_acc(id + 20, name) FROM acc WHERE id < 3 ORDER BY id`, "21|22"},
		{`SELECT COUNT(*) FROM acc`, "6"},
	})
	fails := func(query, code string) {
		t.Helper()
		if _, err := s.ExecuteSQL(query); sqlstate.Of(err) != code {
			t.Errorf("%s: %v (%s), want %s", query, err, sqlstate.Of(err), code)
		}
	}
	fails(`SELECT add_acc(1, 'dup')`, sqlstate.UniqueViolation)
	fails(`SELECT fact()`, sqlstate.UndefinedFunction)
	fails(plFunction("sq", "n INT", "INT", "BEGIN RETURN 1; END"), "42723")
	fails(plFunction("bad", "", "INT", "BEGIN RETURN 1 +; END"), sqlstate.SyntaxError)
	execAll(t, s, `CREATE OR REPLACE FUNCTION sq(n INT) RETURNS INT AS $$ SELECT -n $$ LANGUAGE sql`)
	checkQueries(t, s, []sqlCase{{`SELECT sq(2)`, "-2"}})
}

func TestFunctionErrors(t *testing.T) {
	_, s := compatDB(t)
	var notices []string
	s.OnNotice = func(severity, message string) { notices = append(notices, severity+": "+message) }
	execAll(t, s, `CREATE TABLE l (id INT PRIMARY KEY)`,
		plFunction("r", "n INT", "INT", `BEGIN RAISE NOTICE 'n is % of 100%%', n; IF n > 5 THEN RAISE EXCEPTION 'too big: %', n USING ERRCODE = '22003'; END IF; RAISE EXCEPTION 'plain'; END`),
		// What a block did before an error that it handles is undone.
		plFunction("h", "", "TEXT", `DECLARE m TEXT; BEGIN INSERT INTO l VALUES (1);
			BEGIN INSERT INTO l VALUES (2); INSERT INTO l VALUES (1); EXCEPTION WHEN unique_violation THEN m := SQLSTATE; END;
			BEGIN PERFORM r(1); EXCEPTION WHEN no_data_found THEN m := 'no'; WHEN OTHERS THEN m := m || SQLERRM; END; RETURN m; END`),
		plFunction("strict_one", "", "INT", `DECLARE x INT; BEGIN SELECT id INTO STRICT x FROM l WHERE id = 77; RETURN x; END`),
	)
	if _, err := s.ExecuteSQL(`SELECT r(9)`); sqlstate.Of(err) != "22003" || !strings.Contains(err.Error(), "too big: 9") {
		t.Error(err)
	}
	if _, err := s.ExecuteSQL(`SELECT r(1)`); sqlstate.Of(err) != "P0001" {
		t.Error(err)
	}
	if _, err := s.ExecuteSQL(`SELECT strict_one()`); sqlstate.Of(err) != "P0002" {
		t.Error(err)
	}
	if got := strings.Join(notices, "|"); got != "NOTICE: n is 9 of 100%|NOTICE: n is 1 of 100%" {
		t.Errorf("notices: %s", got)
	}
	checkQueries(t, s, []sqlCase{{`SELECT h()`, "23505plain"}, {`SELECT id FROM l`, "1"}})
}

func TestProcedures(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE TABLE m (id INT PRIMARY KEY, v INT)`, `INSERT INTO m VALUES (1, 100), (2, 0)`,
		`CREATE PROCEDURE move(src INT, dst INT, amount INT, INOUT left_over INT) AS $$ BEGIN
			UPDATE m SET v = v + amount WHERE id = dst;
			UPDATE m SET v = v - amount WHERE id = src RETURNING v INTO left_over;
			IF left_over < 0 THEN RAISE EXCEPTION 'not enough'; END IF; END $$ LANGUAGE plpgsql`)
	checkQueries(t, s, []sqlCase{{`CALL move(1, 2, 30, NULL)`, "70"}, {`SELECT v FROM m ORDER BY id`, "70|30"}})
	if _, err := s.ExecuteSQL(`CALL move(1, 2, 500, 0)`); err == nil {
		t.Error("no error")
	}
	checkQueries(t, s, []sqlCase{{`SELECT v FROM m ORDER BY id`, "70|30"}}) // all or nothing
}

func TestTriggersSeeAndChangeRows(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE TABLE t (id INT PRIMARY KEY, name TEXT, changes INT DEFAULT 0)`, `CREATE TABLE audit (op TEXT, tab TEXT, old_name TEXT, new_name TEXT)`,
		`CREATE TABLE stmts (op TEXT)`,
		plFunction("before_row", "", "TRIGGER", `BEGIN
			IF NEW.name = 'skip' THEN RETURN NULL; END IF;
			NEW.name := upper(NEW.name);
			IF TG_OP = 'UPDATE' THEN NEW.changes := OLD.changes + 1; END IF; RETURN NEW; END`),
		plFunction("log_row", "", "TRIGGER", `BEGIN INSERT INTO audit VALUES (TG_OP, TG_TABLE_NAME, OLD.name, NEW.name); RETURN NULL; END`),
		plFunction("log_stmt", "", "TRIGGER", `BEGIN INSERT INTO stmts VALUES (TG_OP || ' ' || TG_WHEN); RETURN NULL; END`),
		plFunction("keep", "", "TRIGGER", `BEGIN IF OLD.id = 1 THEN RAISE EXCEPTION 'keep %', OLD.name; END IF; RETURN OLD; END`),
		`CREATE TRIGGER a BEFORE INSERT OR UPDATE ON t FOR EACH ROW EXECUTE FUNCTION before_row()`,
		`CREATE TRIGGER b AFTER INSERT OR UPDATE OR DELETE ON t FOR EACH ROW EXECUTE FUNCTION log_row()`,
		`CREATE TRIGGER c AFTER INSERT ON t EXECUTE FUNCTION log_stmt()`,
		`CREATE TRIGGER d BEFORE UPDATE ON t FOR EACH STATEMENT EXECUTE FUNCTION log_stmt()`,
		`CREATE TRIGGER e BEFORE DELETE ON t FOR EACH ROW EXECUTE PROCEDURE keep()`,
		`CREATE TRIGGER f AFTER UPDATE ON t FOR EACH ROW WHEN (NEW.name = 'ZED') EXECUTE FUNCTION log_stmt()`)
	checkQueries(t, s, []sqlCase{
		{`INSERT INTO t VALUES (1, 'ann'), (2, 'skip'), (3, 'bob') RETURNING name`, "ANN|BOB"},
		{`UPDATE t SET name = 'zed' WHERE id = 3 RETURNING name, changes`, "ZED,1"},
		{`SELECT * FROM t ORDER BY id`, "1,ANN,0|3,ZED,1"},
		{`DELETE FROM t WHERE id = 3 RETURNING id`, "3"},
		{`SELECT * FROM audit`, "INSERT,t,NULL,ANN|INSERT,t,NULL,BOB|UPDATE,t,BOB,ZED|DELETE,t,ZED,NULL"},
		{`SELECT * FROM stmts`, "INSERT AFTER|UPDATE BEFORE|UPDATE AFTER"},
	})
	if _, err := s.ExecuteSQL(`DELETE FROM t`); err == nil || !strings.Contains(err.Error(), "keep ANN") {
		t.Error(err)
	}
	if _, err := s.ExecuteSQL(`DROP FUNCTION keep`); sqlstate.Of(err) != "2BP01" {
		t.Errorf("dropping a function in use: %v", err)
	}
}

func TestFunctionLoopCanBeInterrupted(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, plFunction("forever", "", "INT", `BEGIN LOOP NULL; END LOOP; END`))
	done := make(chan error, 1)
	go func(s *exec.Session) { _, err := s.ExecuteSQL(`SELECT forever()`); done <- err }(s)
	s.Interrupt()
	if err := <-done; err == nil {
		t.Error("no error")
	}
}

// A function may change the table that the statement calling it reads.
func TestFunctionChangesTableBeingRead(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE TABLE c (id INT PRIMARY KEY)`, `INSERT INTO c SELECT * FROM generate_series(1, 500)`,
		plFunction("grow", "n INT", "INT", `BEGIN INSERT INTO c VALUES (n + 1000); DELETE FROM c WHERE id = n; RETURN n; END`),
		plFunction("seen", "", "BIGINT", `DECLARE a BIGINT; BEGIN a := (SELECT count(*) FROM c); INSERT INTO c VALUES (1); a := a * 10 + (SELECT count(*) FROM c); DELETE FROM c WHERE id = 1; RETURN a; END`),
		`CREATE VIEW vf AS SELECT grow(id) AS g FROM c WHERE id < 0`)
	checkQueries(t, s, []sqlCase{
		{`SELECT COUNT(grow(id)) FROM c`, "500"},
		{`SELECT COUNT(*), MIN(id) FROM c`, "500,1001"},
		{`SELECT seen()`, "5501"},
		{`WITH c AS (SELECT 1 AS id) SELECT seen() FROM c`, "5501"},
		{`SELECT * FROM vf`, ""},
	})
}

// Rows locked by others are waited for in functions too.
func TestTriggerWaitsForLock(t *testing.T) {
	db, s := compatDB(t)
	execAll(t, s, `CREATE TABLE ctr (n INT)`, `INSERT INTO ctr VALUES (0)`, `CREATE TABLE w (id INT)`,
		plFunction("bump", "", "TRIGGER", `BEGIN UPDATE ctr SET n = n + 1; RETURN NEW; END`),
		`CREATE TRIGGER x AFTER INSERT ON w FOR EACH ROW EXECUTE FUNCTION bump()`)
	const clients, each = 4, 25
	done := make(chan error, clients)
	for range clients {
		c := db.NewSession()
		execAll(t, c, `USE d`)
		go func() {
			for range each {
				if _, err := c.ExecuteSQL(`INSERT INTO w VALUES (1)`); err != nil {
					done <- err
					return
				}
			}
			done <- nil
		}()
	}
	for range clients {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	checkQueries(t, s, []sqlCase{{`SELECT n FROM ctr`, "100"}})
}

// Older versions did not ask for a RETURN. After the change its value has no
// effect, so existing triggers keep working; before it, it decides on the row.
func TestTriggerWithoutReturn(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE TABLE a (id INT)`, `CREATE TABLE b (id INT)`, `CREATE TABLE seen (what TEXT)`,
		plFunction("note", "", "TRIGGER", `BEGIN INSERT INTO seen VALUES (TG_OP); END`),
		`CREATE TRIGGER x AFTER INSERT ON a FOR EACH ROW EXECUTE FUNCTION note()`,
		`CREATE TRIGGER x BEFORE INSERT ON b FOR EACH ROW EXECUTE FUNCTION note()`,
		`INSERT INTO a VALUES (1)`)
	if _, err := s.ExecuteSQL(`INSERT INTO b VALUES (1)`); sqlstate.Of(err) != "2F005" {
		t.Errorf("before: %v", err)
	}
	checkQueries(t, s, []sqlCase{{`SELECT what FROM seen`, "INSERT"}, {`SELECT COUNT(*) FROM b`, "0"}})
}
