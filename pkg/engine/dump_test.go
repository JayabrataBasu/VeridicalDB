package engine

import (
	"fmt"
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// What pg_dump needs. pkg/pgwire/pgdump_test.go runs pg_dump itself.

func TestCursors(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE TABLE t (id INT, v TEXT)`, `INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')`)
	if _, err := s.ExecuteSQL(`DECLARE c CURSOR FOR SELECT 1`); sqlstate.Of(err) != "25P01" {
		t.Errorf("a cursor outside a transaction: %v", err)
	}
	checkQueries(t, s, []sqlCase{
		{`BEGIN`, ""},
		{`DECLARE c CURSOR FOR SELECT id, v FROM ONLY public.t ORDER BY id`, ""},
		{`FETCH 2 FROM c`, "1,a|2,b"},
		{`INSERT INTO t VALUES (0, 'later')`, ""},
		{`FETCH NEXT FROM c`, "3,c"},
		{`FETCH c`, "4,d"},
		{`FETCH FORWARD 10 IN c`, ""},
		{`CLOSE c`, ""},
		{`DECLARE "Other" NO SCROLL CURSOR WITHOUT HOLD FOR SELECT v FROM t WHERE id > 2 ORDER BY id`, ""},
		{`FETCH FORWARD ALL FROM "Other"`, "c|d"},
		{`COMMIT`, ""},
		{`DECLARE h CURSOR WITH HOLD FOR VALUES (1), (2)`, ""},
		{`FETCH ALL h`, "1|2"},
		{`CLOSE ALL`, ""},
	})
	for q, code := range map[string]string{`FETCH 1 FROM "Other"`: "34000", `CLOSE nothing`: "34000", `FETCH 1 FROM h`: "34000",
		`FETCH BACKWARD 1 FROM h`: "0A000", `DECLARE w CURSOR WITH HOLD FOR DELETE FROM t`: "42601"} {
		if _, err := s.ExecuteSQL(q); sqlstate.Of(err) != code {
			t.Errorf("%s: %v, want %s", q, err, code)
		}
	}
	execAll(t, s, `BEGIN`, `DECLARE c CURSOR FOR SELECT 1`)
	if _, err := s.ExecuteSQL(`DECLARE c CURSOR FOR SELECT 1`); sqlstate.Of(err) != "42P03" {
		t.Errorf("the same cursor twice: %v", err)
	}
	execAll(t, s, `ROLLBACK`)
}

func TestSequenceAsTable(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE SEQUENCE plain START 5 INCREMENT 5`, `CREATE TABLE t (id SERIAL PRIMARY KEY)`)
	checkQueries(t, s, []sqlCase{
		{`SELECT last_value, is_called FROM public.plain`, "5,false"},
		{`SELECT last_value, is_called FROM t_id_seq`, "1,false"},
		{`SELECT nextval('plain'), nextval('plain')`, "5,10"},
		{`INSERT INTO t DEFAULT VALUES`, ""},
		{`INSERT INTO t DEFAULT VALUES`, ""},
		{`SELECT last_value, is_called FROM plain`, "10,true"},
		{`SELECT last_value, is_called FROM public.t_id_seq`, "2,true"},
		{`SELECT relname FROM pg_class WHERE relkind = 'S' ORDER BY 1`, "plain|t_id_seq"},
		{`SELECT seqstart, seqincrement, format_type(seqtypid, NULL) FROM pg_sequence s JOIN pg_class c ON c.oid = s.seqrelid ORDER BY relname`, "5,5,bigint|1,1,integer"},
	})
}

func TestPrepareWithTypes(t *testing.T) {
	_, s := compatDB(t)
	checkQueries(t, s, []sqlCase{
		{`PREPARE f(pg_catalog.oid, text) AS SELECT nspname, $2 FROM pg_namespace WHERE oid = $1`, ""},
		{`EXECUTE f('2200', 'x')`, "public,x"},
		{`PREPARE g (int) AS SELECT $1 + 1`, ""},
		{`EXECUTE g('41')`, "42"},
	})
	if _, err := s.ExecuteSQL(`EXECUTE g(1, 2)`); sqlstate.Of(err) != "42601" {
		t.Errorf("wrong number of parameters: %v", err)
	}
}

func TestLockTable(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE TABLE t (id INT)`, `CREATE TABLE u (id INT)`, `BEGIN`, `LOCK TABLE public.t, ONLY public.u IN ACCESS SHARE MODE`, `COMMIT`)
	for q, code := range map[string]string{`LOCK t IN ACCESS SHARE MODE`: "25P01", `LOCK TABLE t`: "25P01"} {
		if _, err := s.ExecuteSQL(q); sqlstate.Of(err) != code {
			t.Errorf("%s: %v, want %s", q, err, code)
		}
	}
	execAll(t, s, `BEGIN`)
	for _, q := range []string{`LOCK TABLE t IN ACCESS EXCLUSIVE MODE`, `LOCK TABLE t`} {
		if _, err := s.ExecuteSQL(q); sqlstate.Of(err) != "0A000" {
			t.Errorf("%s: %v", q, err)
		}
	}
	if _, err := s.ExecuteSQL(`LOCK TABLE nothing IN ACCESS SHARE MODE`); sqlstate.Of(err) != "42P01" {
		t.Errorf("locking a table that does not exist: %v", err)
	}
	execAll(t, s, `ROLLBACK`)
}

func TestAlterOwner(t *testing.T) {
	db, s := compatDB(t)
	execAll(t, s, `CREATE USER ann WITH PASSWORD 'pw123456'`, `CREATE TABLE t (id INT)`, `CREATE SEQUENCE q`, `CREATE VIEW v AS SELECT id FROM t`,
		`CREATE FUNCTION f(a INT) RETURNS INT LANGUAGE plpgsql AS $$ BEGIN RETURN a; END; $$`,
		`ALTER TABLE public.t OWNER TO ann`, `ALTER SEQUENCE public.q OWNER TO ann`, `ALTER VIEW public.v OWNER TO ann`,
		`ALTER FUNCTION public.f(a integer) OWNER TO ann`)
	checkQueries(t, s, []sqlCase{
		{`SELECT relname, pg_get_userbyid(relowner) FROM pg_class WHERE relname IN ('q', 't', 'v') ORDER BY 1`, "q,ann|t,ann|v,ann"},
		{`SELECT proname, pg_get_userbyid(proowner) FROM pg_proc`, "f,ann"},
	})
	if _, err := s.ExecuteSQL(`ALTER TABLE t OWNER TO nobody`); sqlstate.Of(err) != "42704" {
		t.Errorf("an owner that does not exist: %v", err)
	}
	execAll(t, s, `CREATE USER bob WITH PASSWORD 'pw123456'`, `CREATE TABLE mine (id INT)`)
	bob := db.NewSession()
	bob.SetCurrentUser("bob")
	if err := bob.SetCurrentDatabase(s.CurrentDatabase()); err != nil {
		t.Fatal(err)
	}
	execAll(t, bob, `CREATE TABLE bobs (id INT)`)
	for _, q := range []string{`ALTER TABLE t OWNER TO bob`, `ALTER VIEW v OWNER TO bob`, `ALTER SEQUENCE q OWNER TO bob`, `ALTER FUNCTION f(int) OWNER TO bob`,
		`ALTER TABLE bobs OWNER TO ann`} {
		if _, err := bob.ExecuteSQL(q); sqlstate.Of(err) != "42501" {
			t.Errorf("bob may run %s: %v", q, err)
		}
	}
	// A new user of the same name must not own what the old one did.
	execAll(t, s, `DROP USER ann`)
	checkQueries(t, s, []sqlCase{{`SELECT count(*) FROM pg_class c JOIN pg_roles r ON r.oid = c.relowner WHERE c.relkind IN ('r', 'S', 'v')`, "6"},
		{`SELECT count(*) FROM pg_class WHERE pg_get_userbyid(relowner) = 'ann'`, "0"}})
}

func TestViewDefinitionIsQualified(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE TABLE a (id INT, "from" TEXT)`, `CREATE TABLE "B c" (id INT)`,
		`CREATE FUNCTION f(a INT) RETURNS INT LANGUAGE plpgsql AS $$ BEGIN RETURN a; END; $$`,
		`CREATE VIEW one AS SELECT a.id, "from", f(a.id) AS f FROM a JOIN "B c" b ON b.id = a.id WHERE EXISTS (SELECT 1 FROM a, public.a a2) AND 'from a' <> "from"`,
		`CREATE VIEW two (x) AS WITH a AS (SELECT id FROM one) SELECT id FROM a UNION SELECT id FROM "B c"`)
	checkQueries(t, s, []sqlCase{
		{`SELECT pg_get_viewdef('two'::regclass), current_schemas(false)`, `SELECT * FROM (WITH a AS (SELECT id FROM one) SELECT id FROM a UNION SELECT id FROM "B c") AS two(x);,{public}`},
		{`SELECT set_config('search_path', '', false), current_schemas(false)`, ",{}"},
		{`SELECT pg_get_viewdef('one'::regclass)`, `SELECT a.id, "from", public.f(a.id) AS f FROM public.a JOIN public."B c" b ON b.id = a.id WHERE EXISTS (SELECT 1 FROM public.a, public.a a2) AND 'from a' <> "from";`},
		{`SELECT pg_get_viewdef('two'::regclass)`, `SELECT * FROM (WITH a AS (SELECT id FROM public.one) SELECT id FROM a UNION SELECT id FROM public."B c") AS two(x);`},
	})
}

func TestCatalogsForDumps(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE USER app WITH PASSWORD 'pw123456'`, `CREATE TABLE t (id SERIAL PRIMARY KEY, v TEXT)`, `GRANT SELECT, INSERT ON t TO app`,
		`CREATE SEQUENCE q`, `CREATE TABLE u (id INT DEFAULT nextval('q'))`, `ALTER SEQUENCE q OWNED BY u.id`, `CREATE VIEW v AS SELECT v FROM t`, `CREATE VIEW w AS SELECT v FROM v`,
		`CREATE FUNCTION stamp() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$`,
		`CREATE FUNCTION add2(a INT, b INT DEFAULT 2) RETURNS BIGINT STRICT LANGUAGE plpgsql AS $$ BEGIN RETURN a + b; END; $$`,
		`CREATE PROCEDURE p(x TEXT) LANGUAGE plpgsql AS $$ BEGIN DELETE FROM t; END; $$`,
		`CREATE TRIGGER ts BEFORE INSERT OR UPDATE ON t FOR EACH ROW WHEN (NEW.v IS NOT NULL) EXECUTE FUNCTION stamp()`,
		`CREATE FULLTEXT INDEX ft ON t(v)`)
	checkQueries(t, s, []sqlCase{
		{`SELECT set_config('search_path', '', false)`, ""},
		{`SELECT relacl FROM pg_class WHERE relname IN ('t', 'u') ORDER BY relname`, "{admin=arwdDxt/admin,app=ar/admin}|NULL"},
		{`SELECT acldefault('r', relowner) FROM pg_class WHERE relname = 't'`, "{admin=arwdDxt/admin}"},
		{`SELECT s.relname, t.relname, d.refobjsubid, d.deptype FROM pg_depend d JOIN pg_class s ON s.oid = d.objid JOIN pg_class t ON t.oid = d.refobjid
			WHERE d.classid = 'pg_class'::regclass AND d.refclassid = 'pg_class'::regclass AND s.relkind = 'S' ORDER BY 1`, "q,u,1,a|t_id_seq,t,1,i"},
		{`SELECT v.relname, t.relname FROM pg_rewrite r JOIN pg_class v ON v.oid = r.ev_class JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = r.oid AND d.deptype = 'n'
			JOIN pg_class t ON t.oid = d.refobjid ORDER BY 1`, "v,t|w,v"},
		{`SELECT proname, prokind, pg_get_function_arguments(oid), pg_get_function_identity_arguments(oid), pg_get_function_result(oid), proisstrict FROM pg_proc ORDER BY 1`,
			"add2,f,a integer, b integer DEFAULT 2,a integer, b integer,bigint,true|p,p,IN x text,IN x text,NULL,false|stamp,f,,,trigger,false"},
		{`SELECT tgname, pg_get_triggerdef(oid) FROM pg_trigger`, "ts,CREATE TRIGGER ts BEFORE INSERT OR UPDATE ON public.t FOR EACH ROW WHEN ((new.v IS NOT NULL)) EXECUTE FUNCTION public.stamp()"},
		{`SELECT indexdef FROM pg_indexes WHERE indexname = 'ft'`, "CREATE FULLTEXT INDEX ft ON public.t (v)"},
		{`SELECT tableoid = 'pg_class'::regclass FROM pg_class WHERE relname = 't'`, "true"},
	})
	// The definitions can be run again.
	execAll(t, s, `DROP TRIGGER ts ON t`, `DROP INDEX public.ft`,
		`CREATE TRIGGER ts BEFORE INSERT OR UPDATE ON public.t FOR EACH ROW WHEN ((new.v IS NOT NULL)) EXECUTE FUNCTION public.stamp()`,
		`CREATE FULLTEXT INDEX ft ON public.t (v)`)
}

func TestCreateDatabaseAsInADump(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE DATABASE one WITH TEMPLATE = template0 ENCODING = 'UTF8' LOCALE_PROVIDER = libc LOCALE = 'C'`,
		`CREATE DATABASE two OWNER admin`, `CREATE DATABASE three WITH OWNER = 'admin' CONNECTION LIMIT = -1`, `ALTER DATABASE one OWNER TO admin`)
	r, err := s.ExecuteSQL(`SELECT datname FROM pg_database WHERE datname IN ('one', 'two', 'three') ORDER BY 1`)
	if err != nil || show(r) != "one|three|two" {
		t.Errorf("databases: %v %v", r, err)
	}
	if _, err := s.ExecuteSQL(`CREATE DATABASE four ENCODING 'LATIN1'`); err == nil || !strings.Contains(err.Error(), "UTF8") {
		t.Errorf("another encoding: %v", err)
	}
}

// pg_dump -j reads with several connections that must see the same.
func TestExportedSnapshot(t *testing.T) {
	db, a := compatDB(t)
	b, c := db.NewSession(), db.NewSession()
	execAll(t, b, `USE d`)
	execAll(t, c, `USE d`)
	if _, err := a.ExecuteSQL(`SELECT pg_export_snapshot()`); sqlstate.Of(err) != "25P01" {
		t.Errorf("exported outside a transaction: %v", err)
	}
	execAll(t, a, `BEGIN ISOLATION LEVEL REPEATABLE READ`)
	r, err := a.ExecuteSQL(`SELECT pg_export_snapshot()`)
	if err != nil {
		t.Fatal(err)
	}
	id := show(r)
	execAll(t, a, `INSERT INTO k VALUES (50, 'of the exporter')`)
	execAll(t, c, `INSERT INTO k VALUES (99, 'later')`, `DELETE FROM k WHERE id = 1`, `VACUUM k`)
	execAll(t, b, `BEGIN`, `SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY`, `SET TRANSACTION SNAPSHOT '`+id+`'`)
	checkQueries(t, b, []sqlCase{{`SELECT id FROM k ORDER BY id`, "1|2"}})
	execAll(t, a, `COMMIT`)
	execAll(t, c, `VACUUM k`)
	checkQueries(t, b, []sqlCase{{`SELECT id FROM k ORDER BY id`, "1|2"}, {`COMMIT`, ""}, {`SELECT count(*) FROM k`, "3"}})

	for _, c := range []struct{ begin, id, code string }{
		{`BEGIN ISOLATION LEVEL REPEATABLE READ`, id, "42704"}, // it is over
		{`BEGIN ISOLATION LEVEL REPEATABLE READ`, "nonsense", "22023"},
		{`BEGIN`, id, "0A000"},
	} {
		execAll(t, b, c.begin)
		if _, err := b.ExecuteSQL(`SET TRANSACTION SNAPSHOT '` + c.id + `'`); sqlstate.Of(err) != c.code {
			t.Errorf("%s, snapshot %s: %v, want %s", c.begin, c.id, err, c.code)
		}
		execAll(t, b, `ROLLBACK`)
	}
}

func TestSmallintRange(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE TABLE small (id INT PRIMARY KEY, v SMALLINT)`, `INSERT INTO small VALUES (1, 32767), (2, -32768), (3, NULL)`)
	for _, q := range []string{
		`INSERT INTO small VALUES (4, 40000)`,
		`INSERT INTO small VALUES (4, -32769)`,
		`INSERT INTO small VALUES (4, '32768')`,
		`INSERT INTO small SELECT 4, 32768`,
		`UPDATE small SET v = v + 1 WHERE id = 1`,
		`INSERT INTO small VALUES (1, 1) ON CONFLICT (id) DO UPDATE SET v = 99999`,
		`CREATE TABLE smalldef (v SMALLINT DEFAULT 70000)`,
		`SELECT 40000::smallint`,
		`SELECT CAST('40000' AS SMALLINT)`,
	} {
		if _, err := s.ExecuteSQL(q); sqlstate.Of(err) != "22003" {
			t.Errorf("%s: %v, want 22003", q, err)
		}
	}
	execAll(t, s, `CREATE SEQUENCE smallseq AS SMALLINT`)
	checkQueries(t, s, []sqlCase{{`SELECT seqmax FROM pg_sequence WHERE seqrelid = 'smallseq'::regclass`, "32767"}, {`SELECT format_type(atttypid, atttypmod) FROM pg_attribute WHERE attrelid = 'small'::regclass AND attname = 'v'`, "smallint"}, {`SELECT v FROM small ORDER BY id`, "32767|-32768|NULL"}})
}

func TestTruncateOnly(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE TABLE tr (id INT)`, `INSERT INTO tr VALUES (1)`, `TRUNCATE TABLE ONLY public.tr`)
	checkQueries(t, s, []sqlCase{{`SELECT count(*) FROM tr`, "0"}})
}

// Definitions must also mean something to PostgreSQL, where these have no
// parentheses.
func TestDefaultsWithoutParentheses(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE TABLE def (a TIMESTAMP DEFAULT CURRENT_TIMESTAMP, b DATE DEFAULT current_date, c TEXT DEFAULT CURRENT_USER)`, `INSERT INTO def DEFAULT VALUES`)
	checkQueries(t, s, []sqlCase{
		{`SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE adrelid = 'def'::regclass ORDER BY adnum`, "CURRENT_TIMESTAMP|CURRENT_DATE|CURRENT_USER"},
		{`SELECT count(*) FROM def WHERE a IS NOT NULL AND b IS NOT NULL`, "1"},
		{`SELECT E'a\\b\r\n\u00e9\U0001F600\x41\101'`, "a\\b\r\né😀AA"},
	})
	for _, q := range []string{`SELECT E'\u12'`, `SELECT E'\x'`, `SELECT E'\000'`, `SELECT E'\xff'`, `SELECT E'\ud800'`, `SELECT E'\U00110000'`, `SELECT E'\u004`} {
		if r, err := s.ExecuteSQL(q); err == nil {
			t.Errorf("%s: %q, want an error", q, show(r))
		}
	}
}

// A column made before the range was checked can be given it.
func TestChangeToSmallint(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE TABLE chg (v INT)`, `INSERT INTO chg VALUES (40000)`)
	if _, err := s.ExecuteSQL(`ALTER TABLE chg ALTER COLUMN v TYPE SMALLINT`); sqlstate.Of(err) != "22003" {
		t.Errorf("a value that does not fit: %v", err)
	}
	execAll(t, s, `UPDATE chg SET v = 4`, `ALTER TABLE chg ALTER COLUMN v TYPE SMALLINT`)
	if _, err := s.ExecuteSQL(`INSERT INTO chg VALUES (40000)`); sqlstate.Of(err) != "22003" {
		t.Errorf("after the change: %v", err)
	}
}

// SQLAlchemy asks for the options of an identity column in this way.
func TestJSONBuildObject(t *testing.T) {
	_, s := compatDB(t)
	checkQueries(t, s, []sqlCase{
		{`SELECT json_build_object('always', 'd' = 'a', 'start', 1, 'big', 9223372036854775807, 'n', 1.50, 'none', NULL, 'q"', 'a"b', 'in', '{"x":[1]}'::jsonb)`,
			`{"always":false,"start":1,"big":9223372036854775807,"n":1.50,"none":null,"q\"":"a\"b","in":{"x":[1]}}`},
		{`SELECT jsonb_build_object()`, `{}`},
		{`SELECT json_build_object('a', 1)->>'a'`, `1`},
	})
	for q, code := range map[string]string{`SELECT json_build_object('a')`: "22023", `SELECT json_build_object(NULL, 1)`: "22004"} {
		if _, err := s.ExecuteSQL(q); sqlstate.Of(err) != code {
			t.Errorf("%s: %v, want %s", q, err, code)
		}
	}
}

// pg_restore -j makes indexes, constraints and triggers only once the rows are
// there, if it is told what they depend on.
func TestDependenciesForDumps(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE TABLE parent (id INT PRIMARY KEY, u INT UNIQUE)`, `CREATE TABLE child (p INT REFERENCES parent(id), v TEXT, CHECK (p > 0))`,
		`CREATE INDEX child_v ON child (v)`, `CREATE FULLTEXT INDEX child_words ON child (v)`,
		`CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$`,
		`CREATE TRIGGER child_t BEFORE INSERT ON child FOR EACH ROW EXECUTE FUNCTION f()`)
	on := ` IN (SELECT d.objid FROM pg_depend d WHERE d.classid = '%s'::regclass AND d.refclassid = 'pg_class'::regclass AND d.refobjid = '%s'::regclass)`
	checkQueries(t, s, []sqlCase{
		{`SELECT relname FROM pg_class WHERE relkind = 'i' AND oid` + fmt.Sprintf(on, "pg_class", "child") + ` ORDER BY 1`, "child_v|child_words"},
		{`SELECT conname FROM pg_constraint WHERE oid` + fmt.Sprintf(on, "pg_constraint", "child") + ` ORDER BY 1`, "child_p_check|child_p_fkey"},
		{`SELECT conname FROM pg_constraint WHERE oid` + fmt.Sprintf(on, "pg_constraint", "parent") + ` ORDER BY 1`, "child_p_fkey|parent_pkey|parent_u_key"},
		{`SELECT conname FROM pg_constraint WHERE oid` + fmt.Sprintf(on, "pg_constraint", "parent_pkey") + ` ORDER BY 1`, "child_p_fkey"},
		{`SELECT tgname FROM pg_trigger WHERE oid` + fmt.Sprintf(on, "pg_trigger", "child"), "child_t"},
		{`SELECT p.proname FROM pg_depend d JOIN pg_proc p ON p.oid = d.refobjid WHERE d.classid = 'pg_trigger'::regclass AND d.refclassid = 'pg_proc'::regclass`, "f"},
	})
}

// psql describes the triggers of a table with a query like the second.
func TestWithOrdinality(t *testing.T) {
	_, s := compatDB(t)
	execAll(t, s, `CREATE TABLE tg (id INT)`, `CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END; $$`,
		`CREATE TRIGGER tg_t BEFORE INSERT ON tg FOR EACH ROW EXECUTE FUNCTION f()`)
	checkQueries(t, s, []sqlCase{
		{`SELECT * FROM unnest(ARRAY['x','y']) WITH ORDINALITY AS a(v, n) ORDER BY n DESC`, "y,2|x,1"},
		{`SELECT v, ordinality FROM unnest(ARRAY['x','y']) WITH ORDINALITY v`, "x,1|y,2"},
		{`SELECT t.tgname, CASE WHEN t.tgparentid != 0 THEN (SELECT u.tgrelid::regclass FROM pg_trigger AS u, pg_partition_ancestors(t.tgrelid) WITH ORDINALITY AS a(relid, depth)
			WHERE u.tgname = t.tgname AND u.tgrelid = a.relid AND u.tgparentid = 0 ORDER BY a.depth LIMIT 1) END AS parent FROM pg_trigger t WHERE t.tgrelid = 'tg'::regclass`, "tg_t,NULL"},
	})
}

func TestStandardTrim(t *testing.T) {
	_, s := compatDB(t)
	checkQueries(t, s, []sqlCase{
		{`SELECT trim(trailing ';' from 'a;;'), trim(leading 'x' from 'xax'), trim(both 'x' from 'xax'), trim('x' from 'xax'), trim(both from ' a '), trim(leading from ' a') || '|'`, "a,ax,a,a,a,a|"},
		{`SELECT trim(' a '), trim('xax', 'x'), trim(both ' b ')`, "a,a,b"},
	})
	execAll(t, s, `CREATE TABLE words (leading TEXT, both TEXT)`, `INSERT INTO words VALUES (' l ', ' b ')`)
	checkQueries(t, s, []sqlCase{{`SELECT trim(w.leading), trim(w.both) FROM words w`, "l,b"}})
}
