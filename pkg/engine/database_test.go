package engine

import (
	"path/filepath"
	"testing"
)

func TestDatabasesHaveSeparateTables(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	execAll(t, s, `CREATE INDEX kv ON k (v)`,
		`CREATE DATABASE e`, `USE e`)
	if _, err := s.ExecuteSQL(`SELECT * FROM k`); err == nil {
		t.Fatal("database e sees database d's table")
	}
	wantQuery(t, s, `SHOW TABLES`)
	execAll(t, s,
		`CREATE TABLE k (id INT PRIMARY KEY, v TEXT)`,
		`CREATE INDEX kv ON k (v)`,
		`INSERT INTO k (id, v) VALUES (1, 'other')`)
	wantRows(t, s, "1=other")
	wantQuery(t, s, `SELECT id FROM k WHERE v = 'a'`)

	crash(t, db)
	db, s = reopen(t, dir) // selects d
	wantRows(t, s, "1=a", "2=b")
	wantQuery(t, s, `SELECT id FROM k WHERE v = 'b'`, "2")
	mustExec(t, s, `DROP TABLE k`)
	wantRows(t, sessionOn(t, db, "e"), "1=other")
}

func TestDropDatabaseRemovesItsTables(t *testing.T) {
	dir, _, s := newRecoveryDB(t)
	execAll(t, s,
		`CREATE INDEX kv ON k (v)`,
		`CREATE DATABASE e`, `USE e`,
		`CREATE TABLE keep (id INT)`,
		`DROP DATABASE d`)
	files, _ := filepath.Glob(filepath.Join(dir, "tables", "*.tbl"))
	idx, _ := filepath.Glob(filepath.Join(dir, "idx_*"))
	if len(files) != 1 || len(idx) != 0 {
		t.Fatalf("files left: %v %v; want only keep's", files, idx)
	}
	execAll(t, s, `CREATE DATABASE d`, `USE d`)
	wantQuery(t, s, `SHOW TABLES`)
}

// Tables from before databases were isolated belong to none. They must stay
// reachable from all, and survive DROP DATABASE.
func TestTablesWithoutADatabaseStayVisible(t *testing.T) {
	_, db, s := newRecoveryDB(t)
	fresh := db.NewSession()
	defer fresh.Close()
	if err := db.MVCCTableManager().CreateTable("legacy", mustTable(t, db, "k").Columns, nil); err != nil {
		t.Fatal(err)
	}
	mustExec(t, s, `INSERT INTO legacy (id, v) VALUES (1, 'x')`)
	wantQuery(t, fresh, `SELECT v FROM legacy`, "x")
	if _, err := s.ExecuteSQL(`CREATE TABLE legacy (id INT)`); err == nil {
		t.Fatal("a new table hid an existing one")
	}
	execAll(t, s, `CREATE DATABASE e`, `USE e`, `DROP DATABASE d`)
	wantQuery(t, s, `SELECT v FROM legacy`, "x")
}

func TestTriggersAndFunctionsBelongToTheirDatabase(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	setup := func(tag string) {
		execAll(t, s,
			`CREATE TABLE lg (msg TEXT)`,
			`CREATE FUNCTION f() RETURNS INT AS $$ BEGIN INSERT INTO lg VALUES ('`+tag+`'); RETURN 1; END; $$ LANGUAGE plpgsql`,
			`CREATE TRIGGER tr AFTER INSERT ON k FOR EACH ROW EXECUTE FUNCTION f()`,
			`INSERT INTO k (id, v) VALUES (9, 'z')`)
		wantQuery(t, s, `SELECT msg FROM lg`, tag)
	}
	setup("d")
	execAll(t, s, `CREATE DATABASE e`, `USE e`, `CREATE TABLE k (id INT PRIMARY KEY, v TEXT)`)
	setup("e")
	mustExec(t, s, `USE d`)
	wantQuery(t, s, `SELECT msg FROM lg`, "d")
}

// The instance keeps its own files in these directories, and DROP DATABASE
// deletes the database's directory.
func TestDatabaseCannotTakeAnInstanceDirectory(t *testing.T) {
	_, _, s := newRecoveryDB(t)
	for _, name := range []string{"tables", "wal", "fts"} {
		if _, err := s.ExecuteSQL("CREATE DATABASE " + name); err == nil {
			t.Errorf("CREATE DATABASE %s succeeded", name)
		}
	}
	wantRows(t, s, "1=a", "2=b")
}
