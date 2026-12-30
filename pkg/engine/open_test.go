package engine

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
)

// Without its users the server would let everyone in, and without its indexes
// it would write rows that they do not lead to. So it must not start.
func TestOpenRefusesDamagedFiles(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	execAll(t, s, `CREATE FUNCTION f() RETURNS TRIGGER AS $$ BEGIN RETURN NEW; END $$ LANGUAGE plpgsql`,
		`CREATE TRIGGER t BEFORE INSERT ON k FOR EACH ROW EXECUTE FUNCTION f()`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	var damaged int
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || !strings.HasSuffix(path, ".json") || d.Name() == "meta.json" {
			return err
		}
		good, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		damaged++
		name := d.Name()
		for _, bad := range []string{"", string(good[:len(good)/2])} {
			if err := os.WriteFile(path, []byte(bad), 0o600); err != nil {
				return err
			}
			if db, err := Open(Config{DataDir: dir, Durable: true}); err == nil {
				t.Errorf("%s: opened with %d of %d bytes", name, len(bad), len(good))
				_ = db.Close()
			}
		}
		return os.WriteFile(path, good, 0o600)
	})
	if err != nil {
		t.Fatal(err)
	}
	if damaged < 5 {
		t.Errorf("only %d files tried", damaged)
	}
	// Nothing was locked or changed by the attempts.
	db = openDurable(t, dir)
	defer func() { _ = db.Close() }()
	s = db.NewSession()
	execAll(t, s, `USE d`)
	checkQueries(t, s, []sqlCase{{`SELECT COUNT(*) FROM k`, "2"}})
}

// After a crash the indexes have to be rebuilt. A start that fails before that
// must not make the next one believe that they are up to date.
func TestFailedOpenDoesNotMarkIndexesClean(t *testing.T) {
	dir, db, _ := newRecoveryDB(t)
	crash(t, db)
	users := filepath.Join(dir, "users.json")
	good, err := os.ReadFile(users)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(users, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(Config{DataDir: dir, Durable: true}); err == nil {
		t.Fatal("opened without users")
	}
	if _, err := os.Stat(filepath.Join(dir, btree.CleanMarkerFile)); !os.IsNotExist(err) {
		t.Errorf("the indexes are marked as clean (%v)", err)
	}
	if err := os.WriteFile(users, good, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := openDurable(t, dir).Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, btree.CleanMarkerFile)); err != nil {
		t.Errorf("not marked as clean after a proper close: %v", err)
	}
}

// The shell and the server must show the same tables.
func TestSessionsStartInDefaultDatabase(t *testing.T) {
	db := openDurable(t, t.TempDir())
	defer func() { _ = db.Close() }()
	s := db.NewSession()
	execAll(t, s, `CREATE TABLE here (id INT)`)
	other := db.NewSession()
	if err := other.SetCurrentDatabase("default"); err != nil {
		t.Fatal(err)
	}
	checkQueries(t, other, []sqlCase{{`SELECT COUNT(*) FROM here`, "0"}})
	execAll(t, other, `CREATE TABLE there (id INT)`, `CREATE DATABASE x`, `USE x`)
	checkQueries(t, s, []sqlCase{{`SELECT COUNT(*) FROM there`, "0"}})
	if _, err := other.ExecuteSQL(`SELECT * FROM here`); err == nil {
		t.Error("a table of default is visible in x")
	}
}
