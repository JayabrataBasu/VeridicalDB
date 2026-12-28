package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/engine"
)

// `vacuum run` used an empty transaction manager, which reports every
// transaction as aborted, so it removed live rows whose DELETE was rolled back.
func TestRunVacuumKeepsRowsWithRolledBackDelete(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "veridicaldb.yaml")
	dataDir := filepath.Join(dir, "data")
	cfg := fmt.Sprintf("storage:\n  data_dir: %s\n  page_size: 8192\n", dataDir)
	if err := os.WriteFile(cfgPath, []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}

	count := func(sql ...string) int {
		t.Helper()
		db, err := engine.Open(engine.Config{DataDir: dataDir, PageSize: 8192, Durable: true})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		s := db.NewSession()
		defer s.Close()
		for _, q := range sql {
			if _, err := s.ExecuteSQL(q); err != nil {
				t.Fatalf("%s: %v", q, err)
			}
		}
		res, err := s.ExecuteSQL("SELECT id FROM k")
		if err != nil {
			t.Fatal(err)
		}
		return len(res.Rows)
	}

	if n := count("CREATE DATABASE d", "USE d", "CREATE TABLE k (id INT)",
		"INSERT INTO k (id) VALUES (1)", "INSERT INTO k (id) VALUES (2)",
		"BEGIN", "DELETE FROM k WHERE id = 1", "ROLLBACK",
		"DELETE FROM k WHERE id = 2"); n != 1 {
		t.Fatalf("before vacuum: %d rows, want 1", n)
	}

	old := cfgFile
	cfgFile = cfgPath
	defer func() { cfgFile = old }()
	runVacuum("k", false)

	if n := count("USE d"); n != 1 {
		t.Fatalf("after vacuum: %d rows, want 1", n)
	}
}
