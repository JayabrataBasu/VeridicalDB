package cli

import (
	"io"
	"os"
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/config"
	"github.com/JayabrataBasu/VeridicalDB/pkg/log"
)

// run feeds commands to a REPL and returns what the last one printed.
func run(t *testing.T, r *REPL, commands ...string) string {
	t.Helper()
	var out string
	for _, c := range commands {
		rd, wr, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		stdout := os.Stdout
		os.Stdout = wr
		r.processCommand(c)
		os.Stdout = stdout
		_ = wr.Close()
		data, err := io.ReadAll(rd)
		if err != nil {
			t.Fatal(err)
		}
		out = string(data)
		if strings.HasPrefix(out, "Error") {
			t.Fatalf("%s: %s", c, out)
		}
	}
	return out
}

func TestMetaCommandsShowTheCurrentDatabase(t *testing.T) {
	t.Setenv("VERIDICALDB_DEFAULT_ADMIN_PASSWORD", "pw")
	cfg := config.DefaultConfig()
	cfg.Storage.DataDir = t.TempDir()
	r := NewREPL(cfg, log.New(io.Discard, log.LevelError, log.FormatText))
	if err := r.Initialize(); err != nil {
		t.Fatal(err)
	}
	defer r.closeResources()

	run(t, r, `CREATE DATABASE a`, `CREATE DATABASE b`, `USE a`,
		`CREATE TABLE people (id INT, name TEXT)`,
		`CREATE UNIQUE INDEX people_id ON people (id, name)`,
		`USE b`, `CREATE TABLE orders (total INT)`)

	if out := run(t, r, `\di`); !strings.Contains(out, "No indexes") {
		t.Errorf(`\di in b: %s`, out)
	}
	if out := run(t, r, `\dt`); !strings.Contains(out, "orders") || strings.Contains(out, "people") {
		t.Errorf(`\dt in b: %s`, out)
	}
	if out := run(t, r, `USE a`, `\dt`); !strings.Contains(out, "people") || strings.Contains(out, "orders") {
		t.Errorf(`\dt in a: %s`, out)
	}
	out := run(t, r, `\di`)
	for _, want := range []string{"people_id", "people", "id, name", "UNIQUE"} {
		if !strings.Contains(out, want) {
			t.Errorf(`\di does not mention %q: %s`, want, out)
		}
	}
	if strings.Contains(out, "a.people") {
		t.Errorf(`\di shows internal names: %s`, out)
	}
	if out := run(t, r, `\d people`); !strings.Contains(out, "name") {
		t.Errorf(`\d people: %s`, out)
	}
	if out := run(t, r, `\status`); !strings.Contains(out, "Tables:     1") {
		t.Errorf(`\status: %s`, out)
	}
}
