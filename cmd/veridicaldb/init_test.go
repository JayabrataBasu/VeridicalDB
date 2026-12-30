package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
)

// init is when a newcomer looks at the output, so the password is shown then.
func TestInitShowsAdminPassword(t *testing.T) {
	t.Setenv("VERIDICALDB_DEFAULT_ADMIN_PASSWORD", "")
	dir := t.TempDir()
	data, cfg := filepath.Join(dir, "data"), filepath.Join(dir, "veridicaldb.yaml")
	var out strings.Builder
	if err := initialize(data, cfg, &out); err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)password: (\S+)$`).FindStringSubmatch(out.String())
	if m == nil {
		t.Fatalf("no password in the output:\n%s", out.String())
	}
	users, err := auth.NewUserCatalog(data)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := users.Authenticate("admin", m[1]); err != nil {
		t.Errorf("the password shown does not work: %v", err)
	}

	// A second time nothing changes, and no password is shown.
	out.Reset()
	if err := initialize(data, cfg, &out); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "password: ") || !strings.Contains(out.String(), "already") {
		t.Errorf("second run:\n%s", out.String())
	}
	if users, err = auth.NewUserCatalog(data); err != nil {
		t.Fatal(err)
	}
	if _, err := users.Authenticate("admin", m[1]); err != nil {
		t.Errorf("the password no longer works: %v", err)
	}
}

// With --init a container or service creates its database at the first start.
func TestPrepareDataDir(t *testing.T) {
	t.Setenv("VERIDICALDB_DEFAULT_ADMIN_PASSWORD", "")
	dir := filepath.Join(t.TempDir(), "data")
	var out strings.Builder
	if err := prepareDataDir(dir, false, &out); err == nil {
		t.Error("no error for a directory that does not exist")
	}
	if err := prepareDataDir(dir, true, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "password: ") {
		t.Errorf("no password shown:\n%s", out.String())
	}
	out.Reset()
	for _, create := range []bool{true, false} {
		if err := prepareDataDir(dir, create, &out); err != nil || out.Len() > 0 {
			t.Errorf("existing database: %v, %q", err, out.String())
		}
	}
	// Something else is there, perhaps because the wrong volume was mounted.
	other := t.TempDir()
	if err := os.WriteFile(filepath.Join(other, "thesis.txt"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := prepareDataDir(other, true, &out); err == nil {
		t.Error("created a database among other files")
	}
	// A new ext4 volume has this directory.
	volume := t.TempDir()
	if err := os.Mkdir(filepath.Join(volume, "lost+found"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := prepareDataDir(volume, true, &out); err != nil {
		t.Error(err)
	}
}
