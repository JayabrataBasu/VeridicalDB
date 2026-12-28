package engine

import (
	"testing"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/config"
)

func TestStorageSettingsAreUsed(t *testing.T) {
	cfg := ConfigFrom(config.StorageConfig{DataDir: t.TempDir(), PageSize: 8192, BufferPoolMB: 16, WalBufferKB: 32, CheckpointSec: 1})
	if cfg.WALBufferSize != 32<<10 || cfg.CheckpointInterval != time.Second {
		t.Errorf("got %+v", cfg)
	}
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if n := db.tm.Storage().BufferPoolStats().MaxPages; n != 16<<20/8192 {
		t.Errorf("the buffer pool holds %d pages, want 16 MB", n)
	}
	start := db.checkpointer.LastCheckpointLSN()
	s := db.NewSession()
	mustExec(t, s, `CREATE DATABASE x`)
	mustExec(t, s, `USE x`)
	mustExec(t, s, `CREATE TABLE a (id INT)`)
	mustExec(t, s, `INSERT INTO a VALUES (1)`)
	for deadline := time.Now().Add(5 * time.Second); db.checkpointer.LastCheckpointLSN() == start; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no checkpoint after 5 seconds, with an interval of 1")
		}
	}
}
