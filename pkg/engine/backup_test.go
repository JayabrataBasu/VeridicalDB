package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/backup"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
)

// backupRig drives backups the way the command-line tool does: from outside
// the process that has the database open.
type backupRig struct {
	t    *testing.T
	dir  string
	cfg  *backup.Config
	mgr  *backup.Manager
	arch *backup.Archiver
}

func newBackupRig(t *testing.T, dir string) *backupRig {
	t.Helper()
	cfg := &backup.Config{BackupDir: t.TempDir(), ArchiveDir: t.TempDir(), Compress: true}
	mgr, err := backup.NewManager(cfg, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	arch, err := backup.NewArchiver(cfg, dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	return &backupRig{t, dir, cfg, mgr, arch}
}

func (r *backupRig) archive() uint64 {
	r.t.Helper()
	if err := r.arch.ArchiveCurrentWAL(); err != nil {
		r.t.Fatal(err)
	}
	return r.arch.LastArchivedLSN()
}

func (r *backupRig) backup() string {
	r.t.Helper()
	meta, err := r.mgr.CreateBaseBackup("")
	if err != nil {
		r.t.Fatal(err)
	}
	path := filepath.Join(r.cfg.BackupDir, meta.ID+".tar.gz")
	if err := r.mgr.VerifyBackup(path); err != nil {
		r.t.Fatal(err)
	}
	return path
}

func (r *backupRig) restore(path string, at time.Time, lsn uint64) (*exec.Session, error) {
	r.t.Helper()
	to := filepath.Join(r.t.TempDir(), "restored")
	opts := backup.RestoreOptions{BaseBackupPath: path, TargetDir: to, ArchiveDir: r.cfg.ArchiveDir}
	if !at.IsZero() {
		opts.TargetTime = &at
	}
	if lsn != 0 {
		opts.TargetLSN = &lsn
	}
	if _, err := r.mgr.Restore(opts); err != nil {
		return nil, err
	}
	_, s := reopen(r.t, to)
	return s, nil
}

func (r *backupRig) mustRestore(path string, at time.Time, lsn uint64) *exec.Session {
	r.t.Helper()
	s, err := r.restore(path, at, lsn)
	if err != nil {
		r.t.Fatal(err)
	}
	return s
}

func TestPointInTimeRestore(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	r := newBackupRig(t, dir)
	r.archive()
	base := r.backup()

	mustExec(t, s, `INSERT INTO k (id, v) VALUES (3, 'c')`)
	mustExec(t, s, `UPDATE k SET v = 'A' WHERE id = 1`)
	if err := db.Checkpoint(); err != nil { // must not discard unarchived records
		t.Fatal(err)
	}
	lsn := r.archive()
	time.Sleep(5 * time.Millisecond)
	before := time.Now()
	time.Sleep(5 * time.Millisecond)
	mustExec(t, s, `DELETE FROM k`)
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (4, 'd')`)
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	end := r.archive()

	wantRows(t, r.mustRestore(base, time.Time{}, 0), "1=a", "2=b")
	wantRows(t, r.mustRestore(base, time.Time{}, lsn), "1=A", "2=b", "3=c")
	wantRows(t, r.mustRestore(base, before, 0), "1=A", "2=b", "3=c")
	wantRows(t, r.mustRestore(base, time.Time{}, end), "4=d")
	wantRows(t, r.mustRestore(base, time.Now().Add(time.Hour), 0), "4=d")

	// The restored database must be a working one.
	s = r.mustRestore(base, before, 0)
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (5, 'new')`)
	wantRows(t, s, "1=A", "2=b", "3=c", "5=new")

	// Once archived, records can go.
	if size := walSize(t, dir); size > 1000 {
		if err := db.Checkpoint(); err != nil {
			t.Fatal(err)
		}
		if after := walSize(t, dir); after >= size {
			t.Errorf("WAL stays at %d bytes although it has been archived", after)
		}
	}
}

// VACUUM frees room that later inserts use. Replaying those onto the older
// pages of a backup only works if the VACUUM is replayed too.
func TestPointInTimeRestoreAcrossVacuum(t *testing.T) {
	dir, _, s := newRecoveryDB(t)
	mustExec(t, s, `DELETE FROM k`)
	fill := func(from int, v string) (want []string) {
		for i := from; i < from+40; i++ {
			mustExec(t, s, fmt.Sprintf(`INSERT INTO k (id, v) VALUES (%d, '%s')`, i, v))
			want = append(want, fmt.Sprintf("%d=%s", i, v))
		}
		return want
	}
	fill(100, strings.Repeat("x", 60))
	r := newBackupRig(t, dir)
	r.archive()
	base := r.backup()
	mustExec(t, s, `DELETE FROM k`)
	mustExec(t, s, `VACUUM`)
	want := fill(200, strings.Repeat("y", 80))
	wantRows(t, r.mustRestore(base, time.Time{}, r.archive()), want...)
}

func TestRestoreRefusesWhatItCannotDo(t *testing.T) {
	dir, _, s := newRecoveryDB(t)
	r := newBackupRig(t, dir)
	started := time.Now()
	time.Sleep(5 * time.Millisecond)
	start := r.archive()
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (3, 'c')`)
	base := r.backup()
	fails := func(why string, at time.Time, lsn uint64) {
		t.Helper()
		if _, err := r.restore(base, at, lsn); err == nil {
			t.Errorf("restore succeeded %s", why)
		} else {
			t.Log(err)
		}
	}
	fails("to an LSN before the backup", time.Time{}, start)
	fails("to a time before the backup", started, 0)
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (4, 'd')`)
	lsn := r.archive()
	fails("to an LSN that was never archived", time.Time{}, lsn+1000)

	mustExec(t, s, `ALTER TABLE k ADD COLUMN extra TEXT`)
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (5, 'e')`)
	after := r.archive()
	fails("past a schema change", time.Time{}, after)
	wantRows(t, r.mustRestore(base, time.Time{}, lsn), "1=a", "2=b", "3=c", "4=d")

	// A missing segment leaves a gap.
	base = r.backup()
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (6, 'f')`)
	gone := r.archive()
	mustExec(t, s, `INSERT INTO k (id, v) VALUES (7, 'g')`)
	end := r.archive()
	names, err := filepath.Glob(filepath.Join(r.cfg.ArchiveDir, fmt.Sprintf("*%x.log", gone)))
	if err != nil || len(names) != 1 {
		t.Fatalf("segment ending at %d: %v, %v", gone, names, err)
	}
	if err := os.Remove(names[0]); err != nil {
		t.Fatal(err)
	}
	fails("across a missing segment", time.Time{}, end)
}

// Archiving must not disturb the server, which has the log open.
func TestBackupOfRunningDatabaseIsReadOnly(t *testing.T) {
	dir, db, s := newRecoveryDB(t)
	r := newBackupRig(t, dir)
	stop, done := make(chan struct{}), make(chan error, 1)
	go func() {
		for i := 10; ; i++ {
			select {
			case <-stop:
				done <- nil
				return
			default:
			}
			if _, err := s.ExecuteSQL(fmt.Sprintf(`INSERT INTO k (id, v) VALUES (%d, 'x')`, i)); err != nil {
				done <- err
				return
			}
			if i%10 == 0 {
				if err := db.Checkpoint(); err != nil {
					done <- err
					return
				}
			}
		}
	}()
	var paths []string
	for i := 0; i < 5; i++ {
		r.archive()
		to := filepath.Join(r.cfg.BackupDir, fmt.Sprintf("b%d.tar.gz", i))
		if _, err := r.mgr.CreateBaseBackup(to); err != nil {
			t.Error(err)
			continue
		}
		paths = append(paths, to)
	}
	close(stop)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, path := range paths {
		s := r.mustRestore(path, time.Time{}, 0)
		res, err := s.ExecuteSQL(`SELECT id FROM k ORDER BY id`)
		if err != nil {
			t.Fatal(err)
		}
		// Rows were inserted in order, so any prefix is a consistent state.
		for i, row := range res.Rows[2:] {
			if int(row[0].Int32) != 10+i {
				t.Fatalf("row %d is missing from a backup with %d rows", 10+i, len(res.Rows))
			}
		}
	}
}
