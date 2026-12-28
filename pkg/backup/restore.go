package backup

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/wal"
)

// RestoreOptions configures a restore operation.
type RestoreOptions struct {
	// BaseBackupPath is the path to the base backup
	BaseBackupPath string

	// TargetDir is where to restore the database
	TargetDir string

	// TargetTime for point-in-time recovery (optional)
	TargetTime *time.Time

	// TargetLSN for point-in-time recovery (optional)
	TargetLSN *uint64

	// ArchiveDir is where archived WAL segments are stored
	ArchiveDir string

	// RestoreCommand is used to retrieve archived WAL (optional)
	RestoreCommand string
}

// RestoreResult contains information about a completed restore.
type RestoreResult struct {
	// BaseBackupID is the ID of the base backup used
	BaseBackupID string

	// StartTime is when the restore started
	StartTime time.Time

	// EndTime is when the restore completed
	EndTime time.Time

	// RestoredLSN is the final WAL position after restore
	RestoredLSN uint64

	// RestoredTime is the timestamp of the restored state
	RestoredTime time.Time

	// FilesRestored is the number of files restored
	FilesRestored int

	// WALSegmentsApplied is the number of WAL segments replayed
	WALSegmentsApplied int
}

// Restore performs a point-in-time recovery.
func (m *Manager) Restore(opts RestoreOptions) (*RestoreResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	startTime := time.Now()
	result := &RestoreResult{
		StartTime: startTime,
	}

	// Step 1: Load and verify base backup
	meta, err := loadBackupMetadata(opts.BaseBackupPath)
	if err != nil {
		return nil, fmt.Errorf("load backup metadata: %w", err)
	}
	result.BaseBackupID = meta.ID

	// Step 2: Extract base backup to target directory
	filesRestored, err := m.extractBackup(opts.BaseBackupPath, opts.TargetDir, meta)
	if err != nil {
		return nil, fmt.Errorf("extract backup: %w", err)
	}
	result.FilesRestored = filesRestored

	// Step 3: Recovery replays the log when the database is first opened. For
	// PITR, extend it with archived records up to the target.
	result.RestoredTime = meta.EndTime
	if opts.TargetTime != nil || opts.TargetLSN != nil {
		if err := m.extendWAL(opts, meta, result); err != nil {
			return nil, fmt.Errorf("replay wal: %w", err)
		}
	} else {
		result.RestoredLSN = meta.EndLSN
	}

	// Step 4: Write recovery marker
	if err := m.writeRecoveryMarker(opts.TargetDir, result); err != nil {
		return nil, fmt.Errorf("write recovery marker: %w", err)
	}

	result.EndTime = time.Now()

	return result, nil
}

func loadBackupMetadata(backupPath string) (*BackupMetadata, error) {
	metaPath := backupPath
	if strings.HasSuffix(backupPath, ".tar.gz") {
		metaPath = strings.TrimSuffix(backupPath, ".tar.gz")
	}
	metaPath += ".meta.json"

	data, err := os.ReadFile(metaPath)
	if err != nil {
		return nil, err
	}

	var meta BackupMetadata
	if err := json.Unmarshal(data, &meta); err != nil {
		return nil, err
	}

	return &meta, nil
}

func (m *Manager) extractBackup(backupPath, targetDir string, meta *BackupMetadata) (int, error) {
	// Ensure target directory is empty or doesn't exist
	if _, err := os.Stat(targetDir); err == nil {
		// Directory exists, check if empty
		entries, err := os.ReadDir(targetDir)
		if err != nil {
			return 0, err
		}
		if len(entries) > 0 {
			return 0, fmt.Errorf("target directory is not empty: %s", targetDir)
		}
	}

	if err := os.MkdirAll(targetDir, 0755); err != nil {
		return 0, err
	}

	if meta.Compressed {
		return m.extractCompressedBackup(backupPath, targetDir)
	}
	return m.extractDirectoryBackup(backupPath, targetDir)
}

func (m *Manager) extractCompressedBackup(backupPath, targetDir string) (int, error) {
	file, err := os.Open(backupPath)
	if err != nil {
		return 0, err
	}
	defer func() { _ = file.Close() }()

	gzReader, err := gzip.NewReader(file)
	if err != nil {
		return 0, err
	}
	defer func() { _ = gzReader.Close() }()

	tarReader := tar.NewReader(gzReader)
	filesRestored := 0

	for {
		header, err := tarReader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return filesRestored, err
		}

		if !filepath.IsLocal(header.Name) {
			return filesRestored, fmt.Errorf("backup contains an unsafe path: %q", header.Name)
		}
		targetPath := filepath.Join(targetDir, header.Name)

		switch header.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(targetPath, os.FileMode(header.Mode)); err != nil {
				return filesRestored, err
			}
		case tar.TypeReg:
			// Ensure parent directory exists
			parentDir := filepath.Dir(targetPath)
			if err := os.MkdirAll(parentDir, 0755); err != nil {
				return filesRestored, err
			}

			outFile, err := os.Create(targetPath)
			if err != nil {
				return filesRestored, err
			}

			if _, err := io.Copy(outFile, tarReader); err != nil {
				_ = outFile.Close()
				return filesRestored, err
			}
			_ = outFile.Close()

			if err := os.Chmod(targetPath, os.FileMode(header.Mode)); err != nil {
				return filesRestored, err
			}
			filesRestored++
		}
	}

	return filesRestored, nil
}

func (m *Manager) extractDirectoryBackup(backupPath, targetDir string) (int, error) {
	filesRestored := 0

	err := filepath.Walk(backupPath, func(srcPath string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}

		relPath, err := filepath.Rel(backupPath, srcPath)
		if err != nil {
			return err
		}
		dstPath := filepath.Join(targetDir, relPath)

		if info.IsDir() {
			return os.MkdirAll(dstPath, info.Mode())
		}

		// Copy file
		src, err := os.Open(srcPath)
		if err != nil {
			return err
		}
		defer func() { _ = src.Close() }()

		dst, err := os.Create(dstPath)
		if err != nil {
			return err
		}
		defer func() { _ = dst.Close() }()

		if _, err := io.Copy(dst, src); err != nil {
			return err
		}

		filesRestored++
		return os.Chmod(dstPath, info.Mode())
	})

	return filesRestored, err
}

// extendWAL appends archived records to the restored log, up to the target.
func (m *Manager) extendWAL(opts RestoreOptions, meta *BackupMetadata, result *RestoreResult) error {
	walPath := filepath.Join(opts.TargetDir, wal.FileName)
	base, err := wal.OpenReader(walPath, 0)
	if err != nil {
		return err
	}
	defer func() { _ = base.Close() }()
	log, err := wal.CreateSegment(walPath, base.Base())
	if err != nil {
		return err
	}
	defer log.Discard()
	for {
		rec, err := base.Next()
		if err != nil {
			return err
		}
		if rec == nil {
			break
		}
		if err := log.Write(rec); err != nil {
			return err
		}
	}
	_ = base.Close()

	backupEnd := log.Next()
	if opts.TargetLSN != nil && wal.LSN(*opts.TargetLSN) < backupEnd {
		return fmt.Errorf("target LSN %d is before the end of the backup (%d); use an older backup", *opts.TargetLSN, backupEnd)
	}
	if opts.TargetTime != nil && opts.TargetTime.Before(meta.EndTime) {
		return fmt.Errorf("target time %s is before the backup was finished (%s); use an older backup",
			opts.TargetTime.Format(time.RFC3339Nano), meta.EndTime.Format(time.RFC3339Nano))
	}

	archiveDir := opts.ArchiveDir
	if archiveDir == "" {
		archiveDir = m.config.ArchiveDir
	}
	archiver := &Archiver{config: &Config{ArchiveDir: archiveDir}}
	segments, err := archiver.ListArchivedSegments()
	if err != nil {
		return err
	}

	done := false
	for _, seg := range segments {
		if done || opts.TargetLSN != nil && log.Next() >= wal.LSN(*opts.TargetLSN) {
			break
		}
		if wal.LSN(seg.LSN) <= log.Next() {
			continue
		}
		path := seg.Path
		if opts.RestoreCommand != "" {
			if path, err = m.retrieveArchivedSegment(seg.Name, opts.RestoreCommand); err != nil {
				return fmt.Errorf("retrieve %s: %w", seg.Name, err)
			}
		}
		before := log.Next()
		if done, err = appendSegment(log, path, opts, result); err != nil {
			return fmt.Errorf("%s: %w", seg.Name, err)
		}
		if log.Next() > before {
			result.WALSegmentsApplied++
		}
	}
	result.RestoredLSN = uint64(log.Next())
	if !done && opts.TargetLSN != nil && log.Next() < wal.LSN(*opts.TargetLSN) {
		return fmt.Errorf("target LSN %d is not in the archive, which ends at %d", *opts.TargetLSN, log.Next())
	}
	if err := log.Finish(walPath); err != nil {
		return err
	}

	// Write recovery configuration
	return writeRecoveryConfig(opts.TargetDir, &RecoveryConfig{
		TargetTime:      opts.TargetTime,
		TargetLSN:       opts.TargetLSN,
		RestoreFinished: true,
	})
}

// appendSegment copies records from an archived segment to log, starting where
// log ends. It returns true once it has reached the target.
func appendSegment(log *wal.SegmentWriter, path string, opts RestoreOptions, result *RestoreResult) (bool, error) {
	it, err := wal.OpenReader(path, 0)
	if err != nil {
		return false, err
	}
	defer func() { _ = it.Close() }()
	if it.Base() > log.Next() {
		return false, fmt.Errorf("records from LSN %d to %d are missing from the archive", log.Next(), it.Base())
	}
	for {
		rec, err := it.Next()
		if err != nil || rec == nil {
			return false, err
		}
		if rec.LSN < log.Next() {
			continue
		}
		if opts.TargetLSN != nil && rec.LSN >= wal.LSN(*opts.TargetLSN) {
			return true, nil
		}
		if at, ok := rec.CommitTime(); ok {
			if opts.TargetTime != nil && at.After(*opts.TargetTime) {
				return true, nil
			}
			result.RestoredTime = at
		}
		switch rec.Type {
		case wal.RecordSchemaChange:
			return false, fmt.Errorf("tables were created, altered or dropped after the backup, at LSN %d (last commit before that: %s); "+
				"restore to that LSN or earlier, or use a backup taken after the change",
				rec.LSN, result.RestoredTime.Format(time.RFC3339Nano))
		case wal.RecordCheckpointBegin, wal.RecordCheckpointEnd:
			// The backup's pages do not reflect this checkpoint, so recovery
			// must not start from it.
			rec.Type = wal.RecordPadding
		}
		if err := log.Write(rec); err != nil {
			return false, err
		}
	}
}

func (m *Manager) retrieveArchivedSegment(segName, restoreCmd string) (string, error) {
	tmpDir := os.TempDir()
	dstPath := filepath.Join(tmpDir, segName)

	cmd := restoreCmd
	cmd = strings.ReplaceAll(cmd, "%f", segName)
	cmd = strings.ReplaceAll(cmd, "%p", dstPath)

	if err := runCommand(cmd); err != nil {
		return "", err
	}

	return dstPath, nil
}

func runCommand(cmd string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	c := exec.CommandContext(ctx, "sh", "-c", cmd)
	output, err := c.CombinedOutput()
	if ctx.Err() == context.DeadlineExceeded {
		return fmt.Errorf("restore command timed out: %s", cmd)
	}
	if err != nil {
		trimmed := strings.TrimSpace(string(output))
		if trimmed != "" {
			return fmt.Errorf("restore command failed: %w: %s", err, trimmed)
		}
		return fmt.Errorf("restore command failed: %w", err)
	}

	return nil
}

func (m *Manager) writeRecoveryMarker(targetDir string, result *RestoreResult) error {
	markerPath := filepath.Join(targetDir, "recovery.done")

	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return err
	}

	return os.WriteFile(markerPath, data, 0644)
}

// RecoveryConfig stores recovery settings in the data directory.
type RecoveryConfig struct {
	TargetTime      *time.Time `json:"target_time,omitempty"`
	TargetLSN       *uint64    `json:"target_lsn,omitempty"`
	RestoreFinished bool       `json:"restore_finished"`
}

func writeRecoveryConfig(targetDir string, cfg *RecoveryConfig) error {
	path := filepath.Join(targetDir, "recovery.conf")
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0644)
}

// ReadRecoveryConfig reads recovery configuration from a data directory.
func ReadRecoveryConfig(dataDir string) (*RecoveryConfig, error) {
	path := filepath.Join(dataDir, "recovery.conf")
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var cfg RecoveryConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, err
	}

	return &cfg, nil
}

// ClearRecoveryConfig removes the recovery configuration after successful recovery.
func ClearRecoveryConfig(dataDir string) error {
	path := filepath.Join(dataDir, "recovery.conf")
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
