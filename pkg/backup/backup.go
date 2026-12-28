// Package backup provides backup and point-in-time recovery (PITR) capabilities
// for VeridicalDB. It supports:
// - Full base backups with consistent LSN markers
// - WAL archiving for continuous recovery points
// - Point-in-time recovery to any archived WAL position
package backup

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
	"github.com/JayabrataBasu/VeridicalDB/pkg/wal"
)

// BackupMetadata contains information about a base backup.
type BackupMetadata struct {
	// ID is a unique identifier for the backup
	ID string `json:"id"`

	// StartTime is when the backup started
	StartTime time.Time `json:"start_time"`

	// EndTime is when the backup completed
	EndTime time.Time `json:"end_time"`

	// StartLSN is the WAL position at backup start
	StartLSN uint64 `json:"start_lsn"`

	// EndLSN is the WAL position at backup end
	EndLSN uint64 `json:"end_lsn"`

	// DataDir is the original data directory that was backed up
	DataDir string `json:"data_dir"`

	// Size is the total size of the backup in bytes
	Size int64 `json:"size"`

	// Checksum is a SHA256 hash of the backup contents
	Checksum string `json:"checksum"`

	// Compressed indicates if the backup is compressed
	Compressed bool `json:"compressed"`

	// Files contains checksums for individual files
	Files map[string]string `json:"files"`

	// Version is the backup format version
	Version int `json:"version"`
}

// Config holds backup configuration options.
type Config struct {
	// BackupDir is the directory where backups are stored
	BackupDir string `json:"backup_dir" yaml:"backup_dir"`

	// ArchiveDir is the directory for archived WAL segments
	ArchiveDir string `json:"archive_dir" yaml:"archive_dir"`

	// Compress enables gzip compression for backups
	Compress bool `json:"compress" yaml:"compress"`

	// RetentionDays is how long to keep backups (0 = keep forever)
	RetentionDays int `json:"retention_days" yaml:"retention_days"`

	// ArchiveCommand is an optional command to run for WAL archiving
	// Use %f for filename and %p for full path
	ArchiveCommand string `json:"archive_command" yaml:"archive_command"`

	// RestoreCommand is an optional command to restore WAL from archive
	// Use %f for filename and %p for destination path
	RestoreCommand string `json:"restore_command" yaml:"restore_command"`
}

// DefaultConfig returns default backup configuration.
func DefaultConfig() *Config {
	return &Config{
		BackupDir:     "./backups",
		ArchiveDir:    "./wal_archive",
		Compress:      true,
		RetentionDays: 30,
	}
}

// errChanged means the data directory changed during a copy in a way that makes
// the copy useless.
var errChanged = errors.New("tables were created, altered or dropped, or the log was truncated twice, during the backup")

// Manager handles backup and restore operations.
type Manager struct {
	mu sync.RWMutex

	config  *Config
	dataDir string
	walMgr  *wal.WAL

	// checkpointFn triggers a checkpoint before backup
	checkpointFn func() error
}

// NewManager creates a new backup manager. Pass the open log as walMgr if this
// process has the database open. Pass nil otherwise: backups then only read the
// data directory, which another process may be using.
func NewManager(config *Config, dataDir string, walMgr *wal.WAL) (*Manager, error) {
	if config == nil {
		config = DefaultConfig()
	}

	// By default the directories below are inside the data directory. Don't
	// create that by accident.
	if _, err := os.Stat(dataDir); err != nil {
		return nil, fmt.Errorf("data directory: %w", err)
	}

	// Ensure directories exist
	if err := os.MkdirAll(config.BackupDir, 0755); err != nil {
		return nil, fmt.Errorf("create backup dir: %w", err)
	}
	if err := os.MkdirAll(config.ArchiveDir, 0755); err != nil {
		return nil, fmt.Errorf("create archive dir: %w", err)
	}

	return &Manager{
		config:  config,
		dataDir: dataDir,
		walMgr:  walMgr,
	}, nil
}

// SetCheckpointFunc sets the function to call for checkpoint before backup.
func (m *Manager) SetCheckpointFunc(fn func() error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.checkpointFn = fn
}

// CreateBaseBackup creates a full backup of the data directory.
// Returns the backup metadata and output path.
func (m *Manager) CreateBaseBackup(outputPath string) (*BackupMetadata, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, err := os.Stat(outputPath); outputPath != "" && err == nil {
		return nil, fmt.Errorf("%s already exists", outputPath)
	}

	startTime := time.Now()
	backupID := fmt.Sprintf("backup_%s", startTime.Format("20060102_150405"))

	if outputPath == "" {
		outputPath = filepath.Join(m.config.BackupDir, backupID)
		if m.config.Compress {
			outputPath += ".tar.gz"
		}
	}

	// Trigger checkpoint to get consistent state
	if m.checkpointFn != nil {
		if err := m.checkpointFn(); err != nil {
			return nil, fmt.Errorf("checkpoint: %w", err)
		}
	}

	if m.walMgr != nil {
		if err := m.walMgr.Flush(); err != nil {
			return nil, fmt.Errorf("flush wal: %w", err)
		}
	}

	var result *copyResult
	for attempt := 1; ; attempt++ {
		var err error
		if m.config.Compress {
			result, err = m.createCompressedBackup(outputPath)
		} else {
			result, err = m.createDirectoryBackup(outputPath)
		}
		if err == nil {
			break
		}
		_ = os.RemoveAll(outputPath)
		if !errors.Is(err, errChanged) || attempt == 5 {
			return nil, fmt.Errorf("create backup: %w", err)
		}
	}

	metadata := &BackupMetadata{
		ID:         backupID,
		StartTime:  startTime,
		EndTime:    time.Now(),
		StartLSN:   uint64(result.startLSN),
		EndLSN:     uint64(result.endLSN),
		DataDir:    m.dataDir,
		Size:       result.size,
		Checksum:   result.checksum,
		Compressed: m.config.Compress,
		Files:      result.files,
		Version:    1,
	}

	// Write metadata file
	metadataPath := outputPath
	if m.config.Compress {
		metadataPath = strings.TrimSuffix(outputPath, ".tar.gz")
	}
	metadataPath += ".meta.json"

	metaData, err := json.MarshalIndent(metadata, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal metadata: %w", err)
	}
	if err := os.WriteFile(metadataPath, metaData, 0644); err != nil {
		return nil, fmt.Errorf("write metadata: %w", err)
	}

	return metadata, nil
}

type copyResult struct {
	startLSN, endLSN wal.LSN
	size             int64
	checksum         string
	files            map[string]string // checksum by relative path
}

// createCompressedBackup creates a tar.gz archive of the data directory.
func (m *Manager) createCompressedBackup(outputPath string) (*copyResult, error) {
	file, err := os.Create(outputPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()

	hash := sha256.New()
	gzWriter := gzip.NewWriter(io.MultiWriter(file, hash))
	tarWriter := tar.NewWriter(gzWriter)

	result, err := m.copyDataDir(func(relPath string, info os.FileInfo, size int64, content io.Reader) error {
		header, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		header.Name = filepath.ToSlash(relPath)
		header.Size = size
		if err := tarWriter.WriteHeader(header); err != nil {
			return err
		}
		if content == nil {
			return nil
		}
		_, err = io.Copy(tarWriter, content)
		return err
	})
	if err != nil {
		return nil, err
	}

	// Close writers to flush data
	if err := errors.Join(tarWriter.Close(), gzWriter.Close(), file.Sync()); err != nil {
		return nil, err
	}
	result.checksum = hex.EncodeToString(hash.Sum(nil))
	return result, nil
}

// createDirectoryBackup creates a copy of the data directory.
func (m *Manager) createDirectoryBackup(outputPath string) (*copyResult, error) {
	hash := sha256.New()
	result, err := m.copyDataDir(func(relPath string, info os.FileInfo, _ int64, content io.Reader) error {
		dstPath := filepath.Join(outputPath, relPath)
		if content == nil {
			return os.MkdirAll(dstPath, info.Mode().Perm())
		}
		dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, info.Mode().Perm())
		if err != nil {
			return err
		}
		if _, err = io.Copy(io.MultiWriter(dst, hash), content); err == nil {
			err = dst.Sync()
		}
		return errors.Join(err, dst.Close())
	})
	if err != nil {
		return nil, err
	}
	result.checksum = hex.EncodeToString(hash.Sum(nil))
	return result, nil
}

// copyDataDir passes every file and directory of the data directory to add. For
// a directory the content is nil.
//
// The database may be in use meanwhile. Pages are then copied at different
// times, but the log is copied last, and a page is written only after the log
// records for it, so recovery can bring every page to the end of the log. It
// must replay from the checkpoint before the copy began, so later checkpoints
// are blanked out.
func (m *Manager) copyDataDir(add func(relPath string, info os.FileInfo, size int64, content io.Reader) error) (*copyResult, error) {
	result := &copyResult{files: make(map[string]string)}
	walPath := filepath.Join(m.dataDir, wal.FileName)

	// Hold on to the log as it is now: a checkpoint may replace the file.
	log, err := wal.OpenReader(walPath, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = log.Close() }()
	for {
		rec, err := log.Next()
		if err != nil {
			return nil, err
		}
		if rec == nil {
			break
		}
	}
	result.startLSN = log.LSN()

	addFile := func(relPath string, info os.FileInfo, size int64, content io.Reader) error {
		hash := sha256.New()
		counted := &countingReader{r: io.TeeReader(content, hash)}
		if err := add(relPath, info, size, counted); err != nil {
			return err
		}
		if counted.n != size {
			return errChanged
		}
		result.size += size
		result.files[relPath] = hex.EncodeToString(hash.Sum(nil))
		return nil
	}

	err = filepath.Walk(m.dataDir, func(path string, info os.FileInfo, err error) error {
		if errors.Is(err, os.ErrNotExist) && path != m.dataDir {
			return errChanged
		}
		if err != nil {
			return err
		}
		relPath, err := filepath.Rel(m.dataDir, path)
		if err != nil {
			return err
		}
		if info.IsDir() {
			if samePath(path, m.config.BackupDir) || samePath(path, m.config.ArchiveDir) {
				return filepath.SkipDir
			}
			return add(relPath, info, 0, nil)
		}
		if !info.Mode().IsRegular() || skipFile(relPath) {
			return nil
		}
		f, err := os.Open(path)
		if errors.Is(err, os.ErrNotExist) {
			return errChanged
		}
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		size, err := settledSize(f)
		if err != nil {
			return err
		}
		return addFile(relPath, info, size, &settledReader{f: f, size: size})
	})
	if err != nil {
		return nil, err
	}

	// Copy the log to a temporary file first, because its size must be known.
	tmpDir, err := os.MkdirTemp("", "veridicaldb-backup-")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	tmpLog := filepath.Join(tmpDir, wal.FileName)
	if result.endLSN, err = copyLog(tmpLog, walPath, log, result.startLSN); err != nil {
		return nil, err
	}
	f, err := os.Open(tmpLog)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	return result, addFile(wal.FileName, info, info.Size(), f)
}

// copyLog writes the whole log to dst: first what was the log when old was
// opened, then what the file at walPath has beyond that. Checkpoints after
// start are blanked out.
func copyLog(dst, walPath string, old *wal.Iterator, start wal.LSN) (wal.LSN, error) {
	seg, err := wal.CreateSegment(dst, old.Base())
	if err != nil {
		return 0, err
	}
	defer seg.Discard()
	if err := old.Rewind(); err != nil {
		return 0, err
	}
	copyFrom := func(it *wal.Iterator) error {
		for {
			rec, err := it.Next()
			if err != nil || rec == nil {
				return err
			}
			if rec.LSN >= start {
				switch rec.Type {
				case wal.RecordSchemaChange:
					return errChanged
				case wal.RecordCheckpointBegin, wal.RecordCheckpointEnd:
					rec.Type = wal.RecordPadding
				}
			}
			if err := seg.Write(rec); err != nil {
				return err
			}
		}
	}
	if err := copyFrom(old); err != nil {
		return 0, err
	}
	current, err := wal.OpenReader(walPath, seg.Next())
	if errors.Is(err, wal.ErrInvalidLSN) {
		return 0, errChanged
	}
	if err != nil {
		return 0, err
	}
	defer func() { _ = current.Close() }()
	if err := copyFrom(current); err != nil {
		return 0, err
	}
	return seg.Next(), seg.Finish(dst)
}

// skipFile reports whether a file has no place in a backup: it is copied
// separately, only describes the running instance, or is half written. Without
// its marker, indexes are rebuilt when the restored database is opened.
func skipFile(relPath string) bool {
	switch relPath {
	case wal.FileName, storage.LockFileName, btree.CleanMarkerFile, wal.ArchiveStateFile,
		"recovery.done", "recovery.conf":
		return true
	}
	name := filepath.Base(relPath)
	return strings.HasSuffix(name, ".tmp") || strings.HasPrefix(name, ".") && strings.Contains(name, ".tmp-")
}

func samePath(a, b string) bool {
	a, errA := filepath.Abs(a)
	b, errB := filepath.Abs(b)
	return errA == nil && errB == nil && a == b
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// settledSize returns the size of a file, waiting out a write that is
// extending it.
func settledSize(f *os.File) (int64, error) {
	for {
		before, err := f.Stat()
		if err != nil {
			return 0, err
		}
		time.Sleep(100 * time.Microsecond)
		after, err := f.Stat()
		if err != nil {
			return 0, err
		}
		if before.Size() == after.Size() {
			return after.Size(), nil
		}
	}
}

// settledReader reads the first size bytes of a file that may be changing. It
// reads everything twice, until both agree, so as not to return a page that is
// half old and half new.
type settledReader struct {
	f            *os.File
	offset, size int64
	check        []byte
}

func (r *settledReader) Read(p []byte) (int, error) {
	if r.offset >= r.size {
		return 0, io.EOF
	}
	p = p[:min(int64(len(p)), r.size-r.offset)]
	if len(r.check) < len(p) {
		r.check = make([]byte, len(p))
	}
	check := r.check[:len(p)]
	for {
		if _, err := r.f.ReadAt(p, r.offset); err != nil && err != io.EOF {
			return 0, err
		} else if err == io.EOF && r.offset+int64(len(p)) < r.size {
			return 0, errChanged
		}
		n, err := r.f.ReadAt(check, r.offset)
		if err != nil && err != io.EOF {
			return 0, err
		}
		if n < len(p) {
			return 0, errChanged // the file shrank
		}
		if bytes.Equal(p, check) {
			r.offset += int64(n)
			return n, nil
		}
	}
}

// ListBackups returns all available backups sorted by time (newest first).
func (m *Manager) ListBackups() ([]*BackupMetadata, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	entries, err := os.ReadDir(m.config.BackupDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var backups []*BackupMetadata
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".meta.json") {
			continue
		}

		metaPath := filepath.Join(m.config.BackupDir, entry.Name())
		data, err := os.ReadFile(metaPath)
		if err != nil {
			continue
		}

		var meta BackupMetadata
		if err := json.Unmarshal(data, &meta); err != nil {
			continue
		}
		backups = append(backups, &meta)
	}

	// Sort by start time, newest first
	sort.Slice(backups, func(i, j int) bool {
		return backups[i].StartTime.After(backups[j].StartTime)
	})

	return backups, nil
}

// VerifyBackup checks the integrity of a backup.
func (m *Manager) VerifyBackup(backupPath string) error {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// Find metadata file
	metaPath := backupPath
	if strings.HasSuffix(backupPath, ".tar.gz") {
		metaPath = strings.TrimSuffix(backupPath, ".tar.gz")
	}
	metaPath += ".meta.json"

	data, err := os.ReadFile(metaPath)
	if err != nil {
		return fmt.Errorf("read metadata: %w", err)
	}

	var meta BackupMetadata
	if err := json.Unmarshal(data, &meta); err != nil {
		return fmt.Errorf("parse metadata: %w", err)
	}

	// Check backup file exists
	if _, err := os.Stat(backupPath); err != nil {
		return fmt.Errorf("backup not found: %w", err)
	}

	// Verify checksum
	if meta.Compressed {
		return m.verifyCompressedBackup(backupPath, meta.Checksum)
	}
	return m.verifyDirectoryBackup(backupPath, &meta)
}

func (m *Manager) verifyCompressedBackup(path string, expectedChecksum string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = file.Close() }()

	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		_ = file.Close()
		return err
	}

	actualChecksum := hex.EncodeToString(hash.Sum(nil))
	if actualChecksum != expectedChecksum {
		_ = file.Close()
		return fmt.Errorf("checksum mismatch: expected %s, got %s", expectedChecksum, actualChecksum)
	}

	_ = file.Close()
	return nil
}

func (m *Manager) verifyDirectoryBackup(path string, meta *BackupMetadata) error {
	for relPath, expectedHash := range meta.Files {
		filePath := filepath.Join(path, relPath)
		file, err := os.Open(filePath)
		if err != nil {
			return fmt.Errorf("open %s: %w", relPath, err)
		}

		hash := sha256.New()
		if _, err := io.Copy(hash, file); err != nil {
			_ = file.Close()
			return fmt.Errorf("read %s: %w", relPath, err)
		}
		_ = file.Close()

		actualHash := hex.EncodeToString(hash.Sum(nil))
		if actualHash != expectedHash {
			return fmt.Errorf("file %s: checksum mismatch", relPath)
		}
	}

	return nil
}

// DeleteBackup removes a backup and its metadata.
func (m *Manager) DeleteBackup(backupID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	// Find backup files
	entries, err := os.ReadDir(m.config.BackupDir)
	if err != nil {
		return err
	}

	for _, entry := range entries {
		if strings.Contains(entry.Name(), backupID) {
			path := filepath.Join(m.config.BackupDir, entry.Name())
			if err := os.RemoveAll(path); err != nil {
				return fmt.Errorf("remove %s: %w", entry.Name(), err)
			}
		}
	}

	return nil
}

// PruneOldBackups removes backups older than the retention period.
func (m *Manager) PruneOldBackups() (int, error) {
	if m.config.RetentionDays <= 0 {
		return 0, nil
	}

	cutoff := time.Now().AddDate(0, 0, -m.config.RetentionDays)
	backups, err := m.ListBackups()
	if err != nil {
		return 0, err
	}

	pruned := 0
	for _, backup := range backups {
		if backup.StartTime.Before(cutoff) {
			if err := m.DeleteBackup(backup.ID); err != nil {
				return pruned, err
			}
			pruned++
		}
	}

	return pruned, nil
}
