package backup

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/wal"
)

// Archiver manages WAL segment archiving for point-in-time recovery.
type Archiver struct {
	mu sync.RWMutex

	config *Config
	walDir string
	walMgr *wal.WAL // nil if another process may have the log open

	// running indicates if the archiver is active
	running bool
	stopCh  chan struct{}

	// archiveInterval is how often to check for WAL segments to archive
	archiveInterval time.Duration

	// lastArchivedLSN tracks the last archived position
	lastArchivedLSN uint64

	// gap is set when records were removed from the log before being archived.
	gap bool
}

// NewArchiver creates a new WAL archiver for the log in the data directory
// walDir. Pass the open log as walMgr if this process has it open, or nil. The
// log itself is only read.
func NewArchiver(config *Config, walDir string, walMgr *wal.WAL) (*Archiver, error) {
	if config == nil {
		config = DefaultConfig()
	}

	if err := os.MkdirAll(config.ArchiveDir, 0755); err != nil {
		return nil, fmt.Errorf("create archive dir: %w", err)
	}

	return &Archiver{
		config:          config,
		walDir:          walDir,
		walMgr:          walMgr,
		archiveInterval: 1 * time.Minute,
		stopCh:          make(chan struct{}),
	}, nil
}

// SetArchiveInterval sets how often to check for WAL segments.
func (a *Archiver) SetArchiveInterval(interval time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.archiveInterval = interval
}

// Start begins the background archiving process.
func (a *Archiver) Start() {
	a.mu.Lock()
	if a.running {
		a.mu.Unlock()
		return
	}
	a.running = true
	a.stopCh = make(chan struct{})
	interval := a.archiveInterval
	a.mu.Unlock()

	go a.archiveLoop(interval)
}

// Stop stops the background archiving process.
func (a *Archiver) Stop() {
	a.mu.Lock()
	if !a.running {
		a.mu.Unlock()
		return
	}
	a.running = false
	close(a.stopCh)
	a.mu.Unlock()
}

func (a *Archiver) archiveLoop(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			_ = a.ArchiveCurrentWAL()
		case <-a.stopCh:
			return
		}
	}
}

// ArchiveCurrentWAL copies the records logged since the last call, by this
// process or another, into a new segment. The first call also makes the server
// keep records until they are archived; see wal.ArchiveStateFile.
func (a *Archiver) ArchiveCurrentWAL() error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.walMgr != nil {
		if err := a.walMgr.Flush(); err != nil {
			return fmt.Errorf("flush wal: %w", err)
		}
	}

	it, err := a.openUnarchived()
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()

	start := it.LSN()
	a.lastArchivedLSN = uint64(start)
	partial := filepath.Join(a.config.ArchiveDir, fmt.Sprintf("wal_from_%016x", start))
	seg, err := wal.CreateSegment(partial, start)
	if err != nil {
		return fmt.Errorf("create segment: %w", err)
	}
	defer seg.Discard()
	for {
		rec, err := it.Next()
		if err != nil {
			return fmt.Errorf("read wal: %w", err)
		}
		if rec == nil {
			break
		}
		if err := seg.Write(rec); err != nil {
			return fmt.Errorf("write segment: %w", err)
		}
	}
	end := seg.Next()
	if end == start {
		return nil // Nothing new to archive
	}

	now := time.Now()
	archiveName := fmt.Sprintf("wal_%s_%016x.log", now.Format("20060102_150405"), end)
	archivePath := filepath.Join(a.config.ArchiveDir, archiveName)
	if err := seg.Finish(archivePath); err != nil {
		return fmt.Errorf("write segment: %w", err)
	}

	// Execute archive command if configured
	if a.config.ArchiveCommand != "" {
		if err := a.executeArchiveCommand(archivePath, archiveName); err != nil {
			return fmt.Errorf("archive command: %w", err)
		}
	}

	// Write metadata for this archive segment
	meta := fmt.Sprintf("lsn=%d\ntimestamp=%s\nprev_lsn=%d\n", end, now.Format(time.RFC3339), start)
	if err := os.WriteFile(archivePath+".meta", []byte(meta), 0644); err != nil {
		return fmt.Errorf("write meta: %w", err)
	}

	// Only now may the server discard these records.
	if err := wal.SetArchivedLSN(a.walDir, end); err != nil {
		return fmt.Errorf("record archived position: %w", err)
	}
	a.lastArchivedLSN = uint64(end)
	return nil
}

// openUnarchived opens the log at the first record not yet archived.
func (a *Archiver) openUnarchived() (*wal.Iterator, error) {
	path := filepath.Join(a.walDir, wal.FileName)
	archived, archiving, err := wal.ArchivedLSN(a.walDir)
	if err != nil {
		return nil, err
	}
	var claimed wal.LSN // by this call; losing it leaves no gap between segments
	for {
		if archiving {
			it, err := wal.OpenReader(path, archived)
			if !errors.Is(err, wal.ErrInvalidLSN) {
				return it, err
			}
		}
		it, err := wal.OpenReader(path, 0)
		if err != nil {
			return nil, err
		}
		base := it.Base()
		_ = it.Close()
		if archiving && archived >= base {
			return nil, fmt.Errorf("the log ends before LSN %d, which was already archived; if it was replaced, remove %s",
				archived, filepath.Join(a.walDir, wal.ArchiveStateFile))
		}
		a.gap = a.gap || archiving && archived != claimed
		// Claim the records before copying them, so that a checkpoint does not
		// remove them. One may just have done so; then look again.
		if err := wal.SetArchivedLSN(a.walDir, base); err != nil {
			return nil, fmt.Errorf("record archived position: %w", err)
		}
		archived, archiving, claimed = base, true, base
	}
}

// Gap reports whether records are missing between the last segment and the one
// before it. Backups from before the gap cannot be rolled forward past it.
func (a *Archiver) Gap() bool {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.gap
}

func (a *Archiver) executeArchiveCommand(path, filename string) error {
	cmd := a.config.ArchiveCommand
	cmd = strings.ReplaceAll(cmd, "%p", path)
	cmd = strings.ReplaceAll(cmd, "%f", filename)

	return exec.Command("sh", "-c", cmd).Run()
}

// ListArchivedSegments returns all archived WAL segments sorted by LSN.
func (a *Archiver) ListArchivedSegments() ([]ArchivedSegment, error) {
	a.mu.RLock()
	defer a.mu.RUnlock()

	entries, err := os.ReadDir(a.config.ArchiveDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var segments []ArchivedSegment
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		if strings.HasSuffix(entry.Name(), ".meta") {
			continue
		}

		// Parse filename: wal_YYYYMMDD_HHMMSS_XXXXXXXXXXXXXXXX.log
		name := entry.Name()
		parts := strings.Split(strings.TrimSuffix(name, ".log"), "_")
		if len(parts) < 4 {
			continue
		}

		var lsn uint64
		if _, err := fmt.Sscanf(parts[3], "%x", &lsn); err != nil {
			continue
		}

		info, err := entry.Info()
		if err != nil {
			continue
		}

		segments = append(segments, ArchivedSegment{
			Name:      name,
			Path:      filepath.Join(a.config.ArchiveDir, name),
			LSN:       lsn,
			Size:      info.Size(),
			Timestamp: info.ModTime(),
		})
	}

	// Sort by LSN
	sort.Slice(segments, func(i, j int) bool {
		return segments[i].LSN < segments[j].LSN
	})

	return segments, nil
}

// ArchivedSegment represents an archived WAL segment.
type ArchivedSegment struct {
	Name      string
	Path      string
	LSN       uint64
	Size      int64
	Timestamp time.Time
}

// FindSegmentsForPITR returns segments needed to recover to a target time or LSN.
func (a *Archiver) FindSegmentsForPITR(startLSN uint64, targetTime *time.Time, targetLSN *uint64) ([]ArchivedSegment, error) {
	segments, err := a.ListArchivedSegments()
	if err != nil {
		return nil, err
	}

	var needed []ArchivedSegment
	for _, seg := range segments {
		if seg.LSN < startLSN {
			continue // Skip segments before backup start
		}

		needed = append(needed, seg)

		// Check if we've reached target
		if targetLSN != nil && seg.LSN >= *targetLSN {
			break
		}
		if targetTime != nil && seg.Timestamp.After(*targetTime) {
			break
		}
	}

	return needed, nil
}

// PruneArchivedSegments removes old archived segments based on retention.
func (a *Archiver) PruneArchivedSegments(keepAfterLSN uint64) (int, error) {
	segments, err := a.ListArchivedSegments()
	if err != nil {
		return 0, err
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	pruned := 0
	for _, seg := range segments {
		if seg.LSN >= keepAfterLSN {
			continue
		}

		if err := os.Remove(seg.Path); err != nil {
			return pruned, fmt.Errorf("remove %s: %w", seg.Name, err)
		}
		metaPath := seg.Path + ".meta"
		_ = os.Remove(metaPath)
		pruned++
	}

	return pruned, nil
}

// LastArchivedLSN returns the last archived WAL position.
func (a *Archiver) LastArchivedLSN() uint64 {
	a.mu.RLock()
	defer a.mu.RUnlock()
	return a.lastArchivedLSN
}
