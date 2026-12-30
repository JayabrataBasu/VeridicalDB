package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/JayabrataBasu/VeridicalDB/pkg/wal"
)

// maxOpenTables caps the table files kept open between operations.
const maxOpenTables = 256

// ErrTableFileMissing is returned when a table has no heap file, for example
// because it was dropped while a statement was still using it.
var ErrTableFileMissing = errors.New("table file does not exist")

// Storage is a simple table manager that uses one heap file per table.
//
// Tables are independent: each has its own lock, so work on one does not wait
// for disk writes to another.
type Storage struct {
	dataDir    string
	pageSize   int
	wal        *wal.WAL
	bufferPool *BufferPool

	mu    sync.Mutex // protects files and open; never held during page I/O
	files map[string]*tableFile
	open  int // files with an open pager

	// With a log, changed pages stay in memory until there are maxDirty of
	// them, or a checkpoint. The log makes the changes durable meanwhile.
	dirty    atomic.Int64
	maxDirty int64

	// syncErr is the first failure to sync a table file. The system may then
	// have dropped changes, and a later sync would not tell. So no checkpoint
	// succeeds any more, and the log that can restore them is kept.
	syncErr atomic.Pointer[error]
}

// defaultMaxDirty is 32 MB with the default page size.
const defaultMaxDirty = 4096

// tableFile is the state of one heap file. Its lock covers the file, its pages
// in the buffer pool, and the order in which its changes are logged.
type tableFile struct {
	mu      sync.Mutex
	pager   *Pager // nil when closed
	dropped bool

	// insertHint is where inserts start looking for space. Pages before it had
	// no room when last tried.
	insertHint uint32

	// dirty holds the pages that differ from the file, which are also valid
	// when the buffer pool has dropped them. dirtyEnd is one more than the
	// highest. unsynced means that the file was written to since its last sync,
	// and syncing that Flush is syncing it without holding the lock.
	dirty    map[uint32][]byte
	dirtyEnd uint32
	unsynced bool
	syncing  bool
}

// Tuple is one stored record and its slot.
type Tuple struct {
	Slot uint16
	Data []byte
}

// NewStorage creates a Storage rooted at dataDir using pageSize.
func NewStorage(dataDir string, pageSize int, walLog *wal.WAL) *Storage {
	return &Storage{
		dataDir:    dataDir,
		pageSize:   pageSize,
		wal:        walLog,
		bufferPool: NewBufferPool(1000, pageSize), // ~4MB with 4KB pages
		files:      make(map[string]*tableFile),
		maxDirty:   defaultMaxDirty,
	}
}

// SetBufferPoolSize sets how much memory cached pages may use, in bytes.
func (s *Storage) SetBufferPoolSize(size int64) {
	s.bufferPool.SetMaxPages(int(size / int64(s.pageSize)))
}

// lockTable returns the table's file, open and locked. The caller must unlock
// it. With create false, a table without a file gives ErrTableFileMissing.
func (s *Storage) lockTable(table string, create bool) (*tableFile, error) {
	for {
		s.mu.Lock()
		tf := s.files[table]
		if tf == nil {
			tf = &tableFile{}
			s.files[table] = tf
		}
		s.mu.Unlock()

		tf.mu.Lock()
		if tf.dropped { // removed from the map since we looked; look again
			tf.mu.Unlock()
			continue
		}
		if tf.pager == nil {
			if !create {
				if _, err := os.Stat(s.tablePath(table)); err != nil {
					tf.mu.Unlock()
					if os.IsNotExist(err) {
						return nil, fmt.Errorf("%w: %s", ErrTableFileMissing, table)
					}
					return nil, err
				}
			}
			pager, err := OpenPagerWithWAL(s.dataDir, tableFileName(table), s.pageSize, s.wal)
			if err != nil {
				tf.mu.Unlock()
				return nil, err
			}
			if s.wal != nil {
				pager.DisableSync()
			}
			tf.pager = pager
			s.countOpened(tf)
		}
		return tf, nil
	}
}

// countOpened records that keep was opened, closing an idle file if too many
// are open.
func (s *Storage) countOpened(keep *tableFile) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.open++
	if s.open <= maxOpenTables {
		return
	}
	for _, tf := range s.files {
		if tf == keep || !tf.mu.TryLock() {
			continue
		}
		if tf.pager != nil && len(tf.dirty) == 0 && !tf.unsynced && !tf.syncing {
			_ = tf.pager.Close()
			tf.pager = nil
			s.open--
			tf.mu.Unlock()
			return
		}
		tf.mu.Unlock()
	}
}

// Close closes every open table file. The Storage remains usable; files are
// reopened as needed.
func (s *Storage) Close() error {
	var errs []error
	for _, tf := range s.allFiles() {
		tf.mu.Lock()
		if tf.pager != nil {
			errs = append(errs, s.writeDirty(tf), s.syncFile(tf), tf.pager.Close())
			s.discardDirty(tf)
			tf.pager = nil
			s.mu.Lock()
			s.open--
			s.mu.Unlock()
		}
		tf.mu.Unlock()
	}
	return errors.Join(errs...)
}

func (s *Storage) allFiles() map[string]*tableFile {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.files)
}

// CreateTable creates an empty table file, replacing any file already there.
func (s *Storage) CreateTable(name string) error {
	tf, err := s.lockTable(name, true)
	if err != nil {
		return err
	}
	defer tf.mu.Unlock()

	s.bufferPool.DropTable(name)
	s.discardDirty(tf)
	tf.insertHint = 0
	if err := tf.pager.Truncate(); err != nil {
		return fmt.Errorf("empty table file: %w", err)
	}
	buf := make([]byte, s.pageSize)
	initPage(buf)
	if err := tf.pager.WritePage(0, buf); err != nil {
		return fmt.Errorf("write initial page: %w", err)
	}
	return tf.pager.Sync()
}

// HasTable reports whether the table has a file.
func (s *Storage) HasTable(name string) (bool, error) {
	_, err := os.Stat(s.tablePath(name))
	if os.IsNotExist(err) {
		return false, nil
	}
	return err == nil, err
}

// DropTable deletes a table's file and forgets its cached pages. Statements
// still using the table get ErrTableFileMissing.
func (s *Storage) DropTable(name string) error {
	s.mu.Lock()
	tf := s.files[name]
	s.mu.Unlock()
	if tf != nil {
		tf.mu.Lock()
		defer tf.mu.Unlock()
		s.discardDirty(tf)
		if tf.pager != nil {
			_ = tf.pager.Close()
			tf.pager = nil
			s.mu.Lock()
			s.open--
			s.mu.Unlock()
		}
		tf.dropped = true
		s.mu.Lock()
		if s.files[name] == tf {
			delete(s.files, name)
		}
		s.mu.Unlock()
	}
	s.bufferPool.DropTable(name)
	if err := os.Remove(s.tablePath(name)); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

// Insert inserts a record into the named table and returns RID.
func (s *Storage) Insert(table string, data []byte) (RID, error) {
	return s.InsertWithWAL(table, data, nil)
}

// InsertWithWAL is like Insert, but calls log once the page and slot are known.
// It must append the WAL record of the insert and return its LSN. The page is
// written to disk later, after flushing the log, so it never shows a change
// whose record is not durable. See AUDIT_2026-10.md finding S3.
func (s *Storage) InsertWithWAL(table string, data []byte, log func(pageID uint32, slot int) (wal.LSN, error)) (RID, error) {
	if len(data)+headerSize+slotEntrySize > s.pageSize {
		return RID{}, fmt.Errorf("record of %d bytes does not fit in a %d-byte page", len(data), s.pageSize)
	}
	tf, err := s.lockTable(table, false)
	if err != nil {
		return RID{}, err
	}
	defer tf.mu.Unlock()

	for pageID := tf.insertHint; ; pageID++ {
		slot := -1
		err := s.modify(tf, table, pageID, log != nil, func(page []byte) error {
			if binary.LittleEndian.Uint16(page[8:10]) != pageMagic {
				initPage(page)
			}
			var err error
			if slot, err = insertTuple(page, data); err != nil {
				return err
			}
			if log == nil {
				return nil
			}
			lsn, err := log(pageID, slot)
			if err != nil {
				return err
			}
			WritePageLSN(page, lsn)
			return nil
		})
		if errors.Is(err, ErrNoSpace) {
			if pageID == math.MaxUint32 {
				return RID{}, fmt.Errorf("table %s is full", table)
			}
			continue
		}
		if err != nil {
			return RID{}, err
		}
		tf.insertHint = pageID
		return RID{Table: table, Page: pageID, Slot: uint16(slot)}, nil
	}
}

// Fetch returns record bytes for a given RID.
func (s *Storage) Fetch(rid RID) ([]byte, error) {
	var data []byte
	err := s.view(rid.Table, rid.Page, func(page []byte) error {
		var err error
		data, err = fetchTuple(page, int(rid.Slot))
		return err
	})
	return data, err
}

// ReadTuples returns a copy of every record on a page. Empty slots are skipped.
func (s *Storage) ReadTuples(table string, pageID uint32) ([]Tuple, error) {
	var tuples []Tuple
	err := s.view(table, pageID, func(page []byte) error {
		if binary.LittleEndian.Uint16(page[8:10]) != pageMagic {
			return nil // never written
		}
		for slot := 0; slot < pageSlotCount(page); slot++ {
			if off, length := getSlot(page, slot); off == 0 || length == 0 {
				continue
			}
			data, err := fetchTuple(page, slot)
			if err != nil {
				return fmt.Errorf("table %s page %d slot %d: %w", table, pageID, slot, err)
			}
			tuples = append(tuples, Tuple{Slot: uint16(slot), Data: data})
		}
		return nil
	})
	return tuples, err
}

// ReadPage returns a copy of a page.
func (s *Storage) ReadPage(table string, pageID uint32) ([]byte, error) {
	var page []byte
	err := s.view(table, pageID, func(p []byte) error {
		page = bytes.Clone(p)
		return nil
	})
	return page, err
}

// PageCount returns the number of pages in a table's file.
func (s *Storage) PageCount(table string) (uint32, error) {
	tf, err := s.lockTable(table, false)
	if err != nil {
		return 0, err
	}
	defer tf.mu.Unlock()
	pages, err := tf.pager.NumPages()
	return max(pages, tf.dirtyEnd), err
}

// Delete marks a record as deleted by clearing its slot.
func (s *Storage) Delete(rid RID) error {
	tf, err := s.lockTable(rid.Table, false)
	if err != nil {
		return err
	}
	defer tf.mu.Unlock()
	tf.insertHint = min(tf.insertHint, rid.Page)
	return s.modify(tf, rid.Table, rid.Page, false, func(page []byte) error {
		return deleteTuple(page, int(rid.Slot))
	})
}

// UpdateTuples changes records of one page in place, as a single page write.
//
// For each non-empty slot in slots (every slot if nil), change gets the current
// record and returns its replacement, which must be the same size, or nil to
// leave it alone. A caller that logs should append the WAL record in change and
// return the LSN of the last one from finish, which runs only if something
// changed. It is nil if nothing is logged.
//
// Both run under the table's lock, so records are logged in the order they
// reach the page and its LSN never goes backwards. Redo relies on this. If
// either fails the page is left as it was.
func (s *Storage) UpdateTuples(table string, pageID uint32, slots []uint16, change func(slot uint16, old []byte) ([]byte, error), finish func() (wal.LSN, error)) error {
	tf, err := s.lockTable(table, false)
	if err != nil {
		return err
	}
	defer tf.mu.Unlock()

	return s.modify(tf, table, pageID, finish != nil, func(page []byte) error {
		all := slots
		if all == nil {
			for slot := 0; slot < pageSlotCount(page); slot++ {
				if off, length := getSlot(page, slot); off != 0 && length != 0 {
					all = append(all, uint16(slot))
				}
			}
		}
		changed := false
		for _, slot := range all {
			old, err := fetchTuple(page, int(slot))
			if err != nil {
				return err
			}
			data, err := change(slot, old)
			if err != nil {
				return err
			}
			if data == nil {
				continue
			}
			if err := updateTupleInPlace(page, int(slot), data); err != nil {
				return err
			}
			changed = true
		}
		if !changed {
			return errUnchanged
		}
		if finish == nil {
			return nil
		}
		lsn, err := finish()
		if err != nil {
			return err
		}
		WritePageLSN(page, lsn)
		return nil
	})
}

// ClearSlots empties the given slots of a page, makes their space reusable, and
// returns the number of tuple bytes they held. VACUUM uses it to remove dead
// tuples. The new page is logged whole, so that redo onto an older copy of it, as
// when restoring a backup, finds the same room for later inserts.
func (s *Storage) ClearSlots(table string, pageID uint32, slots []int) (int64, error) {
	tf, err := s.lockTable(table, false)
	if err != nil {
		return 0, err
	}
	defer tf.mu.Unlock()

	var cleared int64
	err = s.modify(tf, table, pageID, s.wal != nil, func(page []byte) error {
		for _, slot := range slots {
			if slot < 0 || slot >= pageSlotCount(page) {
				continue
			}
			_, length := getSlot(page, slot)
			cleared += int64(length)
			setSlot(page, slot, 0, 0)
		}
		if err := compactPage(page); err != nil || s.wal == nil {
			return err
		}
		lsn, err := s.wal.Append(&wal.Record{
			Type: wal.RecordPageWrite, TableName: table, PageID: pageID, Data: bytes.Clone(page),
		})
		if err != nil {
			return err
		}
		WritePageLSN(page, lsn)
		return nil
	})
	if err != nil {
		return 0, err
	}
	tf.insertHint = min(tf.insertHint, pageID)
	return cleared, nil
}

// errUnchanged is returned by a modify callback that left the page alone.
var errUnchanged = errors.New("page unchanged")

// view calls fn with a page. fn must not keep or change it.
func (s *Storage) view(table string, pageID uint32, fn func(page []byte) error) error {
	tf, err := s.lockTable(table, false)
	if err != nil {
		return err
	}
	defer tf.mu.Unlock()

	key := BufferKey{Table: table, PageID: pageID}
	page, err := s.fetchPage(tf, key)
	if err != nil {
		return err
	}
	defer func() { _ = s.bufferPool.UnpinPage(key, false) }()
	return fn(page)
}

// modify applies fn to a page. If fn has logged the change the page is written
// to disk later, otherwise at once. If anything fails, the cached page is
// restored. The caller holds tf's lock.
func (s *Storage) modify(tf *tableFile, table string, pageID uint32, logged bool, fn func(page []byte) error) error {
	// Not after the change: it is in the log then, so this must not fail.
	if s.dirty.Load() >= s.maxDirty {
		if err := s.makeRoom(tf); err != nil {
			return err
		}
	}
	key := BufferKey{Table: table, PageID: pageID}
	page, err := s.fetchPage(tf, key)
	if err != nil {
		return err
	}
	defer func() { _ = s.bufferPool.UnpinPage(key, false) }()

	before := bytes.Clone(page)
	done := false
	defer func() {
		if !done { // fn failed or panicked
			copy(page, before)
		}
	}()
	if err := fn(page); err != nil {
		if errors.Is(err, errUnchanged) {
			return nil
		}
		return err
	}
	// If the page's LSN went back, the log was replaced by a new one. Redo would
	// take the page in the file for newer than the change, so replace it too.
	if !logged || s.wal == nil || binary.LittleEndian.Uint64(before[PageLSNOffset:]) > binary.LittleEndian.Uint64(page[PageLSNOffset:]) {
		// The page may hold logged changes too.
		if err := s.flushLog(); err != nil {
			return err
		}
		if err := tf.pager.WritePage(pageID, page); err != nil {
			return err
		}
		if s.wal != nil {
			if err := tf.pager.Sync(); err != nil {
				return err
			}
		}
		done = true
		return nil
	}
	done = true
	if _, ok := tf.dirty[pageID]; !ok {
		if tf.dirty == nil {
			tf.dirty = make(map[uint32][]byte)
		}
		tf.dirty[pageID] = page
		tf.dirtyEnd = max(tf.dirtyEnd, pageID+1)
		s.dirty.Add(1)
	}
	return nil
}

func (s *Storage) flushLog() error {
	if s.wal == nil {
		return nil
	}
	return s.wal.Flush()
}

// makeRoom writes the changed pages of tf, whose lock the caller holds, and of
// other tables that are not in use.
func (s *Storage) makeRoom(tf *tableFile) error {
	if err := s.writeDirty(tf); err != nil {
		return err
	}
	for _, other := range s.allFiles() {
		if other == tf || !other.mu.TryLock() {
			continue
		}
		err := s.writeDirty(other)
		other.mu.Unlock()
		if err != nil {
			return err
		}
	}
	return nil
}

// writeDirty writes the changed pages of a table to its file, after the log. It
// does not sync the file. The caller holds tf's lock.
func (s *Storage) writeDirty(tf *tableFile) error {
	if len(tf.dirty) == 0 {
		return nil
	}
	if err := s.flushLog(); err != nil {
		return err
	}
	tf.unsynced = true
	for _, pageID := range slices.Sorted(maps.Keys(tf.dirty)) {
		if err := tf.pager.WritePage(pageID, tf.dirty[pageID]); err != nil {
			return err
		}
		delete(tf.dirty, pageID)
		s.dirty.Add(-1)
	}
	tf.dirtyEnd = 0
	return nil
}

// discardDirty forgets the changed pages of a table whose file goes away.
func (s *Storage) discardDirty(tf *tableFile) {
	s.dirty.Add(-int64(len(tf.dirty)))
	tf.dirty, tf.dirtyEnd, tf.unsynced = nil, 0, false
}

// syncFile makes what was written to a table's file durable. The caller holds
// tf's lock.
func (s *Storage) syncFile(tf *tableFile) error {
	if !tf.unsynced {
		return nil
	}
	if err := tf.pager.Sync(); err != nil {
		s.syncErr.CompareAndSwap(nil, &err)
		return err
	}
	tf.unsynced = false
	return nil
}

func (s *Storage) fetchPage(tf *tableFile, key BufferKey) ([]byte, error) {
	return s.bufferPool.FetchPage(key, func() ([]byte, error) {
		if page, ok := tf.dirty[key.PageID]; ok {
			return page, nil
		}
		buf := make([]byte, s.pageSize)
		if err := tf.pager.ReadPage(key.PageID, buf); err != nil {
			return nil, err
		}
		return buf, nil
	})
}

// Flush writes every changed page and syncs the files. Once it returns, every
// change logged before the call is on disk in its page.
func (s *Storage) Flush() error {
	for name, tf := range s.allFiles() {
		tf.mu.Lock()
		err := s.writeDirty(tf)
		pager, sync := tf.pager, tf.unsynced && err == nil
		if sync {
			tf.unsynced, tf.syncing = false, true
		}
		tf.mu.Unlock()
		// Without the lock, as it can take long. If the file is closed meanwhile
		// because the table was dropped, nothing is lost.
		if sync {
			if err = pager.Sync(); errors.Is(err, os.ErrClosed) {
				err = nil
			} else if err != nil {
				s.syncErr.CompareAndSwap(nil, &err)
			}
			tf.mu.Lock()
			tf.syncing = false
			tf.mu.Unlock()
		}
		if err != nil {
			return fmt.Errorf("write table file %s: %w", name, err)
		}
	}
	if err := s.syncErr.Load(); err != nil {
		return fmt.Errorf("a table file could not be synced, restart to recover: %w", *err)
	}
	return nil
}

func tableFileName(table string) string {
	return filepath.Join("tables", table+".tbl")
}

func (s *Storage) tablePath(table string) string {
	return filepath.Join(s.dataDir, tableFileName(table))
}

// ReplayInsert redoes the insert logged at lsn.
func (s *Storage) ReplayInsert(rid RID, data []byte, lsn wal.LSN) error {
	return s.replay(rid, lsn, func(page []byte) error {
		return insertTupleAt(page, int(rid.Slot), data)
	})
}

// ReplayDelete redoes the physical delete logged at lsn.
func (s *Storage) ReplayDelete(rid RID, lsn wal.LSN) error {
	return s.replay(rid, lsn, func(page []byte) error {
		_ = deleteTuple(page, int(rid.Slot)) // already empty is fine
		return nil
	})
}

// ReplayUpdate redoes the update logged at lsn.
func (s *Storage) ReplayUpdate(rid RID, data []byte, lsn wal.LSN) error {
	return s.replay(rid, lsn, func(page []byte) error {
		return insertTupleAt(page, int(rid.Slot), data) // overwrites
	})
}

// ReplayPage redoes the rewrite of a whole page logged at lsn.
func (s *Storage) ReplayPage(rid RID, data []byte, lsn wal.LSN) error {
	return s.replay(rid, lsn, func(page []byte) error {
		if len(data) != len(page) {
			return fmt.Errorf("logged page has %d bytes, want %d", len(data), len(page))
		}
		copy(page, data)
		return nil
	})
}

// replay applies a logged change unless the page already reflects it. Applying
// it twice is not harmless: the slot may since have been vacuumed and reused.
// It bypasses the buffer pool, so it may only run during recovery.
func (s *Storage) replay(rid RID, lsn wal.LSN, apply func(page []byte) error) error {
	tf, err := s.lockTable(rid.Table, false)
	if err != nil {
		return err
	}
	defer tf.mu.Unlock()

	page := make([]byte, s.pageSize)
	if err := tf.pager.ReadPage(rid.Page, page); err != nil {
		return err
	}
	if binary.LittleEndian.Uint16(page[8:10]) != pageMagic {
		initPage(page)
	} else if tf.pager.ReadPageLSN(rid.Page, page) >= lsn {
		return nil
	}
	if err := apply(page); err != nil {
		return err
	}
	tf.unsynced = true
	return tf.pager.WritePageWithLSN(rid.Page, page, lsn)
}

// BufferPoolStats returns current buffer pool statistics for query optimization.
// This allows the planner to use actual hit/miss ratios instead of estimates.
func (s *Storage) BufferPoolStats() BufferPoolStats {
	if s.bufferPool == nil {
		return BufferPoolStats{}
	}
	return s.bufferPool.Stats()
}
