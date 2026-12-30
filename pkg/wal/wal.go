package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// WAL manages the Write-Ahead Log file operations.
type WAL struct {
	mu sync.Mutex

	// dataDir is the directory containing WAL files
	dataDir string

	// file is the currently active WAL segment
	file *os.File

	// base is the LSN of the first byte after the file header, which is
	// headerSize bytes long. Truncate advances it.
	base       LSN
	headerSize int64

	// currentLSN is the next LSN to be assigned
	currentLSN LSN

	// flushedLSN is the LSN up to which data has been fsynced
	flushedLSN LSN

	// lastCheckpointLSN is the LSN of the last checkpoint
	lastCheckpointLSN LSN

	// closed indicates if the WAL has been closed
	closed bool

	// buffer holds records not yet written to the file. It is written when a
	// record would take it over bufferSize, and by Flush.
	buffer     []byte
	bufferSize int

	// err is the first failure to write the log. Nothing is written after it.
	err error

	// segmentSize is the maximum size of a WAL segment file
	segmentSize int64

	// syncing is set while Flush syncs the file without holding mu. Then synced
	// is signalled.
	syncing bool
	synced  *sync.Cond

	// sync writes a file through to the disk. Tests replace it.
	sync func(*os.File) error
}

// Config contains WAL configuration options.
type Config struct {
	// DataDir is the directory for WAL files
	DataDir string

	// SegmentSize is the maximum size of each WAL segment (default: 16MB)
	SegmentSize int64

	// BufferSize limits the records kept in memory, in bytes (default: 64KB).
	BufferSize int
}

const defaultBufferSize = 64 * 1024

// DefaultSegmentSize is 16MB
const DefaultSegmentSize = 16 * 1024 * 1024

// FileName is the name of the log in the data directory.
const FileName = "wal.log"

// A log file starts with a header, then holds records back to back. In the
// original format the header is magicV1 and an LSN is an offset in the file.
// Now it is magicV2 and the LSN of the first record, so that old records can be
// removed without renumbering the rest.
const (
	magicV1      = "VDBWAL01"
	magicV2      = "VDBWAL02"
	headerSizeV2 = 16

	// firstLSN is where a new log starts. LSN 0 is invalid.
	firstLSN LSN = headerSizeV2
)

// FileHeader returns the header of a log file whose first record is at base.
func FileHeader(base LSN) []byte {
	return binary.LittleEndian.AppendUint64([]byte(magicV2), uint64(base))
}

// readHeader returns the LSN of the first record in a log file, and the size of
// the file's header.
func readHeader(f *os.File) (base LSN, size int64, err error) {
	header := make([]byte, headerSizeV2)
	n, err := f.ReadAt(header, 0)
	if err != nil && err != io.EOF {
		return 0, 0, fmt.Errorf("read wal header: %w", err)
	}
	switch {
	case n >= len(magicV1) && string(header[:len(magicV1)]) == magicV1:
		return LSN(len(magicV1)), int64(len(magicV1)), nil
	case n == headerSizeV2 && string(header[:len(magicV2)]) == magicV2:
		base = LSN(binary.LittleEndian.Uint64(header[len(magicV2):]))
		if base < firstLSN {
			break
		}
		return base, headerSizeV2, nil
	}
	return 0, 0, fmt.Errorf("%s is not a write-ahead log: %w", f.Name(), ErrInvalidRecord)
}

// Open opens or creates a WAL in the specified directory.
// Accepts either a string (directory path) or a Config struct.
func Open(arg interface{}) (*WAL, error) {
	var config Config

	switch v := arg.(type) {
	case string:
		config = Config{DataDir: v, SegmentSize: DefaultSegmentSize}
	case Config:
		config = v
	default:
		return nil, fmt.Errorf("Open requires string or Config, got %T", arg)
	}

	if config.SegmentSize == 0 {
		config.SegmentSize = DefaultSegmentSize
	}

	if config.BufferSize <= 0 {
		config.BufferSize = defaultBufferSize
	}

	// Ensure directory exists
	if err := os.MkdirAll(config.DataDir, 0755); err != nil {
		return nil, fmt.Errorf("create wal directory: %w", err)
	}

	walPath := filepath.Join(config.DataDir, FileName)

	// Open or create the WAL file
	file, err := os.OpenFile(walPath, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, fmt.Errorf("open wal file: %w", err)
	}

	w := &WAL{
		sync:        (*os.File).Sync,
		dataDir:     config.DataDir,
		file:        file,
		segmentSize: config.SegmentSize,
		buffer:      make([]byte, 0, config.BufferSize),
		bufferSize:  config.BufferSize,
	}

	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("stat wal file: %w", err)
	}
	size := info.Size()

	// Write the header of a new file, or of one whose creation was cut short.
	fresh := FileHeader(firstLSN)
	if size < headerSizeV2 {
		start := make([]byte, size)
		if _, err := file.ReadAt(start, 0); err != nil && err != io.EOF {
			_ = file.Close()
			return nil, fmt.Errorf("read wal header: %w", err)
		}
		if bytes.HasPrefix(fresh, start) {
			if _, err := file.WriteAt(fresh, 0); err != nil {
				_ = file.Close()
				return nil, fmt.Errorf("write wal header: %w", err)
			}
			if err := file.Sync(); err != nil {
				_ = file.Close()
				return nil, fmt.Errorf("sync wal header: %w", err)
			}
			size = headerSizeV2
		}
	}
	if w.base, w.headerSize, err = readHeader(file); err != nil {
		_ = file.Close()
		return nil, err
	}
	w.currentLSN = w.base + LSN(size-w.headerSize)

	w.flushedLSN = w.currentLSN

	// Seek to end for appending
	if _, err := file.Seek(0, io.SeekEnd); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("seek wal file: %w", err)
	}
	w.synced = sync.NewCond(&w.mu)

	return w, nil
}

// Append writes a log record and returns its LSN.
// The record is buffered until Flush() is called.
func (w *WAL) Append(record *Record) (LSN, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return InvalidLSN, ErrWALClosed
	}

	// Encode the record
	data, err := record.Encode()
	if err != nil {
		return InvalidLSN, err
	}

	// Assign LSN
	lsn := w.currentLSN
	record.LSN = lsn

	// Check if we would exceed segment size
	if int64(w.currentLSN)+int64(len(data)) > w.segmentSize {
		// For now, just continue (no segment rotation)
		// A production system would rotate to a new segment
		_ = true // placeholder for future segment rotation
	}

	if len(w.buffer)+len(data) > w.bufferSize {
		if err := w.writeBuffer(); err != nil {
			return InvalidLSN, err
		}
	}
	w.buffer = append(w.buffer, data...)
	w.currentLSN += LSN(len(data))

	return lsn, nil
}

// AppendAndFlush writes a log record and immediately flushes to disk.
// This is used for commit records to ensure durability.
func (w *WAL) AppendAndFlush(record *Record) (LSN, error) {
	lsn, err := w.Append(record)
	if err != nil {
		return InvalidLSN, err
	}
	if err := w.Flush(); err != nil {
		return InvalidLSN, err
	}
	return lsn, nil
}

// Flush writes buffered records to disk and fsyncs. Callers that come while a
// sync is running wait for it, and then one of them syncs for all, so that
// transactions committing at the same time share an fsync.
func (w *WAL) Flush() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	target := w.currentLSN
	for {
		switch {
		case w.closed:
			return ErrWALClosed
		case w.flushedLSN >= target:
			return nil // even if a later sync failed
		case w.err != nil:
			return w.err
		}
		if !w.syncing {
			break
		}
		w.synced.Wait()
	}
	if err := w.writeBuffer(); err != nil {
		return err
	}

	// Others can append meanwhile. Those records are not covered by this sync.
	end, file := w.currentLSN, w.file
	w.syncing = true
	w.mu.Unlock()
	err := w.sync(file)
	w.mu.Lock()
	w.syncing = false
	w.synced.Broadcast()
	return w.finishSync(end, err)
}

// flushLocked is Flush for a caller that holds the lock and must keep it, once
// lockIdle has made sure that no sync is running.
func (w *WAL) flushLocked() error {
	if err := w.writeBuffer(); err != nil || w.flushedLSN == w.currentLSN {
		return err
	}
	return w.finishSync(w.currentLSN, w.sync(w.file))
}

func (w *WAL) finishSync(end LSN, err error) error {
	if err != nil {
		w.err = fmt.Errorf("sync wal, restart to recover: %w", err)
		return w.err
	}
	w.flushedLSN = end
	return nil
}

// lockIdle takes the lock when no sync is running, so that the file can be
// replaced or closed.
func (w *WAL) lockIdle() {
	w.mu.Lock()
	for w.syncing {
		w.synced.Wait()
	}
}

// writeBuffer writes the buffered records to the file, without an fsync. After
// a failure nobody knows how much of the buffer, or of what was written before
// a failed fsync, is in the file. Writing on could damage the log, or revive a
// commit that was reported as failed, so every later write fails too.
func (w *WAL) writeBuffer() error {
	if w.err != nil {
		return w.err
	}
	if len(w.buffer) == 0 {
		return nil
	}
	if _, err := w.file.Write(w.buffer); err != nil {
		w.err = fmt.Errorf("write wal, restart to recover: %w", err)
		return w.err
	}
	w.buffer = w.buffer[:0]
	return nil
}

// CurrentLSN returns the next LSN that will be assigned.
func (w *WAL) CurrentLSN() LSN {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.currentLSN
}

// FlushedLSN returns the LSN up to which data has been synced to disk.
func (w *WAL) FlushedLSN() LSN {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.flushedLSN
}

// SetCheckpointLSN records the LSN of a checkpoint.
func (w *WAL) SetCheckpointLSN(lsn LSN) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.lastCheckpointLSN = lsn
}

// LastCheckpointLSN returns the LSN of the last checkpoint.
func (w *WAL) LastCheckpointLSN() LSN {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lastCheckpointLSN
}

// Close flushes any pending data and closes the WAL file.
func (w *WAL) Close() error {
	w.lockIdle()
	defer w.mu.Unlock()

	if w.closed {
		return nil
	}
	w.closed = true

	err := w.writeBuffer()
	if err == nil {
		if err = w.file.Sync(); err != nil {
			err = fmt.Errorf("final sync: %w", err)
		}
	}
	return errors.Join(err, w.file.Close())
}

// Iterator reads records from a log file sequentially.
type Iterator struct {
	file   *os.File
	offset int64
	size   int64
	delta  int64 // LSN minus file offset
	base   LSN
	live   bool // an incomplete last record is the end of the log, not an error
}

// NewIterator creates an iterator to read WAL records from the beginning.
func (w *WAL) NewIterator() (*Iterator, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return openIterator(filepath.Join(w.dataDir, FileName), 0)
}

// NewIteratorFrom creates an iterator starting from a specific LSN, or from the
// beginning if it is 0.
func (w *WAL) NewIteratorFrom(startLSN LSN) (*Iterator, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return openIterator(filepath.Join(w.dataDir, FileName), startLSN)
}

// OpenReader reads a log file, which another process may be writing to, from
// startLSN or from the beginning if it is 0. It never changes the file. A
// record that is only partly written ends the log.
func OpenReader(path string, startLSN LSN) (*Iterator, error) {
	it, err := openIterator(path, startLSN)
	if err != nil {
		return nil, err
	}
	it.live = true
	// The server writes records some time before it syncs them. Copied to an
	// archive before that, they would outlive a power failure that the log does
	// not, and other records would then get their LSNs.
	if err := syncFile(path); err != nil {
		_ = it.Close()
		return nil, fmt.Errorf("sync wal for reading: %w", err)
	}
	return it, nil
}

func syncFile(path string) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0) // Windows cannot sync a read-only file
	if errors.Is(err, os.ErrPermission) {
		return nil // a copy, which nobody is writing
	}
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

func openIterator(path string, startLSN LSN) (*Iterator, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open wal for reading: %w", err)
	}
	it, err := newIterator(file, startLSN)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return it, nil
}

func newIterator(file *os.File, startLSN LSN) (*Iterator, error) {
	base, headerSize, err := readHeader(file)
	if err != nil {
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat wal: %w", err)
	}
	it := &Iterator{file: file, offset: headerSize, size: info.Size(), delta: int64(base) - headerSize, base: base}
	if startLSN != 0 {
		it.offset = int64(startLSN) - it.delta
		if startLSN < base || it.offset > it.size {
			return nil, fmt.Errorf("%w: %d is outside the log, which covers %d to %d",
				ErrInvalidLSN, startLSN, base, it.size+it.delta)
		}
	}
	if _, err := file.Seek(it.offset, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek to LSN: %w", err)
	}
	return it, nil
}

// Base returns the LSN of the first record in the file.
func (it *Iterator) Base() LSN { return it.base }

// LSN returns the position of the next record.
func (it *Iterator) LSN() LSN { return LSN(it.offset + it.delta) }

// Rewind moves back to the first record in the file. Records added since the
// iterator was opened, or since the last Rewind, become readable.
func (it *Iterator) Rewind() error {
	info, err := it.file.Stat()
	if err != nil {
		return err
	}
	it.size = info.Size()
	it.offset, err = it.file.Seek(int64(it.base)-it.delta, io.SeekStart)
	return err
}

// damagedTail reports whether the unreadable data at the iterator's position is
// a record cut short at the end of the log, returning its size, rather than
// corruption with intact records after it.
func (it *Iterator) damagedTail() (size int64, ok bool, err error) {
	tail := make([]byte, it.size-it.offset)
	if _, err := it.file.ReadAt(tail, it.offset); err != nil {
		return 0, false, fmt.Errorf("read wal tail: %w", err)
	}
	return int64(len(tail)), !containsRecord(tail), nil
}

// Next reads the next record from the WAL.
// Returns nil, nil when there are no more records.
func (it *Iterator) Next() (*Record, error) {
	rec, err := it.next()
	if err != nil && it.live {
		if _, ok, tailErr := it.damagedTail(); tailErr == nil && ok {
			it.size = it.offset
			return nil, nil
		}
	}
	return rec, err
}

func (it *Iterator) next() (*Record, error) {
	if it.offset >= it.size {
		return nil, nil // End of WAL
	}

	// Read record length (first 4 bytes). io.ReadFull loops internally, so
	// a legitimate short read (permitted by the io.Reader contract) is
	// retried instead of being reported as corruption. See
	// AUDIT_2026-10.md finding S4.
	lenBuf := make([]byte, 4)
	_, err := io.ReadFull(it.file, lenBuf)
	if err == io.EOF {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read record length: %w", err)
	}

	recordLen := binary.LittleEndian.Uint32(lenBuf)
	totalLen := 4 + int(recordLen) // length field + record content
	if int64(totalLen) > it.size-it.offset {
		return nil, fmt.Errorf("record at LSN %d runs past end of log: %w", it.LSN(), ErrInvalidRecord)
	}

	// Read the full record
	recordBuf := make([]byte, totalLen)
	copy(recordBuf, lenBuf) // Include the length we already read

	if _, err := io.ReadFull(it.file, recordBuf[4:]); err != nil {
		return nil, fmt.Errorf("read record data: %w", err)
	}

	// Decode the record
	lsn := it.LSN()
	record, err := DecodeRecord(recordBuf, lsn)
	if err != nil {
		return nil, fmt.Errorf("decode record at LSN %d: %w", lsn, err)
	}

	it.offset += int64(totalLen)
	return record, nil
}

// Close closes the iterator.
func (it *Iterator) Close() error {
	return it.file.Close()
}

// RepairTail removes an incomplete record left at the end of the log by a
// crash during a write, and returns the number of bytes removed. Such a record
// was never acknowledged as flushed, so nothing committed is lost.
//
// If an intact record follows the damage, this is corruption rather than a torn
// write. RepairTail then returns an error and leaves the file unchanged, because
// cutting the log there would drop records that were already durable.
//
// It must only be called by the log's sole owner, before anything is appended.
func (w *WAL) RepairTail() (int64, error) {
	it, err := w.NewIterator()
	if err != nil {
		return 0, err
	}
	defer func() { _ = it.Close() }()

	var readErr error
	for {
		rec, err := it.Next()
		if err != nil {
			readErr = err
			break
		}
		if rec == nil {
			return 0, nil
		}
	}

	size, ok, err := it.damagedTail()
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, fmt.Errorf("wal is corrupt at LSN %d, before intact records: %w", it.LSN(), readErr)
	}

	w.lockIdle()
	defer w.mu.Unlock()
	if w.closed {
		return 0, ErrWALClosed
	}
	if err := w.file.Truncate(it.offset); err != nil {
		return 0, fmt.Errorf("truncate wal tail: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		return 0, fmt.Errorf("sync wal: %w", err)
	}
	if _, err := w.file.Seek(it.offset, io.SeekStart); err != nil {
		return 0, fmt.Errorf("seek wal: %w", err)
	}
	w.currentLSN = it.LSN()
	w.flushedLSN = w.currentLSN
	return size, nil
}

// containsRecord reports whether an intact record starts anywhere in b. It
// tries every offset, since a damaged length field hides where the next begins.
func containsRecord(b []byte) bool {
	for i := 0; i+HeaderSize <= len(b); i++ {
		n := int64(binary.LittleEndian.Uint32(b[i:])) + 4
		if n < HeaderSize || n > MaxRecordSize || n > int64(len(b)-i) {
			continue
		}
		if _, err := DecodeRecord(b[i:i+int(n)], 0); err == nil {
			return true
		}
	}
	return false
}

// Truncate removes the records before beforeLSN, which must be the start of a
// record or the end of the log. The caller must have stored whatever those
// records were needed for. LSNs do not change.
//
// The remaining records are copied to a new file that replaces the old one, so
// a crash leaves one or the other. A process reading the old file can go on.
func (w *WAL) Truncate(beforeLSN LSN) error {
	w.lockIdle()
	defer w.mu.Unlock()

	if w.closed {
		return ErrWALClosed
	}
	// Everything in the file must be copied, so nothing may be added from here.
	if err := w.flushLocked(); err != nil {
		return err
	}
	if beforeLSN <= w.base {
		return nil
	}
	path := filepath.Join(w.dataDir, FileName)
	it, err := openIterator(path, beforeLSN)
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()
	if beforeLSN != w.currentLSN {
		if _, err := it.Next(); err != nil {
			return fmt.Errorf("cannot truncate wal at LSN %d: %w", beforeLSN, err)
		}
	}
	tail := io.NewSectionReader(it.file, int64(beforeLSN)-it.delta, int64(w.flushedLSN-beforeLSN))

	tmp := path + ".tmp"
	if err := writeLog(tmp, beforeLSN, tail); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("truncate wal: %w", err)
	}

	// Windows can only replace a file that nobody has open.
	_ = it.Close()
	_ = w.file.Close()
	renameErr := os.Rename(tmp, path)
	if renameErr != nil {
		_ = os.Remove(tmp)
	} else {
		w.base, w.headerSize = beforeLSN, headerSizeV2
		if d, err := os.Open(w.dataDir); err == nil {
			_ = d.Sync()
			_ = d.Close()
		}
	}
	if w.file, err = os.OpenFile(path, os.O_RDWR, 0); err != nil {
		w.closed = true
		return fmt.Errorf("reopen wal: %w", err)
	}
	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		w.closed = true
		return fmt.Errorf("seek wal: %w", err)
	}
	if renameErr != nil {
		return fmt.Errorf("replace wal: %w", renameErr)
	}
	return nil
}

func writeLog(path string, base LSN, records io.Reader) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	if _, err = f.Write(FileHeader(base)); err == nil {
		if _, err = io.Copy(f, records); err == nil {
			err = f.Sync()
		}
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}

// Truncated reports whether records have been removed from the start of the
// log, so that it no longer tells which transactions committed before then.
func (w *WAL) Truncated() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.base > firstLSN
}

// Size returns the size of the WAL file, including records not yet flushed.
func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return int64(w.currentLSN-w.base) + w.headerSize
}

// Iterate reads all records from startLSN and calls fn for each.
// This is a convenience method that wraps NewIteratorFrom.
func (w *WAL) Iterate(startLSN LSN, fn func(*Record) error) error {
	it, err := w.NewIteratorFrom(startLSN)
	if err != nil {
		return err
	}
	defer func() { _ = it.Close() }()

	for {
		rec, err := it.Next()
		if err != nil {
			return err
		}
		if rec == nil {
			return nil // End of WAL
		}
		if err := fn(rec); err != nil {
			return err
		}
	}
}
