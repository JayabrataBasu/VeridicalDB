package wal

import (
	"bufio"
	"fmt"
	"os"
)

// SegmentWriter writes a log file that covers a range of LSNs: an archived
// segment, or the log of a backup. The file appears under its name only once
// Finish has succeeded.
type SegmentWriter struct {
	file *os.File
	buf  *bufio.Writer
	next LSN
}

// CreateSegment starts a log file whose first record will be at base.
func CreateSegment(path string, base LSN) (*SegmentWriter, error) {
	f, err := os.Create(path + ".tmp")
	if err != nil {
		return nil, err
	}
	s := &SegmentWriter{file: f, buf: bufio.NewWriter(f), next: base}
	if _, err := s.buf.Write(FileHeader(base)); err != nil {
		s.Discard()
		return nil, err
	}
	return s, nil
}

// Next returns the LSN that the next record must have.
func (s *SegmentWriter) Next() LSN { return s.next }

// Write appends a record, which must follow the previous one directly.
func (s *SegmentWriter) Write(rec *Record) error {
	if rec.LSN != s.next {
		return fmt.Errorf("%w: expected a record at LSN %d, got %d", ErrInvalidLSN, s.next, rec.LSN)
	}
	data, err := rec.Encode()
	if err != nil {
		return err
	}
	if _, err := s.buf.Write(data); err != nil {
		return err
	}
	s.next += LSN(len(data))
	return nil
}

// Finish makes the file durable and gives it the name path.
func (s *SegmentWriter) Finish(path string) error {
	err := s.buf.Flush()
	if err == nil {
		err = s.file.Sync()
	}
	if closeErr := s.file.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(s.file.Name(), path)
	}
	if err != nil {
		_ = os.Remove(s.file.Name())
	}
	return err
}

// Discard removes the unfinished file. It does nothing after Finish.
func (s *SegmentWriter) Discard() {
	if s.file.Close() == nil {
		_ = os.Remove(s.file.Name())
	}
}
