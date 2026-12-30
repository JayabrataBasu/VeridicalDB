package storage

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Load creates the file of a table with the tuples that fill passes to add. It is
// on disk when Load returns, without having been logged, so nothing may refer to
// the table before.
func (s *Storage) Load(table string, fill func(add func(data []byte) error) error) (err error) {
	if err := s.DropTable(table); err != nil { // what a crash may have left
		return err
	}
	f, err := os.Create(s.tablePath(table))
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, f.Close(), os.Remove(f.Name()))
		}
	}()
	out := bufio.NewWriterSize(f, 1<<20)
	page := make([]byte, s.pageSize)
	initPage(page)
	err = fill(func(data []byte) error {
		_, err := insertTuple(page, data)
		if !errors.Is(err, ErrNoSpace) {
			return err
		}
		if _, err := out.Write(page); err != nil {
			return err
		}
		clear(page)
		initPage(page)
		if _, err = insertTuple(page, data); errors.Is(err, ErrNoSpace) {
			return fmt.Errorf("record of %d bytes does not fit in a %d-byte page", len(data), s.pageSize)
		}
		return err
	})
	if err != nil {
		return err
	}
	if _, err := out.Write(page); err != nil {
		return err
	}
	// The rows may come from transactions of which the log on disk knows nothing
	// yet. After a crash their IDs would be used again.
	if err := errors.Join(out.Flush(), s.flushLog(), f.Sync()); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if dir, err := os.Open(filepath.Dir(f.Name())); err == nil { // not possible on every system
		_ = dir.Sync()
		_ = dir.Close()
	}
	return nil
}
