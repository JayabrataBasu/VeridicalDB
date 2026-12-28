package storage

import (
	"errors"
	"fmt"
	"io"
	"path/filepath"
)

// LockFileName is the file that marks a data directory as in use.
const LockFileName = "veridicaldb.lock"

// ErrDirInUse is returned by LockDir when the directory is already locked.
var ErrDirInUse = errors.New("data directory is in use by another VeridicalDB process")

// LockDir claims a data directory until the result is closed or the process
// ends, however it ends. The lock belongs to an open file, so a lock file left
// behind means nothing.
func LockDir(dir string) (io.Closer, error) {
	lock, err := lockFile(filepath.Join(dir, LockFileName))
	if errors.Is(err, ErrDirInUse) {
		return nil, fmt.Errorf("%w: %s", err, dir)
	}
	if err != nil {
		return nil, fmt.Errorf("lock data directory: %w", err)
	}
	return lock, nil
}
