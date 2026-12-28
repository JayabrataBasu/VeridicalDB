package wal

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// ArchiveStateFile records in the data directory how much of the log has been
// archived. While it exists, checkpoints keep the records not yet archived.
const ArchiveStateFile = "wal_archive.json"

type archiveState struct {
	ArchivedLSN LSN `json:"archived_lsn"`
}

// ArchivedLSN returns the end of the archived part of the log. It returns false
// if the log is not being archived.
func ArchivedLSN(dataDir string) (LSN, bool, error) {
	data, err := os.ReadFile(filepath.Join(dataDir, ArchiveStateFile))
	if os.IsNotExist(err) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	var state archiveState
	if err := json.Unmarshal(data, &state); err != nil {
		return 0, false, fmt.Errorf("%s: %w", ArchiveStateFile, err)
	}
	return state.ArchivedLSN, true, nil
}

// SetArchivedLSN records the end of the archived part of the log.
func SetArchivedLSN(dataDir string, lsn LSN) error {
	data, err := json.Marshal(archiveState{ArchivedLSN: lsn})
	if err != nil {
		return err
	}
	// Written to one side and renamed, so that the server never reads half.
	path := filepath.Join(dataDir, ArchiveStateFile)
	if err := os.WriteFile(path+".tmp", data, 0o644); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}
