package catalog

import "sync"

// sequence gives out the values of an AUTO_INCREMENT column. All sessions share
// it, so no two get the same value, whatever becomes of their transactions.
type sequence struct {
	mu     sync.Mutex
	loaded bool
	last   int64
}

type sequenceKey struct {
	table  string // storage name
	column string // its name does not change while a statement runs
}

func (m *MVCCTableManager) sequence(meta *TableMeta, column int) (*sequence, error) {
	v, _ := m.tm.sequences.LoadOrStore(sequenceKey{meta.StorageName(), meta.Columns[column].Name}, new(sequence))
	seq := v.(*sequence)
	seq.mu.Lock()
	if seq.loaded {
		return seq, nil
	}
	// Deleted rows count too: what refers to them must not get a new meaning.
	last := meta.Columns[column].LastID
	err := m.ScanVersions(meta.Name, func(row *MVCCRow) (bool, error) {
		if v := row.Values[column]; !v.IsNull {
			last = max(last, v.integer())
		}
		return true, nil
	})
	if err != nil {
		seq.mu.Unlock()
		return nil, err
	}
	seq.last, seq.loaded = last, true
	return seq, nil
}

// NextID returns a value for an AUTO_INCREMENT column that no row has had.
func (m *MVCCTableManager) NextID(meta *TableMeta, column int) (int64, error) {
	seq, err := m.sequence(meta, column)
	if err != nil {
		return 0, err
	}
	defer seq.mu.Unlock()
	seq.last++
	return seq.last, nil
}

// RaiseID makes the values given out later greater than v.
func (m *MVCCTableManager) RaiseID(meta *TableMeta, column int, v Value) error {
	seq, err := m.sequence(meta, column)
	if err != nil {
		return err
	}
	defer seq.mu.Unlock()
	seq.last = max(seq.last, v.integer())
	return nil
}

// LastID returns the greatest value that an AUTO_INCREMENT column had.
func (m *MVCCTableManager) LastID(meta *TableMeta, column int) (int64, error) {
	seq, err := m.sequence(meta, column)
	if err != nil {
		return 0, err
	}
	defer seq.mu.Unlock()
	return seq.last, nil
}

// SaveIDs stores the last values of a table's AUTO_INCREMENT columns in the
// catalog. It is needed before rows are removed for good, from which they could
// no longer be found out after a restart.
func (m *MVCCTableManager) SaveIDs(meta *TableMeta) error {
	last := make(map[int]int64)
	for i, col := range meta.Columns {
		if !col.AutoIncrement {
			continue
		}
		seq, err := m.sequence(meta, i)
		if err != nil {
			return err
		}
		if seq.last > col.LastID {
			last[i] = seq.last
		}
		seq.mu.Unlock()
	}
	if len(last) == 0 {
		return nil
	}
	// Rows are stored as before, so this is no schema change for the WAL.
	_, err := m.tm.catalog.AlterTable(meta.Name, func(t *TableMeta) error {
		for i, id := range last {
			t.Columns[i].LastID = id
		}
		return nil
	})
	return err
}
