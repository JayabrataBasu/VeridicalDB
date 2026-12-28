package exec

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/planner"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// Indexes hold an entry for every stored version of a row, not just the current
// one: an older snapshot may still see a deleted version, and its delete may be
// rolled back. Readers check each row they are led to. VACUUM removes the
// entries together with the versions.

// qualify returns the name a table is known by in the index, trigger and
// privilege catalogs.
func (e *MVCCExecutor) qualify(tableName string) string {
	return qualifyTable(e.mtm.Catalog(), tableName)
}

func qualifyTable(cat *catalog.Catalog, tableName string) string {
	if meta, err := cat.GetTable(tableName); err == nil {
		return meta.QualifiedName()
	}
	return catalog.Qualify(cat.Database(), tableName)
}

// ListIndexes returns the indexes on the tables of the current database, by
// table and name. Their names are as used in SQL.
func (s *Session) ListIndexes() []btree.IndexMeta {
	if s.executor.indexMgr == nil {
		return nil
	}
	var indexes []btree.IndexMeta
	for _, table := range s.Catalog().ListTables() {
		of := s.executor.indexMgr.ListIndexes(s.executor.qualify(table))
		slices.SortFunc(of, func(a, b *btree.IndexMeta) int { return strings.Compare(a.Name, b.Name) })
		for _, idx := range of {
			_, name := catalog.SplitQualified(idx.Name)
			indexes = append(indexes, btree.IndexMeta{
				Name: name, TableName: table, Columns: idx.Columns, Unique: idx.Unique, Type: idx.Type,
			})
		}
	}
	return indexes
}

// addIndexEntries adds a newly stored row to its table's indexes and enforces
// the unique ones.
func (e *MVCCExecutor) addIndexEntries(meta *catalog.TableMeta, rid storage.RID, values []catalog.Value, tx *txn.Transaction) error {
	if e.indexMgr == nil {
		return nil
	}
	for _, idx := range e.indexMgr.ListIndexes(meta.QualifiedName()) {
		key, err := indexKey(idx.Columns, values, meta.Schema)
		if err != nil {
			return fmt.Errorf("build key for index %s: %w", idx.Name, err)
		}
		// Add before checking. Of two transactions inserting the same key at
		// once, at least one then finds the other's entry.
		if err := e.indexMgr.AddEntry(idx.Name, key, rid); err != nil {
			return fmt.Errorf("insert into index %s: %w", idx.Name, err)
		}
		if idx.Unique {
			if err := e.checkUniqueIndex(idx, meta, key, rid, values, tx); err != nil {
				return err
			}
		}
	}
	return nil
}

// checkUniqueIndex returns an error if a row other than the one at rid has the
// same key and is, or may become, live. NULLs are never equal.
func (e *MVCCExecutor) checkUniqueIndex(idx *btree.IndexMeta, meta *catalog.TableMeta, key []byte, rid storage.RID, values []catalog.Value, tx *txn.Transaction) error {
	if hasNull(idx.Columns, values, meta.Schema) {
		return nil
	}
	others, err := e.indexMgr.SearchAll(idx.Name, key)
	if err != nil {
		return err
	}
	for _, other := range others {
		if other.Page == rid.Page && other.Slot == rid.Slot {
			continue
		}
		row, err := e.mtm.FetchWithMVCC(meta.Name, other)
		if err != nil {
			if errors.Is(err, storage.ErrEmptySlot) {
				continue // removed by a VACUUM since the search
			}
			return err
		}
		if mayBeLive(e.mtm.TxnManager(), row.Header, tx.ID) && !hasNull(idx.Columns, row.Values, meta.Schema) {
			return duplicateKey(idx)
		}
	}
	return nil
}

func duplicateKey(idx *btree.IndexMeta) error {
	_, name := catalog.SplitQualified(idx.Name)
	return fmt.Errorf("duplicate key value violates unique index %q", name)
}

// mayBeLive reports whether a row version is current for transaction self, or
// could be once the transactions now running finish.
func mayBeLive(mgr *txn.Manager, h *txn.MVCCHeader, self txn.TxID) bool {
	if mgr.GetState(h.XMin) == txn.TxAborted {
		return false
	}
	switch h.XMax {
	case txn.InvalidTxID:
		return true
	case self, h.XMin: // deleted by us, or by the transaction that inserted it
		return false
	}
	return mgr.GetState(h.XMax) != txn.TxCommitted
}

func hasNull(columns []string, values []catalog.Value, schema *catalog.Schema) bool {
	for _, name := range columns {
		if _, i := schema.ColumnByName(name); i >= 0 && i < len(values) && values[i].IsNull {
			return true
		}
	}
	return false
}

// indexKey builds the key of a row in an index on the given columns.
func indexKey(columns []string, values []catalog.Value, schema *catalog.Schema) ([]byte, error) {
	parts := make([][]byte, len(columns))
	for i, name := range columns {
		col, pos := schema.ColumnByName(name)
		if col == nil {
			return nil, fmt.Errorf("unknown column: %s", name)
		}
		part, err := planner.EncodeValueForIndex(values[pos])
		if err != nil {
			return nil, err
		}
		parts[i] = part
	}
	if len(parts) == 1 {
		return parts[0], nil
	}
	return btree.EncodeCompositeKey(parts...), nil
}

// createIndex creates an index and fills it. Existing rows are checked for
// duplicates as tx sees them, or as a new transaction would if it is nil.
func (e *MVCCExecutor) createIndex(meta *catalog.TableMeta, name string, columns []string, unique bool, tx *txn.Transaction) error {
	if e.indexMgr == nil {
		return fmt.Errorf("index manager not configured")
	}
	for _, column := range columns {
		col, _ := meta.Schema.ColumnByName(column)
		if col == nil {
			return fmt.Errorf("column '%s' not found in table '%s'", column, meta.Name)
		}
		switch col.Type {
		case catalog.TypeInt32, catalog.TypeInt64, catalog.TypeBool, catalog.TypeText,
			catalog.TypeFloat64, catalog.TypeDate, catalog.TypeTimestamp:
		default:
			return fmt.Errorf("column '%s' cannot be indexed: type %s is not supported", column, col.Type)
		}
	}
	idx := &btree.IndexMeta{
		Name:      catalog.Qualify(meta.Database, name),
		TableName: meta.QualifiedName(),
		Columns:   columns,
		Unique:    unique,
	}
	if err := e.indexMgr.CreateIndex(*idx); err != nil {
		return fmt.Errorf("create index: %w", err)
	}
	if tx == nil {
		tx = e.mtm.TxnManager().Begin()
		defer func() { _ = e.mtm.TxnManager().Abort(tx.ID) }()
	}
	if err := fillIndex(e.mtm, e.indexMgr, idx, meta, tx); err != nil {
		return errors.Join(fmt.Errorf("populate index: %w", err), e.indexMgr.DropIndex(idx.Name))
	}
	return nil
}

// findDuplicate returns an error if two rows that are or may become current
// have the same value in column i.
func (e *MVCCExecutor) findDuplicate(meta *catalog.TableMeta, i int) error {
	seen := make(map[string]bool)
	return e.mtm.ScanVersions(meta.Name, func(row *catalog.MVCCRow) (bool, error) {
		if row.Values[i].IsNull || !mayBeLive(e.mtm.TxnManager(), row.Header, txn.InvalidTxID) {
			return true, nil
		}
		key := rowKey(row.Values[i : i+1])
		if seen[key] {
			return false, fmt.Errorf("column %q has duplicate values", meta.Columns[i].Name)
		}
		seen[key] = true
		return true, nil
	})
}

// fillIndex adds every stored row version to an empty index. If tx is given and
// the index is unique, duplicate keys are an error.
func fillIndex(mtm *catalog.MVCCTableManager, idxMgr *btree.IndexManager, idx *btree.IndexMeta, meta *catalog.TableMeta, tx *txn.Transaction) error {
	seen := make(map[string]bool)
	return mtm.ForDatabase(meta.Database).ScanVersions(meta.Name, func(row *catalog.MVCCRow) (bool, error) {
		key, err := indexKey(idx.Columns, row.Values, meta.Schema)
		if err != nil {
			return false, err
		}
		if tx != nil && idx.Unique && !hasNull(idx.Columns, row.Values, meta.Schema) && mayBeLive(mtm.TxnManager(), row.Header, tx.ID) {
			if seen[string(key)] {
				return false, duplicateKey(idx)
			}
			seen[string(key)] = true
		}
		return true, idxMgr.AddEntry(idx.Name, key, row.RID)
	})
}

// RebuildIndexes recreates every index from its table. Index pages are not
// logged, so this is needed after a crash. An index that cannot be rebuilt is
// dropped and reported through warn, since using it would give wrong results.
func RebuildIndexes(mtm *catalog.MVCCTableManager, idxMgr *btree.IndexManager, warn func(index string, err error)) error {
	tables := make(map[string]*catalog.TableMeta)
	for _, meta := range mtm.Catalog().AllTables() {
		tables[meta.QualifiedName()] = meta
	}
	for _, idx := range idxMgr.ListIndexes("") {
		meta, ok := tables[idx.TableName]
		var err error
		if !ok {
			err = fmt.Errorf("table %q does not exist", idx.TableName)
		} else if err = idxMgr.Reset(idx.Name); err == nil {
			err = fillIndex(mtm, idxMgr, idx, meta, nil)
		}
		if err != nil {
			warn(idx.Name, err)
			if err := idxMgr.DropIndex(idx.Name); err != nil {
				return err
			}
		}
	}
	return nil
}
