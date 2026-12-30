package exec

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/planner"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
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

func indexable(t catalog.DataType) bool {
	switch t {
	case catalog.TypeInt32, catalog.TypeInt64, catalog.TypeBool, catalog.TypeText,
		catalog.TypeFloat64, catalog.TypeDate, catalog.TypeTimestamp, catalog.TypeTimestampTZ,
		catalog.TypeDecimal, catalog.TypeUUID, catalog.TypeBytes:
		return true
	}
	return false
}

// findIndex resolves an index name in the current database, or returns nil.
func (e *MVCCExecutor) findIndex(name string) *btree.IndexMeta {
	database := e.mtm.Catalog().Database()
	for _, qualified := range []string{catalog.Qualify(database, name), name} {
		if idx, err := e.indexMgr.GetIndex(qualified); err == nil {
			return idx
		}
	}
	for _, idx := range e.indexMgr.ListIndexes("") {
		if db, n := catalog.SplitQualified(idx.Name); (db == database || db == "") && strings.EqualFold(n, name) {
			return idx
		}
	}
	return nil
}

// createIndex creates an index and fills it. Existing rows are checked for
// duplicates as tx sees them, or as a new transaction would if it is nil.
func (e *MVCCExecutor) createIndex(meta *catalog.TableMeta, name string, columns []string, unique, constraint bool, tx *txn.Transaction) error {
	if e.indexMgr == nil {
		return fmt.Errorf("index manager not configured")
	}
	names := make([]string, len(columns))
	for i, column := range columns {
		col, _ := meta.Schema.ColumnByName(column)
		if col == nil {
			return sqlstate.Errorf(sqlstate.UndefinedColumn, "column '%s' not found in table '%s'", column, meta.Name)
		}
		if !indexable(col.Type) {
			return sqlstate.Errorf(sqlstate.FeatureNotSupported, "column '%s' cannot be indexed: type %s is not supported", column, col.Type)
		}
		names[i] = col.Name
	}
	if e.findIndex(name) != nil {
		return sqlstate.Errorf(sqlstate.DuplicateTable, "index %q already exists", name)
	}
	idx := &btree.IndexMeta{
		Name:       catalog.Qualify(meta.Database, name),
		TableName:  meta.QualifiedName(),
		Columns:    names,
		Unique:     unique,
		Constraint: constraint,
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

// createKeyIndex creates the index of a constraint, so that finding duplicates
// does not take reading the whole table. Without a name it gets the usual one.
// It does nothing if a column has a type that cannot be indexed.
func createKeyIndex(mtm *catalog.MVCCTableManager, idxMgr *btree.IndexManager, meta *catalog.TableMeta, name string, columns []string, tx *txn.Transaction) error {
	e := &MVCCExecutor{mtm: mtm.ForDatabase(meta.Database), indexMgr: idxMgr}
	for _, column := range columns {
		if col, _ := meta.Schema.ColumnByName(column); col == nil || !indexable(col.Type) {
			return nil
		}
	}
	for _, idx := range idxMgr.ListIndexes(meta.QualifiedName()) {
		if idx.Constraint && sameColumns(idx.Columns, columns) {
			return nil
		}
	}
	if name == "" {
		base := meta.Name + "_pkey"
		if primary := columnNames(meta, primaryKey(meta)); !sameColumns(primary, columns) {
			base = meta.Name + "_" + strings.Join(columns, "_") + "_key"
		}
		name = base
		for n := 1; e.findIndex(name) != nil; n++ { // of a table that had this name before
			name = fmt.Sprintf("%s%d", base, n)
		}
	}
	return e.createIndex(meta, name, columns, true, true, tx)
}

// ensureKeyIndexes creates the indexes of a table's constraints that are
// missing.
func ensureKeyIndexes(mtm *catalog.MVCCTableManager, idxMgr *btree.IndexManager, meta *catalog.TableMeta) error {
	var keys [][]string
	if primary := primaryKey(meta); primary != nil {
		keys = append(keys, columnNames(meta, primary))
	}
	for _, col := range meta.Columns {
		if col.Unique {
			keys = append(keys, []string{col.Name})
		}
	}
	for _, key := range keys {
		if err := createKeyIndex(mtm, idxMgr, meta, "", key, nil); err != nil {
			return err
		}
	}
	return nil
}

// EnsureKeyIndexes gives every table the indexes of its constraints. Tables of
// older versions have none. One that cannot be created is reported through
// warn; its constraint is then checked by reading the table.
func EnsureKeyIndexes(mtm *catalog.MVCCTableManager, idxMgr *btree.IndexManager, warn func(table string, err error)) {
	for _, meta := range mtm.Catalog().AllTables() {
		if err := ensureKeyIndexes(mtm, idxMgr, meta); err != nil {
			warn(meta.QualifiedName(), err)
		}
	}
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
				_, name := catalog.SplitQualified(idx.Name)
				return false, duplicateKey(name)
			}
			seen[string(key)] = true
		}
		return true, idxMgr.AddEntry(idx.Name, key, row.RID)
	})
}

// refillIndexes makes the indexes of a table anew after its rows have moved. One
// that fails is dropped, since using it would give wrong results.
func refillIndexes(mtm *catalog.MVCCTableManager, idxMgr *btree.IndexManager, meta *catalog.TableMeta) error {
	var errs []error
	for _, idx := range idxMgr.ListIndexes(meta.QualifiedName()) {
		err := idxMgr.Reset(idx.Name)
		if err == nil {
			err = fillIndex(mtm, idxMgr, idx, meta, nil)
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("index %s was dropped: %w", idx.Name, err), idxMgr.DropIndex(idx.Name))
		}
	}
	return errors.Join(errs...)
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
