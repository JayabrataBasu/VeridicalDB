package exec

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/parse"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// Storing rows: constraints, triggers and indexes. Whether a row may be stored
// does not depend on the snapshot of the transaction, since another one may
// have stored a duplicate since. If it depends on a transaction that is still
// running, the statement fails with a txn.BusyError; see Session.runStatement.

// uniqueKey is a primary key, a UNIQUE constraint or a unique index.
type uniqueKey struct {
	name    string
	columns []int
	primary bool
}

// tableWriter changes the rows of one table for one statement.
type tableWriter struct {
	e       *MVCCExecutor
	mtm     *catalog.MVCCTableManager // of the table's database
	meta    *catalog.TableMeta
	tx      *txn.Transaction
	keys    []uniqueKey
	indexes []*btree.IndexMeta
	changes []rowChange
	fkeys   bool // whether changes are needed for foreign keys
	refs    []referencingKey
}

// rowChange is a row before and after; either may be nil.
type rowChange struct{ old, new []catalog.Value }

func (e *MVCCExecutor) newWriter(meta *catalog.TableMeta, tx *txn.Transaction) *tableWriter {
	w := &tableWriter{e: e, meta: meta, tx: tx, mtm: e.mtm.ForDatabase(meta.Database)}
	w.keys = e.uniqueKeys(meta)
	if e.indexMgr != nil {
		w.indexes = e.indexMgr.ListIndexes(meta.QualifiedName())
	}
	w.refs = e.referencingKeys(meta)
	w.fkeys = len(meta.ForeignKeys) > 0 || len(w.refs) > 0
	return w
}

// uniqueKeys returns everything that must be unique in a table.
func (e *MVCCExecutor) uniqueKeys(meta *catalog.TableMeta) []uniqueKey {
	var keys []uniqueKey
	add := func(key uniqueKey) {
		if !slices.ContainsFunc(keys, func(k uniqueKey) bool { return sameSet(k.columns, key.columns) }) {
			keys = append(keys, key)
		}
	}
	if e.indexMgr != nil { // first, for their names
		indexes := e.indexMgr.ListIndexes(meta.QualifiedName())
		slices.SortFunc(indexes, func(a, b *btree.IndexMeta) int {
			if a.Constraint != b.Constraint {
				if a.Constraint {
					return -1
				}
				return 1
			}
			return strings.Compare(a.Name, b.Name)
		})
		for _, idx := range indexes {
			if columns := positions(meta, idx.Columns); idx.Unique && columns != nil {
				_, name := catalog.SplitQualified(idx.Name)
				add(uniqueKey{name: name, columns: columns})
			}
		}
	}
	if primary := primaryKey(meta); primary != nil {
		add(uniqueKey{name: meta.Name + "_pkey", columns: primary})
		for i := range keys {
			keys[i].primary = sameSet(keys[i].columns, primary)
		}
	}
	for i, col := range meta.Columns {
		if col.Unique {
			add(uniqueKey{name: meta.Name + "_" + col.Name + "_key", columns: []int{i}})
		}
	}
	return keys
}

func primaryKey(meta *catalog.TableMeta) []int {
	var columns []int
	for i, col := range meta.Columns {
		if col.PrimaryKey {
			columns = append(columns, i)
		}
	}
	return columns
}

func sameSet(a, b []int) bool {
	return len(a) == len(b) && !slices.ContainsFunc(a, func(i int) bool { return !slices.Contains(b, i) })
}

// positions returns the positions of columns, or nil if there is one missing.
func positions(meta *catalog.TableMeta, names []string) []int {
	columns := make([]int, len(names))
	for i, name := range names {
		if _, columns[i] = meta.Schema.ColumnByName(name); columns[i] < 0 {
			return nil
		}
	}
	return columns
}

func columnNames(meta *catalog.TableMeta, columns []int) []string {
	names := make([]string, len(columns))
	for i, c := range columns {
		names[i] = meta.Columns[c].Name
	}
	return names
}

// pick returns some of the values of a row, and whether none of them is NULL.
func pick(row []catalog.Value, columns []int) ([]catalog.Value, bool) {
	values := make([]catalog.Value, len(columns))
	complete := true
	for i, c := range columns {
		values[i] = row[c]
		complete = complete && !row[c].IsNull
	}
	return values, complete
}

// conflictKeys returns the keys that an ON CONFLICT clause is about.
func (w *tableWriter) conflictKeys(c *ast.OnConflictClause) ([]uniqueKey, error) {
	switch {
	case c.Constraint != "":
		for _, key := range w.keys {
			if strings.EqualFold(key.name, c.Constraint) {
				return []uniqueKey{key}, nil
			}
		}
		return nil, sqlstate.Errorf(sqlstate.UndefinedObject, "unique constraint %q of table %q does not exist", c.Constraint, w.meta.Name)
	case len(c.ConflictColumns) > 0:
		columns := positions(w.meta, c.ConflictColumns)
		if columns == nil {
			return nil, sqlstate.Errorf(sqlstate.UndefinedColumn, "unknown column in ON CONFLICT: %s", strings.Join(c.ConflictColumns, ", "))
		}
		for _, key := range w.keys {
			if sameSet(key.columns, columns) {
				return []uniqueKey{key}, nil
			}
		}
		return nil, sqlstate.Errorf("42P10", "there is no unique constraint on the columns in ON CONFLICT: %s", strings.Join(c.ConflictColumns, ", "))
	case !c.DoNothing:
		for _, key := range w.keys {
			if key.primary {
				return []uniqueKey{key}, nil
			}
		}
		return nil, sqlstate.Errorf(sqlstate.SyntaxError, "ON CONFLICT DO UPDATE needs the columns that conflict")
	}
	return w.keys, nil
}

// versions calls fn for every stored version of the rows whose values in some
// columns are one of keys. Versions whose insert was undone are left out.
func (e *MVCCExecutor) versions(meta *catalog.TableMeta, columns []int, keys [][]catalog.Value, fn func(row *catalog.MVCCRow) (bool, error)) error {
	if len(keys) == 0 {
		return nil
	}
	wanted := make(map[string]bool, len(keys))
	for _, key := range keys {
		wanted[rowKey(key)] = true
	}
	matching := func(row *catalog.MVCCRow) (bool, error) {
		values, complete := pick(row.Values, columns)
		if !complete || !wanted[rowKey(values)] {
			return true, nil
		}
		return fn(row)
	}
	idx := e.indexFor(meta, columnNames(meta, columns))
	if idx == nil {
		return e.mtm.ForDatabase(meta.Database).ScanVersions(meta.Name, matching)
	}
	done := make(map[string]bool, len(keys))
	for _, key := range keys {
		if k := rowKey(key); done[k] {
			continue
		} else {
			done[k] = true
		}
		full := make([]catalog.Value, len(meta.Columns))
		for i, c := range columns {
			full[c] = key[i]
		}
		encoded, err := indexKey(idx.Columns, full, meta.Schema)
		if err != nil {
			return err
		}
		rids, err := e.indexMgr.SearchAll(idx.Name, encoded)
		if err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
			return err
		}
		for _, rid := range rids {
			row, err := e.fetchVersion(meta, rid)
			if err != nil {
				return err
			}
			if row == nil || e.mtm.TxnManager().GetState(row.Header.XMin) == txn.TxAborted {
				continue
			}
			if cont, err := matching(row); err != nil || !cont {
				return err
			}
		}
	}
	return nil
}

// pending returns the other running transaction that decides whether a row
// version that may be live is, or InvalidTxID if there is none.
func pending(mgr *txn.Manager, h *txn.MVCCHeader, self txn.TxID) txn.TxID {
	for _, id := range []txn.TxID{h.XMin, h.XMax} {
		if id != txn.InvalidTxID && id != self && mgr.GetState(id) == txn.TxInProgress {
			return id
		}
	}
	return txn.InvalidTxID
}

// conflict returns a row other than the one at except that has the same values
// in one of the keys, or nil.
func (w *tableWriter) conflict(keys []uniqueKey, values []catalog.Value, except storage.RID) (*catalog.MVCCRow, *uniqueKey, error) {
	mgr := w.mtm.TxnManager()
	for i, key := range keys {
		of, complete := pick(values, key.columns)
		if !complete {
			continue // NULLs are never equal
		}
		var found *catalog.MVCCRow
		busy := txn.InvalidTxID
		err := w.e.versions(w.meta, key.columns, [][]catalog.Value{of}, func(row *catalog.MVCCRow) (bool, error) {
			if row.RID == except || !mayBeLive(mgr, row.Header, w.tx.ID) {
				return true, nil
			}
			if id := pending(mgr, row.Header, w.tx.ID); id != txn.InvalidTxID {
				busy = id
				return true, nil
			}
			found = row
			return false, nil
		})
		switch {
		case err != nil:
			return nil, nil, err
		case found != nil:
			return found, &keys[i], nil
		case busy != txn.InvalidTxID:
			return nil, nil, &txn.BusyError{With: busy}
		}
	}
	return nil, nil, nil
}

// storedExpr parses an expression kept in the catalog, once per statement.
func (e *MVCCExecutor) storedExpr(text string) (ast.Expression, error) {
	if expr, ok := e.cache.exprs[text]; ok {
		return expr, nil
	}
	expr, err := parse.NewParser(text).ParseExpression()
	if err == nil {
		e.cache.exprs[text] = expr
	}
	return expr, err
}

// check checks the constraints of a row that concern no other row.
func (w *tableWriter) check(values []catalog.Value) error {
	if err := w.meta.Schema.Validate(values); err != nil {
		return err
	}
	for i, col := range w.meta.Columns {
		if col.Type == catalog.TypeDecimal || col.Type == catalog.TypeInt32 {
			v, err := fit(values[i], col.Type, col.Length)
			if err != nil {
				return fmt.Errorf("column %s: %w", col.Name, err)
			}
			values[i] = v
		}
		if col.Type == catalog.TypeText && col.Length > 0 && !values[i].IsNull {
			if n := utf8.RuneCountInString(values[i].Text); n > col.Length {
				return sqlstate.Errorf(sqlstate.StringTooLong, "value too long for type VARCHAR(%d) of column %s: got %d characters", col.Length, col.Name, n)
			}
		}
	}
	for _, col := range w.meta.Columns {
		for _, check := range col.Checks {
			expr, err := w.e.storedExpr(check.Expr)
			if err != nil {
				return fmt.Errorf("invalid CHECK constraint %q: %w", check.Name, err)
			}
			v, err := w.e.evalExpr(expr, w.meta.Schema, values, w.tx)
			if err == nil {
				v, err = asCondition(v)
			}
			if err != nil {
				return fmt.Errorf("error evaluating CHECK constraint %q: %w", check.Name, err)
			}
			// Only a condition that is false is a violation, not one on NULL.
			if !v.IsNull && !v.Bool {
				return sqlstate.Errorf(sqlstate.CheckViolation, "new row for relation %q violates check constraint %q", w.meta.Name, check.Name)
			}
		}
	}
	return nil
}

// insert stores a new row, unless it conflicts with one that has the same
// values in one of onConflict, which it then returns.
func (w *tableWriter) insert(values []catalog.Value, onConflict []uniqueKey) (*catalog.MVCCRow, error) {
	if err := w.fire(catalog.TriggerBefore, catalog.TriggerInsert, nil, values); err != nil {
		return nil, err
	}
	if err := w.check(values); err != nil {
		return nil, err
	}
	if row, err := w.store(values, storage.RID{}, onConflict); err != nil || row != nil {
		return row, err
	}
	w.changes = append(w.changes, rowChange{new: values})
	return nil, w.fire(catalog.TriggerAfter, catalog.TriggerInsert, nil, values)
}

func (w *tableWriter) update(rid storage.RID, old, values []catalog.Value) error {
	if err := w.fire(catalog.TriggerBefore, catalog.TriggerUpdate, old, values); err != nil {
		return err
	}
	if err := w.check(values); err != nil {
		return err
	}
	if _, err := w.store(values, rid, nil); err != nil {
		return err
	}
	w.changes = append(w.changes, rowChange{old, values})
	return w.fire(catalog.TriggerAfter, catalog.TriggerUpdate, old, values)
}

func (w *tableWriter) delete(rid storage.RID, old []catalog.Value) error {
	if err := w.fire(catalog.TriggerBefore, catalog.TriggerDelete, old, nil); err != nil {
		return err
	}
	if err := w.mtm.MarkDeleted(rid, w.tx); err != nil {
		return fmt.Errorf("delete failed: %w", err)
	}
	w.e.countRows("delete", 1)
	w.changes = append(w.changes, rowChange{old: old})
	return w.fire(catalog.TriggerAfter, catalog.TriggerDelete, old, nil)
}

// store writes a row and its index entries. If replaces is not zero, the row is
// a new version of the one there, which is deleted.
func (w *tableWriter) store(values []catalog.Value, replaces storage.RID, onConflict []uniqueKey) (*catalog.MVCCRow, error) {
	if len(w.keys) > 0 {
		// Otherwise two transactions could both check, then both insert.
		defer w.mtm.LockInserts(w.meta)()
	}
	op := "insert"
	if replaces != (storage.RID{}) {
		// First, since a row that is gone may have a successor with its key.
		op = "update"
		if err := w.mtm.MarkDeleted(replaces, w.tx); err != nil {
			return nil, fmt.Errorf("update failed: %w", err)
		}
	}
	if row, _, err := w.conflict(onConflict, values, replaces); err != nil || row != nil {
		return row, err
	}
	if row, key, err := w.conflict(w.keys, values, replaces); err != nil {
		return nil, err
	} else if row != nil {
		return nil, duplicateKey(key.name)
	}
	rid, err := w.mtm.Insert(w.meta.Name, values, w.tx)
	if err != nil {
		return nil, err
	}
	w.e.countRows(op, 1)
	for i, col := range w.meta.Columns {
		if col.AutoIncrement && !values[i].IsNull {
			if err := w.mtm.RaiseID(w.meta, i, values[i]); err != nil {
				return nil, err
			}
		}
	}
	for _, idx := range w.indexes {
		key, err := indexKey(idx.Columns, values, w.meta.Schema)
		if err != nil {
			return nil, fmt.Errorf("build key for index %s: %w", idx.Name, err)
		}
		if err := w.e.indexMgr.AddEntry(idx.Name, key, rid); err != nil {
			return nil, fmt.Errorf("insert into index %s: %w", idx.Name, err)
		}
	}
	return nil, nil
}

func duplicateKey(name string) error {
	return sqlstate.Errorf(sqlstate.UniqueViolation, "duplicate key value violates unique constraint %q", name)
}

func (e *MVCCExecutor) countRows(op string, n int) {
	if e.session != nil && e.session.activity != nil {
		e.session.activity.RecordRowOp(op, int64(n))
	}
}

// nextID returns the next value of an AUTO_INCREMENT column.
func (e *MVCCExecutor) nextID(meta *catalog.TableMeta, column int) (catalog.Value, error) {
	id, err := e.mtm.ForDatabase(meta.Database).NextID(meta, column)
	if err != nil {
		return catalog.Value{}, err
	}
	v, err := coerceValueMVCC(catalog.NewInt64(id), meta.Columns[column].Type)
	if err != nil {
		return v, sqlstate.Errorf("2200H", "column %s has reached its largest value", meta.Columns[column].Name)
	}
	e.tookSerial(meta, meta.Columns[column], id)
	return v, nil
}

// finish checks the foreign keys of the changed rows and those that refer to
// them, after all changes of the statement, and carries out ON DELETE actions.
func (w *tableWriter) finish(events ...catalog.TriggerEvent) error {
	if err := w.checkForeignKeys(); err != nil {
		return err
	}
	for _, event := range events {
		if err := w.fireStatement(catalog.TriggerAfter, event); err != nil {
			return err
		}
	}
	return nil
}

func (w *tableWriter) checkForeignKeys() error {
	if !w.fkeys {
		return nil
	}
	for _, fk := range w.meta.ForeignKeys {
		if err := w.checkParents(fk); err != nil {
			return err
		}
	}
	for _, ref := range w.refs {
		if err := w.checkChildren(ref); err != nil {
			return err
		}
	}
	return nil
}

// parent returns the table a foreign key refers to, and the positions of the
// columns on both sides.
func (e *MVCCExecutor) parent(table *catalog.TableMeta, fk catalog.ForeignKey) (parent *catalog.TableMeta, own, theirs []int, err error) {
	if parent, err = e.mtm.Catalog().ForDatabase(table.Database).GetTable(fk.RefTable); err != nil {
		return nil, nil, nil, fmt.Errorf("foreign key of table %q: %w", table.Name, err)
	}
	own, theirs = positions(table, fk.Columns), positions(parent, fk.RefColumns)
	if len(fk.RefColumns) == 0 {
		theirs = primaryKey(parent)
	}
	if own == nil || len(own) != len(theirs) {
		return nil, nil, nil, fmt.Errorf("foreign key %q of table %q does not match the columns of the tables", fkName(table.Name, fk), table.Name)
	}
	return parent, own, theirs, nil
}

// live returns which of keys belong to rows that exist, by their rowKey.
func (w *tableWriter) live(meta *catalog.TableMeta, columns []int, keys [][]catalog.Value) (map[string]bool, error) {
	mgr := w.mtm.TxnManager()
	found := make(map[string]bool)
	busy := make(map[string]txn.TxID)
	err := w.e.versions(meta, columns, keys, func(row *catalog.MVCCRow) (bool, error) {
		if !mayBeLive(mgr, row.Header, w.tx.ID) || row.Header.XMin != w.tx.ID && mgr.GetState(row.Header.XMin) != txn.TxCommitted {
			return true, nil // not there for a child, even if it is inserted now
		}
		values, _ := pick(row.Values, columns)
		if id := pending(mgr, row.Header, w.tx.ID); id == txn.InvalidTxID {
			found[rowKey(values)] = true
		} else {
			busy[rowKey(values)] = id // being deleted
		}
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	for key, id := range busy {
		if !found[key] {
			return nil, &txn.BusyError{With: id}
		}
	}
	return found, nil
}

// checkParents checks that the rows the new ones refer to exist.
func (w *tableWriter) checkParents(fk catalog.ForeignKey) error {
	parent, own, theirs, err := w.e.parent(w.meta, fk)
	if err != nil {
		return err
	}
	var keys [][]catalog.Value
	for _, c := range w.changes {
		if c.new == nil {
			continue
		}
		key, complete := pick(c.new, own)
		if !complete {
			continue // a NULL refers to nothing
		}
		if c.old != nil {
			if old, _ := pick(c.old, own); rowKey(old) == rowKey(key) {
				continue
			}
		}
		keys = append(keys, key)
	}
	// The types may differ, as in INT and BIGINT, but compare the same.
	exists, err := w.live(parent, theirs, keys)
	if err != nil {
		return err
	}
	for _, key := range keys {
		if !exists[rowKey(key)] {
			return sqlstate.Errorf(sqlstate.ForeignKeyViolation, "insert or update on table %q violates foreign key constraint %q: table %q has no row with that key",
				w.meta.Name, fkName(w.meta.Name, fk), parent.Name)
		}
	}
	return nil
}

// checkChildren deals with the rows that refer to one that is gone, or has
// another key now.
func (w *tableWriter) checkChildren(ref referencingKey) error {
	_, own, theirs, err := w.e.parent(ref.table, ref.key)
	if err != nil {
		return err
	}
	var gone [][]catalog.Value
	moved := make(map[string][]catalog.Value) // to which key, or nil if deleted
	for _, c := range w.changes {
		if c.old == nil {
			continue
		}
		key, complete := pick(c.old, theirs)
		if !complete {
			continue
		}
		if c.new == nil {
			moved[rowKey(key)] = nil
		} else {
			now, _ := pick(c.new, theirs)
			if rowKey(now) == rowKey(key) {
				continue
			}
			moved[rowKey(key)] = now
		}
		gone = append(gone, key)
	}
	mgr := w.mtm.TxnManager()
	var children []*catalog.MVCCRow
	err = w.e.versions(ref.table, own, gone, func(row *catalog.MVCCRow) (bool, error) {
		if mayBeLive(mgr, row.Header, w.tx.ID) {
			if id := pending(mgr, row.Header, w.tx.ID); id != txn.InvalidTxID {
				return false, &txn.BusyError{With: id}
			}
			children = append(children, row)
		}
		return true, nil
	})
	if err != nil || len(children) == 0 {
		return err
	}
	exists, err := w.live(w.meta, theirs, gone) // the statement may have given the key to another row
	if err != nil {
		return err
	}
	action := w.e.newWriter(ref.table, w.tx)
	for _, child := range children {
		key, _ := pick(child.Values, own)
		now := moved[rowKey(key)]
		what := ref.key.OnUpdate
		if now == nil {
			what = ref.key.OnDelete
		}
		switch {
		case what != "CASCADE" && exists[rowKey(key)] || what == "CASCADE" && now == nil && exists[rowKey(key)]:
			continue
		case what == "CASCADE" && now == nil:
			err = action.delete(child.RID, child.Values)
		case what != "":
			changed := slices.Clone(child.Values)
			for n, i := range own {
				changed[i] = catalog.Null(changed[i].Type)
				if what == "CASCADE" {
					if changed[i], err = coerceValueMVCC(now[n], ref.table.Columns[i].Type); err != nil {
						return err
					}
				}
			}
			err = action.update(child.RID, child.Values, changed)
		default:
			return sqlstate.Errorf(sqlstate.ForeignKeyViolation, "update or delete on table %q violates foreign key constraint %q: table %q has a row that refers to it",
				w.meta.Name, fkName(ref.table.Name, ref.key), ref.table.Name)
		}
		if err != nil && !errors.Is(err, errRowSkipped) {
			return err
		}
	}
	return action.finish()
}
