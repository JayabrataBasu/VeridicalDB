package exec

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/parse"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
	"github.com/JayabrataBasu/VeridicalDB/pkg/vacuum"
)

// columnFromDef converts a column definition from CREATE TABLE or ADD COLUMN.
func (e *MVCCExecutor) columnFromDef(def ast.ColumnDef) (catalog.Column, error) {
	col := catalog.Column{
		Name:          def.Name,
		Type:          def.Type,
		Length:        def.Length,
		Unique:        def.Unique,
		NotNull:       def.NotNull,
		PrimaryKey:    def.PrimaryKey,
		HasDefault:    def.HasDefault,
		AutoIncrement: def.AutoIncrement,
	}
	if sequence, ok := takesValues(def.Default); ok {
		if err := e.checkSequenceDefault(sequence, def); err != nil {
			return col, fmt.Errorf("invalid default value for column %s: %w", def.Name, err)
		}
		text, err := storable(plainNames(def.Default))
		col.DefaultExpr = text
		return col, err
	}
	if def.HasDefault && def.Default != nil {
		changes := false // from row to row
		visitExpr(def.Default, func(x ast.Expression) {
			if _, ok := x.(*ast.FunctionExpr); ok {
				changes = true
			}
		})
		if changes {
			var err error
			if col.DefaultExpr, err = storable(def.Default); err != nil {
				return col, fmt.Errorf("default of column %s: %w", def.Name, err)
			}
		}
		val, err := e.evalExpr(def.Default, nil, nil, nil)
		if err == nil {
			val, err = coerceValueMVCC(val, def.Type)
		}
		if err == nil {
			val, err = fit(val, def.Type, def.Length)
		}
		if err != nil {
			return col, fmt.Errorf("invalid default value for column %s: %w", def.Name, err)
		}
		col.DefaultValue = &val
	}
	return col, nil
}

// dropTable removes a table of any database and everything that belongs to it.
func (e *MVCCExecutor) dropTable(meta *catalog.TableMeta) error {
	if err := e.mtm.ForDatabase(meta.Database).DropTable(meta.Name); err != nil {
		return err
	}
	name := meta.QualifiedName()
	errs := []error{e.mtm.Catalog().DropSequences(func(s *catalog.Sequence) bool { return s.TableID == meta.ID })}
	if e.indexMgr != nil {
		for _, idx := range e.indexMgr.ListIndexes(name) {
			errs = append(errs, e.indexMgr.DropIndex(idx.Name))
		}
	}
	if e.triggerCat != nil {
		errs = append(errs, e.triggerCat.DropTriggersForTable(name))
	}
	if e.ftsMgr != nil {
		errs = append(errs, e.ftsMgr.DropIndexesForTable(name))
	}
	if e.userCat != nil {
		errs = append(errs, e.userCat.DropTable(name))
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("table %s was dropped, but not everything that belonged to it: %w", meta.Name, err)
	}
	return nil
}

// tableRenamed updates everything that refers to a table by name.
func (e *MVCCExecutor) tableRenamed(oldName, newName string) error {
	var errs []error
	if e.indexMgr != nil {
		errs = append(errs, e.indexMgr.RenameTable(oldName, newName))
	}
	if e.triggerCat != nil {
		errs = append(errs, e.triggerCat.RenameTable(oldName, newName))
	}
	if e.ftsMgr != nil {
		errs = append(errs, e.ftsMgr.RenameTable(oldName, newName))
	}
	if e.userCat != nil {
		errs = append(errs, e.userCat.RenameTable(oldName, newName))
	}
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("table was renamed, but not everywhere it is used: %w", err)
	}
	return nil
}

func (e *MVCCExecutor) dropColumnIndexes(meta *catalog.TableMeta, column string) error {
	table := meta.QualifiedName()
	if e.indexMgr != nil {
		for _, idx := range e.indexMgr.ListIndexes(table) {
			if containsFold(idx.Columns, column) {
				if err := e.indexMgr.DropIndex(idx.Name); err != nil {
					return fmt.Errorf("drop index %s: %w", idx.Name, err)
				}
			}
		}
	}
	if e.ftsMgr != nil {
		return e.ftsMgr.DropIndexesForTable(table, column)
	}
	return nil
}

// columnUse describes what else depends on column i of a table, or returns "".
func (e *MVCCExecutor) columnUse(meta *catalog.TableMeta, i int) string {
	name := meta.Columns[i].Name
	if meta.PartitionSpec != nil && containsFold(meta.PartitionSpec.Columns, name) {
		return "the table's partitioning"
	}
	for j, col := range meta.Columns {
		for _, check := range col.Checks {
			if j != i && catalog.MentionsColumn(check.Expr, name) {
				return fmt.Sprintf("the CHECK constraint %q", check.Name)
			}
		}
	}
	for _, ref := range e.referencingKeys(meta) {
		if containsFold(ref.key.RefColumns, name) {
			return fmt.Sprintf("a foreign key of table %q", ref.table.Name)
		}
	}
	return ""
}

// storable returns an expression as SQL text that reads back as the same.
func storable(expr ast.Expression) (string, error) {
	text := exprToString(expr)
	back, err := parse.NewParser(text).ParseExpression()
	if err != nil || exprToString(back) != text {
		return "", sqlstate.Errorf(sqlstate.FeatureNotSupported, "it uses an expression that is not supported there")
	}
	return text, nil
}

func containsFold(names []string, name string) bool {
	return slices.ContainsFunc(names, func(n string) bool { return strings.EqualFold(n, name) })
}

type referencingKey struct {
	table *catalog.TableMeta
	key   catalog.ForeignKey
}

// referencingKeys returns the foreign keys that refer to a table. Those of a
// table that belongs to no database may come from any database.
func (e *MVCCExecutor) referencingKeys(meta *catalog.TableMeta) []referencingKey {
	var refs []referencingKey
	cat := e.mtm.Catalog()
	for _, table := range cat.AllTables() {
		for _, fk := range table.ForeignKeys {
			if !strings.EqualFold(fk.RefTable, meta.Name) {
				continue
			}
			if target, err := cat.ForDatabase(table.Database).GetTable(fk.RefTable); err == nil && target.ID == meta.ID {
				refs = append(refs, referencingKey{table, fk})
			}
		}
	}
	return refs
}

// executeTruncate handles TRUNCATE TABLE statements.
func (e *MVCCExecutor) executeTruncate(stmt *ast.TruncateTableStmt, tx *txn.Transaction) (*Result, error) {
	meta, err := e.mtm.GetTableMeta(stmt.TableName)
	if err != nil {
		return nil, fmt.Errorf("table %q does not exist", stmt.TableName)
	}
	if tx == nil {
		return nil, errors.New("TRUNCATE requires an active transaction")
	}

	// Every key value in another table refers to one of the rows to be removed.
	for _, ref := range e.referencingKeys(meta) {
		if ref.table.ID == meta.ID {
			continue
		}
		referenced := false
		err := e.mtm.ForDatabase(ref.table.Database).Scan(ref.table.Name, tx, func(row *catalog.MVCCRow) (bool, error) {
			referenced = !hasNull(ref.key.Columns, row.Values, ref.table.Schema)
			return !referenced, nil
		})
		if err != nil {
			return nil, err
		}
		if referenced {
			return nil, fmt.Errorf("cannot truncate table %q: its rows are referenced by a foreign key of table %q", stmt.TableName, ref.table.Name)
		}
	}

	count, err := e.mtm.TruncateTable(stmt.TableName, tx)
	if err != nil {
		return nil, fmt.Errorf("failed to truncate table: %w", err)
	}
	return &Result{
		Message:      fmt.Sprintf("Table %q truncated. %d row(s) deleted.", stmt.TableName, count),
		RowsAffected: count,
	}, nil
}

// executeVacuum handles VACUUM [FULL] [table].
func (e *MVCCExecutor) executeVacuum(stmt *ast.VacuumStmt) (*Result, error) {
	var tables []*catalog.TableMeta
	if stmt.TableName != "" {
		meta, err := e.mtm.Catalog().GetTable(stmt.TableName)
		if err != nil {
			return nil, fmt.Errorf("table not found: %w", err)
		}
		tables = append(tables, meta)
	} else {
		for _, name := range e.mtm.ListTables() {
			if meta, err := e.mtm.Catalog().GetTable(name); err == nil {
				tables = append(tables, meta)
			}
		}
	}
	if len(tables) == 0 {
		return &Result{
			Columns: []string{"VACUUM"},
			Rows:    [][]catalog.Value{{catalog.NewText("No tables to vacuum")}},
		}, nil
	}

	// Each table's outcome (including a per-table error, which VacuumResult's
	// String() renders inline) is reported as its own row; one table failing
	// does not fail the statement or hide the other tables' results.
	results, _ := Vacuum(context.Background(), e.mtm, e.indexMgr, tables, stmt.Full)
	rows := make([][]catalog.Value, 0, len(results))
	for _, r := range results {
		_, r.TableName = catalog.SplitQualified(r.TableName)
		rows = append(rows, []catalog.Value{catalog.NewText(r.String())})
	}
	return &Result{
		Columns: []string{"VACUUM"},
		Rows:    rows,
	}, nil
}

// Vacuum removes the row versions no transaction can see any more from the
// given tables, and their index entries. Results name tables by qualified name.
func Vacuum(ctx context.Context, mtm *catalog.MVCCTableManager, idxMgr *btree.IndexManager, tables []*catalog.TableMeta, full bool) ([]*vacuum.VacuumResult, *vacuum.Metrics) {
	defer mtm.LockVacuum()()

	for _, meta := range tables {
		if err := mtm.ForDatabase(meta.Database).SaveIDs(meta); err != nil {
			return []*vacuum.VacuumResult{{TableName: meta.QualifiedName(), Error: err}}, &vacuum.Metrics{}
		}
	}
	metas := make(map[string]*catalog.TableMeta, len(tables))
	names := make([]string, len(tables))
	for i, meta := range tables {
		names[i] = meta.QualifiedName()
		metas[names[i]] = meta
	}
	store := mtm.TableManager().Storage()
	adapter := vacuum.NewStorageAdapter(store)
	adapter.Resolve = func(table string) (string, error) { return metas[table].StorageName(), nil }
	adapter.BeforeClear = func(table string, page uint32, slots []int) error {
		return removeIndexEntries(mtm, idxMgr, metas[table], page, slots)
	}

	cfg := vacuum.DefaultConfig()
	cfg.Enabled = false // run now, not as a daemon
	mgr := vacuum.NewManager(cfg, mtm.TxnManager(), adapter, vacuum.NewSimpleCatalogAdapter(adapter, names))
	return mgr.VacuumAll(ctx, full), mgr.GetMetrics()
}

// removeIndexEntries removes the index entries of rows about to be vacuumed.
func removeIndexEntries(mtm *catalog.MVCCTableManager, idxMgr *btree.IndexManager, meta *catalog.TableMeta, page uint32, slots []int) error {
	if idxMgr == nil {
		return nil
	}
	indexes := idxMgr.ListIndexes(meta.QualifiedName())
	if len(indexes) == 0 {
		return nil
	}
	tuples, err := mtm.TableManager().Storage().ReadTuples(meta.StorageName(), page)
	if err != nil {
		return err
	}
	for _, tuple := range tuples {
		if !slices.Contains(slots, int(tuple.Slot)) {
			continue
		}
		_, data, err := txn.UnwrapMVCC(tuple.Data)
		if err != nil {
			return err
		}
		values, err := meta.DecodeRow(data)
		if err != nil {
			return fmt.Errorf("slot %d: %w", tuple.Slot, err)
		}
		for _, idx := range indexes {
			key, err := indexKey(idx.Columns, values, meta.Schema)
			if err != nil {
				return err
			}
			rid := storage.RID{Table: meta.StorageName(), Page: page, Slot: tuple.Slot}
			if err := idxMgr.RemoveEntry(idx.Name, key, rid); err != nil {
				return err
			}
		}
	}
	return nil
}
