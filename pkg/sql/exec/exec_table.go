package exec

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/fts"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/parse"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// CREATE, ALTER and DROP of tables and views.

const maxNameLength = 128

func checkName(kind, name string) error {
	if name == "" || len(name) > maxNameLength {
		return sqlstate.Errorf("42622", "the name of a %s must have 1 to %d bytes", kind, maxNameLength)
	}
	// A dot separates parts of a qualified name, and quotes have no use.
	if strings.ContainsAny(name, ".\"\x00") {
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "the name of a %s cannot contain a dot or a quote: %q", kind, name)
	}
	return nil
}

func (e *MVCCExecutor) executeCreate(stmt *ast.CreateTableStmt) (*Result, error) {
	if stmt.IfNotExists {
		if _, err := e.mtm.Catalog().GetTable(stmt.TableName); err == nil {
			return &Result{Message: fmt.Sprintf("Table '%s' already exists.", stmt.TableName)}, nil
		}
	}
	if err := checkName("table", stmt.TableName); err != nil {
		return nil, err
	}
	if _, ok := virtualTable(stmt.TableName); ok {
		return nil, sqlstate.Errorf(sqlstate.DuplicateTable, "%q is a system table", stmt.TableName)
	}
	meta := &catalog.TableMeta{Name: stmt.TableName, Database: e.mtm.Catalog().Database()}
	for i, def := range stmt.Columns {
		if err := checkName("column", def.Name); err != nil {
			return nil, err
		}
		col, err := e.columnFromDef(def)
		if err != nil {
			return nil, err
		}
		if slices.ContainsFunc(meta.Columns, func(c catalog.Column) bool { return strings.EqualFold(c.Name, col.Name) }) {
			return nil, sqlstate.Errorf(sqlstate.DuplicateColumn, "column %q is defined more than once", col.Name)
		}
		col.ID = i
		meta.Columns = append(meta.Columns, col)
	}
	if len(meta.Columns) == 0 {
		return nil, sqlstate.Errorf(sqlstate.SyntaxError, "table %q has no columns", stmt.TableName)
	}
	meta.Schema = &catalog.Schema{Columns: meta.Columns}
	for i, def := range stmt.Columns {
		if err := addChecks(meta, def.Checks, i, nil); err != nil {
			return nil, err
		}
	}
	if err := addChecks(meta, stmt.Checks, -1, nil); err != nil {
		return nil, err
	}

	// Keys of one column are kept with it. Others are known by their index.
	type key struct {
		name    string
		columns []string
	}
	var keys []key
	primary := columnNames(meta, primaryKey(meta))
	if len(primary) > 0 {
		keys = append(keys, key{"", primary})
	}
	for _, def := range stmt.Uniques {
		columns := positions(meta, def.Columns)
		if columns == nil {
			return nil, sqlstate.Errorf(sqlstate.UndefinedColumn, "unknown column in a key: %s", strings.Join(def.Columns, ", "))
		}
		if def.Primary && len(primary) > 0 {
			return nil, sqlstate.Errorf("42P16", "table %q has more than one primary key", stmt.TableName)
		}
		if err := markKey(meta, columns, def.Primary); err != nil {
			return nil, err
		}
		if def.Primary {
			primary = columnNames(meta, columns)
		}
		if def.Name != "" && e.indexMgr != nil && e.findIndex(def.Name) != nil {
			return nil, sqlstate.Errorf(sqlstate.DuplicateTable, "index %q already exists", def.Name)
		}
		if !def.Primary && len(columns) > 1 && e.indexMgr == nil {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "a UNIQUE constraint on several columns needs an index manager")
		}
		keys = append(keys, key{def.Name, columnNames(meta, columns)})
	}
	for _, col := range meta.Columns {
		if col.Unique {
			keys = append(keys, key{"", []string{col.Name}})
		}
	}

	defs := slices.Clone(stmt.ForeignKeys)
	for _, c := range stmt.Columns {
		if fk := columnForeignKey(c); fk != nil {
			defs = append(defs, *fk)
		}
	}
	for _, def := range defs {
		fk, err := e.foreignKey(meta, def, func(columns []int) bool {
			return slices.ContainsFunc(keys, func(k key) bool { return sameSet(positions(meta, k.columns), columns) })
		})
		if err != nil {
			return nil, err
		}
		meta.ForeignKeys = append(meta.ForeignKeys, fk)
	}

	// Use storage type from statement (default is "ROW")
	storageType := strings.ToLower(stmt.StorageType)
	if storageType == "" {
		storageType = "row"
	}
	if storageType == "row" && e.session != nil {
		if method, _ := e.session.Setting("default_table_access_method"); strings.EqualFold(method, "column") {
			storageType = "column"
		}
	}
	partSpec := convertPartitionSpec(stmt.PartitionSpec)
	if partSpec != nil && positions(meta, partSpec.Columns) == nil {
		return nil, sqlstate.Errorf(sqlstate.UndefinedColumn, "unknown column in PARTITION BY: %s", strings.Join(partSpec.Columns, ", "))
	}
	if err := e.mtm.CreateTableWithStorage(stmt.TableName, meta.Columns, meta.ForeignKeys, storageType, partSpec); err != nil {
		return nil, err
	}
	created, err := e.mtm.Catalog().GetTable(stmt.TableName)
	if err == nil && e.session != nil && e.session.currentUser != "" {
		created, err = e.mtm.AlterTable(stmt.TableName, func(m *catalog.TableMeta) error {
			m.Owner = e.session.currentUser
			return nil
		})
	}
	if err != nil {
		return nil, err
	}
	if e.indexMgr != nil {
		for _, k := range keys {
			if err := createKeyIndex(e.mtm, e.indexMgr, created, k.name, k.columns, nil); err != nil {
				return nil, errors.Join(err, e.dropTable(created))
			}
		}
	}

	msg := fmt.Sprintf("Table '%s' created", stmt.TableName)
	if storageType == "column" {
		msg += " (columnar storage)"
	}
	if partSpec != nil {
		msg += fmt.Sprintf(" (partitioned by %s)", partSpec.Type)
	}
	return &Result{Message: msg + "."}, nil
}

// markKey notes in the columns of a table that they are a key.
func markKey(meta *catalog.TableMeta, columns []int, primary bool) error {
	for _, i := range columns {
		col := &meta.Columns[i]
		if primary {
			col.PrimaryKey, col.NotNull = true, true
		} else if len(columns) == 1 {
			col.Unique = true
		} else if !indexable(col.Type) {
			return sqlstate.Errorf(sqlstate.FeatureNotSupported, "column '%s' cannot be in a UNIQUE constraint of several columns: type %s is not supported", col.Name, col.Type)
		}
	}
	return nil
}

// addChecks attaches CHECK constraints to a column that they mention, or else
// to column own. taken has the names of the table's other constraints.
func addChecks(meta *catalog.TableMeta, checks []ast.CheckDef, own int, taken []string) error {
	for _, col := range meta.Columns {
		for _, check := range col.Checks {
			taken = append(taken, check.Name)
		}
	}
	for _, check := range checks {
		text, err := storable(check.Expr)
		if err != nil {
			return fmt.Errorf("CHECK constraint: %w", err)
		}
		var used []int
		visitExpr(check.Expr, func(x ast.Expression) {
			if ref, ok := x.(*ast.ColumnRef); ok {
				_, i := meta.Schema.ColumnByName(ref.Name)
				if i < 0 {
					err = unknownColumn(ref.Name)
				} else if !slices.Contains(used, i) {
					used = append(used, i)
				}
			}
		})
		if err != nil {
			return fmt.Errorf("CHECK constraint: %w", err)
		}
		column := max(own, 0)
		if len(used) > 0 && !slices.Contains(used, own) {
			column = used[0]
		}
		name := check.Name
		if name == "" {
			base := meta.Name
			if own >= 0 || len(used) == 1 {
				base += "_" + meta.Columns[column].Name
			}
			name = base + "_check"
			for n := 1; containsFold(taken, name); n++ {
				name = fmt.Sprintf("%s_check%d", base, n)
			}
		} else if containsFold(taken, name) {
			return sqlstate.Errorf(sqlstate.DuplicateObject, "constraint %q of table %q already exists", name, meta.Name)
		}
		taken = append(taken, name)
		col := &meta.Columns[column]
		col.Checks = append(slices.Clone(col.Checks), catalog.Check{Name: name, Expr: text})
	}
	return nil
}

// constraintNames returns the names of all constraints of a table.
func (e *MVCCExecutor) constraintNames(meta *catalog.TableMeta) []string {
	var names []string
	for _, c := range e.constraints(meta) {
		names = append(names, c.name)
	}
	return names
}

func columnForeignKey(c ast.ColumnDef) *ast.ForeignKeyDef {
	if c.ReferencesTable == "" {
		return nil
	}
	fk := &ast.ForeignKeyDef{Columns: []string{c.Name}, RefTable: c.ReferencesTable, OnDelete: c.OnDelete, OnUpdate: c.OnUpdate}
	if c.ReferencesColumn != "" {
		fk.RefColumns = []string{c.ReferencesColumn}
	}
	return fk
}

// foreignKey checks the definition of a foreign key of a table, and completes
// it. isKey tells whether columns of the table itself are unique.
func (e *MVCCExecutor) foreignKey(meta *catalog.TableMeta, def ast.ForeignKeyDef, isKey func(columns []int) bool) (catalog.ForeignKey, error) {
	var fk catalog.ForeignKey
	parent := meta
	if !strings.EqualFold(def.RefTable, meta.Name) {
		var err error
		if parent, err = e.mtm.Catalog().GetTable(def.RefTable); err != nil {
			return fk, sqlstate.Errorf(sqlstate.UndefinedTable, "referenced table %q not found", def.RefTable)
		}
		keys := e.uniqueKeys(parent)
		isKey = func(columns []int) bool {
			return slices.ContainsFunc(keys, func(k uniqueKey) bool { return sameSet(k.columns, columns) })
		}
	}
	own := positions(meta, def.Columns)
	if own == nil {
		return fk, sqlstate.Errorf(sqlstate.UndefinedColumn, "unknown column in a foreign key: %s", strings.Join(def.Columns, ", "))
	}
	theirs := positions(parent, def.RefColumns)
	if len(def.RefColumns) == 0 {
		if theirs = primaryKey(parent); theirs == nil {
			return fk, sqlstate.Errorf("42830", "referenced table %q has no primary key", def.RefTable)
		}
	}
	if theirs == nil {
		return fk, sqlstate.Errorf(sqlstate.UndefinedColumn, "referenced table %q has no such column: %s", def.RefTable, strings.Join(def.RefColumns, ", "))
	}
	if len(own) != len(theirs) {
		return fk, sqlstate.Errorf("42830", "a foreign key of %d column(s) cannot refer to %d", len(own), len(theirs))
	}
	if !isKey(theirs) {
		return fk, sqlstate.Errorf("42830", "a foreign key must refer to a primary key or unique columns, which (%s) of table %q is not",
			strings.Join(columnNames(parent, theirs), ", "), parent.Name)
	}
	for i := range own {
		a, b := meta.Columns[own[i]], parent.Columns[theirs[i]]
		if a.Type != b.Type && (!isInteger(a.Type) || !isInteger(b.Type)) {
			return fk, sqlstate.Errorf(sqlstate.DatatypeMismatch, "column %s of type %s cannot refer to column %s of type %s", a.Name, a.Type, b.Name, b.Type)
		}
		if (def.OnDelete == "SET NULL" || def.OnUpdate == "SET NULL") && a.NotNull {
			return fk, sqlstate.Errorf("42830", "SET NULL needs a column that allows NULL, which %s does not", a.Name)
		}
	}
	fk = catalog.ForeignKey{
		Name:       def.ConstraintName,
		Columns:    columnNames(meta, own),
		RefTable:   parent.Name,
		RefColumns: columnNames(parent, theirs),
		OnDelete:   def.OnDelete,
		OnUpdate:   def.OnUpdate,
	}
	taken := func(name string) bool {
		return slices.ContainsFunc(meta.ForeignKeys, func(k catalog.ForeignKey) bool { return strings.EqualFold(k.Name, name) })
	}
	if fk.Name == "" {
		base := fkName(meta.Name, fk)
		fk.Name = base
		for n := 1; taken(fk.Name); n++ {
			fk.Name = fmt.Sprintf("%s%d", base, n)
		}
	} else if taken(fk.Name) {
		return fk, sqlstate.Errorf(sqlstate.DuplicateObject, "constraint %q already exists", fk.Name)
	}
	return fk, nil
}

func (e *MVCCExecutor) executeDrop(stmt *ast.DropTableStmt) (*Result, error) {
	var tables []*catalog.TableMeta
	for _, name := range append([]string{stmt.TableName}, stmt.Others...) {
		meta, err := e.mtm.Catalog().GetTable(name)
		if err != nil {
			if stmt.IfExists {
				continue
			}
			return nil, err
		}
		tables = append(tables, meta)
	}
	dropped := func(t *catalog.TableMeta) bool {
		return slices.ContainsFunc(tables, func(m *catalog.TableMeta) bool { return m.ID == t.ID })
	}
	for _, meta := range tables {
		for _, ref := range e.referencingKeys(meta) {
			if dropped(ref.table) {
				continue
			}
			if !stmt.Cascade {
				return nil, sqlstate.Errorf("2BP01", "cannot drop table %q: foreign key %q of table %q refers to it; use DROP TABLE ... CASCADE to drop that too",
					meta.Name, fkName(ref.table.Name, ref.key), ref.table.Name)
			}
			if err := e.dropReference(ref); err != nil {
				return nil, err
			}
		}
	}
	for _, meta := range tables {
		if err := e.dropTable(meta); err != nil {
			return nil, err
		}
	}
	if len(tables) == 0 {
		return &Result{Message: fmt.Sprintf("Table '%s' does not exist (IF EXISTS specified).", stmt.TableName)}, nil
	}
	return &Result{Message: fmt.Sprintf("Table '%s' dropped.", stmt.TableName)}, nil
}

// executeAlter handles ALTER TABLE statements. Several actions are done one
// after the other; if one fails, those before it stay.
func (e *MVCCExecutor) executeAlter(stmt *ast.AlterTableStmt) (result *Result, err error) {
	if stmt.TableExists {
		if _, err := e.mtm.Catalog().GetTable(stmt.TableName); err != nil {
			return &Result{Message: fmt.Sprintf("Table %q does not exist (IF EXISTS specified).", stmt.TableName)}, nil
		}
	}
	for ; stmt != nil && err == nil; stmt = stmt.Then {
		result, err = e.alterTable(stmt)
	}
	return result, err
}

func (e *MVCCExecutor) alterTable(stmt *ast.AlterTableStmt) (*Result, error) {
	meta, err := e.mtm.GetTableMeta(stmt.TableName)
	if err != nil {
		return nil, err
	}
	column := func(name string) (int, error) {
		_, i := meta.Schema.ColumnByName(name)
		if i < 0 {
			return 0, sqlstate.Errorf(sqlstate.UndefinedColumn, "column %q does not exist in table %q", name, stmt.TableName)
		}
		return i, nil
	}
	alter := func(change func(*catalog.TableMeta)) (*catalog.TableMeta, error) {
		changed, err := e.mtm.AlterTable(stmt.TableName, func(m *catalog.TableMeta) error {
			change(m)
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("failed to update table metadata: %w", err)
		}
		return changed, nil
	}
	done := func(format string, args ...any) (*Result, error) {
		return &Result{Message: fmt.Sprintf(format, args...)}, nil
	}

	switch stmt.Action {
	case "ADD COLUMN":
		return e.addColumn(meta, stmt)

	case "DROP COLUMN":
		i, err := column(stmt.ColumnName)
		if err != nil && stmt.IfExists {
			return done("Column %q does not exist (IF EXISTS specified).", stmt.ColumnName)
		}
		if err != nil {
			return nil, err
		}
		name := meta.Columns[i].Name
		if len(meta.Columns) == 1 {
			return nil, fmt.Errorf("cannot drop column %q: it is the only column of table %q", name, stmt.TableName)
		}
		if stmt.Cascade {
			if err := e.dropReferences(meta, name); err != nil {
				return nil, err
			}
		}
		if use := e.columnUse(meta, i); use != "" {
			return nil, sqlstate.Errorf("2BP01", "cannot drop column %q: it is used by %s", name, use)
		}
		// Indexes go first: one on a missing column would make every insert fail.
		if err := e.dropColumnIndexes(meta, name); err != nil {
			return nil, err
		}
		_, err = alter(func(m *catalog.TableMeta) {
			if m.Columns[i].PrimaryKey { // the others alone are no key
				for j := range m.Columns {
					m.Columns[j].PrimaryKey = false
				}
			}
			m.DropColumn(i)
			m.ForeignKeys = slices.DeleteFunc(m.ForeignKeys, func(k catalog.ForeignKey) bool { return containsFold(k.Columns, name) })
		})
		if err != nil {
			return nil, err
		}
		return done("Column %q dropped from table %q.", stmt.ColumnName, stmt.TableName)

	case "RENAME TO":
		if err := checkName("table", stmt.NewName); err != nil {
			return nil, err
		}
		renamed, err := e.mtm.AlterTable(stmt.TableName, func(m *catalog.TableMeta) error {
			m.Name = stmt.NewName
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("failed to rename table: %w", err)
		}
		if err := e.tableRenamed(meta.QualifiedName(), renamed.QualifiedName()); err != nil {
			return nil, err
		}
		return done("Table %q renamed to %q.", stmt.TableName, stmt.NewName)

	case "RENAME COLUMN":
		if err := checkName("column", stmt.NewName); err != nil {
			return nil, err
		}
		i, err := column(stmt.ColumnName)
		if err != nil {
			return nil, err
		}
		if j, err := column(stmt.NewName); err == nil && j != i {
			return nil, sqlstate.Errorf(sqlstate.DuplicateColumn, "column %q already exists in table %q", stmt.NewName, stmt.TableName)
		}
		if err := e.mtm.SaveIDs(meta); err != nil { // they are known by column name
			return nil, err
		}
		if _, err := alter(func(m *catalog.TableMeta) { m.RenameColumn(i, stmt.NewName) }); err != nil {
			return nil, err
		}
		old, table := meta.Columns[i].Name, meta.QualifiedName()
		if e.indexMgr != nil {
			err = errors.Join(err, e.indexMgr.RenameColumn(table, old, stmt.NewName))
		}
		if e.ftsMgr != nil {
			err = errors.Join(err, e.ftsMgr.RenameColumn(table, old, stmt.NewName))
		}
		if err != nil {
			return nil, fmt.Errorf("column was renamed, but not in every index: %w", err)
		}
		return done("Column %q renamed to %q in table %q.", stmt.ColumnName, stmt.NewName, stmt.TableName)

	case "ADD CONSTRAINT":
		return e.addConstraint(meta, stmt)

	case "DROP CONSTRAINT":
		result, err := e.dropConstraint(meta, stmt.ConstraintName)
		if stmt.IfExists && sqlstate.Of(err) == sqlstate.UndefinedObject {
			return done("Constraint %q does not exist (IF EXISTS specified).", stmt.ConstraintName)
		}
		return result, err

	case "SET TYPE":
		i, err := column(stmt.ColumnName)
		if err != nil {
			return nil, err
		}
		if err := e.changeType(meta, i, stmt); err != nil {
			return nil, err
		}
		return done("Column %q of table %q altered.", stmt.ColumnName, stmt.TableName)

	case "SET NOT NULL", "DROP NOT NULL", "SET DEFAULT", "DROP DEFAULT", "ADD IDENTITY":
		i, err := column(stmt.ColumnName)
		if err != nil {
			return nil, err
		}
		col := meta.Columns[i]
		switch stmt.Action {
		case "ADD IDENTITY":
			switch {
			case col.AutoIncrement:
				return nil, sqlstate.Errorf("55000", "column %q is already an identity column", col.Name)
			case !isInteger(col.Type):
				return nil, sqlstate.Errorf("22023", "identity column type must be smallint, integer, or bigint")
			case !col.NotNull:
				return nil, sqlstate.Errorf("55000", "column %q must be declared NOT NULL before identity can be added", col.Name)
			case col.HasDefault:
				return nil, sqlstate.Errorf("55000", "column %q already has a default value", col.Name)
			}
			col.AutoIncrement = true
		case "SET NOT NULL":
			if err := e.requireNoNulls(meta, i); err != nil {
				return nil, err
			}
			col.NotNull = true
		case "DROP NOT NULL":
			if col.PrimaryKey {
				return nil, sqlstate.Errorf("42P16", "column %q is in the primary key, which cannot be NULL", col.Name)
			}
			col.NotNull = false
		case "SET DEFAULT":
			with, err := e.columnFromDef(ast.ColumnDef{Name: col.Name, Type: col.Type, HasDefault: true, Default: stmt.Default})
			if err != nil {
				return nil, err
			}
			col.HasDefault, col.DefaultValue, col.DefaultExpr = true, with.DefaultValue, with.DefaultExpr
		case "DROP DEFAULT":
			col.HasDefault, col.DefaultValue, col.DefaultExpr = false, nil, ""
		}
		_, err = alter(func(m *catalog.TableMeta) {
			m.KeepLayout()
			m.Columns[i] = col
		})
		if err != nil {
			return nil, err
		}
		return done("Column %q of table %q altered.", col.Name, stmt.TableName)

	default:
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "unsupported ALTER TABLE action: %s", stmt.Action)
	}
}

func (e *MVCCExecutor) dropReference(ref referencingKey) error {
	_, err := e.mtm.ForDatabase(ref.table.Database).AlterTable(ref.table.Name, func(m *catalog.TableMeta) error {
		m.ForeignKeys = slices.DeleteFunc(m.ForeignKeys, func(k catalog.ForeignKey) bool { return k.Name == ref.key.Name })
		return nil
	})
	return err
}

// dropReferences drops the foreign keys that refer to a column.
func (e *MVCCExecutor) dropReferences(meta *catalog.TableMeta, column string) error {
	for _, ref := range e.referencingKeys(meta) {
		if containsFold(ref.key.RefColumns, column) {
			if err := e.dropReference(ref); err != nil {
				return err
			}
		}
	}
	return nil
}

// changeType gives a column another type, for which all rows are written anew.
func (e *MVCCExecutor) changeType(meta *catalog.TableMeta, i int, stmt *ast.AlterTableStmt) error {
	col := meta.Columns[i]
	unsupported := func(why string) error {
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "cannot change the type of column %q: %s", col.Name, why)
	}
	old := col.Type
	col.Type, col.Length = stmt.NewType.Type, stmt.NewType.Length
	if meta.StorageType == "column" {
		return unsupported("the table has columnar storage")
	}
	if meta.PartitionSpec != nil && containsFold(meta.PartitionSpec.Columns, col.Name) {
		return unsupported("the table is partitioned by it")
	}
	if col.AutoIncrement && !isInteger(col.Type) {
		return unsupported("it numbers the rows")
	}
	if e.ftsMgr != nil && slices.ContainsFunc(e.ftsMgr.ListIndexes(), func(idx fts.IndexMeta) bool { return idx.TableName == meta.QualifiedName() }) {
		return unsupported("the table has a full-text index, which must be dropped first")
	}
	if !indexable(col.Type) {
		for _, idx := range e.tableIndexes(meta) {
			if containsFold(idx.Columns, col.Name) {
				return unsupported(fmt.Sprintf("it has an index, which type %s cannot have", col.Type))
			}
		}
	}
	if old != col.Type && (!isInteger(old) || !isInteger(col.Type)) {
		for _, fk := range meta.ForeignKeys {
			if containsFold(fk.Columns, col.Name) {
				return sqlstate.Errorf(sqlstate.DatatypeMismatch, "column %q cannot become %s: it has a foreign key to table %q", col.Name, col.Type, fk.RefTable)
			}
		}
		for _, ref := range e.referencingKeys(meta) {
			if containsFold(ref.key.RefColumns, col.Name) {
				return sqlstate.Errorf(sqlstate.DatatypeMismatch, "column %q cannot become %s: table %q refers to it", col.Name, col.Type, ref.table.Name)
			}
		}
	}
	if e.session != nil {
		if err := e.mtm.TxnManager().CheckTableLocks(e.session.CurrentTxID(), meta.StorageName()); err != nil {
			return err
		}
	}
	if col.DefaultValue != nil {
		v, err := castValue(*col.DefaultValue, col.Type, col.Length)
		if err != nil {
			return fmt.Errorf("default of column %s: %w", col.Name, err)
		}
		col.DefaultValue = &v
	}

	var w *tableWriter
	seen := make(map[string]bool)
	convert := func(next *catalog.TableMeta, row *catalog.MVCCRow) ([]catalog.Value, error) {
		if w == nil {
			w = e.newWriter(next, nil)
		}
		values := slices.Clone(row.Values)
		v, err := values[i], error(nil)
		if stmt.Using != nil {
			v, err = e.evalExpr(stmt.Using, meta.Schema, row.Values, nil)
		}
		if err == nil {
			v, err = castValue(v, col.Type, 0)
		}
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", col.Name, err)
		}
		if v.IsNull {
			v = catalog.Null(col.Type)
		}
		values[i] = v
		if err := w.check(values); err != nil {
			return nil, err
		}
		if !mayBeLive(e.mtm.TxnManager(), row.Header, txn.InvalidTxID) {
			return values, nil
		}
		for _, key := range w.keys {
			if !slices.Contains(key.columns, i) {
				continue
			}
			if values, complete := pick(values, key.columns); complete {
				k := key.name + "\x00" + rowKey(values)
				if seen[k] {
					return nil, duplicateKey(key.name)
				}
				seen[k] = true
			}
		}
		return values, nil
	}
	changed, err := e.mtm.RewriteTable(meta.Name, func(m *catalog.TableMeta) { m.Columns[i] = col }, func(next *catalog.TableMeta, row *catalog.MVCCRow) ([]catalog.Value, bool, error) {
		values, err := convert(next, row)
		if err != nil && !mayBeLive(e.mtm.TxnManager(), row.Header, txn.InvalidTxID) {
			return nil, false, nil // a deleted row does not matter
		}
		return values, true, err
	})
	if err != nil {
		return err
	}
	if e.indexMgr == nil {
		return nil
	}
	return refillIndexes(e.mtm, e.indexMgr, changed)
}

// hasRows reports whether a table has any rows, now or once the transactions
// that are running end.
func (e *MVCCExecutor) hasRows(meta *catalog.TableMeta) (bool, error) {
	found := false
	err := e.mtm.ScanVersions(meta.Name, func(row *catalog.MVCCRow) (bool, error) {
		found = mayBeLive(e.mtm.TxnManager(), row.Header, txn.InvalidTxID)
		return !found, nil
	})
	return found, err
}

func (e *MVCCExecutor) requireNoNulls(meta *catalog.TableMeta, i int) error {
	return e.mtm.ScanVersions(meta.Name, func(row *catalog.MVCCRow) (bool, error) {
		if row.Values[i].IsNull && mayBeLive(e.mtm.TxnManager(), row.Header, txn.InvalidTxID) {
			return false, sqlstate.Errorf(sqlstate.NotNullViolation, "column %q has NULLs", meta.Columns[i].Name)
		}
		return true, nil
	})
}

func (e *MVCCExecutor) addColumn(meta *catalog.TableMeta, stmt *ast.AlterTableStmt) (*Result, error) {
	def := *stmt.ColumnDef
	if _, i := meta.Schema.ColumnByName(def.Name); i >= 0 {
		if stmt.IfNotExists {
			return &Result{Message: fmt.Sprintf("Column %q already exists in table %q.", def.Name, meta.Name)}, nil
		}
		return nil, sqlstate.Errorf(sqlstate.DuplicateColumn, "column %q already exists in table %q", def.Name, meta.Name)
	}
	if err := checkName("column", def.Name); err != nil {
		return nil, err
	}
	col, err := e.columnFromDef(def)
	if err != nil {
		return nil, err
	}
	filled, err := e.hasRows(meta)
	if err != nil {
		return nil, err
	}
	noDefault := col.DefaultValue == nil || col.DefaultValue.IsNull
	switch {
	case col.PrimaryKey && primaryKey(meta) != nil:
		return nil, sqlstate.Errorf("42P16", "table %q has more than one primary key", meta.Name)
	case filled && isSequenceDefault(col):
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "a column with a default from a sequence can only be added to an empty table: add it first, then set the default")
	case filled && (col.PrimaryKey || col.AutoIncrement):
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "a primary key or AUTO_INCREMENT column can only be added to an empty table")
	case filled && col.NotNull && noDefault:
		return nil, sqlstate.Errorf(sqlstate.NotNullViolation, "column %q cannot be NOT NULL without a default: table %q has rows", col.Name, meta.Name)
	case filled && col.Unique && !noDefault:
		return nil, sqlstate.Errorf(sqlstate.UniqueViolation, "column %q cannot be UNIQUE with a default: table %q has rows", col.Name, meta.Name)
	}

	// Try it on a copy, for the constraints that need the column.
	next := *meta
	next.Columns = append(slices.Clone(meta.Columns), col)
	next.Schema = &catalog.Schema{Columns: next.Columns}
	next.ForeignKeys = slices.Clone(meta.ForeignKeys)
	last := len(next.Columns) - 1
	if err := addChecks(&next, def.Checks, last, e.constraintNames(meta)); err != nil {
		return nil, err
	}
	col.Checks = next.Columns[last].Checks
	if fk := columnForeignKey(def); fk != nil {
		if filled && !noDefault {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "a foreign key column with a default can only be added to an empty table")
		}
		key, err := e.foreignKey(&next, *fk, func(columns []int) bool {
			return slices.ContainsFunc(e.uniqueKeys(meta), func(k uniqueKey) bool { return sameSet(k.columns, columns) })
		})
		if err != nil {
			return nil, err
		}
		next.ForeignKeys = append(next.ForeignKeys, key)
	}
	changed, err := e.mtm.AlterTable(meta.Name, func(m *catalog.TableMeta) error {
		m.AddColumn(col)
		m.ForeignKeys = next.ForeignKeys
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to update table metadata: %w", err)
	}
	if e.indexMgr != nil {
		if err := ensureKeyIndexes(e.mtm, e.indexMgr, changed); err != nil {
			return nil, err
		}
	}
	return &Result{Message: fmt.Sprintf("Column %q added to table %q.", col.Name, meta.Name)}, nil
}

func (e *MVCCExecutor) addConstraint(meta *catalog.TableMeta, stmt *ast.AlterTableStmt) (*Result, error) {
	next := *meta
	next.Columns = slices.Clone(meta.Columns)
	next.Schema = &catalog.Schema{Columns: next.Columns}
	next.ForeignKeys = slices.Clone(meta.ForeignKeys)
	live := func(fn func(row *catalog.MVCCRow) error) error {
		return e.mtm.ScanVersions(meta.Name, func(row *catalog.MVCCRow) (bool, error) {
			if !mayBeLive(e.mtm.TxnManager(), row.Header, txn.InvalidTxID) {
				return true, nil
			}
			return true, fn(row)
		})
	}

	c := stmt.Constraint
	for _, def := range c.Uniques {
		columns := positions(meta, def.Columns)
		if columns == nil {
			return nil, sqlstate.Errorf(sqlstate.UndefinedColumn, "unknown column in a key: %s", strings.Join(def.Columns, ", "))
		}
		if def.Primary {
			if primaryKey(meta) != nil {
				return nil, sqlstate.Errorf("42P16", "table %q has more than one primary key", meta.Name)
			}
			for _, i := range columns {
				if err := e.requireNoNulls(meta, i); err != nil {
					return nil, err
				}
			}
		}
		if err := markKey(&next, columns, def.Primary); err != nil {
			return nil, err
		}
		seen := make(map[string]bool)
		err := live(func(row *catalog.MVCCRow) error {
			key, complete := pick(row.Values, columns)
			if complete && seen[rowKey(key)] {
				return sqlstate.Errorf(sqlstate.UniqueViolation, "cannot add unique constraint: columns (%s) have duplicate values", strings.Join(columnNames(meta, columns), ", "))
			}
			seen[rowKey(key)] = complete
			return nil
		})
		if err != nil {
			return nil, err
		}
		if e.indexMgr != nil {
			if err := createKeyIndex(e.mtm, e.indexMgr, &next, def.Name, columnNames(meta, columns), nil); err != nil {
				return nil, fmt.Errorf("cannot add unique constraint: %w", err)
			}
		} else if len(columns) > 1 && !def.Primary {
			return nil, fmt.Errorf("index manager not configured")
		}
	}
	if len(c.Checks) > 0 {
		if err := addChecks(&next, c.Checks, -1, e.constraintNames(meta)); err != nil {
			return nil, err
		}
		err := live(func(row *catalog.MVCCRow) error {
			for _, check := range c.Checks {
				v, err := e.evalExpr(check.Expr, meta.Schema, row.Values, nil)
				if err != nil {
					return err
				}
				if v, err = asCondition(v); err != nil {
					return err
				}
				if !v.IsNull && !v.Bool {
					return sqlstate.Errorf(sqlstate.CheckViolation, "cannot add the CHECK constraint: a row violates it")
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	for _, def := range c.ForeignKeys {
		fk, err := e.foreignKey(&next, def, func(columns []int) bool {
			return slices.ContainsFunc(e.uniqueKeys(meta), func(k uniqueKey) bool { return sameSet(k.columns, columns) })
		})
		if err != nil {
			return nil, err
		}
		tx := e.mtm.TxnManager().Begin()
		w := e.newWriter(meta, tx)
		err = live(func(row *catalog.MVCCRow) error {
			w.changes = append(w.changes, rowChange{new: row.Values})
			return nil
		})
		if err == nil {
			err = w.checkParents(fk)
		}
		if err = errors.Join(err, e.mtm.TxnManager().Abort(tx.ID)); err != nil {
			return nil, err
		}
		next.ForeignKeys = append(next.ForeignKeys, fk)
	}
	_, err := e.mtm.AlterTable(meta.Name, func(m *catalog.TableMeta) error {
		m.Columns, m.ForeignKeys = next.Columns, next.ForeignKeys
		return nil
	})
	if err != nil {
		return nil, err
	}
	if stmt.ConstraintType == "UNIQUE" {
		return &Result{Message: fmt.Sprintf("Unique constraint %q added to table %q.", stmt.ConstraintName, stmt.TableName)}, nil
	}
	return &Result{Message: fmt.Sprintf("Constraint added to table %q.", stmt.TableName)}, nil
}

func (e *MVCCExecutor) dropConstraint(meta *catalog.TableMeta, name string) (*Result, error) {
	done := &Result{Message: fmt.Sprintf("Constraint %q dropped from table %q.", name, meta.Name)}
	for i, fk := range meta.ForeignKeys {
		if strings.EqualFold(fkName(meta.Name, fk), name) {
			_, err := e.mtm.AlterTable(meta.Name, func(m *catalog.TableMeta) error {
				m.ForeignKeys = slices.Delete(m.ForeignKeys, i, i+1)
				return nil
			})
			return done, err
		}
	}
	for i, col := range meta.Columns {
		for j, check := range col.Checks {
			if strings.EqualFold(check.Name, name) {
				_, err := e.mtm.AlterTable(meta.Name, func(m *catalog.TableMeta) error {
					m.Columns[i].Checks = slices.Delete(m.Columns[i].Checks, j, j+1)
					return nil
				})
				return done, err
			}
		}
	}
	for _, key := range e.uniqueKeys(meta) {
		if !strings.EqualFold(key.name, name) {
			continue
		}
		for _, ref := range e.referencingKeys(meta) {
			if sameSet(positions(meta, ref.key.RefColumns), key.columns) {
				return nil, sqlstate.Errorf("2BP01", "cannot drop constraint %q: foreign key %q of table %q needs it", name, fkName(ref.table.Name, ref.key), ref.table.Name)
			}
		}
		if e.indexMgr != nil {
			if idx := e.indexFor(meta, columnNames(meta, key.columns)); idx != nil && idx.Constraint {
				if err := e.indexMgr.DropIndex(idx.Name); err != nil {
					return nil, err
				}
			}
		}
		_, err := e.mtm.AlterTable(meta.Name, func(m *catalog.TableMeta) error {
			for _, i := range key.columns {
				if key.primary {
					m.Columns[i].PrimaryKey = false
				} else if len(key.columns) == 1 {
					m.Columns[i].Unique = false
				}
			}
			return nil
		})
		return done, err
	}
	return nil, sqlstate.Errorf(sqlstate.UndefinedObject, "constraint %q of table %q does not exist", name, meta.Name)
}

// view returns a view of the current database, or nil.
func (e *MVCCExecutor) view(name string) *ViewDef {
	stored := e.mtm.Catalog().GetView(name)
	if stored == nil {
		return nil
	}
	if def, ok := e.views.Load(stored); ok {
		return def.(*ViewDef)
	}
	def := &ViewDef{Name: stored.Name, Columns: stored.Columns}
	stmt, err := parse.NewParser(stored.Query).Parse()
	if err == nil {
		def.Query, err = asQuery(stmt)
	}
	if err != nil {
		return nil // CREATE VIEW checked that this does not happen
	}
	e.views.Store(stored, def)
	return def
}

// asQuery returns a SELECT or UNION statement as a query.
func asQuery(stmt ast.Statement) (*ast.SelectStmt, error) {
	switch stmt := stmt.(type) {
	case *ast.SelectStmt:
		return stmt, nil
	case *ast.UnionStmt:
		return &ast.SelectStmt{
			With:      &ast.WithClause{CTEs: []ast.CTE{{Name: ".query", UnionQuery: stmt}}},
			Columns:   []ast.SelectColumn{{Star: true}},
			TableName: ".query",
		}, nil
	}
	return nil, sqlstate.Errorf(sqlstate.SyntaxError, "expected a query")
}

// uses reports whether a query reads a view, perhaps through other views.
func (e *MVCCExecutor) uses(query *ast.SelectStmt, name string, depth int) bool {
	tables := make(map[string]bool)
	collectReads(reflect.ValueOf(query), tables, make(map[string]bool))
	for table := range tables {
		if strings.EqualFold(table, name) {
			return true
		}
		if view := e.view(table); view != nil && depth < 100 && e.uses(view.Query, name, depth+1) {
			return true
		}
	}
	return false
}

func (e *MVCCExecutor) executeCreateView(stmt *ast.CreateViewStmt) (*Result, error) {
	if err := checkName("view", stmt.ViewName); err != nil {
		return nil, err
	}
	columns, err := e.newTyper(nil).selectColumns(stmt.Query)
	if err != nil {
		return nil, fmt.Errorf("invalid view query: %w", err)
	}
	if n := len(stmt.Columns); n > 0 && n != len(columns) {
		return nil, sqlstate.Errorf(sqlstate.SyntaxError, "invalid view query: %d column names for %d columns", n, len(columns))
	}
	if _, err := SubstituteParams(stmt.Query, nil); err != nil {
		return nil, fmt.Errorf("invalid view query: %w", err)
	}
	view := catalog.View{Name: stmt.ViewName, Columns: stmt.Columns, Query: stmt.Text}
	if e.session != nil {
		view.Owner = e.session.currentUser
	}
	if again, err := parse.NewParser(view.Query).Parse(); err != nil {
		return nil, fmt.Errorf("invalid view query: %w", err)
	} else if _, err := asQuery(again); err != nil {
		return nil, fmt.Errorf("invalid view query: %w", err)
	}
	if stmt.OrReplace && e.uses(stmt.Query, stmt.ViewName, 0) {
		return nil, sqlstate.Errorf("42P17", "view %q cannot refer to itself", stmt.ViewName)
	}
	if err := e.mtm.Catalog().CreateView(view, stmt.OrReplace); err != nil {
		return nil, err
	}
	return &Result{Message: fmt.Sprintf("View '%s' created.", stmt.ViewName)}, nil
}

func (e *MVCCExecutor) executeDropView(stmt *ast.DropViewStmt) (*Result, error) {
	if stmt.IfExists && e.mtm.Catalog().GetView(stmt.ViewName) == nil {
		return &Result{Message: fmt.Sprintf("View '%s' does not exist (IF EXISTS specified).", stmt.ViewName)}, nil
	}
	if err := e.mtm.Catalog().DropView(stmt.ViewName); err != nil {
		return nil, err
	}
	return &Result{Message: fmt.Sprintf("View '%s' dropped.", stmt.ViewName)}, nil
}

// quoteNames quotes each name and joins them with commas.
func quoteNames(names []string) string {
	quoted := make([]string, len(names))
	for i, name := range names {
		quoted[i] = token.QuoteName(name)
	}
	return strings.Join(quoted, ", ")
}
