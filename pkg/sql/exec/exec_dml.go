package exec

import (
	"errors"
	"fmt"
	"reflect"
	"slices"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// INSERT, UPDATE, DELETE and MERGE. They find the rows to change and work out
// the new ones; a tableWriter stores them.

// target returns the table that a statement changes.
func (e *MVCCExecutor) target(name, alias string, tx *txn.Transaction) (*selectSource, error) {
	if tx == nil {
		return nil, fmt.Errorf("changing a table requires an active transaction")
	}
	meta, err := e.mtm.Catalog().GetTable(name)
	if err != nil {
		if _, ok := virtualTable(name); ok || e.view(name) != nil {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "%q is not a table: its rows cannot be changed", name)
		}
		return nil, err
	}
	src := newSource(name, alias, meta.Schema, nil)
	src.meta = meta
	return src, nil
}

// changed returns the result of a statement that changed rows. The values of
// RETURNING are taken from rows.
func (e *MVCCExecutor) changed(message string, n int, returning []ast.SelectColumn, schema *catalog.Schema, rows [][]catalog.Value, tx *txn.Transaction) (*Result, error) {
	result := &Result{}
	if len(returning) > 0 {
		for _, item := range returning {
			if item.Aggregate != nil {
				return nil, sqlstate.Errorf(sqlstate.GroupingError, "aggregate functions cannot be used in RETURNING")
			}
		}
		var err error
		if result, err = e.project(&ast.SelectStmt{Columns: returning}, schema, rows, tx); err != nil {
			return nil, err
		}
	}
	result.Message, result.RowsAffected = message, n
	return result, nil
}

// defaultValue returns the value of a column for which none is given.
func (e *MVCCExecutor) defaultValue(col catalog.Column) (catalog.Value, error) {
	switch {
	case col.DefaultExpr != "":
		expr, err := e.storedExpr(col.DefaultExpr)
		if err != nil {
			return catalog.Value{}, fmt.Errorf("default of column %s: %w", col.Name, err)
		}
		v, err := e.evalExpr(expr, nil, nil, nil)
		if err != nil {
			return v, err
		}
		return coerceValueMVCC(v, col.Type)
	case col.HasDefault && col.DefaultValue != nil:
		return *col.DefaultValue, nil
	}
	return catalog.Null(col.Type), nil
}

func (e *MVCCExecutor) executeInsert(stmt *ast.InsertStmt, tx *txn.Transaction) (*Result, error) {
	src, err := e.target(stmt.TableName, stmt.TableAlias, tx)
	if err != nil {
		return nil, err
	}
	meta := src.meta

	// The columns that values are given for.
	var columns []int
	for _, name := range stmt.Columns {
		_, i := src.schema.ColumnByName(name)
		if i < 0 {
			return nil, unknownColumn(name)
		}
		if slices.Contains(columns, i) {
			return nil, sqlstate.Errorf(sqlstate.DuplicateColumn, "column %s is given more than once", name)
		}
		columns = append(columns, i)
	}
	if len(stmt.Columns) == 0 {
		for i := range meta.Columns {
			columns = append(columns, i)
		}
	}

	w := e.newWriter(meta, tx)
	var conflictKeys []uniqueKey
	if stmt.OnConflict != nil {
		if conflictKeys, err = w.conflictKeys(stmt.OnConflict); err != nil {
			return nil, err
		}
	}
	both := src.schema.Join(newSource("excluded", "", meta.Schema, nil).schema)

	var stored [][]catalog.Value
	inserted, updated := 0, 0
	add := func(n int, given func(i int) (catalog.Value, bool, error)) error {
		values := make([]catalog.Value, len(meta.Columns))
		isGiven := make([]bool, len(values))
		for i, c := range columns {
			v, ok, err := given(i)
			if err == nil && ok {
				v, err = coerceValueMVCC(v, meta.Columns[c].Type)
			}
			if err != nil {
				return fmt.Errorf("row %d, column %s: %w", n, meta.Columns[c].Name, err)
			}
			values[c], isGiven[c] = v, ok
		}
		for i, col := range meta.Columns {
			if !isGiven[i] {
				if values[i], err = e.defaultValue(col); err != nil {
					return err
				}
			}
			if col.AutoIncrement && values[i].IsNull {
				if values[i], err = e.nextID(meta, i); err != nil {
					return err
				}
			}
		}
		conflict, err := w.insert(values, conflictKeys)
		if errors.Is(err, errRowSkipped) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("row %d: %w", n, err)
		}
		if conflict == nil {
			inserted++
			stored = append(stored, values)
			return nil
		}
		if stmt.OnConflict.DoNothing {
			return nil
		}
		if !txn.IsVisible(conflict.Header, tx.Snapshot, e.mtm.TxnManager(), tx.ID) {
			return txn.ErrSerializationFailure // it was inserted after the snapshot
		}
		row := slices.Concat(conflict.Values, values)
		if where := stmt.OnConflict.Where; where != nil {
			if match, err := e.evalCondition(where, both, row, tx); err != nil || !match {
				return err
			}
		}
		changed, err := e.assign(stmt.OnConflict.UpdateSet, meta, src.schema, both, row, tx)
		if err == nil {
			err = w.update(conflict.RID, conflict.Values, changed)
		}
		if errors.Is(err, errRowSkipped) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("row %d: %w", n, err)
		}
		updated++
		stored = append(stored, changed)
		return nil
	}

	if err := w.fireStatement(catalog.TriggerBefore, catalog.TriggerInsert); err != nil {
		return nil, err
	}
	if stmt.Select != nil {
		result, err := e.executeSelect(stmt.Select, tx)
		if err != nil {
			return nil, fmt.Errorf("INSERT SELECT: %w", err)
		}
		if err := checkCount(1, len(stmt.Columns), len(columns), len(result.Columns)); err != nil {
			return nil, err
		}
		for n, row := range result.Rows {
			if err := add(n+1, func(i int) (catalog.Value, bool, error) {
				if i >= len(row) {
					return catalog.Value{}, false, nil
				}
				return row[i], true, nil
			}); err != nil {
				return nil, err
			}
		}
	}
	for n, exprs := range stmt.ValuesList {
		if exprs != nil { // else it is DEFAULT VALUES
			if err := checkCount(n+1, len(stmt.Columns), len(columns), len(exprs)); err != nil {
				return nil, err
			}
		}
		err := add(n+1, func(i int) (catalog.Value, bool, error) {
			if i >= len(exprs) { // or DEFAULT VALUES
				return catalog.Value{}, false, nil
			}
			if _, ok := exprs[i].(*ast.DefaultExpr); ok {
				return catalog.Value{}, false, nil
			}
			v, err := e.evalExpr(exprs[i], nil, nil, tx)
			return v, true, err
		})
		if err != nil {
			return nil, err
		}
	}
	if err := w.finish(catalog.TriggerInsert); err != nil {
		return nil, err
	}

	message := fmt.Sprintf("%d rows inserted.", inserted)
	switch {
	case inserted > 0 && updated > 0:
		message = fmt.Sprintf("%d row(s) inserted, %d row(s) updated.", inserted, updated)
	case updated > 0:
		message = fmt.Sprintf("%d row(s) updated.", updated)
	case inserted == 1:
		message = "1 row inserted."
	}
	return e.changed(message, inserted+updated, stmt.Returning, src.schema, stored, tx)
}

func checkCount(row, named, columns, values int) error {
	switch {
	case columns == values, named == 0 && values < columns: // the others get their defaults
		return nil
	case named > 0:
		return sqlstate.Errorf(sqlstate.SyntaxError, "row %d: column count (%d) doesn't match value count (%d)", row, columns, values)
	}
	return sqlstate.Errorf(sqlstate.SyntaxError, "row %d: expected %d values, got %d", row, columns, values)
}

// assign returns the new version of a row. row starts with the table's columns,
// which target describes, and may go on with others; schema describes it all.
func (e *MVCCExecutor) assign(list []ast.Assignment, meta *catalog.TableMeta, target, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) ([]catalog.Value, error) {
	changed := slices.Clone(row[:len(meta.Columns)])
	for _, a := range list {
		_, i := target.ColumnByName(a.Column)
		if i < 0 {
			return nil, unknownColumn(a.Column)
		}
		col := meta.Columns[i]
		var v catalog.Value
		var err error
		if _, ok := a.Value.(*ast.DefaultExpr); !ok {
			v, err = e.evalExpr(a.Value, schema, row, tx)
		} else if v, err = e.defaultValue(col); err == nil && col.AutoIncrement && v.IsNull {
			v, err = e.nextID(meta, i)
		}
		if err == nil {
			v, err = coerceValueMVCC(v, col.Type)
		}
		if err != nil {
			return nil, fmt.Errorf("column %s: %w", a.Column, err)
		}
		changed[i] = v
	}
	return changed, nil
}

// foundRow is a row that a statement is going to change, followed by the
// columns of the row of another table that it was joined to, if any.
type foundRow struct {
	rid storage.RID
	row []catalog.Value
}

// otherTables returns the rows of the FROM clause of an UPDATE or DELETE of src,
// at least those that fit the conditions which concern only its tables.
func (e *MVCCExecutor) otherTables(src *selectSource, from *ast.SelectStmt, conditions []ast.Expression, tx *txn.Transaction) (right *selectSource, err error) {
	if from.With == nil && len(from.Joins) == 0 {
		return e.source(from.TableName, from.TableAlias, tx)
	}
	_, err = e.withCTEs(from.With, tx, func() (*Result, error) {
		query := *from
		schema, err := e.newTyper(nil).from(&query)
		if err != nil {
			return nil, err
		}
		var ready []ast.Expression
		for _, x := range conditions {
			// A name without a table means the target's column, if it has one.
			own := slices.ContainsFunc(columnsIn(reflect.ValueOf(x)), func(name string) bool {
				_, i := src.schema.ColumnByName(name)
				return i >= 0
			})
			if !own && resolves(x, schema) {
				ready = append(ready, x)
			}
		}
		query.Where = joinAnd(ready)
		right, err = e.joinSources(&query, tx)
		return nil, err
	})
	return right, err
}

// columnsIn returns the columns that an expression mentions.
func columnsIn(v reflect.Value) (names []string) {
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if ref, ok := v.Interface().(*ast.ColumnRef); ok && ref != nil {
			return []string{ref.Name}
		}
		if !v.IsNil() {
			return columnsIn(v.Elem())
		}
	case reflect.Slice:
		for i := range v.Len() {
			names = append(names, columnsIn(v.Index(i))...)
		}
	case reflect.Struct:
		if v.Type().PkgPath() == astPackage {
			for i := range v.NumField() {
				names = append(names, columnsIn(v.Field(i))...)
			}
		}
	}
	return names
}

// find returns the rows of a table for which where is true, each once. With
// another table it is joined to the first matching row there.
func (e *MVCCExecutor) find(src *selectSource, from *ast.SelectStmt, where ast.Expression, tx *txn.Transaction) ([]foundRow, *catalog.Schema, error) {
	var found []foundRow
	collect := func(rid storage.RID, row []catalog.Value) (bool, error) {
		found = append(found, foundRow{rid, row})
		return true, nil
	}
	if from == nil {
		err := e.scan(src, where, tx, collect)
		return found, src.schema, err
	}
	var own, joint []ast.Expression
	for _, x := range splitAnd(where) {
		if resolves(x, src.schema) {
			own = append(own, x)
		} else {
			joint = append(joint, x)
		}
	}
	if err := e.scan(src, joinAnd(own), tx, collect); err != nil {
		return nil, nil, err
	}
	right, err := e.otherTables(src, from, joint, tx)
	if err != nil {
		return nil, nil, err
	}
	j, err := e.newJoiner(src.schema, len(found), right, joinAnd(joint), false, tx)
	if err != nil {
		return nil, nil, err
	}
	var joined []foundRow
	row := make([]catalog.Value, len(j.schema.Columns))
	for _, f := range found {
		copy(row, f.row)
		err := j.match(row, func(int) (bool, error) {
			joined = append(joined, foundRow{f.rid, slices.Clone(row)})
			return false, nil
		})
		if err != nil {
			return nil, nil, err
		}
	}
	return joined, j.schema, nil
}

func (e *MVCCExecutor) executeUpdate(stmt *ast.UpdateStmt, tx *txn.Transaction) (*Result, error) {
	src, err := e.target(stmt.TableName, stmt.TableAlias, tx)
	if err != nil {
		return nil, err
	}
	found, schema, err := e.find(src, stmt.From, stmt.Where, tx)
	if err != nil {
		return nil, err
	}
	n := len(src.meta.Columns)
	changed := make([][]catalog.Value, len(found))
	for i, f := range found {
		if changed[i], err = e.assign(stmt.Assignments, src.meta, src.schema, schema, f.row, tx); err != nil {
			return nil, err
		}
	}
	for _, a := range stmt.Assignments { // even if no row is found
		if _, i := src.schema.ColumnByName(a.Column); i < 0 {
			return nil, unknownColumn(a.Column)
		}
	}
	w := e.newWriter(src.meta, tx)
	if err := w.fireStatement(catalog.TriggerBefore, catalog.TriggerUpdate); err != nil {
		return nil, err
	}
	var stored [][]catalog.Value
	for i, f := range found {
		err := w.update(f.rid, f.row[:n:n], changed[i])
		if errors.Is(err, errRowSkipped) {
			continue
		}
		if err != nil {
			return nil, err
		}
		stored = append(stored, slices.Concat(changed[i], f.row[n:]))
	}
	if err := w.finish(catalog.TriggerUpdate); err != nil {
		return nil, err
	}
	return e.changed(fmt.Sprintf("%d row(s) updated.", len(stored)), len(stored), stmt.Returning, schema, stored, tx)
}

func (e *MVCCExecutor) executeDelete(stmt *ast.DeleteStmt, tx *txn.Transaction) (*Result, error) {
	src, err := e.target(stmt.TableName, stmt.TableAlias, tx)
	if err != nil {
		return nil, err
	}
	found, schema, err := e.find(src, stmt.From, stmt.Where, tx)
	if err != nil {
		return nil, err
	}
	n := len(src.meta.Columns)
	w := e.newWriter(src.meta, tx)
	if err := w.fireStatement(catalog.TriggerBefore, catalog.TriggerDelete); err != nil {
		return nil, err
	}
	var deleted [][]catalog.Value
	for _, f := range found {
		err := w.delete(f.rid, f.row[:n:n])
		if errors.Is(err, errRowSkipped) {
			continue
		}
		if err != nil {
			return nil, err
		}
		deleted = append(deleted, f.row)
	}
	if err := w.finish(catalog.TriggerDelete); err != nil {
		return nil, err
	}
	return e.changed(fmt.Sprintf("%d row(s) deleted.", len(deleted)), len(deleted), stmt.Returning, schema, deleted, tx)
}

func (e *MVCCExecutor) executeMerge(stmt *ast.MergeStmt, tx *txn.Transaction) (*Result, error) {
	target, err := e.target(stmt.TargetTable, stmt.TargetAlias, tx)
	if err != nil {
		return nil, err
	}
	var source *selectSource
	if stmt.SourceQuery != nil {
		result, err := e.executeSelect(stmt.SourceQuery, tx)
		if err != nil {
			return nil, fmt.Errorf("error executing source query: %w", err)
		}
		source = newSource(stmt.SourceAlias, "", cteResultSchema(result), result.Rows)
	} else if source, err = e.source(stmt.SourceTable, stmt.SourceAlias, tx); err != nil {
		return nil, err
	}

	// Which rows of the target each row of the source matches, as of the start.
	found, _, err := e.find(target, nil, nil, tx)
	if err != nil {
		return nil, err
	}
	j, err := e.newJoiner(target.schema, len(found), source, stmt.Condition, true, tx)
	if err != nil {
		return nil, err
	}
	matches := make([][]int, len(j.right.rows))
	row := make([]catalog.Value, len(j.schema.Columns))
	for t, f := range found {
		copy(row, f.row)
		err := j.match(row, func(s int) (bool, error) {
			matches[s] = append(matches[s], t)
			return true, nil
		})
		if err != nil {
			return nil, fmt.Errorf("error evaluating MERGE condition: %w", err)
		}
	}

	w := e.newWriter(target.meta, tx)
	touched := make([]bool, len(found))
	inserted, updated, deleted := 0, 0, 0
	// choose returns the action for a row, or nil.
	choose := func(matched bool, row []catalog.Value) (*ast.MergeAction, error) {
		for i := range stmt.WhenClauses {
			when := &stmt.WhenClauses[i]
			if when.Matched != matched {
				continue
			}
			if when.Condition != nil {
				if match, err := e.evalCondition(when.Condition, j.schema, row, tx); err != nil {
					return nil, err
				} else if !match {
					continue
				}
			}
			if when.Action.ActionType == "DO NOTHING" {
				return nil, nil
			}
			return &when.Action, nil
		}
		return nil, nil
	}
	var events []catalog.TriggerEvent // that the statement may cause
	for _, when := range stmt.WhenClauses {
		event, ok := map[string]catalog.TriggerEvent{"INSERT": catalog.TriggerInsert, "UPDATE": catalog.TriggerUpdate, "DELETE": catalog.TriggerDelete}[when.Action.ActionType]
		if ok && !slices.Contains(events, event) {
			events = append(events, event)
			if err := w.fireStatement(catalog.TriggerBefore, event); err != nil {
				return nil, err
			}
		}
	}
	for s, from := range j.right.rows {
		for _, t := range matches[s] {
			row := slices.Concat(found[t].row, from)
			action, err := choose(true, row)
			if err != nil {
				return nil, err
			}
			if action == nil {
				continue
			}
			if touched[t] {
				return nil, sqlstate.Errorf("21000", "MERGE cannot change a row twice: more than one source row matches it")
			}
			touched[t] = true
			if action.ActionType == "DELETE" {
				err = w.delete(found[t].rid, found[t].row)
				if err == nil {
					deleted++
				}
			} else {
				var changed []catalog.Value
				if changed, err = e.assign(action.Assignments, target.meta, target.schema, j.schema, row, tx); err == nil {
					err = w.update(found[t].rid, found[t].row, changed)
				}
				if err == nil {
					updated++
				}
			}
			if err != nil && !errors.Is(err, errRowSkipped) {
				return nil, fmt.Errorf("MERGE %s: %w", action.ActionType, err)
			}
		}
		if len(matches[s]) > 0 {
			continue
		}
		row := slices.Concat(nullRow(target.schema), from)
		action, err := choose(false, row)
		if err != nil {
			return nil, err
		}
		if action == nil {
			continue
		}
		values, err := e.mergeValues(action, target, j.schema, row, tx)
		if err == nil {
			_, err = w.insert(values, nil)
		}
		if errors.Is(err, errRowSkipped) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("MERGE INSERT: %w", err)
		}
		inserted++
	}
	if err := w.finish(events...); err != nil {
		return nil, err
	}
	return &Result{
		Message:      fmt.Sprintf("MERGE: %d row(s) inserted, %d row(s) updated, %d row(s) deleted.", inserted, updated, deleted),
		RowsAffected: inserted + updated + deleted,
	}, nil
}

// mergeValues returns the row that a MERGE inserts: the defaults, with the
// given values assigned.
func (e *MVCCExecutor) mergeValues(action *ast.MergeAction, target *selectSource, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) ([]catalog.Value, error) {
	names := action.Columns
	if len(names) == 0 {
		for _, col := range target.meta.Columns {
			names = append(names, col.Name)
		}
	}
	if err := checkCount(1, len(action.Columns), len(names), len(action.Values)); err != nil {
		return nil, err
	}
	list := make([]ast.Assignment, len(names))
	for i, name := range names {
		list[i] = ast.Assignment{Column: name, Value: action.Values[i]}
	}
	values, err := e.assign(list, target.meta, target.schema, schema, row, tx)
	if err != nil {
		return nil, err
	}
	for i, col := range target.meta.Columns {
		if !containsFold(names, col.Name) {
			if values[i], err = e.defaultValue(col); err != nil {
				return nil, err
			}
		}
		if col.AutoIncrement && values[i].IsNull {
			if values[i], err = e.nextID(target.meta, i); err != nil {
				return nil, err
			}
		}
	}
	return values, nil
}
