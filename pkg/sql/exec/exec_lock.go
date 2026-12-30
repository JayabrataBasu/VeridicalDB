package exec

import (
	"cmp"
	"errors"
	"slices"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// ridColumn begins the names of the columns that say where rows are stored,
// which no query can mention.
const ridColumn = "\x00rid "

// tagFor makes a source give the RIDs of its rows if they are to be locked.
func (src *selectSource) tagFor(lock *ast.RowLock, table, alias string) error {
	name := cmp.Or(alias, table)
	if lock == nil || lock.Of != nil && indexFold(lock.Of, name) < 0 {
		return nil
	}
	if src.meta == nil {
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "FOR UPDATE can only lock rows of tables, which %q is not: name the tables with OF", name)
	}
	src.tagged = true
	src.schema.Columns = append(slices.Clip(src.schema.Columns), catalog.Column{Name: ridColumn + name, Type: catalog.TypeText})
	return nil
}

func (src *selectSource) tag(rid storage.RID, row []catalog.Value) []catalog.Value {
	if !src.tagged {
		return row
	}
	return append(slices.Clip(row), catalog.Value{Type: catalog.TypeText, Text: rid.Table, Int64: int64(rid.Page)<<16 | int64(rid.Slot)})
}

// selectLocked runs a SELECT ... FOR UPDATE. The rows are locked in the order of
// the result, and only as many as it has.
func (e *MVCCExecutor) selectLocked(stmt *ast.SelectStmt, tx *txn.Transaction) (*Result, error) {
	if isGrouped(stmt) || stmt.Distinct || len(stmt.DistinctOn) > 0 || hasWindowFunction(stmt) || stmt.TableName == "" {
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "FOR UPDATE needs a query whose rows are those of tables, without DISTINCT, GROUP BY, aggregates or window functions")
	}
	for _, name := range stmt.Lock.Of {
		is := func(table, alias string) bool { return strings.EqualFold(cmp.Or(alias, table), name) }
		if !is(stmt.TableName, stmt.TableAlias) && !slices.ContainsFunc(stmt.Joins, func(j ast.JoinClause) bool { return is(j.TableName, j.TableAlias) }) {
			return nil, sqlstate.Errorf(sqlstate.UndefinedTable, "relation %q in FOR UPDATE is not in the FROM clause", name)
		}
	}
	src, err := e.joinSources(stmt, tx)
	if err != nil {
		return nil, err
	}
	rows, err := e.rowsOf(src, stmt.Where, tx)
	if err != nil {
		return nil, err
	}
	all := *stmt
	all.Limit, all.Offset = nil, nil
	all.Columns = slices.Clone(stmt.Columns)
	tags := 0
	for _, col := range src.schema.Columns {
		if strings.HasPrefix(col.Name, ridColumn) {
			all.Columns = append(all.Columns, ast.SelectColumn{Name: col.Name})
			tags++
		}
	}
	result, err := e.project(&all, src.schema, rows, tx)
	if err != nil {
		return nil, err
	}

	var skip int64
	if stmt.Offset != nil {
		skip = *stmt.Offset
	}
	width := len(result.Columns) - tags
	kept := make([][]catalog.Value, 0)
	for _, row := range result.Rows {
		if stmt.Limit != nil && int64(len(kept)) >= *stmt.Limit {
			break
		}
		locked, err := e.lockRow(stmt.Lock, row[width:], tx)
		if err != nil {
			return nil, err
		}
		if !locked {
			continue
		}
		if skip > 0 {
			skip--
			continue
		}
		kept = append(kept, row[:width:width])
	}
	result.Columns, result.Rows = result.Columns[:width], kept
	return result, nil
}

// lockRow locks what one row of a result was made from. It returns false if the
// row is to be left out.
func (e *MVCCExecutor) lockRow(lock *ast.RowLock, tags []catalog.Value, tx *txn.Transaction) (bool, error) {
	for _, tag := range tags {
		if tag.IsNull { // of an outer join
			continue
		}
		err := e.mtm.LockRow(storage.RID{Table: tag.Text, Page: uint32(tag.Int64 >> 16), Slot: uint16(tag.Int64)}, tx)
		var busy *txn.BusyError
		switch {
		case err == nil:
		case errors.As(err, &busy) && lock.SkipLocked:
			return false, nil
		case errors.As(err, &busy) && lock.NoWait:
			return false, sqlstate.Errorf("55P03", "could not lock a row: another transaction has locked or changed it")
		default:
			return false, err
		}
	}
	return true, nil
}
