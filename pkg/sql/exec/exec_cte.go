package exec

import (
	"fmt"
	"maps"
	"reflect"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// cteResultSchema builds a synthetic schema for a materialised CTE result,
// inferring column types from the first value of each.
func cteResultSchema(cteResult *Result) *catalog.Schema {
	cols := make([]catalog.Column, len(cteResult.Columns))
	for i, name := range cteResult.Columns {
		cols[i] = catalog.Column{ID: i, Name: name, Type: catalog.TypeText}
		if i < len(cteResult.elems) {
			cols[i].Elem = cteResult.elems[i]
		}
		for _, row := range cteResult.Rows {
			if row[i].Type != catalog.TypeUnknown {
				cols[i].Type = row[i].Type
				break
			}
		}
	}
	return &catalog.Schema{Columns: cols}
}

// withNames runs fn with a set of CTEs in scope.
func (e *MVCCExecutor) withNames(data map[string]*Result, fn func() (*Result, error)) (*Result, error) {
	e.cteMu.Lock()
	old := e.cteData
	e.cteData = data
	e.cteMu.Unlock()
	defer func() {
		e.cteMu.Lock()
		e.cteData = old
		e.cteMu.Unlock()
	}()
	return fn()
}

func (e *MVCCExecutor) setCTE(name string, result *Result) {
	e.cteMu.Lock()
	e.cteData[name] = result
	e.cteMu.Unlock()
}

// checkChanges refuses a statement one part of which reads a table that another
// part, in the WITH clause, changes: it should see the table as it was before.
func checkChanges(stmt ast.Statement) error {
	with := ast.WithOf(stmt)
	if with == nil {
		return nil
	}
	parts := []any{stmt}
	for _, cte := range with.CTEs {
		parts = append(parts, cte)
	}
	for i, cte := range with.CTEs {
		target := targetOf(cte.Change)
		if target == "" {
			continue
		}
		for j, part := range parts {
			reads := false
			switch {
			case j == i+1:
			case j == 0:
				main := reflect.New(reflect.TypeOf(stmt).Elem()).Elem()
				main.Set(reflect.ValueOf(stmt).Elem())
				main.FieldByName("With").SetZero()
				_, inserts := stmt.(*ast.InsertStmt)
				reads = mentions(main.Interface(), target) || !inserts && targetOf(stmt) == target
			default:
				other := part.(ast.CTE)
				_, inserts := other.Change.(*ast.InsertStmt)
				reads = mentions(other, target) || !inserts && targetOf(other.Change) == target
			}
			if reads {
				return sqlstate.Errorf(sqlstate.FeatureNotSupported, "a statement that changes table %q in its WITH clause cannot also read it: use two statements", target)
			}
		}
	}
	return nil
}

// targetOf returns the table that a statement changes, or "".
func targetOf(stmt ast.Statement) string {
	switch s := stmt.(type) {
	case *ast.InsertStmt:
		return s.TableName
	case *ast.UpdateStmt:
		return s.TableName
	case *ast.DeleteStmt:
		return s.TableName
	case *ast.MergeStmt:
		return s.TargetTable
	}
	return ""
}

// withCTEs runs fn with the CTEs of a WITH clause in scope, besides those that
// already are.
func (e *MVCCExecutor) withCTEs(with *ast.WithClause, tx *txn.Transaction, fn func() (*Result, error)) (*Result, error) {
	if with == nil {
		return fn()
	}
	return e.withNames(maps.Clone(e.cteData), func() (*Result, error) {
		for i := range with.CTEs {
			cte := &with.CTEs[i]
			result, err := e.runCTE(cte, tx)
			if err != nil {
				return nil, err
			}
			e.setCTE(cte.Name, result)
		}
		return fn()
	})
}

func (e *MVCCExecutor) runCTE(cte *ast.CTE, tx *txn.Transaction) (*Result, error) {
	var result *Result
	var err error
	switch {
	case cte.Change != nil:
		result, err = e.execute(cte.Change, tx)
	case cte.UnionQuery != nil && cte.Recursive && mentions(cte.UnionQuery, cte.Name):
		return e.runRecursiveCTE(cte, tx)
	case cte.UnionQuery != nil:
		result, err = e.executeUnion(cte.UnionQuery, tx)
	case cte.Query != nil:
		result, err = e.executeSelect(cte.Query, tx)
	default:
		err = fmt.Errorf("CTE %q has no query", cte.Name)
	}
	if err != nil {
		return nil, err
	}
	return renameResult(result, cte.Name, cte.Columns)
}

// renameResult gives the columns of a result the names listed after the name of
// a CTE or view, if any.
func renameResult(result *Result, of string, names []string) (*Result, error) {
	if len(names) == 0 {
		return result, nil
	}
	if len(names) != len(result.Columns) {
		return nil, sqlstate.Errorf("42P10", "%q has %d columns, but %d names are given for them", of, len(result.Columns), len(names))
	}
	return &Result{Columns: names, Rows: result.Rows}, nil
}

// mentions reports whether a query reads from a table or CTE of some name.
func mentions(query any, name string) bool {
	tables := make(map[string]bool)
	collectReads(reflect.ValueOf(query), tables, make(map[string]bool))
	_, ok := tables[name]
	return ok
}

// A recursive query that has not ended after this many steps never will.
const maxRecursion = 1_000_000

// runRecursiveCTE evaluates the right side of the UNION for the rows that the
// step before added, until there are no more.
func (e *MVCCExecutor) runRecursiveCTE(cte *ast.CTE, tx *txn.Transaction) (*Result, error) {
	if cte.UnionQuery.Op != "UNION" {
		return nil, sqlstate.Errorf(sqlstate.SyntaxError, "recursive query %q must be the UNION of a first part and a recursive one", cte.Name)
	}
	first, err := e.executeSelect(cte.UnionQuery.Left, tx)
	if err != nil {
		return nil, err
	}
	if first, err = renameResult(first, cte.Name, cte.Columns); err != nil {
		return nil, err
	}

	// Without ALL, a row found before is not new, which ends cycles.
	seen := make(map[string]bool)
	fresh := func(rows [][]catalog.Value) [][]catalog.Value {
		if cte.UnionQuery.All {
			return rows
		}
		var kept [][]catalog.Value
		for _, row := range rows {
			if key := rowKey(row); !seen[key] {
				seen[key] = true
				kept = append(kept, row)
			}
		}
		return kept
	}
	step := fresh(first.Rows)
	result := &Result{Columns: first.Columns, Rows: append([][]catalog.Value(nil), step...)}
	outer := e.cache
	defer func() { e.cache = outer }()
	for i := 0; len(step) > 0; i++ {
		if i == maxRecursion {
			return nil, sqlstate.Errorf("54001", "recursive query %q does not end", cte.Name)
		}
		e.setCTE(cte.Name, &Result{Columns: first.Columns, Rows: step})
		e.cache = newStatementCache() // subqueries may read the step before
		e.cache.now = outer.now
		next, err := e.executeSelect(cte.UnionQuery.Right, tx)
		if err != nil {
			return nil, err
		}
		if len(next.Columns) != len(first.Columns) {
			return nil, sqlstate.Errorf(sqlstate.SyntaxError, "both sides of UNION must have the same number of columns: %d and %d", len(first.Columns), len(next.Columns))
		}
		step = fresh(next.Rows)
		result.Rows = append(result.Rows, step...)
	}
	return result, nil
}

// viewResult runs the query of a view.
// inView calls fn for the query of a view, unless views are nested too deeply.
func (e *MVCCExecutor) inView(fn func() error) error {
	if e.viewDepth >= 100 {
		return sqlstate.Errorf("54001", "views refer to each other more than %d levels deep", e.viewDepth)
	}
	e.viewDepth++
	defer func() { e.viewDepth-- }()
	return fn()
}

func (e *MVCCExecutor) viewResult(view *ViewDef, tx *txn.Transaction) (*Result, error) {
	return e.withNames(make(map[string]*Result), func() (*Result, error) { // it cannot see the CTEs of its user
		var result *Result
		before := e.readFirst
		e.readFirst = before || e.callsFunction(view.Query)
		defer func() { e.readFirst = before }()
		err := e.inView(func() (err error) {
			result, err = e.executeSelect(view.Query, tx)
			return err
		})
		if err != nil {
			return nil, fmt.Errorf("error executing view '%s': %w", view.Name, err)
		}
		return renameResult(result, view.Name, view.Columns)
	})
}

func (e *MVCCExecutor) executeUnion(stmt *ast.UnionStmt, tx *txn.Transaction) (*Result, error) {
	if stmt.With != nil {
		main := *stmt
		main.With = nil
		return e.withCTEs(stmt.With, tx, func() (*Result, error) { return e.executeUnion(&main, tx) })
	}
	left, err := e.executeSelect(stmt.Left, tx)
	if err != nil {
		return nil, err
	}
	right, err := e.executeSelect(stmt.Right, tx)
	if err != nil {
		return nil, err
	}
	if len(left.Columns) != len(right.Columns) {
		return nil, sqlstate.Errorf(sqlstate.SyntaxError, "%s requires same number of columns on both sides (got %d and %d)",
			stmt.Op, len(left.Columns), len(right.Columns))
	}

	var rows [][]catalog.Value
	if stmt.Op == "UNION" {
		rows = append(append(rows, left.Rows...), right.Rows...)
		if !stmt.All {
			rows = deduplicateRows(rows)
		}
	} else {
		count := make(map[string]int) // how often a row is on the right
		for _, row := range right.Rows {
			count[rowKey(row)]++
		}
		seen := make(map[string]bool)
		for _, row := range left.Rows {
			key := rowKey(row)
			onRight := count[key] > 0
			if stmt.All { // each row on the right matches one on the left
				count[key]--
			} else if seen[key] {
				continue
			}
			seen[key] = true
			if onRight == (stmt.Op == "INTERSECT") {
				rows = append(rows, row)
			}
		}
	}

	last := &ast.SelectStmt{Columns: []ast.SelectColumn{{Star: true}}, OrderBy: stmt.OrderBy}
	if last.Limit, err = e.evalLimit(stmt.Limit, stmt.LimitExpr, tx); err != nil {
		return nil, err
	}
	if last.Offset, err = e.evalLimit(stmt.Offset, stmt.OffsetExpr, tx); err != nil {
		return nil, err
	}
	return e.project(last, cteResultSchema(&Result{Columns: left.Columns, Rows: rows}), rows, tx)
}
