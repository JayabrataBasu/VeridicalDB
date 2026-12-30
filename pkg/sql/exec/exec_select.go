package exec

import (
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// Every SELECT takes the same way: its rows are read from the sources in the
// FROM clause, joined, filtered, grouped, projected, sorted and cut off, so that
// a clause works the same way, or fails the same way, whatever the rows come
// from.

func (e *MVCCExecutor) executeSelect(stmt *ast.SelectStmt, tx *txn.Transaction) (*Result, error) {
	if tx == nil {
		return nil, fmt.Errorf("SELECT requires an active transaction")
	}
	if stmt.With != nil {
		main := *stmt
		main.With = nil
		return e.withCTEs(stmt.With, tx, func() (*Result, error) { return e.executeSelect(&main, tx) })
	}
	if stmt.LimitExpr != nil || stmt.OffsetExpr != nil {
		limited := *stmt
		var err error
		if limited.Limit, err = e.evalLimit(stmt.Limit, stmt.LimitExpr, tx); err != nil {
			return nil, err
		}
		if limited.Offset, err = e.evalLimit(stmt.Offset, stmt.OffsetExpr, tx); err != nil {
			return nil, err
		}
		limited.LimitExpr, limited.OffsetExpr = nil, nil
		stmt = &limited
	}

	if stmt.Lock != nil {
		return e.selectLocked(stmt, tx)
	}

	var src *selectSource
	var err error
	switch {
	case stmt.Function != nil:
		src, err = e.tableFunction(stmt.Function, tx)
	case stmt.TableName == "": // one row without columns
		src = &selectSource{schema: &catalog.Schema{}, rows: [][]catalog.Value{{}}}
	case len(stmt.Joins) > 0:
		src, err = e.joinSources(stmt, tx)
	default:
		src, err = e.source(stmt.TableName, stmt.TableAlias, tx)
	}
	if err != nil {
		return nil, err
	}

	elems := e.arrayElements(stmt, src.schema)
	withElems := func(result *Result, err error) (*Result, error) {
		if err == nil {
			result.elems = elems
		}
		return result, err
	}
	if stmt, src, err = e.expandSets(stmt, src, tx); err != nil {
		return nil, err
	}

	if isGrouped(stmt) {
		g, err := e.newGrouping(stmt, src.schema, tx)
		if err != nil {
			return nil, err
		}
		// Rows are added to their groups as they are read, not kept.
		err = e.scan(src, stmt.Where, tx, func(_ storage.RID, row []catalog.Value) (bool, error) {
			return true, g.add(row)
		})
		if err != nil {
			return nil, err
		}
		return withElems(e.finishGroups(g, tx))
	}

	last := int64(-1) // the number of rows that is enough
	if len(stmt.OrderBy) == 0 && !stmt.Distinct && len(stmt.DistinctOn) == 0 && !hasWindowFunction(stmt) && stmt.Limit != nil {
		last = *stmt.Limit
		if stmt.Offset != nil {
			last += *stmt.Offset
		}
	}
	var rows [][]catalog.Value
	if last != 0 {
		err = e.scan(src, stmt.Where, tx, func(_ storage.RID, row []catalog.Value) (bool, error) {
			rows = append(rows, row)
			return int64(len(rows)) != last, nil
		})
		if err != nil {
			return nil, err
		}
	}
	return withElems(e.project(stmt, src.schema, rows, tx))
}

// arrayElements returns the types of the elements of output columns that are
// arrays, or nil if there are none.
func (e *MVCCExecutor) arrayElements(stmt *ast.SelectStmt, schema *catalog.Schema) []catalog.DataType {
	var elems []catalog.DataType
	found := false
	t := e.newTyper(nil)
	add := func(x ast.Expression) {
		elem, _ := t.elem(x, schema)
		elems = append(elems, elem)
		found = found || elem != catalog.TypeUnknown
	}
	for _, item := range stmt.Columns {
		if item.Star {
			for _, i := range starColumns(item, schema) {
				elems = append(elems, schema.Columns[i].Elem)
				found = found || schema.Columns[i].Elem != catalog.TypeUnknown
			}
			continue
		}
		add(itemExpr(item))
	}
	if !found {
		return nil
	}
	return elems
}

// expandSets handles functions in the select list that return several rows: each
// row of src becomes as many as the longest result has, with the results in
// additional columns.
func (e *MVCCExecutor) expandSets(stmt *ast.SelectStmt, src *selectSource, tx *txn.Transaction) (*ast.SelectStmt, *selectSource, error) {
	var sets []*ast.TableFunction
	columns := make([]ast.SelectColumn, len(stmt.Columns))
	for i, item := range stmt.Columns {
		columns[i] = item
		x, err := mapExpr(item.Expression, func(x ast.Expression) (ast.Expression, error) {
			fn, ok := x.(*ast.FunctionExpr)
			if !ok || !ast.ReturnsSet(strings.ToUpper(fn.Name)) {
				return nil, nil
			}
			if len(fn.Args) == 0 {
				return nil, sqlstate.Errorf(sqlstate.UndefinedFunction, "%s needs an argument", strings.ToLower(fn.Name))
			}
			sets = append(sets, &ast.TableFunction{Name: strings.ToUpper(fn.Name), Args: fn.Args})
			return &ast.ColumnRef{Name: fmt.Sprintf("\x00set %d", len(sets))}, nil
		})
		if err != nil {
			return nil, nil, err
		}
		if x != item.Expression {
			columns[i].Expression, columns[i].Alias = x, outputName(item)
		}
	}
	if len(sets) == 0 {
		return stmt, src, nil
	}
	if isGrouped(stmt) {
		return nil, nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "functions that return rows cannot be in the select list together with aggregates or GROUP BY")
	}
	rows, err := e.rowsOf(src, stmt.Where, tx)
	if err != nil {
		return nil, nil, err
	}
	schema := src.schema.Join(&catalog.Schema{})
	empty := make([]catalog.Value, len(sets))
	for i, fn := range sets {
		col := e.newTyper(nil).functionColumns(fn, src.schema)[0]
		col.Name = fmt.Sprintf("\x00set %d", i+1)
		schema.Columns = append(schema.Columns, col)
		empty[i] = catalog.Null(col.Type)
	}
	expanded := &selectSource{schema: schema}
	for _, row := range rows {
		first := len(expanded.rows)
		for i, fn := range sets {
			values, err := e.setRows(fn, src.schema, row, tx)
			if err != nil {
				return nil, nil, err
			}
			for n, value := range values {
				if first+n == len(expanded.rows) {
					expanded.rows = append(expanded.rows, slices.Concat(row, empty))
				}
				expanded.rows[first+n][len(row)+i] = value[0]
			}
		}
	}
	query := *stmt
	query.Columns, query.Where = columns, nil
	return &query, expanded, nil
}

func hasWindowFunction(stmt *ast.SelectStmt) bool {
	return slices.ContainsFunc(stmt.Columns, func(c ast.SelectColumn) bool {
		_, ok := c.Expression.(*ast.WindowFuncExpr)
		return ok
	})
}

// evalLimit returns the value of LIMIT or OFFSET. NULL means that there is none.
func (e *MVCCExecutor) evalLimit(plain *int64, expr ast.Expression, tx *txn.Transaction) (*int64, error) {
	if expr == nil {
		return plain, nil
	}
	v, err := e.evalExpr(expr, nil, nil, tx)
	if err == nil {
		v, err = coerceValueMVCC(v, catalog.TypeInt64)
	}
	if err != nil || v.IsNull {
		return nil, err
	}
	if v.Int64 < 0 {
		return nil, sqlstate.Errorf("2201W", "LIMIT and OFFSET must not be negative")
	}
	return &v.Int64, nil
}

// evaluator returns a function that evaluates a column or, if given, an
// expression for the row at a position.
func (e *MVCCExecutor) evaluator(column string, expr ast.Expression, schema *catalog.Schema, rows [][]catalog.Value, tx *txn.Transaction) (func(i int) (catalog.Value, error), error) {
	if expr != nil {
		return func(i int) (catalog.Value, error) { return e.evalExpr(expr, schema, rows[i], tx) }, nil
	}
	_, idx := schema.ColumnByName(column)
	if idx < 0 {
		return nil, unknownColumn(column)
	}
	return func(i int) (catalog.Value, error) { return rows[i][idx], nil }, nil
}

// project evaluates the select list for every row, then sorts and limits.
func (e *MVCCExecutor) project(stmt *ast.SelectStmt, schema *catalog.Schema, rows [][]catalog.Value, tx *txn.Transaction) (*Result, error) {
	var names []string
	out := make([][]catalog.Value, len(rows))
	for i := range out {
		out[i] = make([]catalog.Value, 0, len(stmt.Columns))
	}
	for _, item := range stmt.Columns {
		if item.Star {
			columns := starColumns(item, schema)
			if len(columns) == 0 && item.Name != "" {
				return nil, undefinedTable(item.Name)
			}
			if len(schema.Columns) == 0 {
				return nil, sqlstate.Errorf(sqlstate.SyntaxError, "SELECT * requires a FROM clause")
			}
			for _, c := range columns {
				names = append(names, schema.Columns[c].Name)
				for i, row := range rows {
					out[i] = append(out[i], row[c])
				}
			}
			continue
		}
		names = append(names, outputName(item))

		if wf, ok := item.Expression.(*ast.WindowFuncExpr); ok {
			values, err := computeWindowFunction(wf, rows, schema, func(x ast.Expression) (catalog.Value, error) {
				return e.evalExpr(x, schema, nil, tx)
			})
			if err != nil {
				return nil, err
			}
			for i := range out {
				out[i] = append(out[i], values[i])
			}
			continue
		}
		value, err := e.evaluator(item.Name, item.Expression, schema, rows, tx)
		if err != nil {
			return nil, err
		}
		for i := range rows {
			v, err := value(i)
			if err != nil {
				return nil, err
			}
			out[i] = append(out[i], v)
		}
	}

	// output returns the values of an output column, by name or number, or of
	// one of the table if there is none.
	output := func(clause, column string, expr ast.Expression) (func(i int) (catalog.Value, error), error) {
		if n, ok := ordinal(expr); ok {
			if n < 1 || n > int64(len(names)) {
				return nil, sqlstate.Errorf("42P10", "%s position %d is not in the select list", clause, n)
			}
			return func(i int) (catalog.Value, error) { return out[i][n-1], nil }, nil
		}
		if expr == nil {
			if idx := indexFold(names, column); idx >= 0 {
				return func(i int) (catalog.Value, error) { return out[i][idx], nil }, nil
			}
		}
		value, err := e.evaluator(column, expr, schema, rows, tx)
		if err != nil {
			return nil, sqlstate.Errorf(sqlstate.UndefinedColumn, "unknown column in %s: %s", clause, column)
		}
		return value, nil
	}
	type sorted struct{ on, key, row []catalog.Value }
	list := make([]sorted, len(out))
	for i := range out {
		list[i].row = out[i]
	}
	for _, column := range stmt.DistinctOn {
		value, err := output("DISTINCT ON", column, nil)
		if err != nil {
			return nil, err
		}
		for i := range list {
			v, err := value(i)
			if err != nil {
				return nil, err
			}
			list[i].on = append(list[i].on, v)
		}
	}
	if len(stmt.OrderBy) > 0 {
		for _, ob := range stmt.OrderBy {
			value, err := output("ORDER BY", ob.Column, ob.Expr)
			if err != nil {
				return nil, err
			}
			for i := range list {
				v, err := value(i)
				if err != nil {
					return nil, err
				}
				list[i].key = append(list[i].key, v)
			}
		}
		sort.SliceStable(list, func(i, j int) bool { return lessBy(stmt.OrderBy, list[i].key, list[j].key) })
	}
	seen := make(map[string]bool)
	kept := make([][]catalog.Value, 0, len(list))
	for _, item := range list {
		if len(stmt.DistinctOn) > 0 || stmt.Distinct {
			key := rowKey(item.row)
			if len(stmt.DistinctOn) > 0 {
				key = rowKey(item.on)
			}
			if seen[key] {
				continue
			}
			seen[key] = true
		}
		kept = append(kept, item.row)
	}
	if stmt.Offset != nil {
		kept = kept[min(max(*stmt.Offset, 0), int64(len(kept))):]
	}
	if stmt.Limit != nil && *stmt.Limit >= 0 {
		kept = kept[:min(*stmt.Limit, int64(len(kept)))]
	}
	return &Result{Columns: names, Rows: kept}, nil
}

// lessBy reports whether a row with sort key a comes before one with key b.
func lessBy(orderBy []ast.OrderByClause, a, b []catalog.Value) bool {
	for k, ob := range orderBy {
		if a[k].IsNull != b[k].IsNull {
			return a[k].IsNull == ob.NullsFirst
		}
		if cmp := compareValuesForSort(a[k], b[k]); cmp != 0 {
			return (cmp < 0) != ob.Desc
		}
	}
	return false
}

// ordinal returns the number of the output column that a number in ORDER BY or
// GROUP BY stands for.
func ordinal(expr ast.Expression) (int64, bool) {
	lit, ok := expr.(*ast.LiteralExpr)
	if !ok || lit.Value.IsNull || !isInteger(lit.Value.Type) {
		return 0, false
	}
	v, err := coerceValueMVCC(lit.Value, catalog.TypeInt64)
	return v.Int64, err == nil
}

// outputName returns the name of a select list item in the result.
func outputName(item ast.SelectColumn) string {
	switch {
	case item.Alias != "":
		return item.Alias
	case item.Aggregate != nil:
		return fmt.Sprintf("%s(%s)", item.Aggregate.Function, item.Aggregate.Arg)
	case item.Expression != nil:
		switch x := item.Expression.(type) {
		case *ast.WindowFuncExpr:
			return x.Function
		case *ast.FunctionExpr:
			if x.Name == "GROUPING" {
				return x.Name
			}
		}
		return "expr"
	}
	// Without the table, so that a join names its columns like a table does.
	parts := splitQualifiedName(item.Name)
	return parts[len(parts)-1]
}

func indexFold(names []string, name string) int {
	return slices.IndexFunc(names, func(n string) bool { return strings.EqualFold(n, name) })
}

// grouping collects the rows of a query with GROUP BY or aggregate functions.
type grouping struct {
	e       *MVCCExecutor
	tx      *txn.Transaction
	stmt    *ast.SelectStmt // in terms of the columns of groupSchema
	schema  *catalog.Schema // of the rows added
	keys    []ast.Expression
	keyIDs  []ast.Expression // the keys in a form that can be compared
	aggs    []aggregate
	aggIDs  []aggregate
	flags   []int      // the keys that GROUPING() is asked about
	sets    []groupSet // one, unless there are GROUPING SETS
	grouped bool       // whether there is a GROUP BY at all

	// determined has the columns of tables whose primary key is among the keys.
	// Each has one value in a group, so it may be used like a key.
	determined map[int]bool
}

type aggregate struct {
	fn       string
	arg      ast.Expression // nil for *
	distinct bool

	separator ast.Expression   // of STRING_AGG
	order     []ast.Expression // what STRING_AGG and ARRAY_AGG sort by
	desc      []bool
}

// keeps reports whether the function needs all the values.
func (a *aggregate) keeps() bool { return a.fn == "STRING_AGG" || a.fn == "ARRAY_AGG" }

type groupSet struct {
	keys   []bool // which of the keys it groups by
	groups map[string]*groupState
	order  []*groupState
}

func isGrouped(stmt *ast.SelectStmt) bool {
	if len(stmt.GroupBy) > 0 || len(stmt.GroupingSets) > 0 || stmt.Having != nil {
		return true
	}
	found := false
	look := func(x ast.Expression) {
		visitExpr(x, func(x ast.Expression) {
			if fn, ok := x.(*ast.FunctionExpr); ok && isAggregateName(fn.Name) {
				found = true
			}
		})
	}
	for _, c := range stmt.Columns {
		found = found || c.Aggregate != nil
		look(c.Expression)
	}
	for _, ob := range stmt.OrderBy {
		look(ob.Expr)
	}
	return found
}

func isAggregateName(name string) bool {
	switch strings.ToUpper(name) {
	case "COUNT", "SUM", "AVG", "MIN", "MAX", "STRING_AGG", "ARRAY_AGG", "BOOL_AND", "BOOL_OR", "EVERY":
		return true
	}
	return false
}

func (e *MVCCExecutor) newGrouping(stmt *ast.SelectStmt, schema *catalog.Schema, tx *txn.Transaction) (*grouping, error) {
	g := &grouping{e: e, tx: tx, schema: schema, grouped: len(stmt.GroupBy) > 0 || len(stmt.GroupingSets) > 0}
	stmt = expandStars(stmt, schema)
	names := make([]string, len(stmt.Columns))
	for i, item := range stmt.Columns {
		names[i] = outputName(item)
	}

	// The keys: columns, output columns by name or number, or expressions.
	var plain []int
	exprs := stmt.GroupExprs
	for _, name := range stmt.GroupBy {
		var expr ast.Expression = &ast.ColumnRef{Name: name}
		if name == "" {
			expr, exprs = exprs[0], exprs[1:]
			if n, ok := ordinal(expr); ok {
				if n < 1 || n > int64(len(stmt.Columns)) {
					return nil, sqlstate.Errorf("42P10", "GROUP BY position %d is not in the select list", n)
				}
				expr = itemExpr(stmt.Columns[n-1])
			}
		} else if _, i := schema.ColumnByName(name); i < 0 {
			if i = indexFold(names, name); i < 0 || stmt.Columns[i].Star {
				return nil, sqlstate.Errorf(sqlstate.UndefinedColumn, "unknown column in GROUP BY: %s", name)
			}
			expr = itemExpr(stmt.Columns[i])
		}
		k, err := g.key(expr)
		if err != nil {
			return nil, err
		}
		plain = append(plain, k)
	}
	sets := [][]int{nil}
	if len(stmt.GroupingSets) > 0 {
		sets = nil
	}
	for _, set := range stmt.GroupingSets {
		var keys []int
		for _, name := range set.Columns {
			k, err := g.key(&ast.ColumnRef{Name: name})
			if err != nil {
				return nil, sqlstate.Errorf(sqlstate.UndefinedColumn, "unknown column in GROUPING SETS: %s", name)
			}
			keys = append(keys, k)
		}
		sets = append(sets, keys)
	}
	for _, set := range sets {
		s := groupSet{keys: make([]bool, len(g.keys)), groups: make(map[string]*groupState)}
		for _, k := range append(set, plain...) {
			s.keys[k] = true
		}
		g.sets = append(g.sets, s)
	}

	if len(stmt.GroupingSets) == 0 {
		g.determined = e.determinedColumns(stmt, g)
	}

	grouped := *stmt
	grouped.Columns = make([]ast.SelectColumn, len(stmt.Columns))
	for i, item := range stmt.Columns {
		if item.Star {
			return nil, sqlstate.Errorf(sqlstate.GroupingError, "SELECT * cannot be used with GROUP BY or aggregate functions")
		}
		expr, err := g.rewrite(itemExpr(item), nil)
		if err != nil {
			return nil, err
		}
		grouped.Columns[i] = ast.SelectColumn{Expression: expr, Alias: names[i]}
	}
	outputs := func(name string) ast.Expression {
		if i := indexFold(names, name); i >= 0 {
			return grouped.Columns[i].Expression
		}
		return nil
	}
	var err error
	if grouped.Having, err = g.rewrite(stmt.Having, outputs); err != nil {
		return nil, err
	}
	grouped.OrderBy = slices.Clone(stmt.OrderBy)
	for i, ob := range stmt.OrderBy {
		if _, ok := ordinal(ob.Expr); ok || ob.Expr == nil && indexFold(names, ob.Column) >= 0 {
			continue
		}
		expr := ob.Expr
		if expr == nil {
			expr = &ast.ColumnRef{Name: ob.Column}
		}
		if grouped.OrderBy[i].Expr, err = g.rewrite(expr, outputs); err != nil {
			return nil, err
		}
	}
	g.stmt = &grouped
	return g, nil
}

// expandStars replaces * in a select list by the columns that it means.
func expandStars(stmt *ast.SelectStmt, schema *catalog.Schema) *ast.SelectStmt {
	if len(stmt.GroupBy) == 0 || !slices.ContainsFunc(stmt.Columns, func(c ast.SelectColumn) bool { return c.Star }) {
		return stmt
	}
	expanded := *stmt
	expanded.Columns = nil
	for _, item := range stmt.Columns {
		if !item.Star {
			expanded.Columns = append(expanded.Columns, item)
			continue
		}
		for _, i := range starColumns(item, schema) {
			name := fmt.Sprintf("\x00column %d", i)
			schema.AddName(name, i)
			expanded.Columns = append(expanded.Columns, ast.SelectColumn{Name: name, Alias: schema.Columns[i].Name})
		}
	}
	return &expanded
}

func (e *MVCCExecutor) determinedColumns(stmt *ast.SelectStmt, g *grouping) map[int]bool {
	keys := make(map[int]bool)
	for _, key := range g.keys {
		if ref, ok := key.(*ast.ColumnRef); ok {
			_, i := g.schema.ColumnByName(ref.Name)
			keys[i] = true
		}
	}
	determined := make(map[int]bool)
	first := 0
	for i := -1; i < len(stmt.Joins); i++ {
		name := stmt.TableName
		if i >= 0 {
			if stmt.Joins[i].Subquery != nil {
				break // which has an unknown number of columns
			}
			name = stmt.Joins[i].TableName
		}
		src, err := e.newTyper(nil).table(name)
		if err != nil {
			break
		}
		if meta, err := e.mtm.Catalog().GetTable(name); err == nil && len(meta.Columns) == len(src) && !e.isCTE(name) {
			primary := primaryKey(meta)
			if len(primary) > 0 && !slices.ContainsFunc(primary, func(c int) bool { return !keys[first+c] }) {
				for c := range src {
					determined[first+c] = true
				}
			}
		}
		first += len(src)
	}
	return determined
}

func (e *MVCCExecutor) isCTE(name string) bool {
	e.cteMu.RLock()
	defer e.cteMu.RUnlock()
	_, ok := e.cteData[name]
	return ok
}

// itemExpr returns an item of a select list as an expression.
func itemExpr(item ast.SelectColumn) ast.Expression {
	switch {
	case item.Expression != nil:
		return item.Expression
	case item.Aggregate == nil:
		return &ast.ColumnRef{Name: item.Name}
	}
	var arg ast.Expression = &ast.ColumnRef{Name: item.Aggregate.Arg}
	if item.Aggregate.Arg == "*" {
		arg = &ast.LiteralExpr{Value: catalog.NewText("*")}
	}
	if item.Aggregate.Distinct {
		arg = &ast.FunctionExpr{Name: "DISTINCT", Args: []ast.Expression{arg}}
	}
	return &ast.FunctionExpr{Name: item.Aggregate.Function, Args: []ast.Expression{arg}}
}

// id returns an expression in which each column has one name, so that equal
// expressions look the same.
func (g *grouping) id(expr ast.Expression) (ast.Expression, error) {
	return mapExpr(expr, func(x ast.Expression) (ast.Expression, error) {
		ref, ok := x.(*ast.ColumnRef)
		if !ok {
			return nil, nil
		}
		_, i := g.schema.ColumnByName(ref.Name)
		if i < 0 {
			return nil, unknownColumn(ref.Name)
		}
		return &ast.ColumnRef{Name: fmt.Sprintf("column %d", i)}, nil
	})
}

// key returns the position of a key, which it adds if it is new.
func (g *grouping) key(expr ast.Expression) (int, error) {
	id, err := g.id(expr)
	if err != nil {
		return 0, err
	}
	if k := g.findKey(id); k >= 0 {
		return k, nil
	}
	g.keys, g.keyIDs = append(g.keys, expr), append(g.keyIDs, id)
	return len(g.keys) - 1, nil
}

func (g *grouping) findKey(id ast.Expression) int {
	return slices.IndexFunc(g.keyIDs, func(k ast.Expression) bool { return reflect.DeepEqual(k, id) })
}

// rewrite expresses expr in terms of the columns of groupSchema. A name that is
// not a column is looked up with outputs, if given.
func (g *grouping) rewrite(expr ast.Expression, outputs func(name string) ast.Expression) (ast.Expression, error) {
	return mapExpr(expr, func(x ast.Expression) (ast.Expression, error) {
		if id, err := g.id(x); err == nil {
			if k := g.findKey(id); k >= 0 {
				return &ast.ColumnRef{Name: keyName(k)}, nil
			}
		}
		switch x := x.(type) {
		case *ast.WindowFuncExpr:
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "window functions cannot be used with GROUP BY or aggregate functions")
		case *ast.ColumnRef:
			if outputs != nil {
				if out := outputs(x.Name); out != nil {
					return out, nil
				}
			}
			_, i := g.schema.ColumnByName(x.Name)
			if i < 0 {
				return nil, unknownColumn(x.Name)
			}
			if g.determined[i] {
				k, err := g.key(x)
				if err != nil {
					return nil, err
				}
				g.sets[0].keys = append(g.sets[0].keys, true)
				return &ast.ColumnRef{Name: keyName(k)}, nil
			}
			return nil, sqlstate.Errorf(sqlstate.GroupingError, "column %s must appear in GROUP BY clause or be used in an aggregate function", x.Name)
		case *ast.FunctionExpr:
			if x.Name == "GROUPING" {
				return g.flag(x)
			}
			if isAggregateName(x.Name) {
				return g.aggregate(x)
			}
		}
		return nil, nil
	})
}

// flag returns a reference to the result of GROUPING(key).
func (g *grouping) flag(x *ast.FunctionExpr) (ast.Expression, error) {
	if len(x.Args) == 1 {
		if id, err := g.id(x.Args[0]); err == nil {
			if k := g.findKey(id); k >= 0 {
				if !slices.Contains(g.flags, k) {
					g.flags = append(g.flags, k)
				}
				return &ast.ColumnRef{Name: flagName(k)}, nil
			}
		}
	}
	return nil, sqlstate.Errorf(sqlstate.GroupingError, "the argument of GROUPING must be one of the columns grouped by")
}

// aggregate returns a reference to the result of an aggregate function.
func (g *grouping) aggregate(x *ast.FunctionExpr) (ast.Expression, error) {
	agg := aggregate{fn: strings.ToUpper(x.Name)}
	args := x.Args
	for len(args) > 0 {
		fn, ok := args[len(args)-1].(*ast.FunctionExpr)
		if !ok || fn.Name != ast.AggregateOrder && fn.Name != ast.AggregateOrderDesc {
			break
		}
		if args = args[:len(args)-1]; agg.keeps() { // it matters to no other
			agg.order = append([]ast.Expression{fn.Args[0]}, agg.order...)
			agg.desc = append([]bool{fn.Name == ast.AggregateOrderDesc}, agg.desc...)
		}
	}
	if agg.fn == "STRING_AGG" {
		if len(args) != 2 {
			return nil, sqlstate.Errorf(sqlstate.UndefinedFunction, "STRING_AGG needs two arguments, not %d", len(args))
		}
		agg.separator, args = args[1], args[:1]
	}
	if len(args) != 1 {
		return nil, sqlstate.Errorf(sqlstate.UndefinedFunction, "%s needs one argument, not %d", agg.fn, len(args))
	}
	agg.arg = args[0]
	if fn, ok := agg.arg.(*ast.FunctionExpr); ok && fn.Name == "DISTINCT" {
		if len(fn.Args) != 1 {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "%s(DISTINCT) of several values is not supported", agg.fn)
		}
		agg.distinct, agg.arg = true, fn.Args[0]
	}
	if lit, ok := agg.arg.(*ast.LiteralExpr); ok && lit.Value.Text == "*" {
		if agg.fn != "COUNT" {
			return nil, sqlstate.Errorf(sqlstate.UndefinedFunction, "%s(*) is not supported", agg.fn)
		}
		agg.arg = nil
	}
	nested := false
	for _, x := range append([]ast.Expression{agg.arg, agg.separator}, agg.order...) {
		visitExpr(x, func(x ast.Expression) {
			if fn, ok := x.(*ast.FunctionExpr); ok && isAggregateName(fn.Name) {
				nested = true
			}
		})
	}
	if nested {
		return nil, sqlstate.Errorf(sqlstate.GroupingError, "aggregate functions cannot be nested")
	}
	id := agg
	var err error
	if id.arg, err = g.id(agg.arg); err != nil {
		return nil, err
	}
	if id.separator, err = g.id(agg.separator); err != nil {
		return nil, err
	}
	id.order = slices.Clone(agg.order)
	for i, x := range agg.order {
		if id.order[i], err = g.id(x); err != nil {
			return nil, err
		}
	}
	i := slices.IndexFunc(g.aggIDs, func(a aggregate) bool { return reflect.DeepEqual(a, id) })
	if i < 0 {
		i = len(g.aggs)
		g.aggs, g.aggIDs = append(g.aggs, agg), append(g.aggIDs, id)
	}
	return &ast.ColumnRef{Name: aggName(i)}, nil
}

// Names no column of a table can have.
func keyName(i int) string  { return fmt.Sprintf("group key %d", i) }
func aggName(i int) string  { return fmt.Sprintf("aggregate %d", i) }
func flagName(i int) string { return fmt.Sprintf("grouping %d", i) }

// groupSchema describes one row per group: its key, then its aggregates, then
// the results of GROUPING.
func (g *grouping) groupSchema() *catalog.Schema {
	schema := &catalog.Schema{}
	for i := range g.keys {
		schema.Columns = append(schema.Columns, catalog.Column{Name: keyName(i)})
	}
	for i := range g.aggs {
		schema.Columns = append(schema.Columns, catalog.Column{Name: aggName(i)})
	}
	for _, k := range g.flags {
		schema.Columns = append(schema.Columns, catalog.Column{Name: flagName(k)})
	}
	return schema
}

func (g *grouping) add(row []catalog.Value) error {
	key := make([]catalog.Value, len(g.keys))
	for i, x := range g.keys {
		var err error
		if key[i], err = g.e.evalExpr(x, g.schema, row, g.tx); err != nil {
			return err
		}
	}
	args := make([]catalog.Value, len(g.aggs))
	items := make(map[int]aggregateItem)
	for i, agg := range g.aggs {
		if agg.arg == nil {
			continue
		}
		var err error
		if args[i], err = g.e.evalExpr(agg.arg, g.schema, row, g.tx); err != nil {
			return err
		}
		if !agg.keeps() || args[i].IsNull && agg.fn == "STRING_AGG" {
			continue
		}
		item := aggregateItem{value: args[i]}
		if agg.separator != nil {
			if item.separator, err = g.e.evalExpr(agg.separator, g.schema, row, g.tx); err != nil {
				return err
			}
		}
		for _, x := range agg.order {
			key, err := g.e.evalExpr(x, g.schema, row, g.tx)
			if err != nil {
				return err
			}
			item.order = append(item.order, key)
		}
		items[i] = item
	}
	for s := range g.sets {
		group := g.group(&g.sets[s], key)
		for i, agg := range g.aggs {
			state := &group.aggregators[i]
			if agg.keeps() {
				if item, ok := items[i]; ok && state.isNew(item.value, agg.distinct) {
					state.items = append(state.items, item)
				}
			} else if agg.arg == nil {
				state.count++
			} else if err := state.addValue(agg.fn, args[i], agg.distinct); err != nil {
				return err
			}
		}
	}
	return nil
}

func (g *grouping) group(set *groupSet, key []catalog.Value) *groupState {
	own := key
	if slices.Contains(set.keys, false) {
		own = slices.Clone(key)
		for i, uses := range set.keys {
			if !uses {
				own[i] = catalog.Null(catalog.TypeUnknown)
			}
		}
	}
	name := rowKey(own)
	group, ok := set.groups[name]
	if !ok {
		group = &groupState{groupKey: own, aggregators: make([]aggregatorState, len(g.aggs))}
		set.groups[name] = group
		set.order = append(set.order, group)
	}
	return group
}

// finishGroups returns the result of a grouped query once all rows are added.
func (e *MVCCExecutor) finishGroups(g *grouping, tx *txn.Transaction) (*Result, error) {
	schema := g.groupSchema()
	var rows [][]catalog.Value
	for s := range g.sets {
		set := &g.sets[s]
		if !slices.Contains(set.keys, true) {
			g.group(set, make([]catalog.Value, len(g.keys))) // one group, even without any rows
		}
		for _, group := range set.order {
			row := slices.Clone(group.groupKey)
			for i, agg := range g.aggs {
				if agg.keeps() {
					row = append(row, group.aggregators[i].list(&agg))
					continue
				}
				row = append(row, group.aggregators[i].result(agg.fn))
			}
			for _, k := range g.flags {
				flag := int64(1)
				if set.keys[k] {
					flag = 0
				}
				row = append(row, catalog.NewInt64(flag))
			}
			if g.stmt.Having != nil {
				match, err := e.evalCondition(g.stmt.Having, schema, row, tx)
				if err != nil {
					return nil, fmt.Errorf("error evaluating HAVING: %w", err)
				}
				if !match {
					continue
				}
			}
			rows = append(rows, row)
		}
	}
	return e.project(g.stmt, schema, rows, tx)
}

// joinSources joins the tables of a FROM clause, from left to right.
func (e *MVCCExecutor) joinSources(stmt *ast.SelectStmt, tx *txn.Transaction) (*selectSource, error) {
	left, err := e.source(stmt.TableName, stmt.TableAlias, tx)
	if err != nil {
		return nil, err
	}
	if err := left.tagFor(stmt.Lock, stmt.TableName, stmt.TableAlias); err != nil {
		return nil, err
	}
	// Conditions of the WHERE clause are applied as soon as their columns are
	// known, to join fewer rows. An outer join that keeps rows of its right
	// side could add some that lack the columns on the left, so not then.
	early := !slices.ContainsFunc(stmt.Joins, func(j ast.JoinClause) bool { return j.JoinType == "RIGHT" || j.JoinType == "FULL" })
	conditions := splitAnd(stmt.Where)
	take := func(schema *catalog.Schema) ast.Expression {
		var ready, rest []ast.Expression
		for _, x := range conditions {
			if early && resolves(x, schema) {
				ready = append(ready, x)
			} else {
				rest = append(rest, x)
			}
		}
		conditions = rest
		return joinAnd(ready)
	}
	rows, err := e.rowsOf(left, take(left.schema), tx)
	if err != nil {
		return nil, err
	}
	left = &selectSource{schema: left.schema, rows: rows}
	for _, join := range stmt.Joins {
		if join.Subquery != nil {
			if err := (&selectSource{}).tagFor(stmt.Lock, join.TableName, join.TableAlias); err != nil {
				return nil, err
			}
			if left, err = e.joinLateral(left, join, tx); err != nil {
				return nil, err
			}
			continue
		}
		right, err := e.source(join.TableName, join.TableAlias, tx)
		if err != nil {
			return nil, err
		}
		if err := right.tagFor(stmt.Lock, join.TableName, join.TableAlias); err != nil {
			return nil, err
		}
		condition, merge, err := joinUsing(join, left.schema, right.schema)
		if err != nil {
			return nil, err
		}
		if join.JoinType == "INNER" || join.JoinType == "CROSS" {
			// The names mean the same as in the schema of all tables: of two
			// columns with one name, the leftmost has it.
			if where := take(left.schema.Join(right.schema)); condition == nil {
				condition = where
			} else {
				condition = joinAnd(append(splitAnd(condition), splitAnd(where)...))
			}
		}
		if left, err = e.join(left, right, join.JoinType, condition, tx); err != nil {
			return nil, err
		}
		merge(left.schema)
	}
	return left, nil
}

func nullRow(schema *catalog.Schema) []catalog.Value {
	row := make([]catalog.Value, len(schema.Columns))
	for i, col := range schema.Columns {
		row[i] = catalog.Null(col.Type)
	}
	return row
}

func (e *MVCCExecutor) join(left, right *selectSource, joinType string, condition ast.Expression, tx *txn.Transaction) (*selectSource, error) {
	var keepLeft, keepRight bool // rows without a match
	switch joinType {
	case "INNER", "CROSS":
	case "LEFT":
		keepLeft = true
	case "RIGHT":
		keepRight = true
	case "FULL":
		keepLeft, keepRight = true, true
	default:
		return nil, fmt.Errorf("unsupported JOIN type: %s", joinType)
	}
	j, err := e.newJoiner(left.schema, len(left.rows), right, condition, keepRight, tx)
	if err != nil {
		return nil, err
	}
	joined := &selectSource{schema: j.schema}
	matched := make([]bool, len(j.right.rows))
	row := make([]catalog.Value, len(joined.schema.Columns))
	for _, l := range left.rows {
		copy(row, l)
		found := false
		err := j.match(row, func(i int) (bool, error) {
			found = true
			if i >= 0 {
				matched[i] = true
			}
			joined.rows = append(joined.rows, slices.Clone(row))
			return true, nil
		})
		if err != nil {
			return nil, err
		}
		if !found && keepLeft {
			copy(row[j.n:], nullRow(right.schema))
			joined.rows = append(joined.rows, slices.Clone(row))
		}
	}
	if keepRight {
		copy(row, nullRow(left.schema))
		for i, r := range j.right.rows {
			if !matched[i] {
				copy(row[j.n:], r)
				joined.rows = append(joined.rows, slices.Clone(row))
			}
		}
	}
	return joined, nil
}

// joinLateral joins a subquery that may use the columns of the tables before it.
func (e *MVCCExecutor) joinLateral(left *selectSource, join ast.JoinClause, tx *txn.Transaction) (*selectSource, error) {
	if join.JoinType != "INNER" && join.JoinType != "CROSS" && join.JoinType != "LEFT" {
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "a %s JOIN cannot be LATERAL", join.JoinType)
	}
	t := e.newTyper(nil)
	columns, err := t.query(join.Subquery, left.schema, nil)
	if err != nil {
		return nil, err
	}
	right := newSource(join.TableAlias, "", &catalog.Schema{Columns: columns}, nil)
	joined := &selectSource{schema: left.schema.Join(right.schema)}
	for _, l := range left.rows {
		query, err := e.correlate(join.Subquery, left.schema, l)
		if err != nil {
			return nil, err
		}
		result, err := e.executeSelect(query, tx)
		if err != nil {
			return nil, fmt.Errorf("error executing LATERAL subquery: %w", err)
		}
		found := false
		for _, r := range result.Rows {
			row := slices.Concat(l, r)
			if join.Condition != nil {
				match, err := e.evalCondition(join.Condition, joined.schema, row, tx)
				if err != nil {
					return nil, err
				}
				if !match {
					continue
				}
			}
			found = true
			joined.rows = append(joined.rows, row)
		}
		if !found && join.JoinType == "LEFT" {
			joined.rows = append(joined.rows, slices.Concat(l, nullRow(right.schema)))
		}
	}
	return joined, nil
}
