package exec

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// The part of SELECT that follows FROM and WHERE: grouping, HAVING, the select
// list with its window functions, ORDER BY, DISTINCT and LIMIT. Joins, views,
// CTEs, grouped queries and window queries all end here, so that a clause works
// the same way, or fails the same way, whatever the rows come from.

// selectFrom answers stmt from the rows of its FROM clause.
func (e *MVCCExecutor) selectFrom(stmt *ast.SelectStmt, schema *catalog.Schema, rows [][]catalog.Value, tx *txn.Transaction) (*Result, error) {
	if stmt.Where != nil {
		var kept [][]catalog.Value
		for _, row := range rows {
			match, err := e.evalCondition(stmt.Where, schema, row, tx)
			if err != nil {
				return nil, err
			}
			if match {
				kept = append(kept, row)
			}
		}
		rows = kept
	}
	if len(stmt.GroupingSets) > 0 {
		res, err := computeGroupingSets(rows, schema, stmt,
			func(expr ast.Expression, schema *catalog.Schema, row []catalog.Value) (bool, error) {
				return e.evalCondition(expr, schema, row, tx)
			})
		if err != nil {
			return nil, err
		}
		res.Rows = distinctAndLimit(stmt, res.Columns, res.Rows)
		return res, nil
	}
	if isGrouped(stmt) {
		g, err := newGrouping(stmt, schema)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			if err := g.add(row); err != nil {
				return nil, err
			}
		}
		return e.finishGroups(g, tx)
	}
	return e.project(stmt, schema, rows, tx)
}

// project evaluates the select list for every row, then sorts and limits.
func (e *MVCCExecutor) project(stmt *ast.SelectStmt, schema *catalog.Schema, rows [][]catalog.Value, tx *txn.Transaction) (*Result, error) {
	var names []string
	out := make([][]catalog.Value, len(rows))
	for _, item := range stmt.Columns {
		if item.Star {
			for _, col := range schema.Columns {
				names = append(names, col.Name)
			}
			for i, row := range rows {
				out[i] = append(out[i], row...)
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
		if item.Expression == nil {
			_, idx := schema.ColumnByName(item.Name)
			if idx < 0 {
				return nil, fmt.Errorf("unknown column: %s", item.Name)
			}
			for i, row := range rows {
				out[i] = append(out[i], row[idx])
			}
			continue
		}
		for i, row := range rows {
			value, err := e.evalExpr(item.Expression, schema, row, tx)
			if err != nil {
				return nil, err
			}
			out[i] = append(out[i], value)
		}
	}

	if len(stmt.OrderBy) > 0 {
		type sorted struct{ key, row []catalog.Value }
		list := make([]sorted, len(out))
		for i := range out {
			list[i].row = out[i]
		}
		for _, ob := range stmt.OrderBy {
			// An output column takes precedence over one of the table.
			from, idx := out, indexFold(names, ob.Column)
			if idx < 0 {
				from = rows
				if _, idx = schema.ColumnByName(ob.Column); idx < 0 {
					return nil, fmt.Errorf("unknown column in ORDER BY: %s", ob.Column)
				}
			}
			for i := range list {
				list[i].key = append(list[i].key, from[i][idx])
			}
		}
		sort.SliceStable(list, func(i, j int) bool {
			for k, ob := range stmt.OrderBy {
				if cmp := compareValuesForSort(list[i].key[k], list[j].key[k]); cmp != 0 {
					return (cmp < 0) != ob.Desc
				}
			}
			return false
		})
		for i := range list {
			out[i] = list[i].row
		}
	}
	return &Result{Columns: names, Rows: distinctAndLimit(stmt, names, out)}, nil
}

// distinctAndLimit applies DISTINCT, OFFSET and LIMIT, in that order.
func distinctAndLimit(stmt *ast.SelectStmt, names []string, rows [][]catalog.Value) [][]catalog.Value {
	if len(stmt.DistinctOn) > 0 {
		rows = deduplicateRowsOn(rows, stmt.DistinctOn, names)
	} else if stmt.Distinct {
		rows = deduplicateRows(rows)
	}
	if stmt.Offset != nil {
		rows = rows[min(max(*stmt.Offset, 0), int64(len(rows))):]
	}
	if stmt.Limit != nil && *stmt.Limit >= 0 {
		rows = rows[:min(*stmt.Limit, int64(len(rows)))]
	}
	return rows
}

// outputName returns the name of a select list item in the result.
func outputName(item ast.SelectColumn) string {
	switch {
	case item.Alias != "":
		return item.Alias
	case item.Aggregate != nil:
		return fmt.Sprintf("%s(%s)", item.Aggregate.Function, item.Aggregate.Arg)
	case item.Expression != nil:
		if wf, ok := item.Expression.(*ast.WindowFuncExpr); ok {
			return wf.Function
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
	stmt   *ast.SelectStmt // in terms of the columns of groupSchema
	schema *catalog.Schema // of the rows added
	keys   []int           // the GROUP BY columns
	aggs   []*ast.AggregateFunc
	groups map[string]*groupState
	order  []*groupState
}

func isGrouped(stmt *ast.SelectStmt) bool {
	if len(stmt.GroupBy) > 0 || len(stmt.GroupingSets) > 0 || stmt.Having != nil {
		return true
	}
	return slices.ContainsFunc(stmt.Columns, func(c ast.SelectColumn) bool {
		found := c.Aggregate != nil
		_, _ = mapExpr(c.Expression, func(x ast.Expression) (ast.Expression, error) {
			if fn, ok := x.(*ast.FunctionExpr); ok && isAggregateName(fn.Name) {
				found = true
			}
			return nil, nil
		})
		return found
	})
}

func isAggregateName(name string) bool {
	switch strings.ToUpper(name) {
	case "COUNT", "SUM", "AVG", "MIN", "MAX":
		return true
	}
	return false
}

func newGrouping(stmt *ast.SelectStmt, schema *catalog.Schema) (*grouping, error) {
	g := &grouping{schema: schema, groups: make(map[string]*groupState)}
	for _, name := range stmt.GroupBy {
		_, idx := schema.ColumnByName(name)
		if idx < 0 {
			return nil, fmt.Errorf("unknown column in GROUP BY: %s", name)
		}
		g.keys = append(g.keys, idx)
	}

	grouped := *stmt
	grouped.Columns = make([]ast.SelectColumn, len(stmt.Columns))
	names := make([]string, len(stmt.Columns))
	for i, item := range stmt.Columns {
		var expr ast.Expression
		var err error
		switch {
		case item.Star:
			return nil, fmt.Errorf("SELECT * cannot be used with GROUP BY or aggregate functions")
		case item.Aggregate != nil:
			expr, err = g.aggregate(item.Aggregate)
		case item.Expression != nil:
			expr, err = g.rewrite(item.Expression, nil)
		default:
			expr, err = g.rewrite(&ast.ColumnRef{Name: item.Name}, nil)
		}
		if err != nil {
			return nil, err
		}
		names[i] = outputName(item)
		grouped.Columns[i] = ast.SelectColumn{Expression: expr, Alias: names[i]}
	}
	outputs := func(name string) ast.Expression {
		if i := indexFold(names, name); i >= 0 {
			return grouped.Columns[i].Expression
		}
		return nil
	}
	if stmt.Having != nil {
		var err error
		if grouped.Having, err = g.rewrite(stmt.Having, outputs); err != nil {
			return nil, err
		}
	}
	grouped.OrderBy = slices.Clone(stmt.OrderBy)
	for i, ob := range stmt.OrderBy {
		if indexFold(names, ob.Column) < 0 {
			expr, err := g.rewrite(&ast.ColumnRef{Name: ob.Column}, nil)
			if err != nil {
				return nil, err
			}
			grouped.OrderBy[i].Column = expr.(*ast.ColumnRef).Name
		}
	}
	g.stmt = &grouped
	return g, nil
}

// rewrite expresses expr in terms of the columns of groupSchema. A name that is
// not a column is looked up with outputs, if given.
func (g *grouping) rewrite(expr ast.Expression, outputs func(name string) ast.Expression) (ast.Expression, error) {
	return mapExpr(expr, func(x ast.Expression) (ast.Expression, error) {
		switch x := x.(type) {
		case *ast.WindowFuncExpr:
			return nil, fmt.Errorf("window functions cannot be used with GROUP BY or aggregate functions")
		case *ast.ColumnRef:
			_, idx := g.schema.ColumnByName(x.Name)
			if i := slices.Index(g.keys, idx); idx >= 0 && i >= 0 {
				return &ast.ColumnRef{Name: keyName(i)}, nil
			}
			if outputs != nil {
				if out := outputs(x.Name); out != nil {
					return out, nil
				}
			}
			if idx < 0 {
				return nil, fmt.Errorf("unknown column: %s", x.Name)
			}
			return nil, fmt.Errorf("column %s must appear in GROUP BY clause or be used in an aggregate function", x.Name)
		case *ast.FunctionExpr:
			if !isAggregateName(x.Name) {
				return nil, nil
			}
			agg := &ast.AggregateFunc{Function: strings.ToUpper(x.Name), Arg: "*"}
			if len(x.Args) > 0 {
				arg := x.Args[0]
				if fn, ok := arg.(*ast.FunctionExpr); ok && fn.Name == "DISTINCT" {
					agg.Distinct, arg = true, fn.Args[0]
				}
				switch arg := arg.(type) {
				case *ast.ColumnRef:
					agg.Arg = arg.Name
				case *ast.LiteralExpr:
					if arg.Value.Text != "*" {
						return nil, fmt.Errorf("the argument of %s must be a column", agg.Function)
					}
				default:
					return nil, fmt.Errorf("the argument of %s must be a column", agg.Function)
				}
			}
			return g.aggregate(agg)
		}
		return nil, nil
	})
}

// aggregate returns a reference to the result of agg.
func (g *grouping) aggregate(agg *ast.AggregateFunc) (ast.Expression, error) {
	if agg.Arg == "*" {
		if !strings.EqualFold(agg.Function, "COUNT") {
			return nil, fmt.Errorf("%s(*) is not supported", agg.Function)
		}
	} else if _, idx := g.schema.ColumnByName(agg.Arg); idx < 0 {
		return nil, fmt.Errorf("unknown column: %s", agg.Arg)
	}
	i := slices.IndexFunc(g.aggs, func(a *ast.AggregateFunc) bool { return *a == *agg })
	if i < 0 {
		i = len(g.aggs)
		g.aggs = append(g.aggs, agg)
	}
	return &ast.ColumnRef{Name: aggName(i)}, nil
}

// Names no column of a table can have.
func keyName(i int) string { return fmt.Sprintf("group key %d", i) }
func aggName(i int) string { return fmt.Sprintf("aggregate %d", i) }

// groupSchema describes one row per group: its key, then its aggregates.
func (g *grouping) groupSchema() *catalog.Schema {
	schema := &catalog.Schema{}
	for i, idx := range g.keys {
		schema.Columns = append(schema.Columns, catalog.Column{Name: keyName(i), Type: g.schema.Columns[idx].Type})
	}
	for i := range g.aggs {
		schema.Columns = append(schema.Columns, catalog.Column{Name: aggName(i)})
	}
	return schema
}

func (g *grouping) add(row []catalog.Value) error {
	key := make([]catalog.Value, len(g.keys))
	for i, idx := range g.keys {
		key[i] = row[idx]
	}
	group := g.group(key)
	for i, agg := range g.aggs {
		if err := group.aggregators[i].addRow(agg, g.schema, row); err != nil {
			return err
		}
	}
	return nil
}

func (g *grouping) group(key []catalog.Value) *groupState {
	name := rowKey(key)
	group, ok := g.groups[name]
	if !ok {
		group = &groupState{groupKey: key, aggregators: make([]aggregatorState, len(g.aggs))}
		g.groups[name] = group
		g.order = append(g.order, group)
	}
	return group
}

// finishGroups returns the result of a grouped query once all rows are added.
func (e *MVCCExecutor) finishGroups(g *grouping, tx *txn.Transaction) (*Result, error) {
	if len(g.keys) == 0 {
		g.group(nil) // one group, even without any rows
	}
	schema := g.groupSchema()
	var rows [][]catalog.Value
	for _, group := range g.order {
		row := group.groupKey
		for i, agg := range g.aggs {
			row = append(row, group.aggregators[i].result(agg.Function))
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
	return e.project(g.stmt, schema, rows, tx)
}

// mapExpr returns a copy of expr with parts of it replaced. For each part, fn
// returns the replacement, or nil to go on with the parts of that part.
// Subqueries are left alone.
func mapExpr(expr ast.Expression, fn func(ast.Expression) (ast.Expression, error)) (ast.Expression, error) {
	if expr == nil {
		return nil, nil
	}
	if replacement, err := fn(expr); replacement != nil || err != nil {
		return replacement, err
	}
	var firstErr error
	sub := func(x ast.Expression) ast.Expression {
		mapped, err := mapExpr(x, fn)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		return mapped
	}
	list := func(xs []ast.Expression) []ast.Expression {
		mapped := make([]ast.Expression, len(xs))
		for i, x := range xs {
			mapped[i] = sub(x)
		}
		return mapped
	}
	result := expr
	switch x := expr.(type) {
	case *ast.BinaryExpr:
		result = &ast.BinaryExpr{Left: sub(x.Left), Op: x.Op, Right: sub(x.Right)}
	case *ast.UnaryExpr:
		result = &ast.UnaryExpr{Op: x.Op, Expr: sub(x.Expr)}
	case *ast.InExpr:
		n := *x
		n.Left, n.Values = sub(x.Left), list(x.Values)
		result = &n
	case *ast.BetweenExpr:
		result = &ast.BetweenExpr{Expr: sub(x.Expr), Low: sub(x.Low), High: sub(x.High), Not: x.Not}
	case *ast.LikeExpr:
		n := *x
		n.Expr, n.Pattern = sub(x.Expr), sub(x.Pattern)
		result = &n
	case *ast.IsNullExpr:
		result = &ast.IsNullExpr{Expr: sub(x.Expr), Not: x.Not}
	case *ast.FunctionExpr:
		result = &ast.FunctionExpr{Name: x.Name, Args: list(x.Args)}
	case *ast.CastExpr:
		result = &ast.CastExpr{Expr: sub(x.Expr), TargetType: x.TargetType}
	case *ast.CaseExpr:
		n := &ast.CaseExpr{Operand: sub(x.Operand), Else: sub(x.Else)}
		for _, when := range x.Whens {
			n.Whens = append(n.Whens, ast.WhenClause{Condition: sub(when.Condition), Result: sub(when.Result)})
		}
		result = n
	case *ast.JSONAccessExpr:
		result = &ast.JSONAccessExpr{Object: sub(x.Object), Key: sub(x.Key), AsText: x.AsText}
	case *ast.JSONPathExpr:
		result = &ast.JSONPathExpr{Object: sub(x.Object), Path: list(x.Path), AsText: x.AsText}
	case *ast.JSONContainsExpr:
		result = &ast.JSONContainsExpr{Left: sub(x.Left), Right: sub(x.Right), Contains: x.Contains}
	case *ast.JSONExistsExpr:
		result = &ast.JSONExistsExpr{Object: sub(x.Object), Keys: list(x.Keys), Mode: x.Mode}
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return result, nil
}

// selectSource is one or more tables of a FROM clause.
type selectSource struct {
	schema *catalog.Schema
	rows   [][]catalog.Value
}

// newSource returns the rows of one table, whose columns are also known by the
// table's name and alias.
func newSource(table, alias string, schema *catalog.Schema, rows [][]catalog.Value) *selectSource {
	src := &selectSource{schema: &catalog.Schema{Columns: schema.Columns}, rows: rows}
	for i, col := range schema.Columns {
		src.schema.AddName(col.Name, i)
		src.schema.AddName(table+"."+col.Name, i)
		if alias != "" {
			src.schema.AddName(alias+"."+col.Name, i)
		}
	}
	return src
}

// executeSelectWithJoins handles SELECT with JOINs, from left to right.
func (e *MVCCExecutor) executeSelectWithJoins(stmt *ast.SelectStmt, tx *txn.Transaction) (*Result, error) {
	// LATERAL joins with a subquery (the left side is always a base table).
	if join := stmt.Joins[0]; len(stmt.Joins) == 1 && join.Lateral && join.Subquery != nil {
		leftMeta, err := e.mtm.Catalog().GetTable(stmt.TableName)
		if err != nil {
			return nil, err
		}
		return e.executeSelectWithLateralJoin(stmt, tx, leftMeta, join)
	}
	meta, rows, err := e.joinInput(stmt.TableName, tx)
	if err != nil {
		return nil, err
	}
	src := newSource(stmt.TableName, stmt.TableAlias, meta.Schema, rows)
	for _, join := range stmt.Joins {
		if join.Subquery != nil {
			return nil, fmt.Errorf("a LATERAL join cannot be combined with other joins")
		}
		meta, rows, err := e.joinInput(join.TableName, tx)
		if err != nil {
			return nil, err
		}
		if src, err = e.join(src, newSource(join.TableName, join.TableAlias, meta.Schema, rows), join, tx); err != nil {
			return nil, err
		}
	}
	return e.selectFrom(stmt, src.schema, src.rows, tx)
}

func (e *MVCCExecutor) join(left, right *selectSource, join ast.JoinClause, tx *txn.Transaction) (*selectSource, error) {
	var keepLeft, keepRight bool // rows without a match
	switch join.JoinType {
	case "INNER", "CROSS":
	case "LEFT":
		keepLeft = true
	case "RIGHT":
		keepRight = true
	case "FULL":
		keepLeft, keepRight = true, true
	default:
		return nil, fmt.Errorf("unsupported JOIN type: %s", join.JoinType)
	}

	joined := &selectSource{schema: left.schema.Join(right.schema)}
	nulls := func(schema *catalog.Schema) []catalog.Value {
		row := make([]catalog.Value, len(schema.Columns))
		for i, col := range schema.Columns {
			row[i] = catalog.Null(col.Type)
		}
		return row
	}
	n := len(left.schema.Columns)
	matched := make([]bool, len(right.rows))
	row := make([]catalog.Value, len(joined.schema.Columns))
	for _, l := range left.rows {
		copy(row, l)
		found := false
		for i, r := range right.rows {
			copy(row[n:], r)
			if join.JoinType != "CROSS" && join.Condition != nil {
				match, err := e.evalCondition(join.Condition, joined.schema, row, tx)
				if err != nil {
					return nil, err
				}
				if !match {
					continue
				}
			}
			found, matched[i] = true, true
			joined.rows = append(joined.rows, slices.Clone(row))
		}
		if !found && keepLeft {
			copy(row[n:], nulls(right.schema))
			joined.rows = append(joined.rows, slices.Clone(row))
		}
	}
	if keepRight {
		copy(row, nulls(left.schema))
		for i, r := range right.rows {
			if !matched[i] {
				copy(row[n:], r)
				joined.rows = append(joined.rows, slices.Clone(row))
			}
		}
	}
	return joined, nil
}
