package exec

import (
	"maps"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Description is what can be told about a statement before it runs.
type Description struct {
	Params  []ParamType
	Columns []catalog.Column // of the result; nil if there is none
}

// ParamType is the type of a parameter.
type ParamType struct {
	Type  catalog.DataType
	Array bool // of that type, in the text form {1,2}
}

// Describe finds the types of a statement's parameters and of its result. known
// holds the parameter types already given, by position; TypeUnknown for none.
func (s *Session) Describe(stmt ast.Statement, known []catalog.DataType) (*Description, error) {
	defer s.enterStatement(false)()
	t := s.executor.newTyper(nil)
	t.params = &paramTypes{}
	for i, dataType := range known {
		t.params.set(i+1, ParamType{Type: dataType})
	}
	columns, err := t.statement(stmt)
	if err != nil {
		return nil, err
	}
	d := &Description{Params: t.params.types, Columns: columns}
	for i := range d.Params {
		if d.Params[i].Type == catalog.TypeUnknown {
			d.Params[i].Type = catalog.TypeText
		}
	}
	for i := range d.Columns {
		if d.Columns[i].Type == catalog.TypeUnknown {
			d.Columns[i].Type = catalog.TypeText
		}
	}
	return d, nil
}

type paramTypes struct{ types []ParamType }

func (p *paramTypes) set(index int, t ParamType) {
	for len(p.types) < index {
		p.types = append(p.types, ParamType{})
	}
	if p.types[index-1].Type == catalog.TypeUnknown {
		p.types[index-1] = t
	}
}

// typer finds the types of expressions without evaluating them.
type typer struct {
	e      *MVCCExecutor
	ctes   map[string][]catalog.Column
	outer  []*catalog.Schema // of the queries around this one
	params *paramTypes       // nil if there are none to find
	err    error             // the first one
}

func (e *MVCCExecutor) newTyper(outer []*catalog.Schema) *typer {
	return &typer{e: e, ctes: make(map[string][]catalog.Column), outer: outer}
}

func (t *typer) fail(err error) {
	if t.err == nil {
		t.err = err
	}
}

// statement returns the columns of a statement's result, or nil.
func (t *typer) statement(stmt ast.Statement) ([]catalog.Column, error) {
	switch stmt.(type) {
	case *ast.InsertStmt, *ast.UpdateStmt, *ast.DeleteStmt, *ast.MergeStmt:
		inner, err := t.within(ast.WithOf(stmt))
		if err != nil {
			return nil, err
		}
		t = inner
	}
	var columns []catalog.Column
	var err error
	switch stmt := stmt.(type) {
	case *ast.SelectStmt:
		if columns, err = t.selectColumns(stmt); err == nil {
			columns = wireNames(stmt, columns)
		}
	case *ast.UnionStmt:
		if columns, err = t.union(stmt); err == nil {
			columns = wireNames(stmt.Left, columns)
		}
	case *ast.InsertStmt:
		columns, err = t.insert(stmt)
	case *ast.UpdateStmt:
		var schema *catalog.Schema
		if schema, err = t.tables(stmt.TableName, stmt.TableAlias, stmt.From); err != nil {
			return nil, err
		}
		t.assignments(stmt.Assignments, schema)
		t.condition(stmt.Where, schema)
		columns = t.returning(stmt.Returning, schema)
	case *ast.DeleteStmt:
		var schema *catalog.Schema
		if schema, err = t.tables(stmt.TableName, stmt.TableAlias, stmt.From); err != nil {
			return nil, err
		}
		t.condition(stmt.Where, schema)
		columns = t.returning(stmt.Returning, schema)
	case *ast.DeclareCursorStmt:
		_, err = t.statement(stmt.Query) // for its parameters
	case *ast.FetchStmt:
		if c := t.e.session.cursors[stmt.Name]; c != nil {
			return c.columns, nil
		}
		return nil, noCursor(stmt.Name)
	case *ast.ShowStmt:
		if stmt.ShowType == "SETTING" {
			return []catalog.Column{textCol(stmt.TableName)}, nil
		}
		return t.run(stmt)
	case *ast.ShowProceduresStmt, *ast.ShowFunctionsStmt:
		return t.run(stmt)
	case *ast.ExplainStmt:
		if _, err := t.statement(stmt.Statement); err != nil {
			return nil, err
		}
		return []catalog.Column{textCol("QUERY PLAN")}, nil
	case *ast.VacuumStmt:
		return []catalog.Column{textCol("VACUUM")}, nil
	case *ast.AnalyzeStmt:
		return []catalog.Column{textCol("ANALYZE")}, nil
	case *ast.ExecuteStmt:
		if prepared := t.e.session.GetPrepared(stmt.Name); prepared != nil {
			inner := t.e.newTyper(nil)
			inner.params = &paramTypes{}
			return inner.statement(prepared)
		}
	}
	if err == nil {
		err = t.err
	}
	return columns, err
}

// run finds the columns of a statement that only shows something by running it.
func (t *typer) run(stmt ast.Statement) ([]catalog.Column, error) {
	result, err := t.e.session.Execute(stmt)
	if err != nil {
		return nil, err
	}
	return cteResultSchema(result).Columns, nil
}

func (t *typer) insert(stmt *ast.InsertStmt) ([]catalog.Column, error) {
	schema, err := t.tables(stmt.TableName, stmt.TableAlias, nil)
	if err != nil {
		return nil, err
	}
	types := make([]catalog.DataType, 0, len(schema.Columns))
	if len(stmt.Columns) == 0 {
		for _, col := range schema.Columns {
			types = append(types, col.Type)
		}
	}
	for _, name := range stmt.Columns {
		types = append(types, t.column(name, schema))
	}
	for _, row := range stmt.ValuesList {
		for i, x := range row {
			want := catalog.TypeUnknown
			if i < len(types) {
				want = types[i]
			}
			t.expr(x, &catalog.Schema{}, want)
		}
	}
	if stmt.Select != nil {
		if _, err := t.query(stmt.Select, nil, types); err != nil {
			return nil, err
		}
	}
	if c := stmt.OnConflict; c != nil {
		both := schema.Join(newSource("excluded", "", schema, nil).schema)
		t.assignments(c.UpdateSet, both)
		t.condition(c.Where, both)
	}
	return t.returning(stmt.Returning, schema), nil
}

func (t *typer) assignments(list []ast.Assignment, schema *catalog.Schema) {
	for _, a := range list {
		t.expr(a.Value, schema, t.column(a.Column, schema))
	}
}

func (t *typer) returning(items []ast.SelectColumn, schema *catalog.Schema) []catalog.Column {
	if len(items) == 0 {
		return nil
	}
	return wireNames(&ast.SelectStmt{Columns: items}, t.items(items, schema, nil))
}

// tables returns the columns of all tables of an UPDATE or DELETE.
func (t *typer) tables(name, alias string, from *ast.SelectStmt) (*catalog.Schema, error) {
	columns, err := t.table(name)
	if err != nil {
		return nil, err
	}
	schema := newSource(name, alias, &catalog.Schema{Columns: columns}, nil).schema
	if from != nil {
		inner, err := t.within(from.With)
		if err != nil {
			return nil, err
		}
		others, err := inner.from(from)
		if err != nil {
			return nil, err
		}
		for _, join := range from.Joins {
			inner.condition(join.Condition, others)
		}
		if inner.err != nil {
			return nil, inner.err
		}
		schema = schema.Join(others)
	}
	return schema, nil
}

// table returns the columns of anything that can be named in a FROM clause.
func (t *typer) table(name string) ([]catalog.Column, error) {
	if columns, ok := t.ctes[name]; ok {
		return columns, nil
	}
	t.e.cteMu.RLock()
	result, ok := t.e.cteData[name]
	t.e.cteMu.RUnlock()
	if ok {
		return cteResultSchema(result).Columns, nil
	}
	if meta, ok := virtualTable(name); ok {
		return meta.Columns, nil
	}
	meta, err := t.e.mtm.Catalog().GetTable(name)
	if err == nil {
		return meta.Columns, nil
	}
	if t.e.sequenceExists(name) == nil {
		return sequenceColumns, nil
	}
	if view := t.e.view(name); view != nil {
		var columns []catalog.Column
		err := t.e.inView(func() (err error) {
			columns, err = t.e.newTyper(nil).selectColumns(view.Query)
			return err
		})
		return renameColumns(columns, view.Columns), err
	}
	return nil, err
}

func renameColumns(columns []catalog.Column, names []string) []catalog.Column {
	renamed := append([]catalog.Column(nil), columns...)
	for i := range min(len(names), len(renamed)) {
		renamed[i].Name = names[i]
	}
	return renamed
}

// within returns a typer for a query inside the current one.
func (t *typer) within(with *ast.WithClause) (*typer, error) {
	inner := *t
	if with == nil {
		return &inner, nil
	}
	inner.ctes = maps.Clone(t.ctes)
	for _, cte := range with.CTEs {
		var columns []catalog.Column
		var err error
		switch {
		case cte.Change != nil:
			columns, err = inner.statement(cte.Change)
		case cte.UnionQuery != nil && cte.Recursive:
			// Its right side refers to the result, whose columns the left side gives.
			if columns, err = inner.selectColumns(cte.UnionQuery.Left); err == nil {
				inner.ctes[cte.Name] = renameColumns(columns, cte.Columns)
				_, err = inner.union(cte.UnionQuery)
			}
		case cte.UnionQuery != nil:
			columns, err = inner.union(cte.UnionQuery)
		case cte.Query != nil:
			columns, err = inner.selectColumns(cte.Query)
		}
		if err != nil {
			return nil, err
		}
		inner.ctes[cte.Name] = renameColumns(columns, cte.Columns)
	}
	return &inner, nil
}

// fromSchema returns the columns that the FROM clause of a query provides.
func (t *typer) fromSchema(stmt *ast.SelectStmt) (*catalog.Schema, error) {
	inner, err := t.within(stmt.With)
	if err != nil {
		return nil, err
	}
	return inner.from(stmt)
}

// functionColumns returns the columns of a function in a FROM clause.
func (t *typer) functionColumns(fn *ast.TableFunction, schema *catalog.Schema) []catalog.Column {
	types := []catalog.DataType{catalog.TypeInt64}
	if fn.Name == "PG_OPTIONS_TO_TABLE" {
		return []catalog.Column{textCol("option_name"), textCol("option_value")}
	}
	if fn.Name != "UNNEST" {
		for _, arg := range fn.Args {
			t.expr(arg, schema, catalog.TypeUnknown)
		}
	} else {
		types = nil
		for _, arg := range fn.Args {
			elem := catalog.TypeText
			switch x := arg.(type) {
			case *ast.FunctionExpr:
				if x.Name == "ARRAY" {
					elem = t.same(schema, catalog.TypeUnknown, x.Args...)
				}
			case *ast.CastExpr:
				t.expr(x, schema, catalog.TypeUnknown)
				if x.Elem != catalog.TypeUnknown {
					elem = x.Elem
				}
			default:
				t.expr(arg, schema, catalog.TypeText)
				if of, _ := t.elem(arg, schema); of != catalog.TypeUnknown {
					elem = of
				} else if ref, ok := arg.(*ast.ColumnRef); ok {
					if source := t.find(ref.Name, schema); source != nil && source.Vector {
						elem = catalog.TypeInt64
					}
				}
			}
			types = append(types, elem)
		}
	}
	if fn.Ordinality {
		types = append(types, catalog.TypeInt64)
	}
	columns := make([]catalog.Column, len(types))
	for i, dt := range types {
		columns[i] = catalog.Column{Name: strings.ToLower(fn.Name), Type: dt}
		if fn.Ordinality && i == len(types)-1 {
			columns[i].Name = "ordinality"
		}
		if i < len(fn.Columns) {
			columns[i].Name = fn.Columns[i]
		}
	}
	return columns
}

func (t *typer) from(stmt *ast.SelectStmt) (*catalog.Schema, error) {
	if stmt.Function != nil {
		return &catalog.Schema{Columns: t.functionColumns(stmt.Function, &catalog.Schema{})}, nil
	}
	if stmt.TableName == "" {
		return &catalog.Schema{}, nil
	}
	schema, err := t.tables(stmt.TableName, stmt.TableAlias, nil)
	if err != nil {
		return nil, err
	}
	for _, join := range stmt.Joins {
		var columns []catalog.Column
		if join.Subquery != nil {
			columns, err = t.query(join.Subquery, schema, nil)
		} else {
			columns, err = t.table(join.TableName)
		}
		if err != nil {
			return nil, err
		}
		right := newSource(join.TableName, join.TableAlias, &catalog.Schema{Columns: columns}, nil).schema
		_, merge, err := joinUsing(join, schema, right)
		if err != nil {
			return nil, err
		}
		schema = schema.Join(right)
		merge(schema)
	}
	return schema, nil
}

// query returns the columns of a query inside one whose columns are given.
func (t *typer) query(stmt *ast.SelectStmt, outer *catalog.Schema, want []catalog.DataType) ([]catalog.Column, error) {
	inner := *t
	if outer != nil {
		inner.outer = append(t.outer[:len(t.outer):len(t.outer)], outer)
	}
	return inner.selectWanting(stmt, want)
}

func (t *typer) selectColumns(stmt *ast.SelectStmt) ([]catalog.Column, error) {
	return t.selectWanting(stmt, nil)
}

func (t *typer) selectWanting(stmt *ast.SelectStmt, want []catalog.DataType) ([]catalog.Column, error) {
	inner, err := t.within(stmt.With)
	if err != nil {
		return nil, err
	}
	schema, err := inner.from(stmt)
	if err != nil {
		return nil, err
	}
	columns := inner.items(stmt.Columns, schema, want)
	for _, join := range stmt.Joins {
		inner.condition(join.Condition, schema)
	}
	inner.condition(stmt.Where, schema)
	if inner.params != nil { // these may also use the names of output columns
		lenient := *inner
		all := schema.Join(&catalog.Schema{Columns: columns})
		lenient.condition(stmt.Having, all)
		for _, x := range stmt.GroupExprs {
			lenient.expr(x, all, catalog.TypeUnknown)
		}
		lenient.orderAndLimit(stmt.OrderBy, all, stmt.LimitExpr, stmt.OffsetExpr)
	}
	return columns, inner.err
}

func (t *typer) orderAndLimit(orderBy []ast.OrderByClause, schema *catalog.Schema, limits ...ast.Expression) {
	for _, ob := range orderBy {
		t.expr(ob.Expr, schema, catalog.TypeUnknown)
	}
	for _, x := range limits {
		t.expr(x, &catalog.Schema{}, catalog.TypeInt64)
	}
}

func (t *typer) union(stmt *ast.UnionStmt) ([]catalog.Column, error) {
	inner, err := t.within(stmt.With)
	if err != nil {
		return nil, err
	}
	left, err := inner.selectColumns(stmt.Left)
	if err != nil {
		return nil, err
	}
	right, err := inner.selectColumns(stmt.Right)
	if err != nil {
		return nil, err
	}
	columns := append([]catalog.Column(nil), left...)
	for i := range min(len(left), len(right)) {
		columns[i].Type = commonType(left[i].Type, right[i].Type)
	}
	inner.orderAndLimit(stmt.OrderBy, &catalog.Schema{Columns: columns}, stmt.LimitExpr, stmt.OffsetExpr)
	return columns, inner.err
}

// items returns the columns of a select list.
func (t *typer) items(items []ast.SelectColumn, schema *catalog.Schema, want []catalog.DataType) []catalog.Column {
	var columns []catalog.Column
	for i, item := range items {
		wanted := catalog.TypeUnknown
		if i < len(want) {
			wanted = want[i]
		}
		col := catalog.Column{Name: outputName(item)}
		switch {
		case item.Star:
			for _, i := range starColumns(item, schema) {
				columns = append(columns, schema.Columns[i])
			}
			continue
		case item.Aggregate != nil:
			arg := catalog.TypeUnknown
			if item.Aggregate.Arg != "*" {
				arg = t.column(item.Aggregate.Arg, schema)
			}
			col.Type = aggregateType(item.Aggregate.Function, arg)
		case item.Expression != nil:
			col.Type = t.expr(item.Expression, schema, wanted)
			if cast, ok := item.Expression.(*ast.CastExpr); ok {
				col.Length = cast.Length
			}
			if col.Type == catalog.TypeText {
				col.Elem, col.SystemName = t.elem(item.Expression, schema)
			}
		default:
			col.Type = t.column(item.Name, schema)
			if source, _ := schema.ColumnByName(item.Name); source != nil {
				col.Length, col.Elem, col.SystemName, col.Vector = source.Length, source.Elem, source.SystemName, source.Vector
			}
		}
		columns = append(columns, col)
	}
	return columns
}

// elem returns the type of the elements if an expression is an array, and whether
// these are system names.
func (t *typer) elem(x ast.Expression, schema *catalog.Schema) (elem catalog.DataType, name bool) {
	quiet := *t // the expression has been typed before
	quiet.params = nil
	switch x := x.(type) {
	case *ast.ColumnRef:
		if source := t.find(x.Name, schema); source != nil {
			return source.Elem, source.SystemName
		}
	case *ast.LiteralExpr:
		return x.Elem, false
	case *ast.CastExpr:
		return x.Elem, false
	case *ast.SubqueryExpr:
		if columns, err := quiet.query(x.Query, schema, nil); err == nil && x.Array && len(columns) == 1 {
			return columns[0].Type, columns[0].SystemName
		}
	case *ast.FunctionExpr:
		var args []ast.Expression
		switch strings.ToUpper(x.Name) {
		case "ARRAY":
			args = x.Args
		case "ARRAY_AGG":
			args = x.Args[:min(1, len(x.Args))]
			if fn, ok := args[0].(*ast.FunctionExpr); ok && fn.Name == "DISTINCT" {
				args = fn.Args
			}
		default:
			return catalog.TypeUnknown, false
		}
		if len(args) == 1 {
			if ref, ok := args[0].(*ast.ColumnRef); ok {
				source, _ := schema.ColumnByName(ref.Name)
				name = source != nil && source.SystemName
			}
		}
		if elem := quiet.same(schema, catalog.TypeText, args...); elem != catalog.TypeUnknown {
			return elem, name
		}
		return catalog.TypeText, name
	}
	return catalog.TypeUnknown, false
}

// elemOf returns the type of the elements of a column that is like an array.
func elemOf(col *catalog.Column) catalog.DataType {
	if col.Vector {
		return catalog.TypeInt64
	}
	return col.Elem
}

// find returns a column of the query or of one around it, or nil.
func (t *typer) find(name string, schema *catalog.Schema) *catalog.Column {
	if col, _ := schema.ColumnByName(name); col != nil {
		return col
	}
	for i := len(t.outer) - 1; i >= 0; i-- {
		if col, _ := t.outer[i].ColumnByName(name); col != nil {
			return col
		}
	}
	return nil
}

func (t *typer) column(name string, schema *catalog.Schema) catalog.DataType {
	if col := t.find(name, schema); col != nil {
		return col.Type
	}
	t.fail(unknownColumn(name))
	return catalog.TypeUnknown
}

func (t *typer) condition(x ast.Expression, schema *catalog.Schema) {
	t.expr(x, schema, catalog.TypeBool)
}

// same types expressions that are compared with each other or are alternatives.
func (t *typer) same(schema *catalog.Schema, want catalog.DataType, list ...ast.Expression) catalog.DataType {
	common := catalog.TypeUnknown
	for _, x := range list {
		common = commonType(common, t.expr(x, schema, catalog.TypeUnknown))
	}
	if common == catalog.TypeUnknown {
		common = want
	}
	if t.params != nil && common != catalog.TypeUnknown {
		for _, x := range list {
			t.expr(x, schema, common)
		}
	}
	return common
}

// commonType returns the type that values of two types are converted to.
func commonType(a, b catalog.DataType) catalog.DataType {
	number := func(t catalog.DataType) bool {
		return isInteger(t) || t == catalog.TypeFloat64 || t == catalog.TypeDecimal
	}
	switch {
	case a == b || b == catalog.TypeUnknown:
		return a
	case a == catalog.TypeUnknown:
		return b
	case number(a) && number(b):
		if a == catalog.TypeFloat64 || b == catalog.TypeFloat64 {
			return catalog.TypeFloat64
		}
		if a == catalog.TypeDecimal || b == catalog.TypeDecimal {
			return catalog.TypeDecimal
		}
		return catalog.TypeInt64
	case a.IsTimestamp() && b.IsTimestamp(), a == catalog.TypeDate && b == catalog.TypeTimestampTZ, a == catalog.TypeTimestampTZ && b == catalog.TypeDate:
		return catalog.TypeTimestampTZ
	case a == catalog.TypeDate && b == catalog.TypeTimestamp, a == catalog.TypeTimestamp && b == catalog.TypeDate:
		return catalog.TypeTimestamp
	case a == catalog.TypeText: // a literal
		return b
	case b == catalog.TypeText:
		return a
	}
	return catalog.TypeText
}

func aggregateType(name string, arg catalog.DataType) catalog.DataType {
	switch strings.ToUpper(name) {
	case "COUNT":
		return catalog.TypeInt64
	case "AVG":
		if arg == catalog.TypeDecimal {
			return arg
		}
		return catalog.TypeFloat64
	case "SUM":
		if arg != catalog.TypeFloat64 && arg != catalog.TypeDecimal {
			return catalog.TypeInt64
		}
	}
	return arg
}

// array notes that a parameter is an array.
func (t *typer) array(p *ast.PlaceholderExpr, elem catalog.DataType) {
	if t.params != nil && p.Index > 0 {
		t.params.set(p.Index, ParamType{Type: elem, Array: true})
		t.params.types[p.Index-1].Array = true
	}
}

// expr returns the type of an expression. A parameter whose type is not known
// yet gets the one wanted.
func (t *typer) expr(x ast.Expression, schema *catalog.Schema, want catalog.DataType) catalog.DataType {
	const unknown = catalog.TypeUnknown
	switch x := x.(type) {
	case nil, *ast.DefaultExpr:
		return unknown
	case *ast.LiteralExpr:
		if x.Value.IsNull {
			return unknown
		}
		return x.Value.Type
	case *ast.PlaceholderExpr:
		if t.params == nil || x.Index < 1 {
			return unknown
		}
		t.params.set(x.Index, ParamType{Type: want})
		return t.params.types[x.Index-1].Type
	case *ast.ColumnRef:
		return t.column(x.Name, schema)
	case *ast.BinaryExpr:
		switch x.Op {
		case token.TOKEN_AND, token.TOKEN_OR:
			t.condition(x.Left, schema)
			t.condition(x.Right, schema)
		case token.TOKEN_PLUS, token.TOKEN_MINUS, token.TOKEN_STAR, token.TOKEN_SLASH, token.TOKEN_PERCENT,
			token.TOKEN_BIT_AND, token.TOKEN_BIT_OR, token.TOKEN_SHIFT_LEFT, token.TOKEN_SHIFT_RIGHT:
			if n := t.same(schema, want, x.Left, x.Right); n == catalog.TypeFloat64 || n == catalog.TypeDecimal {
				return n
			}
			return catalog.TypeInt64
		case token.TOKEN_CONCAT:
			left, right := t.expr(x.Left, schema, catalog.TypeText), t.expr(x.Right, schema, catalog.TypeText)
			if left == catalog.TypeBytes && right == left {
				return left
			}
			return catalog.TypeText
		case token.TOKEN_REGEX, token.TOKEN_REGEX_CI, token.TOKEN_NOT_REGEX, token.TOKEN_NOT_REGEX_CI:
			t.expr(x.Left, schema, catalog.TypeText)
			t.expr(x.Right, schema, catalog.TypeText)
		default:
			t.same(schema, unknown, x.Left, x.Right)
		}
		return catalog.TypeBool
	case *ast.UnaryExpr:
		if x.Op == token.TOKEN_NOT {
			t.condition(x.Expr, schema)
			return catalog.TypeBool
		}
		return t.expr(x.Expr, schema, want)
	case *ast.InExpr:
		left := t.same(schema, unknown, append([]ast.Expression{x.Left}, x.Values...)...)
		if x.Subquery != nil {
			if columns, err := t.query(x.Subquery, schema, []catalog.DataType{left}); err != nil {
				t.fail(err)
			} else if len(columns) == 1 {
				t.expr(x.Left, schema, columns[0].Type)
			}
		}
		if p, ok := x.Array.(*ast.PlaceholderExpr); ok {
			t.array(p, left)
		} else {
			t.expr(x.Array, schema, unknown)
		}
		return catalog.TypeBool
	case *ast.BetweenExpr:
		t.same(schema, unknown, x.Expr, x.Low, x.High)
		return catalog.TypeBool
	case *ast.LikeExpr:
		t.expr(x.Expr, schema, catalog.TypeText)
		t.expr(x.Pattern, schema, catalog.TypeText)
		return catalog.TypeBool
	case *ast.IsNullExpr:
		t.expr(x.Expr, schema, unknown)
		return catalog.TypeBool
	case *ast.ExistsExpr:
		if _, err := t.query(x.Query, schema, nil); err != nil {
			t.fail(err)
		}
		return catalog.TypeBool
	case *ast.SubqueryExpr:
		if x.Array {
			want = unknown
		}
		columns, err := t.query(x.Query, schema, []catalog.DataType{want})
		if err != nil {
			t.fail(err)
			return unknown
		}
		if x.Array {
			return catalog.TypeText
		}
		if len(columns) == 0 {
			return unknown
		}
		return columns[0].Type
	case *ast.CastExpr:
		if p, ok := x.Expr.(*ast.PlaceholderExpr); ok && x.Elem != unknown {
			t.array(p, x.Elem)
		} else if ok {
			t.expr(p, schema, x.TargetType)
		} else {
			t.expr(x.Expr, schema, unknown)
		}
		return x.TargetType
	case *ast.CaseExpr:
		var conditions, results []ast.Expression
		for _, when := range x.Whens {
			conditions, results = append(conditions, when.Condition), append(results, when.Result)
		}
		if x.Operand != nil {
			t.same(schema, unknown, append(conditions, x.Operand)...)
		} else {
			for _, c := range conditions {
				t.condition(c, schema)
			}
		}
		if x.Else != nil {
			results = append(results, x.Else)
		}
		return t.same(schema, want, results...)
	case *ast.FunctionExpr:
		return t.function(x.Name, x.Args, schema, want)
	case *ast.WindowFuncExpr:
		return t.function(x.Function, x.Args, schema, want)
	case *ast.JSONAccessExpr:
		t.expr(x.Object, schema, catalog.TypeJSON)
		t.expr(x.Key, schema, catalog.TypeText)
		return jsonType(x.AsText)
	case *ast.JSONPathExpr:
		t.expr(x.Object, schema, catalog.TypeJSON)
		return jsonType(x.AsText)
	case *ast.JSONContainsExpr:
		t.expr(x.Left, schema, catalog.TypeJSON)
		t.expr(x.Right, schema, catalog.TypeJSON)
		return catalog.TypeBool
	case *ast.JSONExistsExpr:
		t.expr(x.Object, schema, catalog.TypeJSON)
		for _, key := range x.Keys {
			t.expr(key, schema, catalog.TypeText)
		}
		return catalog.TypeBool
	case *ast.TSMatchExpr:
		t.expr(x.Left, schema, catalog.TypeText)
		t.expr(x.Right, schema, catalog.TypeText)
		return catalog.TypeBool
	case *ast.TSVectorExpr:
		t.expr(x.Text, schema, catalog.TypeText)
	case *ast.TSQueryExpr:
		t.expr(x.Query, schema, catalog.TypeText)
	case *ast.TSRankExpr:
		t.expr(x.Vector, schema, catalog.TypeText)
		t.expr(x.Query, schema, catalog.TypeText)
		return catalog.TypeFloat64
	case *ast.TSHeadlineExpr:
		t.expr(x.Text, schema, catalog.TypeText)
		t.expr(x.Query, schema, catalog.TypeText)
	case *ast.MatchAgainstExpr:
		t.expr(x.Query, schema, catalog.TypeText)
		return catalog.TypeFloat64
	}
	return catalog.TypeText
}

func jsonType(asText bool) catalog.DataType {
	if asText {
		return catalog.TypeText
	}
	return catalog.TypeJSON
}

func (t *typer) function(name string, args []ast.Expression, schema *catalog.Schema, want catalog.DataType) catalog.DataType {
	first := func(want catalog.DataType) catalog.DataType {
		if len(args) == 0 {
			return catalog.TypeUnknown
		}
		return t.expr(args[0], schema, want)
	}
	rest := func(want catalog.DataType) {
		for _, x := range args[min(1, len(args)):] {
			t.expr(x, schema, want)
		}
	}
	if fn := t.e.userFunction(name); fn != nil {
		params := inputs(fn)
		for i, x := range args {
			want := catalog.TypeUnknown
			if i < len(params) {
				want = params[i].Type
			}
			t.expr(x, schema, want)
		}
		return fn.ReturnType
	}
	switch strings.ToUpper(name) {
	case "DISTINCT":
		return first(want)
	case "COUNT", "SUM", "AVG", "MIN", "MAX":
		return aggregateType(name, first(catalog.TypeUnknown))
	case "BOOL_AND", "BOOL_OR", "EVERY":
		first(catalog.TypeBool)
		return catalog.TypeBool
	case "ARRAY_ITEM":
		first(catalog.TypeText)
		rest(catalog.TypeInt64)
		if array, ok := args[0].(*ast.FunctionExpr); ok && array.Name == "ARRAY" {
			return t.same(schema, catalog.TypeUnknown, array.Args...)
		}
		if array, ok := args[0].(*ast.CastExpr); ok && array.Elem != catalog.TypeUnknown {
			return array.Elem
		}
		return catalog.TypeText
	case "ARRAY":
		first(catalog.TypeUnknown)
		rest(catalog.TypeUnknown)
		return catalog.TypeText
	case "ARRAY_LENGTH", "CARDINALITY", "PG_TABLE_SIZE", "PG_RELATION_SIZE", "PG_TOTAL_RELATION_SIZE", "PG_INDEXES_SIZE", "PG_DATABASE_SIZE":
		first(catalog.TypeText)
		rest(catalog.TypeInt64)
		return catalog.TypeInt64
	case "JSON_BUILD_OBJECT", "JSONB_BUILD_OBJECT":
		first(catalog.TypeText)
		rest(catalog.TypeUnknown)
		return catalog.TypeJSON
	case "ROW_NUMBER", "RANK", "DENSE_RANK", "NTILE", "GROUPING":
		first(catalog.TypeInt64)
		return catalog.TypeInt64
	case "PERCENT_RANK", "CUME_DIST":
		return catalog.TypeFloat64
	case "LAG", "LEAD", "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
		value := first(want)
		rest(catalog.TypeInt64)
		return value
	case "UNNEST", "GENERATE_SERIES", "GENERATE_SUBSCRIPTS", "PG_OPTIONS_TO_TABLE":
		if len(args) == 0 {
			return catalog.TypeUnknown
		}
		return t.functionColumns(&ast.TableFunction{Name: strings.ToUpper(name), Args: args}, schema)[0].Type
	case "COALESCE", "NULLIF", "GREATEST", "LEAST":
		return t.same(schema, want, args...)
	case "NOW", "CURRENT_TIMESTAMP", "TRANSACTION_TIMESTAMP", "STATEMENT_TIMESTAMP", "CLOCK_TIMESTAMP":
		return catalog.TypeTimestampTZ
	case "LOCALTIMESTAMP":
		return catalog.TypeTimestamp
	case "DATE_ADD", "DATE_SUB":
		if first(catalog.TypeTimestamp) == catalog.TypeTimestampTZ {
			return catalog.TypeTimestampTZ
		}
		return catalog.TypeTimestamp
	case "DATE_TRUNC":
		first(catalog.TypeText)
		if len(args) == 3 {
			t.expr(args[2], schema, catalog.TypeText)
		}
		if len(args) >= 2 && t.expr(args[1], schema, catalog.TypeTimestamp) == catalog.TypeTimestampTZ || len(args) == 3 {
			return catalog.TypeTimestampTZ
		}
		return catalog.TypeTimestamp
	case "TIMEZONE":
		first(catalog.TypeText)
		if len(args) == 2 && t.expr(args[1], schema, catalog.TypeTimestampTZ) == catalog.TypeTimestamp {
			return catalog.TypeTimestampTZ
		}
		return catalog.TypeTimestamp
	case "CURRENT_DATE":
		return catalog.TypeDate
	case "YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND":
		first(catalog.TypeTimestamp)
		return catalog.TypeInt32
	case "GEN_RANDOM_UUID", "UUID_GENERATE_V4":
		return catalog.TypeUUID
	case "ENCODE":
		first(catalog.TypeBytes)
		rest(catalog.TypeText)
		return catalog.TypeText
	case "DECODE":
		first(catalog.TypeText)
		rest(catalog.TypeText)
		return catalog.TypeBytes
	case "EXTRACT", "DATE_PART":
		first(catalog.TypeText)
		rest(catalog.TypeTimestamp)
		return catalog.TypeInt32
	case "LENGTH", "LEN", "CHAR_LENGTH", "CHARACTER_LENGTH", "OCTET_LENGTH", "STRPOS", "POSITION":
		first(catalog.TypeText)
		rest(catalog.TypeText)
		return catalog.TypeInt64
	case "SETVAL":
		first(catalog.TypeText)
		if len(args) > 1 {
			t.expr(args[1], schema, catalog.TypeInt64)
		}
		if len(args) > 2 {
			t.expr(args[2], schema, catalog.TypeBool)
		}
		return catalog.TypeInt64
	case "NEXTVAL", "CURRVAL", "LASTVAL", "PG_BACKEND_PID", "TXID_CURRENT", "REGCLASS", "REGTYPE", "REGNAMESPACE", "REGPROC", "TO_REGCLASS", "TO_REGTYPE", "TO_REGNAMESPACE", "ARRAY_UPPER", "ARRAY_LOWER", "ARRAY_POSITION":
		first(catalog.TypeText)
		return catalog.TypeInt64
	case "ABS", "ROUND", "TRUNC", "SIGN", "FLOOR", "CEIL", "CEILING", "MOD", "POWER", "POW", "SQRT":
		n := first(catalog.TypeFloat64)
		for _, x := range args[min(1, len(args)):] {
			n = commonType(n, t.expr(x, schema, catalog.TypeInt64))
		}
		approximate := name == "SQRT" || strings.HasPrefix(strings.ToUpper(name), "POW")
		if isInteger(n) || n == catalog.TypeDecimal && !approximate {
			return n
		}
		rest(catalog.TypeInt64)
		return catalog.TypeFloat64
	case "SUBSTR", "SUBSTRING", "LEFT", "RIGHT", "REPEAT", "LPAD", "RPAD":
		first(catalog.TypeText)
		for i, x := range args[min(1, len(args)):] {
			if i == 1 && strings.HasSuffix(strings.ToUpper(name), "PAD") {
				t.expr(x, schema, catalog.TypeText)
			} else {
				t.expr(x, schema, catalog.TypeInt64)
			}
		}
		return catalog.TypeText
	case "PG_TABLE_IS_VISIBLE", "HAS_SCHEMA_PRIVILEGE", "HAS_TABLE_PRIVILEGE", "PG_IS_IN_RECOVERY", "PG_IS_OTHER_TEMP_SCHEMA":
		first(catalog.TypeText)
		rest(catalog.TypeText)
		return catalog.TypeBool
	}
	first(catalog.TypeText)
	rest(catalog.TypeText)
	return catalog.TypeText
}

// wireNames gives the columns of a result the names that PostgreSQL would.
func wireNames(stmt *ast.SelectStmt, columns []catalog.Column) []catalog.Column {
	named := append([]catalog.Column{}, columns...)
	stars := len(columns) // columns that a * stands for, if there is just one
	for _, item := range stmt.Columns {
		if !item.Star {
			stars--
		}
	}
	seen, i := 0, 0
	for _, item := range stmt.Columns {
		if item.Star {
			if seen++; seen > 1 {
				return columns // where the next item starts is not known
			}
			i += stars
			continue
		}
		if i < 0 || i >= len(named) {
			return columns
		}
		named[i].Name = wireName(item)
		i++
	}
	return named
}

func wireName(item ast.SelectColumn) string {
	if item.Alias != "" {
		return item.Alias
	}
	if item.Aggregate != nil {
		return strings.ToLower(item.Aggregate.Function)
	}
	switch x := item.Expression.(type) {
	case nil:
		return outputName(item)
	case *ast.FunctionExpr:
		return strings.ToLower(strings.TrimSuffix(x.Name, "_NAME"))
	case *ast.WindowFuncExpr:
		return strings.ToLower(x.Function)
	case *ast.CaseExpr:
		return "case"
	case *ast.ExistsExpr:
		return "exists"
	case *ast.SubqueryExpr:
		if x.Array {
			return "array"
		}
		if len(x.Query.Columns) == 1 && !x.Query.Columns[0].Star {
			return wireName(x.Query.Columns[0])
		}
	case *ast.CastExpr:
		if ref, ok := x.Expr.(*ast.ColumnRef); ok {
			return outputName(ast.SelectColumn{Name: ref.Name})
		}
		return strings.ToLower(pgTypeName(x.TargetType))
	}
	return "?column?"
}

// pgTypeName returns PostgreSQL's own name for a type.
func pgTypeName(t catalog.DataType) string {
	switch t {
	case catalog.TypeInt32:
		return "int4"
	case catalog.TypeInt64:
		return "int8"
	case catalog.TypeFloat64:
		return "float8"
	case catalog.TypeBool:
		return "bool"
	case catalog.TypeTimestamp:
		return "timestamp"
	case catalog.TypeTimestampTZ:
		return "timestamptz"
	case catalog.TypeDecimal:
		return "numeric"
	case catalog.TypeUUID:
		return "uuid"
	case catalog.TypeBytes:
		return "bytea"
	case catalog.TypeDate:
		return "date"
	case catalog.TypeJSON:
		return "jsonb"
	}
	return "text"
}

// starColumns returns the positions of the columns that * or t.* stands for.
func starColumns(item ast.SelectColumn, schema *catalog.Schema) []int {
	if item.Name == "" {
		return schema.All()
	}
	var columns []int
	for i, col := range schema.Columns {
		if _, j := schema.ColumnByName(item.Name + "." + col.Name); j == i {
			columns = append(columns, i)
		}
	}
	return columns
}

func undefinedTable(name string) error {
	return sqlstate.Errorf(sqlstate.UndefinedTable, "table %q does not exist", name)
}
