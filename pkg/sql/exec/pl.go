package exec

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/parse"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// Functions, procedures and triggers. To the expressions and statements in
// them, their variables look like the columns of an outer query.

// maxCalls limits how deep functions and triggers can call each other, so that
// endless recursion does not exhaust the stack.
const maxCalls = 500

// plVar is a variable. A record has columns instead of a type.
type plVar struct {
	name     string
	typ      catalog.DataType
	length   int
	value    catalog.Value
	constant bool
	notNull  bool

	record  bool
	columns []catalog.Column
	values  []catalog.Value // empty if nothing was assigned yet
}

// plCall is a function that is running.
type plCall struct {
	e      *MVCCExecutor
	s      *Session
	vars   []*plVar        // the innermost last
	params []catalog.Value // $1, $2, ...
	result *plVar          // of RETURN, or nil
}

// plFlow says what to do after a statement.
type plFlow struct {
	kind  int
	label string
}

const (
	flowNext = iota
	flowExit
	flowContinue
	flowReturn
)

// call runs fn, which runs a function, unless calls are nested too deeply.
func (e *MVCCExecutor) call(fn func(c *plCall) error) error {
	s := e.session
	if s == nil || e.procCat == nil {
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "functions are not available here")
	}
	if s.calls >= maxCalls {
		return sqlstate.Errorf("54001", "functions or triggers call each other more than %d levels deep", maxCalls)
	}
	s.calls++
	// It does not see the CTEs of the statement that calls it.
	cache, ctes := e.cache, e.cteData
	e.cteData = make(map[string]*Result)
	defer func() {
		s.calls--
		e.cache, e.cteData = cache, ctes
	}()
	return fn(&plCall{e: e, s: s})
}

// userFunction returns a function created by a user, or nil.
func (e *MVCCExecutor) userFunction(name string) *catalog.ProcedureMeta {
	if e.procCat == nil {
		return nil
	}
	if _, ok := sqlFunctions[strings.ToUpper(name)]; ok {
		return nil
	}
	meta, ok := e.procCat.GetFunction(name)
	if !ok {
		return nil
	}
	return meta
}

// callsFunction reports whether a statement calls a function that a user
// created, and which might thus change tables. Views in it do not count.
func (e *MVCCExecutor) callsFunction(stmt ast.Statement) bool {
	if e.procCat == nil || !slices.ContainsFunc(e.procCat.ListFunctions(), func(f *catalog.ProcedureMeta) bool { return f.ReturnType != catalog.TypeTrigger }) {
		return false
	}
	found := false
	r := &rewriter{expr: func(x ast.Expression) (ast.Expression, error) {
		if fn, ok := x.(*ast.FunctionExpr); ok && e.userFunction(fn.Name) != nil {
			found = true
		}
		return nil, nil
	}}
	r.query = r.selectStmt
	if v := reflect.ValueOf(stmt); v.Kind() == reflect.Pointer {
		_, _, _ = r.fields(v)
	}
	return found
}

// inputs returns the parameters that a caller gives values for.
func inputs(meta *catalog.ProcedureMeta) []catalog.ProcParamMeta {
	if meta.Type == catalog.ProcTypeProcedure {
		return meta.Params
	}
	return slices.DeleteFunc(slices.Clone(meta.Params), func(p catalog.ProcParamMeta) bool { return p.Mode == catalog.ParamModeOut })
}

// bindParams declares the parameters of a function or procedure.
func (c *plCall) bindParams(meta *catalog.ProcedureMeta, args []catalog.Value) error {
	given := inputs(meta)
	if len(args) > len(given) {
		return sqlstate.Errorf(sqlstate.UndefinedFunction, "%s has %d parameters, not %d", meta.Name, len(given), len(args))
	}
	for _, p := range given[len(args):] {
		if !p.HasDefault {
			return sqlstate.Errorf(sqlstate.UndefinedFunction, "%s needs a value for its parameter %s (it has %d)", meta.Name, p.Name, len(given))
		}
		x, err := parse.NewParser(p.DefaultExpr).ParseExpression()
		if err != nil {
			return err
		}
		v, err := c.e.evalExpr(x, nil, nil, nil)
		if err != nil {
			return err
		}
		args = append(args[:len(args):len(args)], v)
	}
	next := 0
	for _, p := range meta.Params {
		v := &plVar{name: p.Name, typ: p.Type, value: catalog.Null(p.Type)}
		if meta.Type == catalog.ProcTypeProcedure || p.Mode != catalog.ParamModeOut {
			if err := v.set(args[next]); err != nil {
				return fmt.Errorf("parameter %s of %s: %w", p.Name, meta.Name, err)
			}
			next++
			c.params = append(c.params, v.value)
		}
		c.vars = append(c.vars, v)
	}
	return nil
}

// body returns the parsed body of a plpgsql function.
func (e *MVCCExecutor) body(meta *catalog.ProcedureMeta) (*ast.PLBlock, error) {
	if block, ok := e.bodies[meta.Body]; ok {
		return block, nil
	}
	block, err := parse.NewParser(meta.Body).ParsePLBlock()
	if err != nil {
		return nil, fmt.Errorf("body of %s: %w", meta.Name, err)
	}
	if e.bodies == nil || len(e.bodies) > 1000 {
		e.bodies = make(map[string]*ast.PLBlock)
	}
	e.bodies[meta.Body] = block
	return block, nil
}

// callFunction evaluates a function created by a user.
func (e *MVCCExecutor) callFunction(meta *catalog.ProcedureMeta, args []catalog.Value) (catalog.Value, error) {
	null := catalog.Null(meta.ReturnType)
	if meta.ReturnType == catalog.TypeTrigger {
		return null, sqlstate.Errorf(sqlstate.FeatureNotSupported, "trigger functions can only be called as triggers")
	}
	if meta.Strict && slices.ContainsFunc(args, func(v catalog.Value) bool { return v.IsNull }) {
		return null, nil
	}
	result := null
	err := e.call(func(c *plCall) error {
		if err := c.bindParams(meta, args); err != nil {
			return err
		}
		if meta.Language == "sql" {
			answer, err := c.runSQL(meta)
			if err != nil || answer == nil || len(answer.Rows) == 0 || len(answer.Rows[0]) == 0 {
				return err
			}
			result = answer.Rows[0][0]
			return nil
		}
		if err := c.run(meta); err != nil {
			return err
		}
		if c.result != nil {
			if c.result.record {
				return sqlstate.Errorf(sqlstate.FeatureNotSupported, "function %s returns a record, which is not supported", meta.Name)
			}
			result = c.result.value
			return nil
		}
		for i, p := range meta.Params {
			if p.Mode != catalog.ParamModeIn {
				result = c.vars[i].value
			}
		}
		return nil
	})
	if err != nil {
		return null, err
	}
	if result, err = coerceValueMVCC(result, meta.ReturnType); err != nil {
		return null, fmt.Errorf("result of %s: %w", meta.Name, err)
	}
	return result, nil
}

// callProcedure runs CALL.
func (e *MVCCExecutor) callProcedure(meta *catalog.ProcedureMeta, args []catalog.Value) (*Result, error) {
	result := &Result{Message: "CALL " + meta.Name}
	err := e.call(func(c *plCall) error {
		if err := c.bindParams(meta, args); err != nil {
			return err
		}
		if meta.Language == "sql" {
			_, err := c.runSQL(meta)
			return err
		}
		if err := c.run(meta); err != nil {
			return err
		}
		var row []catalog.Value
		for i, p := range meta.Params {
			if p.Mode != catalog.ParamModeIn {
				result.Columns = append(result.Columns, p.Name)
				row = append(row, c.vars[i].value)
			}
		}
		if row != nil {
			result.Rows = [][]catalog.Value{row}
		}
		return nil
	})
	return result, err
}

// runSQL runs the statements of a LANGUAGE sql function and returns the result
// of the last one.
func (c *plCall) runSQL(meta *catalog.ProcedureMeta) (result *Result, err error) {
	stmts, err := parse.ParseBody(meta.Body)
	if err != nil {
		return nil, err
	}
	for _, stmt := range stmts {
		if result, err = c.execute(stmt); err != nil {
			return nil, err
		}
	}
	return result, nil
}

func (c *plCall) run(meta *catalog.ProcedureMeta) error {
	block, err := c.e.body(meta)
	if err != nil {
		return err
	}
	c.declare("found", catalog.NewBool(false))
	flow, err := c.block(block)
	if err == nil && (flow.kind == flowExit || flow.kind == flowContinue) {
		err = sqlstate.Errorf(sqlstate.SyntaxError, "EXIT or CONTINUE in %s is not inside a loop %s", meta.Name, flow.label)
	}
	return err
}

func (c *plCall) declare(name string, value catalog.Value) *plVar {
	v := &plVar{name: name, typ: value.Type, value: value}
	c.vars = append(c.vars, v)
	return v
}

func (c *plCall) find(name string) *plVar {
	for _, v := range slices.Backward(c.vars) {
		if v.name != "" && strings.EqualFold(v.name, name) {
			return v
		}
	}
	return nil
}

func (v *plVar) set(value catalog.Value) error {
	value, err := coerceValueMVCC(value, v.typ)
	if err == nil && v.typ == catalog.TypeDecimal {
		value, err = fit(value, v.typ, v.length)
	}
	if err != nil {
		return err
	}
	if v.notNull && value.IsNull {
		return sqlstate.Errorf(sqlstate.NotNullViolation, "variable %s cannot be NULL", v.name)
	}
	v.value = value
	return nil
}

// assign gives a value to a variable or to a column of a record.
func (c *plCall) assign(target string, value catalog.Value) error {
	name, column, dotted := strings.Cut(target, ".")
	v := c.find(name)
	switch {
	case v == nil:
		return sqlstate.Errorf(sqlstate.SyntaxError, "variable %q is not declared", name)
	case v.constant:
		return sqlstate.Errorf("22005", "variable %q is CONSTANT", name)
	case dotted != v.record:
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "%q cannot be assigned one value: only columns of a record and other variables can", target)
	case !dotted:
		if err := v.set(value); err != nil {
			return fmt.Errorf("variable %s: %w", v.name, err)
		}
		return nil
	}
	for i, col := range v.columns {
		if strings.EqualFold(col.Name, column) {
			if len(v.values) == 0 {
				v.values = nullRow(&catalog.Schema{Columns: v.columns})
			}
			value, err := coerceValueMVCC(value, col.Type)
			if err != nil {
				return fmt.Errorf("%s: %w", target, err)
			}
			v.values[i] = value
			return nil
		}
	}
	return sqlstate.Errorf(sqlstate.UndefinedColumn, "record %q has no column %q", name, column)
}

// row returns the variables as a row, in which inner ones hide outer ones.
func (c *plCall) row() (*catalog.Schema, []catalog.Value) {
	schema := &catalog.Schema{}
	var row []catalog.Value
	add := func(name string, col catalog.Column, value catalog.Value) {
		if name != "" {
			schema.AddName(name, len(row))
		}
		col.Name = "\x00" + col.Name // it is only known by the names above
		schema.Columns = append(schema.Columns, col)
		row = append(row, value)
	}
	for _, v := range slices.Backward(c.vars) {
		if !v.record {
			add(v.name, catalog.Column{Name: v.name, Type: v.typ}, v.value)
			continue
		}
		for i, col := range v.columns {
			value := catalog.Null(col.Type)
			if len(v.values) > 0 {
				value = v.values[i]
			}
			if len(v.columns) == 1 {
				schema.AddName(v.name, len(row))
			}
			if lower := strings.ToLower(v.name); lower == "new" || lower == "old" { // an older way to write them
				schema.AddName(lower+"_"+col.Name, len(row))
			}
			add(v.name+"."+col.Name, col, value)
		}
	}
	return schema, row
}

func (c *plCall) eval(x ast.Expression) (catalog.Value, error) {
	if lit, ok := x.(*ast.LiteralExpr); ok {
		return lit.Value, nil
	}
	c.e.cache = newStatementCache() // subqueries see what was changed since
	schema, row := c.row()
	return c.e.evalExpr(x, schema, row, c.s.currentTx)
}

func (c *plCall) condition(x ast.Expression) (bool, error) {
	v, err := c.eval(x)
	if err == nil {
		v, err = asCondition(v)
	}
	return !v.IsNull && v.Bool, err
}

// execute runs a statement in which variables may be used.
func (c *plCall) execute(stmt ast.Statement) (*Result, error) {
	c.e.cache = newStatementCache()
	schema, row := c.row()
	bound, err := c.e.bindStatement(stmt, schema, row, c.params)
	if err != nil {
		return nil, err
	}
	return c.s.Execute(bound)
}

// bindStatement replaces variables, which are columns of outer, and parameters
// by their values. A column of the statement's tables hides a variable.
func (e *MVCCExecutor) bindStatement(stmt ast.Statement, outer *catalog.Schema, row []catalog.Value, params []catalog.Value) (ast.Statement, error) {
	bind := func(part any, scopes ...*catalog.Schema) (any, error) {
		r := &rewriter{
			expr: func(x ast.Expression) (ast.Expression, error) {
				switch x := x.(type) {
				case *ast.PlaceholderExpr:
					if x.Index >= 1 && x.Index <= len(params) {
						return &ast.LiteralExpr{Value: params[x.Index-1]}, nil
					}
				case *ast.ColumnRef:
					for _, scope := range scopes {
						if _, i := scope.ColumnByName(x.Name); i >= 0 {
							return nil, nil
						}
					}
					if _, i := outer.ColumnByName(x.Name); i >= 0 {
						return &ast.LiteralExpr{Value: row[i]}, nil
					}
				}
				return nil, nil
			},
		}
		if len(params) > 0 { // in subqueries too
			whole := &rewriter{expr: func(x ast.Expression) (ast.Expression, error) {
				if p, ok := x.(*ast.PlaceholderExpr); ok {
					return r.expr(p)
				}
				return nil, nil
			}}
			whole.query = whole.selectStmt
			v, _, err := whole.fields(reflect.ValueOf(part))
			if err != nil {
				return nil, err
			}
			part = v.Interface()
		}
		r.query = func(q *ast.SelectStmt) (*ast.SelectStmt, error) { return e.correlateIn(q, outer, row, scopes) }
		if q, ok := part.(*ast.SelectStmt); ok {
			return r.query(q)
		}
		v, _, err := r.fields(reflect.ValueOf(part))
		return v.Interface(), err
	}

	t := e.newTyper(nil)
	var scopes []*catalog.Schema
	switch stmt := stmt.(type) {
	case *ast.InsertStmt:
		// The table's columns can be used after VALUES, but not in it.
		values := *stmt
		values.OnConflict, values.Returning = nil, nil
		bound, err := bind(&values)
		if err != nil {
			return nil, err
		}
		result := *bound.(*ast.InsertStmt)
		result.Returning = stmt.Returning
		if table, err := t.tables(stmt.TableName, stmt.TableAlias, nil); err == nil {
			scopes = []*catalog.Schema{table, newSource("excluded", "", &catalog.Schema{Columns: table.Columns}, nil).schema}
		}
		if stmt.OnConflict != nil {
			conflict, err := bind(stmt.OnConflict, scopes...)
			if err != nil {
				return nil, err
			}
			result.OnConflict = conflict.(*ast.OnConflictClause)
		}
		return &result, nil
	case *ast.UpdateStmt:
		if table, err := t.tables(stmt.TableName, stmt.TableAlias, stmt.From); err == nil {
			scopes = append(scopes, table)
		}
	case *ast.DeleteStmt:
		if table, err := t.tables(stmt.TableName, stmt.TableAlias, stmt.From); err == nil {
			scopes = append(scopes, table)
		}
	case *ast.CreateFunctionStmt, *ast.CreateProcedureStmt, *ast.CreateViewStmt, *ast.CreateTriggerStmt, *ast.CreateTableStmt:
		return stmt, nil
	}
	bound, err := bind(stmt, scopes...)
	if err != nil {
		return nil, err
	}
	return bound.(ast.Statement), nil
}

// block runs [DECLARE ...] BEGIN ... END.
func (c *plCall) block(block *ast.PLBlock) (plFlow, error) {
	outside := len(c.vars)
	defer func() { c.vars = c.vars[:outside] }()
	for _, decl := range block.Declarations {
		if err := c.declaration(decl); err != nil {
			return plFlow{}, err
		}
	}
	flow, err := c.guarded(block)
	if err == nil && flow.kind == flowExit && flow.label != "" && strings.EqualFold(flow.label, block.Label) {
		flow = plFlow{}
	}
	return flow, err
}

func (c *plCall) declaration(decl ast.PLVarDecl) error {
	v := &plVar{name: decl.Name, typ: decl.Type, length: decl.Length, record: decl.Record}
	if decl.Like != "" {
		table, column, _ := strings.Cut(decl.Like, ".")
		if like := c.find(table); like != nil && column == "" && !decl.Record { // the type of another variable
			v.typ, v.length = like.typ, like.length
		} else {
			columns, err := c.e.newTyper(nil).table(table)
			if err != nil {
				return err
			}
			if decl.Record {
				v.columns = columns
			} else {
				i := slices.IndexFunc(columns, func(col catalog.Column) bool { return strings.EqualFold(col.Name, column) })
				if i < 0 {
					return unknownColumn(decl.Like)
				}
				v.typ, v.length = columns[i].Type, columns[i].Length
			}
		}
	}
	v.value = catalog.Null(v.typ)
	if decl.Default != nil {
		if v.record {
			return sqlstate.Errorf(sqlstate.FeatureNotSupported, "a record cannot have a default")
		}
		value, err := c.eval(decl.Default)
		if err == nil {
			err = v.set(value)
		}
		if err != nil {
			return fmt.Errorf("variable %s: %w", decl.Name, err)
		}
	} else if decl.NotNull {
		return sqlstate.Errorf(sqlstate.SyntaxError, "variable %s needs a default because it is NOT NULL", decl.Name)
	}
	v.constant, v.notNull = decl.Constant, decl.NotNull
	c.vars = append(c.vars, v)
	return nil
}

// guarded runs the statements of a block and, if they fail, its handler for
// the error, if any. What the statements changed is undone then.
func (c *plCall) guarded(block *ast.PLBlock) (plFlow, error) {
	if len(block.ExceptionHandlers) == 0 {
		return c.statements(block.Statements)
	}
	tx := c.s.currentTx
	mark := c.s.mtm.BeginStatement(tx)
	flow, err := c.statements(block.Statements)
	code := sqlstate.Of(err)
	var busy *txn.BusyError
	if err == nil || errors.As(err, &busy) || code == sqlstate.SerializationFailure || code == "40P01" || strings.HasPrefix(code, "57") || code == "54001" {
		// The last ones are for the whole statement.
		return flow, errors.Join(err, c.s.mtm.EndStatement(tx, mark, err != nil))
	}
	if undo := c.s.mtm.EndStatement(tx, mark, true); undo != nil {
		return plFlow{}, errors.Join(err, undo)
	}
	for _, handler := range block.ExceptionHandlers {
		for _, name := range handler.Exceptions {
			if name != "others" && name != code && errorNames[name] != code {
				continue
			}
			c.declare("sqlstate", catalog.NewText(code))
			c.declare("sqlerrm", catalog.NewText(err.Error()))
			flow, again := c.statements(handler.Statements)
			if errors.Is(again, errRaiseAgain) {
				again = err
			}
			return flow, again
		}
	}
	return plFlow{}, err
}

var errRaiseAgain = sqlstate.Errorf("0Z002", "RAISE without parameters can only be used in an EXCEPTION block")

// errorNames has the names of errors that functions can handle or raise.
var errorNames = map[string]string{
	"unique_violation": "23505", "foreign_key_violation": "23503", "not_null_violation": "23502", "check_violation": "23514",
	"integrity_constraint_violation": "23000", "division_by_zero": "22012", "numeric_value_out_of_range": "22003",
	"invalid_text_representation": "22P02", "string_data_right_truncation": "22001", "data_exception": "22000",
	"invalid_parameter_value": "22023", "datatype_mismatch": "42804", "undefined_table": "42P01", "undefined_column": "42703",
	"undefined_function": "42883", "duplicate_table": "42P07", "duplicate_object": "42710", "syntax_error": "42601",
	"insufficient_privilege": "42501", "feature_not_supported": "0A000", "cardinality_violation": "21000", "lock_not_available": "55P03",
	"raise_exception": "P0001", "no_data_found": "P0002", "too_many_rows": "P0003", "case_not_found": "20000",
}

func (c *plCall) statements(stmts []ast.PLStatement) (plFlow, error) {
	for _, stmt := range stmts {
		if flow, err := c.statement(stmt); err != nil || flow.kind != flowNext {
			return flow, err
		}
	}
	return plFlow{}, nil
}

func (c *plCall) statement(stmt ast.PLStatement) (plFlow, error) {
	switch stmt := stmt.(type) {
	case *ast.PLBlock:
		return c.block(stmt)
	case *ast.PLAssign:
		value, err := c.eval(stmt.Value)
		if err != nil {
			return plFlow{}, err
		}
		return plFlow{}, c.assign(stmt.Variable, value)
	case *ast.PLIf:
		for _, branch := range stmt.Branches {
			if ok, err := c.condition(branch.Condition); err != nil {
				return plFlow{}, err
			} else if ok {
				return c.statements(branch.Then)
			}
		}
		if stmt.NoElse {
			return plFlow{}, sqlstate.Errorf("20000", "no WHEN of a CASE without ELSE matches")
		}
		return c.statements(stmt.Else)
	case *ast.PLLoop:
		return c.loop(stmt)
	case *ast.PLExit:
		if stmt.Condition != nil {
			if ok, err := c.condition(stmt.Condition); err != nil || !ok {
				return plFlow{}, err
			}
		}
		if stmt.Continue {
			return plFlow{flowContinue, stmt.Label}, nil
		}
		return plFlow{flowExit, stmt.Label}, nil
	case *ast.PLReturn:
		if stmt.Value == nil {
			return plFlow{kind: flowReturn}, nil
		}
		if ref, ok := stmt.Value.(*ast.ColumnRef); ok {
			if v := c.find(ref.Name); v != nil && v.record {
				c.result = v
				return plFlow{kind: flowReturn}, nil
			}
		}
		value, err := c.eval(stmt.Value)
		c.result = &plVar{typ: value.Type, value: value}
		return plFlow{kind: flowReturn}, err
	case *ast.PLRaise:
		return plFlow{}, c.raise(stmt)
	case *ast.PLSQL:
		return plFlow{}, c.sql(stmt)
	}
	return plFlow{}, fmt.Errorf("unknown statement in a function: %T", stmt)
}

func (c *plCall) loop(stmt *ast.PLLoop) (plFlow, error) {
	outside := len(c.vars)
	defer func() { c.vars = c.vars[:outside] }()
	// once runs the body. It returns false to end the loop.
	var after plFlow
	once := func() (bool, error) {
		select {
		case <-c.s.interrupted:
			return false, sqlstate.Errorf("57014", "canceling statement due to user request")
		default:
		}
		flow, err := c.statements(stmt.Body)
		if err != nil {
			return false, err
		}
		mine := flow.label == "" || strings.EqualFold(flow.label, stmt.Label)
		switch {
		case flow.kind == flowNext || flow.kind == flowContinue && mine:
			return true, nil
		case flow.kind == flowExit && mine:
			return false, nil
		}
		after = flow
		return false, nil
	}

	switch {
	case stmt.Query != nil:
		result, err := c.execute(stmt.Query)
		if err != nil {
			return plFlow{}, err
		}
		v := c.find(stmt.Variable)
		if v == nil {
			v = &plVar{name: stmt.Variable, record: true}
			c.vars = append(c.vars, v)
		}
		for _, row := range result.Rows {
			if err := c.store([]string{stmt.Variable}, result, row); err != nil {
				return plFlow{}, err
			}
			if more, err := once(); err != nil || !more {
				return after, err
			}
		}
		return after, nil

	case stmt.Variable != "":
		bound := func(x ast.Expression, what string) (int64, error) {
			v, err := c.eval(x)
			if err == nil {
				v, err = coerceValueMVCC(v, catalog.TypeInt64)
			}
			if err == nil && v.IsNull {
				err = sqlstate.Errorf("22004", "the %s of a FOR loop cannot be NULL", what)
			}
			return v.Int64, err
		}
		i, err := bound(stmt.Lower, "lower bound")
		if err != nil {
			return plFlow{}, err
		}
		last, err := bound(stmt.Upper, "upper bound")
		if err != nil {
			return plFlow{}, err
		}
		step := int64(1)
		if stmt.By != nil {
			if step, err = bound(stmt.By, "step"); err != nil {
				return plFlow{}, err
			}
			if step <= 0 {
				return plFlow{}, sqlstate.Errorf("22023", "the step of a FOR loop must be positive")
			}
		}
		v := c.declare(stmt.Variable, catalog.NewInt64(i))
		for !stmt.Reverse && i <= last || stmt.Reverse && i >= last {
			v.value = catalog.NewInt64(i)
			if more, err := once(); err != nil || !more {
				return after, err
			}
			next := i + step
			if stmt.Reverse {
				next = i - step
			}
			if (next > i) == stmt.Reverse { // it overflowed
				break
			}
			i = next
		}
		return after, nil
	}
	for {
		if stmt.While != nil {
			if ok, err := c.condition(stmt.While); err != nil || !ok {
				return plFlow{}, err
			}
		}
		if more, err := once(); err != nil || !more {
			return after, err
		}
	}
}

// store puts a row, or nil if there is none, into variables.
func (c *plCall) store(into []string, result *Result, row []catalog.Value) error {
	if len(into) == 1 {
		if v := c.find(into[0]); v != nil && v.record {
			columns := cteResultSchema(result).Columns
			if row == nil {
				row = nullRow(&catalog.Schema{Columns: columns})
			}
			v.columns, v.values = columns, slices.Clone(row)
			return nil
		}
	}
	for i, target := range into {
		value := catalog.Null(catalog.TypeUnknown)
		if i < len(row) {
			value = row[i]
		}
		if err := c.assign(target, value); err != nil {
			return err
		}
	}
	return nil
}

func (c *plCall) sql(stmt *ast.PLSQL) error {
	var result *Result
	var err error
	if stmt.Dynamic != nil {
		text, evalErr := c.eval(stmt.Dynamic)
		if evalErr != nil {
			return evalErr
		}
		if text.IsNull {
			return sqlstate.Errorf("22004", "the text of EXECUTE is NULL")
		}
		var params []catalog.Value
		for _, x := range stmt.Using {
			v, err := c.eval(x)
			if err != nil {
				return err
			}
			params = append(params, v)
		}
		parsed, parseErr := parse.NewParser(text.String()).Parse()
		if parseErr != nil {
			return sqlstate.Errorf(sqlstate.SyntaxError, "EXECUTE: %v", parseErr)
		}
		// It does not see the variables.
		if parsed, err = c.e.bindStatement(parsed, &catalog.Schema{}, nil, params); err == nil {
			result, err = c.s.Execute(parsed)
		}
	} else {
		result, err = c.execute(stmt.Statement)
	}
	if err != nil {
		return err
	}
	if stmt.Dynamic == nil {
		found := c.find("found")
		found.value = catalog.NewBool(len(result.Rows) > 0 || result.RowsAffected > 0)
	}
	if len(stmt.Into) == 0 {
		return nil
	}
	if stmt.Strict && len(result.Rows) == 0 {
		return sqlstate.Errorf("P0002", "query returned no rows")
	}
	if stmt.Strict && len(result.Rows) > 1 {
		return sqlstate.Errorf("P0003", "query returned more than one row")
	}
	var row []catalog.Value
	if len(result.Rows) > 0 {
		row = result.Rows[0]
	}
	return c.store(stmt.Into, result, row)
}

func (c *plCall) raise(stmt *ast.PLRaise) error {
	if stmt.Level == "" {
		return errRaiseAgain
	}
	var message strings.Builder
	args := stmt.Args
	for i := 0; i < len(stmt.Message); i++ {
		switch {
		case stmt.Message[i] != '%':
			message.WriteByte(stmt.Message[i])
		case strings.HasPrefix(stmt.Message[i:], "%%"):
			message.WriteByte('%')
			i++
		default:
			v, err := c.eval(args[0])
			if err != nil {
				return err
			}
			args = args[1:]
			if v.IsNull {
				message.WriteString("<NULL>")
			} else {
				message.WriteString(v.String())
			}
		}
	}
	if stmt.Level != "EXCEPTION" {
		if c.s.OnNotice != nil && stmt.Level != "DEBUG" && stmt.Level != "LOG" {
			c.s.OnNotice(stmt.Level, message.String())
		}
		return nil
	}
	code := "P0001"
	if stmt.Code != nil {
		v, err := c.eval(stmt.Code)
		if err != nil {
			return err
		}
		code = v.String()
		if named, ok := errorNames[strings.ToLower(code)]; ok {
			code = named
		}
		if len(code) != 5 {
			return sqlstate.Errorf(sqlstate.SyntaxError, "unknown ERRCODE %q", code)
		}
	}
	return sqlstate.Errorf(code, "%s", message.String())
}

// errRowSkipped means that a BEFORE trigger returned NULL: the row is left as
// it is.
var errRowSkipped = errors.New("a trigger skipped the row")

// fire runs the row triggers of an event. Those that run before it may change
// values, or return errRowSkipped.
func (w *tableWriter) fire(timing catalog.TriggerTiming, event catalog.TriggerEvent, old, values []catalog.Value) error {
	return w.runTriggers(true, timing, event, old, values)
}

// fireStatement runs the triggers for a whole statement.
func (w *tableWriter) fireStatement(timing catalog.TriggerTiming, event catalog.TriggerEvent) error {
	return w.runTriggers(false, timing, event, nil, nil)
}

func (w *tableWriter) runTriggers(row bool, timing catalog.TriggerTiming, event catalog.TriggerEvent, old, values []catalog.Value) error {
	if w.e.triggerCat == nil {
		return nil
	}
	for _, trigger := range w.e.triggerCat.GetTriggersForTableEvent(w.meta.QualifiedName(), timing, event) {
		if trigger.ForEachRow != row {
			continue
		}
		if err := w.runTrigger(trigger, event, old, values); err != nil {
			if errors.Is(err, errRowSkipped) {
				return err
			}
			return fmt.Errorf("trigger %q: %w", trigger.Name, err)
		}
	}
	return nil
}

func (w *tableWriter) runTrigger(trigger *catalog.TriggerMeta, event catalog.TriggerEvent, old, values []catalog.Value) error {
	e := w.e
	if e.procCat == nil {
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "functions are not available here")
	}
	meta, ok := e.procCat.GetFunction(trigger.FunctionName)
	if !ok {
		return sqlstate.Errorf(sqlstate.UndefinedFunction, "function %q does not exist", trigger.FunctionName)
	}
	return e.call(func(c *plCall) error {
		level := "STATEMENT"
		if trigger.ForEachRow {
			level = "ROW"
			c.vars = append(c.vars, &plVar{name: "new", record: true, columns: w.meta.Columns, values: slices.Clone(values)},
				&plVar{name: "old", record: true, columns: w.meta.Columns, values: slices.Clone(old)})
		}
		if trigger.When != "" {
			x, err := parse.NewParser(trigger.When).ParseExpression()
			if err != nil {
				return err
			}
			if ok, err := c.condition(x); err != nil || !ok {
				return err
			}
		}
		for name, value := range map[string]string{"tg_op": event.String(), "tg_table_name": w.meta.Name, "tg_relname": w.meta.Name,
			"tg_table_schema": "public", "tg_name": trigger.Name, "tg_when": trigger.Timing.String(), "tg_level": level} {
			c.declare(name, catalog.NewText(value))
		}
		if meta.Language == "sql" {
			_, err := c.runSQL(meta)
			return err
		}
		if err := c.run(meta); err != nil {
			return err
		}
		// Functions of other types, which older versions accepted here, have no
		// say in what happens to the row.
		if meta.ReturnType != catalog.TypeTrigger {
			return nil
		}
		switch {
		case !trigger.ForEachRow || trigger.Timing != catalog.TriggerBefore:
			return nil // the value has no effect, and older versions did not ask for one
		case c.result == nil:
			return sqlstate.Errorf("2F005", "trigger function %s ended without RETURN", meta.Name)
		case !c.result.record:
			if !c.result.value.IsNull {
				return sqlstate.Errorf(sqlstate.DatatypeMismatch, "trigger function %s must return NEW, OLD or NULL", meta.Name)
			}
			return errRowSkipped
		case values == nil:
			return nil // the row is deleted
		case len(c.result.values) != len(values):
			return sqlstate.Errorf(sqlstate.DatatypeMismatch, "trigger function %s must return a row of table %s", meta.Name, w.meta.Name)
		}
		for i, col := range w.meta.Columns {
			v, err := coerceValueMVCC(c.result.values[i], col.Type)
			if err != nil {
				return fmt.Errorf("column %s: %w", col.Name, err)
			}
			values[i] = v
		}
		return nil
	})
}
