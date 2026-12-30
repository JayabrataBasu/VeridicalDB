package exec

import (
	"reflect"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// rewriter makes changed copies of statements and expressions. Parts without a
// change are shared with the original. It visits every field, so that an
// expression added to the AST later cannot be overlooked.
type rewriter struct {
	// expr returns what to replace an expression with, or nil to go on with
	// its parts.
	expr func(ast.Expression) (ast.Expression, error)
	// query, if not nil, does the same for a query inside the statement.
	// Without it, these are left alone.
	query func(*ast.SelectStmt) (*ast.SelectStmt, error)
}

var (
	expressionType = reflect.TypeFor[ast.Expression]()
	selectType     = reflect.TypeFor[*ast.SelectStmt]()
	astPackage     = reflect.TypeFor[ast.SelectStmt]().PkgPath()
)

// value returns v or a changed copy.
func (r *rewriter) value(v reflect.Value) (_ reflect.Value, changed bool, err error) {
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return v, false, nil
		}
		if v.Type() == expressionType {
			replacement, err := r.expr(v.Interface().(ast.Expression))
			if err != nil {
				return v, false, err
			}
			if replacement != nil {
				return reflect.ValueOf(replacement), true, nil
			}
		}
		return r.value(v.Elem())

	case reflect.Pointer:
		if v.IsNil() || v.Type().Elem().PkgPath() != astPackage {
			return v, false, nil
		}
		if v.Type() == selectType {
			if r.query == nil {
				return v, false, nil
			}
			old := v.Interface().(*ast.SelectStmt)
			query, err := r.query(old)
			return reflect.ValueOf(query), query != old, err
		}
		return r.fields(v)

	case reflect.Slice:
		switch v.Type().Elem().Kind() {
		case reflect.Interface, reflect.Pointer, reflect.Slice, reflect.Struct:
		default:
			return v, false, nil
		}
		result := v
		for i := range v.Len() {
			item, itemChanged, err := r.value(v.Index(i))
			if err != nil {
				return v, false, err
			}
			if !itemChanged {
				continue
			}
			if !changed {
				changed = true
				result = reflect.MakeSlice(v.Type(), v.Len(), v.Len())
				reflect.Copy(result, v)
			}
			result.Index(i).Set(item)
		}
		return result, changed, nil

	case reflect.Struct:
		if v.Type().PkgPath() != astPackage {
			return v, false, nil
		}
		result := v
		for i := range v.NumField() {
			field, fieldChanged, err := r.value(v.Field(i))
			if err != nil {
				return v, false, err
			}
			if !fieldChanged {
				continue
			}
			if !changed {
				changed = true
				result = reflect.New(v.Type()).Elem()
				result.Set(v)
			}
			result.Field(i).Set(field)
		}
		return result, changed, nil
	}
	return v, false, nil
}

// fields rewrites what a pointer points to, without asking about the pointer.
func (r *rewriter) fields(v reflect.Value) (reflect.Value, bool, error) {
	item, changed, err := r.value(v.Elem())
	if err != nil || !changed {
		return v, false, err
	}
	pointer := reflect.New(v.Type().Elem())
	pointer.Elem().Set(item)
	return pointer, true, nil
}

func (r *rewriter) selectStmt(stmt *ast.SelectStmt) (*ast.SelectStmt, error) {
	v, _, err := r.fields(reflect.ValueOf(stmt))
	return v.Interface().(*ast.SelectStmt), err
}

// mapExpr returns expr with parts of it replaced. For each part, fn returns the
// replacement, or nil to go on with the parts of that part. Subqueries are left
// alone.
func mapExpr(expr ast.Expression, fn func(ast.Expression) (ast.Expression, error)) (ast.Expression, error) {
	if expr == nil {
		return nil, nil
	}
	v, _, err := (&rewriter{expr: fn}).value(reflect.ValueOf(&expr).Elem())
	if err != nil {
		return nil, err
	}
	return v.Interface().(ast.Expression), nil
}

// visitExpr calls fn for expr and every part of it, except inside subqueries.
func visitExpr(expr ast.Expression, fn func(ast.Expression)) {
	_, _ = mapExpr(expr, func(x ast.Expression) (ast.Expression, error) {
		fn(x)
		return nil, nil
	})
}

// SubstituteParams replaces the placeholders in a statement with values.
func SubstituteParams(stmt ast.Statement, params []catalog.Value) (ast.Statement, error) {
	r := &rewriter{expr: func(x ast.Expression) (ast.Expression, error) {
		p, ok := x.(*ast.PlaceholderExpr)
		if !ok {
			return nil, nil
		}
		if p.Index < 1 || p.Index > len(params) {
			return nil, sqlstate.Errorf(sqlstate.UndefinedParameter, "there is no parameter $%d: %d given", p.Index, len(params))
		}
		return &ast.LiteralExpr{Value: params[p.Index-1]}, nil
	}}
	r.query = r.selectStmt
	v := reflect.ValueOf(&stmt).Elem()
	if query, ok := stmt.(*ast.SelectStmt); ok {
		return r.selectStmt(query)
	}
	result, _, err := r.value(v)
	if err != nil {
		return nil, err
	}
	return result.Interface().(ast.Statement), nil
}
