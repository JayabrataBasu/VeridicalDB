package exec

import (
	"fmt"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
)

// SubstituteParams replaces PlaceholderExpr with LiteralExpr in the statement.
func SubstituteParams(stmt ast.Statement, params []catalog.Value) (ast.Statement, error) {
	switch s := stmt.(type) {
	case *ast.SelectStmt:
		return substituteParamsSelect(s, params)
	case *ast.InsertStmt:
		return substituteParamsInsert(s, params)
	case *ast.UpdateStmt:
		return substituteParamsUpdate(s, params)
	case *ast.DeleteStmt:
		return substituteParamsDelete(s, params)
	default:
		return nil, fmt.Errorf("parameter substitution not supported for statement type: %T", stmt)
	}
}

func substituteParamsSelect(stmt *ast.SelectStmt, params []catalog.Value) (*ast.SelectStmt, error) {
	newStmt := *stmt // Shallow copy

	// Substitute in WHERE
	if stmt.Where != nil {
		var err error
		newStmt.Where, err = substituteParamsExpr(stmt.Where, params)
		if err != nil {
			return nil, err
		}
	}

	// Substitute in HAVING
	if stmt.Having != nil {
		var err error
		newStmt.Having, err = substituteParamsExpr(stmt.Having, params)
		if err != nil {
			return nil, err
		}
	}

	// Substitute in Columns (e.g. SELECT )
	newCols := make([]ast.SelectColumn, len(stmt.Columns))
	for i, col := range stmt.Columns {
		newCols[i] = col
		if col.Expression != nil {
			var err error
			newCols[i].Expression, err = substituteParamsExpr(col.Expression, params)
			if err != nil {
				return nil, err
			}
		}
	}
	newStmt.Columns = newCols

	return &newStmt, nil
}

func substituteParamsInsert(stmt *ast.InsertStmt, params []catalog.Value) (*ast.InsertStmt, error) {
	newStmt := *stmt // Shallow copy

	// Substitute in Values
	newValues := make([][]ast.Expression, len(stmt.ValuesList))
	for i, row := range stmt.ValuesList {
		newRow := make([]ast.Expression, len(row))
		for j, expr := range row {
			var err error
			newRow[j], err = substituteParamsExpr(expr, params)
			if err != nil {
				return nil, err
			}
		}
		newValues[i] = newRow
	}
	newStmt.ValuesList = newValues

	return &newStmt, nil
}

func substituteParamsUpdate(stmt *ast.UpdateStmt, params []catalog.Value) (*ast.UpdateStmt, error) {
	newStmt := *stmt // Shallow copy

	// Substitute in Assignments
	newAssignments := make([]ast.Assignment, len(stmt.Assignments))
	for i, assign := range stmt.Assignments {
		newAssign := assign
		var err error
		newAssign.Value, err = substituteParamsExpr(assign.Value, params)
		if err != nil {
			return nil, err
		}
		newAssignments[i] = newAssign
	}
	newStmt.Assignments = newAssignments

	// Substitute in WHERE
	if stmt.Where != nil {
		var err error
		newStmt.Where, err = substituteParamsExpr(stmt.Where, params)
		if err != nil {
			return nil, err
		}
	}

	return &newStmt, nil
}

func substituteParamsDelete(stmt *ast.DeleteStmt, params []catalog.Value) (*ast.DeleteStmt, error) {
	newStmt := *stmt // Shallow copy

	// Substitute in WHERE
	if stmt.Where != nil {
		var err error
		newStmt.Where, err = substituteParamsExpr(stmt.Where, params)
		if err != nil {
			return nil, err
		}
	}

	return &newStmt, nil
}

func substituteParamsExpr(expr ast.Expression, params []catalog.Value) (ast.Expression, error) {
	return mapExpr(expr, func(x ast.Expression) (ast.Expression, error) {
		switch x := x.(type) {
		case *ast.PlaceholderExpr:
			if x.Index < 1 || x.Index > len(params) {
				return nil, fmt.Errorf("parameter index $%d out of range (count: %d)", x.Index, len(params))
			}
			return &ast.LiteralExpr{Value: params[x.Index-1]}, nil
		case *ast.InExpr:
			if x.Subquery == nil {
				return nil, nil
			}
			left, err := substituteParamsExpr(x.Left, params)
			if err != nil {
				return nil, err
			}
			query, err := substituteParamsSelect(x.Subquery, params)
			if err != nil {
				return nil, err
			}
			return &ast.InExpr{Left: left, Subquery: query, Not: x.Not}, nil
		case *ast.SubqueryExpr:
			query, err := substituteParamsSelect(x.Query, params)
			if err != nil {
				return nil, err
			}
			return &ast.SubqueryExpr{Query: query}, nil
		case *ast.ExistsExpr:
			query, err := substituteParamsSelect(x.Query, params)
			if err != nil {
				return nil, err
			}
			return &ast.ExistsExpr{Query: query, Not: x.Not}, nil
		}
		return nil, nil
	})
}
