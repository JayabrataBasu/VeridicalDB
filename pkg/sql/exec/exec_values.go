package exec

import (
	"fmt"
	"math"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
)

// valuesEqual compares two catalog values for equality.
func valuesEqual(a, b catalog.Value) bool {
	if a.IsNull || b.IsNull {
		return false // NULL != NULL for uniqueness
	}
	if a.Type != b.Type {
		return false
	}
	switch a.Type {
	case catalog.TypeInt32:
		return a.Int32 == b.Int32
	case catalog.TypeInt64:
		return a.Int64 == b.Int64
	case catalog.TypeText:
		return a.Text == b.Text
	case catalog.TypeBool:
		return a.Bool == b.Bool
	case catalog.TypeTimestamp:
		return a.Timestamp.Equal(b.Timestamp)
	default:
		return false
	}
}

// compareValues compares two values with the given operator.
func compareValues(left, right catalog.Value, op token.TokenType) (bool, error) {
	// Handle NULL comparisons
	if left.IsNull || right.IsNull {
		// NULL compared to anything is always false (use IS NULL for null checks)
		return false, nil
	}

	_, leftIsNumber := toNumeric(left)
	_, rightIsNumber := toNumeric(right)
	if left.Type != right.Type && !(leftIsNumber && rightIsNumber) {
		var err error
		if right, err = coerceValue(right, left.Type); err != nil {
			return false, err
		}
	}
	return compareWith(left, right, op)
}

// compareWith compares two values of the same type, or two numbers.
func compareWith(left, right catalog.Value, op token.TokenType) (bool, error) {
	cmp := left.Compare(right)
	switch op {
	case token.TOKEN_EQ:
		return cmp == 0, nil
	case token.TOKEN_NE:
		return cmp != 0, nil
	case token.TOKEN_LT:
		return cmp < 0, nil
	case token.TOKEN_LE:
		return cmp <= 0, nil
	case token.TOKEN_GT:
		return cmp > 0, nil
	case token.TOKEN_GE:
		return cmp >= 0, nil
	default:
		return false, fmt.Errorf("unknown comparison operator: %v", op)
	}
}

// coerceValue attempts to coerce a value to the target type.
func coerceValue(val catalog.Value, targetType catalog.DataType) (catalog.Value, error) {
	return coerceValueMVCC(val, targetType)
}

func textToJSON(text string) (catalog.Value, error) {
	if !isValidJSON(text) {
		return catalog.Value{}, fmt.Errorf("invalid JSON: %s", text)
	}
	return catalog.NewJSON(text), nil
}

// compareValuesForSort compares two values for sorting.
// Returns -1 if left < right, 0 if equal, 1 if left > right.
// NULLs are sorted last (greater than any non-NULL value).
func compareValuesForSort(left, right catalog.Value) int {
	// NULLs sort last
	switch {
	case left.IsNull && right.IsNull:
		return 0
	case left.IsNull:
		return 1
	case right.IsNull:
		return -1
	}
	return left.Compare(right)
}

// matchLikePattern matches a string against a SQL LIKE pattern.
// % matches zero or more characters, _ matches exactly one character.
// If caseInsensitive is true, the match is case-insensitive (ILIKE).
func matchLikePattern(s, pattern string, caseInsensitive bool) bool {
	if caseInsensitive {
		s = strings.ToLower(s)
		pattern = strings.ToLower(pattern)
	}

	// Convert SQL LIKE pattern to a simple state machine match
	// % = match any sequence of characters (including empty)
	// _ = match exactly one character
	return matchLikeHelper(s, pattern)
}

// matchLikeHelper performs the actual LIKE pattern matching.
func matchLikeHelper(s, pattern string) bool {
	si, pi := 0, 0
	starIdx, matchIdx := -1, 0

	for si < len(s) {
		if pi < len(pattern) && (pattern[pi] == '_' || pattern[pi] == s[si]) {
			// Single character match or _ wildcard
			si++
			pi++
		} else if pi < len(pattern) && pattern[pi] == '%' {
			// % wildcard - remember position and try to match 0 characters first
			starIdx = pi
			matchIdx = si
			pi++
		} else if starIdx != -1 {
			// No match, but we have a previous % - backtrack
			pi = starIdx + 1
			matchIdx++
			si = matchIdx
		} else {
			// No match and no % to backtrack to
			return false
		}
	}

	// Check remaining pattern (should only be % characters)
	for pi < len(pattern) && pattern[pi] == '%' {
		pi++
	}

	return pi == len(pattern)
}

// evalArithmetic evaluates an arithmetic operation on two values.
func evalArithmetic(left, right catalog.Value, op token.TokenType) (catalog.Value, error) {
	if left.IsNull || right.IsNull {
		return catalog.Null(catalog.TypeInt64), nil // NULL arithmetic returns NULL
	}

	if left.Type == catalog.TypeFloat64 || right.Type == catalog.TypeFloat64 {
		l, lok := toNumeric(left)
		r, rok := toNumeric(right)
		if !lok || !rok {
			return catalog.Value{}, fmt.Errorf("arithmetic not supported for types: %v and %v", left.Type, right.Type)
		}
		return floatArithmetic(l, r, op)
	}

	// Coerce to the larger numeric type
	var leftInt, rightInt int64
	var isInt bool

	switch left.Type {
	case catalog.TypeInt32:
		leftInt = int64(left.Int32)
		isInt = true
	case catalog.TypeInt64:
		leftInt = left.Int64
		isInt = true
	default:
		return catalog.Value{}, fmt.Errorf("arithmetic not supported for type: %v", left.Type)
	}

	switch right.Type {
	case catalog.TypeInt32:
		rightInt = int64(right.Int32)
	case catalog.TypeInt64:
		rightInt = right.Int64
	default:
		return catalog.Value{}, fmt.Errorf("arithmetic not supported for type: %v", right.Type)
	}

	if !isInt {
		return catalog.Value{}, fmt.Errorf("arithmetic requires numeric operands")
	}

	var result int64
	switch op {
	case token.TOKEN_PLUS:
		result = leftInt + rightInt
	case token.TOKEN_MINUS:
		result = leftInt - rightInt
	case token.TOKEN_STAR:
		result = leftInt * rightInt
	case token.TOKEN_SLASH:
		if rightInt == 0 {
			return catalog.Value{}, fmt.Errorf("division by zero")
		}
		result = leftInt / rightInt
	default:
		return catalog.Value{}, fmt.Errorf("unknown arithmetic operator: %v", op)
	}

	return catalog.NewInt64(result), nil
}

func floatArithmetic(left, right float64, op token.TokenType) (catalog.Value, error) {
	switch op {
	case token.TOKEN_PLUS:
		return catalog.NewFloat64(left + right), nil
	case token.TOKEN_MINUS:
		return catalog.NewFloat64(left - right), nil
	case token.TOKEN_STAR:
		return catalog.NewFloat64(left * right), nil
	case token.TOKEN_SLASH:
		if right == 0 {
			return catalog.Value{}, fmt.Errorf("division by zero")
		}
		return catalog.NewFloat64(left / right), nil
	default:
		return catalog.Value{}, fmt.Errorf("unknown arithmetic operator: %v", op)
	}
}

// evalFloatFunction evaluates a math function when one of its arguments is a
// decimal. It returns false if there is none, or the function is not one of
// these.
func evalFloatFunction(name string, args []catalog.Value) (result catalog.Value, ok bool, err error) {
	name = strings.ToUpper(name)
	want := 1
	switch name {
	case "ABS", "SQRT", "FLOOR", "CEIL", "CEILING":
	case "POWER", "POW", "MOD":
		want = 2
	case "ROUND":
		want = len(args) // the caller checks
	default:
		return result, false, nil
	}
	nums, isFloat := make([]float64, len(args)), false
	for i, arg := range args {
		n, numeric := toNumeric(arg)
		if !numeric || arg.IsNull {
			return result, false, nil
		}
		nums[i] = n
		isFloat = isFloat || arg.Type == catalog.TypeFloat64
	}
	if len(args) != want || len(args) == 0 || len(args) > 2 || !isFloat && (name != "ROUND" || len(args) < 2) {
		return result, false, nil
	}

	x := nums[0]
	switch name {
	case "ABS":
		x = math.Abs(x)
	case "SQRT":
		if x < 0 {
			return result, true, fmt.Errorf("SQRT of negative number")
		}
		x = math.Sqrt(x)
	case "FLOOR":
		x = math.Floor(x)
	case "CEIL", "CEILING":
		x = math.Ceil(x)
	case "POWER", "POW":
		x = math.Pow(x, nums[1])
	case "MOD":
		if nums[1] == 0 {
			return result, true, fmt.Errorf("MOD division by zero")
		}
		x = math.Mod(x, nums[1])
	case "ROUND":
		digits := 0.0
		if len(nums) == 2 {
			digits = math.Trunc(nums[1])
		}
		if scale := math.Pow(10, digits); scale == 0 {
			x = 0
		} else if scaled := x * scale; !math.IsInf(scaled, 0) { // else x has no digits to drop
			x = math.Round(scaled) / scale
		}
	}
	if math.IsNaN(x) || math.IsInf(x, 0) {
		return result, true, fmt.Errorf("%s result is out of range", name)
	}
	if !isFloat {
		return catalog.NewInt64(int64(x)), true, nil // ROUND(1234, -2)
	}
	return catalog.NewFloat64(x), true, nil
}

// negate returns the condition that is true exactly when expr is false. That is
// not the same as "not true": a condition on NULL is neither, so NOT must not
// simply invert the result. It returns false for an expression it cannot negate.
func negate(expr ast.Expression) (ast.Expression, bool) {
	switch ex := expr.(type) {
	case *ast.BinaryExpr:
		opposite := map[token.TokenType]token.TokenType{
			token.TOKEN_EQ: token.TOKEN_NE, token.TOKEN_NE: token.TOKEN_EQ,
			token.TOKEN_LT: token.TOKEN_GE, token.TOKEN_GE: token.TOKEN_LT,
			token.TOKEN_GT: token.TOKEN_LE, token.TOKEN_LE: token.TOKEN_GT,
		}
		if op, ok := opposite[ex.Op]; ok {
			return &ast.BinaryExpr{Left: ex.Left, Op: op, Right: ex.Right}, true
		}
		if ex.Op != token.TOKEN_AND && ex.Op != token.TOKEN_OR {
			return nil, false
		}
		op := token.TOKEN_AND
		if ex.Op == token.TOKEN_AND {
			op = token.TOKEN_OR
		}
		return &ast.BinaryExpr{Left: not(ex.Left), Op: op, Right: not(ex.Right)}, true
	case *ast.UnaryExpr:
		return ex.Expr, ex.Op == token.TOKEN_NOT
	case *ast.InExpr:
		n := *ex
		n.Not = !ex.Not
		return &n, true
	case *ast.BetweenExpr:
		n := *ex
		n.Not = !ex.Not
		return &n, true
	case *ast.LikeExpr:
		n := *ex
		n.Not = !ex.Not
		return &n, true
	case *ast.IsNullExpr:
		n := *ex
		n.Not = !ex.Not
		return &n, true
	case *ast.ExistsExpr:
		n := *ex
		n.Not = !ex.Not
		return &n, true
	case *ast.ColumnRef, *ast.FunctionExpr, *ast.CaseExpr, *ast.CastExpr, *ast.SubqueryExpr:
		return &ast.BinaryExpr{Left: expr, Op: token.TOKEN_EQ, Right: &ast.LiteralExpr{Value: catalog.NewBool(false)}}, true
	}
	return nil, false
}

func not(expr ast.Expression) ast.Expression {
	return &ast.UnaryExpr{Op: token.TOKEN_NOT, Expr: expr}
}

// evalNot evaluates NOT expr with an evaluator of conditions.
func evalNot(expr ast.Expression, eval func(ast.Expression) (bool, error)) (bool, error) {
	if negated, ok := negate(expr); ok {
		return eval(negated)
	}
	result, err := eval(expr)
	return !result && err == nil, err
}
