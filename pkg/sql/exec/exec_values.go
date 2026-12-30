package exec

import (
	"fmt"
	"math"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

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

// matchLikePattern matches a string against a SQL LIKE pattern: % stands for any
// characters, _ for exactly one, and a backslash makes the next one plain. If
// caseInsensitive is true, the match is case-insensitive (ILIKE).
func matchLikePattern(s, pattern string, caseInsensitive bool) bool {
	if caseInsensitive {
		s = strings.ToLower(s)
		pattern = strings.ToLower(pattern)
	}
	text := []rune(s)
	const any, one = -1, -2
	var want []rune
	escaped := false
	for _, c := range pattern {
		switch {
		case escaped:
			escaped = false
		case c == '\\':
			escaped = true
			continue
		case c == '%':
			c = any
		case c == '_':
			c = one
		}
		want = append(want, c)
	}

	ti, wi := 0, 0
	star, from := -1, 0 // the last %, and where what follows it is tried next
	for ti < len(text) {
		switch {
		case wi < len(want) && want[wi] == any:
			star, from = wi, ti
			wi++
		case wi < len(want) && (want[wi] == one || want[wi] == text[ti]):
			ti++
			wi++
		case star >= 0:
			from++
			ti, wi = from, star+1
		default:
			return false
		}
	}
	for wi < len(want) && want[wi] == any {
		wi++
	}
	return wi == len(want)
}

// evalArithmetic evaluates an arithmetic operation on two numbers.
func evalArithmetic(left, right catalog.Value, op token.TokenType) (catalog.Value, error) {
	if left.IsNull || right.IsNull {
		if left.Type == catalog.TypeFloat64 || right.Type == catalog.TypeFloat64 {
			return catalog.Null(catalog.TypeFloat64), nil
		}
		if left.Type == catalog.TypeDecimal || right.Type == catalog.TypeDecimal {
			return catalog.Null(catalog.TypeDecimal), nil
		}
		return catalog.Null(catalog.TypeInt64), nil
	}
	x, xok := toNumeric(left)
	y, yok := toNumeric(right)
	if !xok || !yok {
		return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedFunction, "arithmetic not supported for types: %v and %v", left.Type, right.Type)
	}
	switch op {
	case token.TOKEN_BIT_AND, token.TOKEN_BIT_OR, token.TOKEN_SHIFT_LEFT, token.TOKEN_SHIFT_RIGHT:
		if !isInteger(left.Type) || !isInteger(right.Type) {
			return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedFunction, "bitwise operators need integers, not %v and %v", left.Type, right.Type)
		}
	}
	divides := op == token.TOKEN_SLASH || op == token.TOKEN_PERCENT
	if divides && (y == 0 && right.Type != catalog.TypeDecimal || right.Type == catalog.TypeDecimal && right.Decimal().Sign() == 0) {
		return catalog.Value{}, sqlstate.Errorf(sqlstate.DivisionByZero, "division by zero")
	}

	if left.Type == catalog.TypeFloat64 || right.Type == catalog.TypeFloat64 {
		var result float64
		switch op {
		case token.TOKEN_PLUS:
			result = x + y
		case token.TOKEN_MINUS:
			result = x - y
		case token.TOKEN_STAR:
			result = x * y
		case token.TOKEN_SLASH:
			result = x / y
		case token.TOKEN_PERCENT:
			result = math.Mod(x, y)
		default:
			return catalog.Value{}, fmt.Errorf("unknown arithmetic operator: %v", op)
		}
		if math.IsInf(result, 0) || math.IsNaN(result) {
			return catalog.Value{}, sqlstate.Errorf(sqlstate.NumericOutOfRange, "the result of a calculation is out of range")
		}
		return catalog.NewFloat64(result), nil
	}

	if left.Type == catalog.TypeDecimal || right.Type == catalog.TypeDecimal {
		a, b := left.Decimal(), right.Decimal()
		switch op {
		case token.TOKEN_PLUS:
			a = a.Add(b)
		case token.TOKEN_MINUS:
			a = a.Sub(b)
		case token.TOKEN_STAR:
			a = a.Mul(b)
		case token.TOKEN_SLASH:
			a = a.Quo(b)
		case token.TOKEN_PERCENT:
			a = a.Rem(b)
		default:
			return catalog.Value{}, fmt.Errorf("unknown arithmetic operator: %v", op)
		}
		if !a.Fits() {
			return catalog.Value{}, sqlstate.Errorf(sqlstate.NumericOutOfRange, "the result of a calculation has too many digits")
		}
		return catalog.NewDecimal(a), nil
	}

	a, _ := coerceValueMVCC(left, catalog.TypeInt64)
	b, _ := coerceValueMVCC(right, catalog.TypeInt64)
	m, n := a.Int64, b.Int64
	var result int64
	ok := true
	switch op {
	case token.TOKEN_BIT_AND:
		result = m & n
	case token.TOKEN_BIT_OR:
		result = m | n
	case token.TOKEN_SHIFT_LEFT:
		result = m << (uint64(n) % 64)
	case token.TOKEN_SHIFT_RIGHT:
		result = m >> (uint64(n) % 64)
	case token.TOKEN_PLUS:
		result = m + n
		ok = (result > m) == (n > 0)
	case token.TOKEN_MINUS:
		result = m - n
		ok = (result < m) == (n > 0)
	case token.TOKEN_STAR:
		result = m * n
		ok = m == 0 || result/m == n && !(m == -1 && n == math.MinInt64)
	case token.TOKEN_SLASH:
		ok = m != math.MinInt64 || n != -1
		if ok {
			result = m / n
		}
	case token.TOKEN_PERCENT:
		if n != -1 {
			result = m % n
		}
	default:
		return catalog.Value{}, fmt.Errorf("unknown arithmetic operator: %v", op)
	}
	if !ok {
		return catalog.Value{}, sqlstate.Errorf(sqlstate.NumericOutOfRange, "the result of a calculation is out of range for BIGINT")
	}
	return catalog.NewInt64(result), nil
}
