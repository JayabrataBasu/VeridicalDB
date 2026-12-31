package exec

import (
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// Evaluation of expressions. A condition is an expression like any other, with
// three possible values: true, false and NULL.

func unknownColumn(name string) error {
	return sqlstate.Errorf(sqlstate.UndefinedColumn, "unknown column: %s", name)
}

// evalExpr evaluates an expression to a value.
// tx may be nil for contexts without an active transaction; subqueries require a non-nil tx.
func (e *MVCCExecutor) evalExpr(expr ast.Expression, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (catalog.Value, error) {
	eval := func(x ast.Expression) (catalog.Value, error) { return e.evalExpr(x, schema, row, tx) }

	switch ex := expr.(type) {
	case *ast.LiteralExpr:
		return ex.Value, nil

	case *ast.ColumnRef:
		if schema == nil {
			return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedColumn, "column %s cannot be used here", ex.Name)
		}
		_, idx := schema.ColumnByName(ex.Name)
		if idx < 0 {
			return catalog.Value{}, unknownColumn(ex.Name)
		}
		if row == nil {
			return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedColumn, "column %s cannot be used here", ex.Name)
		}
		return row[idx], nil

	case *ast.BinaryExpr:
		return evalBinary(ex, eval)

	case *ast.UnaryExpr:
		v, err := eval(ex.Expr)
		if err != nil {
			return v, err
		}
		if ex.Op == token.TOKEN_MINUS {
			return evalArithmetic(catalog.NewInt32(0), v, token.TOKEN_MINUS)
		}
		if ex.Op != token.TOKEN_NOT {
			return catalog.Value{}, sqlstate.Errorf(sqlstate.FeatureNotSupported, "unsupported unary operator: %v", ex.Op)
		}
		return negateIf(true)(asCondition(v))

	case *ast.InExpr:
		return negateIf(ex.Not)(e.evalIn(ex, schema, row, tx))

	case *ast.BetweenExpr:
		return negateIf(ex.Not)(evalBinary(&ast.BinaryExpr{
			Left:  &ast.BinaryExpr{Left: ex.Expr, Op: token.TOKEN_GE, Right: ex.Low},
			Op:    token.TOKEN_AND,
			Right: &ast.BinaryExpr{Left: ex.Expr, Op: token.TOKEN_LE, Right: ex.High},
		}, eval))

	case *ast.LikeExpr:
		val, err := eval(ex.Expr)
		if err != nil {
			return val, err
		}
		pattern, err := eval(ex.Pattern)
		if err != nil {
			return pattern, err
		}
		if val.IsNull || pattern.IsNull {
			return catalog.Null(catalog.TypeBool), nil
		}
		if val.Type != catalog.TypeText || pattern.Type != catalog.TypeText {
			return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedFunction, "LIKE requires text operands")
		}
		return catalog.NewBool(matchLikePattern(val.Text, pattern.Text, ex.CaseInsensitive) != ex.Not), nil

	case *ast.IsNullExpr:
		val, err := eval(ex.Expr)
		return catalog.NewBool(val.IsNull != ex.Not), err

	case *ast.ExistsExpr:
		answer, err := e.subquery(ex.Query, schema, row, tx)
		if err != nil {
			return catalog.Value{}, err
		}
		return catalog.NewBool((len(answer.Rows) > 0) != ex.Not), nil

	case *ast.SubqueryExpr:
		answer, err := e.subquery(ex.Query, schema, row, tx)
		switch {
		case err != nil:
			return catalog.Value{}, err
		case len(answer.Columns) != 1:
			return catalog.Value{}, sqlstate.Errorf(sqlstate.SyntaxError, "a subquery used as a value must return one column, not %d", len(answer.Columns))
		case ex.Array:
			items := make([]catalog.Value, len(answer.Rows))
			for i, row := range answer.Rows {
				items[i] = row[0]
			}
			return arrayOf(items), nil
		case len(answer.Rows) == 0:
			return catalog.Null(catalog.TypeUnknown), nil
		case len(answer.Rows) > 1:
			return catalog.Value{}, sqlstate.Errorf("21000", "subquery returned more than one row")
		}
		return answer.Rows[0][0], nil

	case *ast.FunctionExpr:
		if isAggregateName(ex.Name) {
			return catalog.Value{}, sqlstate.Errorf(sqlstate.GroupingError, "aggregate function %s cannot be used here", ex.Name)
		}
		from := ex.Args
		if isSequenceFunction(ex.Name) {
			from = withoutRegclass(from)
		}
		args := make([]catalog.Value, len(from))
		for i, arg := range from {
			val, err := eval(arg)
			if err != nil {
				return val, err
			}
			args[i] = val
		}
		if ex.Name == "ARRAY_ITEM" && len(args) == 2 && !args[0].IsNull && schema != nil {
			if ref, ok := from[0].(*ast.ColumnRef); ok {
				if col, _ := schema.ColumnByName(ref.Name); col != nil && col.SystemName {
					return nameCharacter(args[0].Text, args[1])
				}
			}
		}
		if val, ok, err := e.sessionFunction(ex.Name, args); ok {
			return val, err
		}
		if fn := e.userFunction(ex.Name); fn != nil {
			return e.callFunction(fn, args)
		}
		return evalFunction(ex.Name, args)

	case *ast.CaseExpr:
		return e.evalCaseExpr(ex, schema, row, tx)

	case *ast.CastExpr:
		val, err := eval(ex.Expr)
		if err != nil {
			return val, err
		}
		return castValue(val, ex.TargetType, ex.Length)

	case *ast.JSONAccessExpr:
		return e.evalJSONAccess(ex, schema, row, tx)
	case *ast.JSONPathExpr:
		return e.evalJSONPath(ex, schema, row, tx)
	case *ast.JSONContainsExpr:
		return e.evalJSONContains(ex, schema, row, tx)
	case *ast.JSONExistsExpr:
		return e.evalJSONExists(ex, schema, row, tx)

	// Full-Text Search expressions
	case *ast.TSVectorExpr:
		return e.evalTSVector(ex, schema, row, tx)
	case *ast.TSQueryExpr:
		return e.evalTSQuery(ex, schema, row, tx)
	case *ast.TSMatchExpr:
		return e.evalTSMatch(ex, schema, row, tx)
	case *ast.TSRankExpr:
		return e.evalTSRank(ex, schema, row, tx)
	case *ast.TSHeadlineExpr:
		return e.evalTSHeadline(ex, schema, row, tx)
	case *ast.MatchAgainstExpr:
		return e.evalMatchAgainst(ex, schema, row, tx)

	case *ast.PlaceholderExpr:
		return catalog.Value{}, sqlstate.Errorf(sqlstate.UndefinedParameter, "there is no parameter $%d", ex.Index)
	case *ast.DefaultExpr:
		return catalog.Value{}, sqlstate.Errorf(sqlstate.SyntaxError, "DEFAULT is not allowed here")
	case *ast.WindowFuncExpr:
		return catalog.Value{}, sqlstate.Errorf(sqlstate.FeatureNotSupported, "a window function can only be a whole item of a select list")
	default:
		return catalog.Value{}, sqlstate.Errorf(sqlstate.FeatureNotSupported, "unsupported expression type: %T", expr)
	}
}

// evalCondition reports whether a condition is true, rather than false or NULL.
func (e *MVCCExecutor) evalCondition(expr ast.Expression, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (bool, error) {
	if ex, ok := expr.(*ast.BinaryExpr); ok && (ex.Op == token.TOKEN_AND || ex.Op == token.TOKEN_OR) {
		left, err := e.evalCondition(ex.Left, schema, row, tx)
		if err != nil || left == (ex.Op == token.TOKEN_OR) {
			return left, err
		}
		return e.evalCondition(ex.Right, schema, row, tx)
	}
	v, err := e.evalExpr(expr, schema, row, tx)
	if err == nil {
		v, err = asCondition(v)
	}
	return !v.IsNull && v.Bool, err
}

func asCondition(v catalog.Value) (catalog.Value, error) {
	if v.IsNull {
		return catalog.Null(catalog.TypeBool), nil
	}
	if v.Type != catalog.TypeBool {
		return catalog.Value{}, sqlstate.Errorf(sqlstate.DatatypeMismatch, "expected a condition, got a value of type %s", v.Type)
	}
	return v, nil
}

// negateIf returns a function that negates a condition, or not.
func negateIf(not bool) func(catalog.Value, error) (catalog.Value, error) {
	return func(v catalog.Value, err error) (catalog.Value, error) {
		if err == nil && not && !v.IsNull {
			v.Bool = !v.Bool
		}
		return v, err
	}
}

func evalBinary(ex *ast.BinaryExpr, eval func(ast.Expression) (catalog.Value, error)) (catalog.Value, error) {
	left, err := eval(ex.Left)
	if err != nil {
		return left, err
	}
	if ex.Op == token.TOKEN_AND || ex.Op == token.TOKEN_OR {
		decides := ex.Op == token.TOKEN_OR // the value that makes the other side irrelevant
		if left, err = asCondition(left); err != nil || !left.IsNull && left.Bool == decides {
			return left, err
		}
		right, err := eval(ex.Right)
		if err == nil {
			right, err = asCondition(right)
		}
		if err != nil || !right.IsNull && right.Bool == decides || !left.IsNull {
			return right, err
		}
		return left, nil
	}
	right, err := eval(ex.Right)
	if err != nil {
		return right, err
	}
	switch ex.Op {
	case token.TOKEN_EQ, token.TOKEN_NE, token.TOKEN_LT, token.TOKEN_LE, token.TOKEN_GT, token.TOKEN_GE:
		return compareAs(left, right, ex.Op)
	case token.TOKEN_PLUS, token.TOKEN_MINUS, token.TOKEN_STAR, token.TOKEN_SLASH, token.TOKEN_PERCENT,
		token.TOKEN_BIT_AND, token.TOKEN_BIT_OR, token.TOKEN_SHIFT_LEFT, token.TOKEN_SHIFT_RIGHT:
		return evalArithmetic(left, right, ex.Op)
	case token.TOKEN_CONCAT:
		if left.IsNull || right.IsNull {
			return catalog.Null(catalog.TypeText), nil
		}
		if left.Type == catalog.TypeBytes && right.Type == catalog.TypeBytes {
			return catalog.NewBytes([]byte(left.Text + right.Text)), nil
		}
		return catalog.NewText(left.String() + right.String()), nil
	case token.TOKEN_REGEX, token.TOKEN_REGEX_CI, token.TOKEN_NOT_REGEX, token.TOKEN_NOT_REGEX_CI:
		if left.IsNull || right.IsNull {
			return catalog.Null(catalog.TypeBool), nil
		}
		pattern := right.String()
		if ex.Op == token.TOKEN_REGEX_CI || ex.Op == token.TOKEN_NOT_REGEX_CI {
			pattern = "(?i)" + pattern
		}
		re, err := compileRegex(pattern)
		if err != nil {
			return catalog.Value{}, sqlstate.Errorf("2201B", "invalid regular expression: %w", err)
		}
		not := ex.Op == token.TOKEN_NOT_REGEX || ex.Op == token.TOKEN_NOT_REGEX_CI
		return catalog.NewBool(re.MatchString(left.String()) != not), nil
	}
	return catalog.Value{}, sqlstate.Errorf(sqlstate.FeatureNotSupported, "unsupported binary operator in expression: %v", ex.Op)
}

var lastRegex struct {
	sync.Mutex
	*regexp.Regexp
}

// compileRegex remembers the last pattern, which is usually the same for every
// row of a query.
func compileRegex(pattern string) (*regexp.Regexp, error) {
	lastRegex.Lock()
	defer lastRegex.Unlock()
	if lastRegex.Regexp != nil && lastRegex.String() == pattern {
		return lastRegex.Regexp, nil
	}
	re, err := regexp.Compile(pattern)
	if err == nil {
		lastRegex.Regexp = re
	}
	return re, err
}

// compareAs compares two values with an operator. The result is NULL if one of
// them is, or if they have types that cannot be compared.
func compareAs(left, right catalog.Value, op token.TokenType) (catalog.Value, error) {
	null := catalog.Null(catalog.TypeBool)
	if left.IsNull || right.IsNull {
		return null, nil
	}
	_, leftIsNumber := toNumeric(left)
	_, rightIsNumber := toNumeric(right)
	if left.Type != right.Type && (!leftIsNumber || !rightIsNumber) {
		// Text is read as whatever it is compared with, and a date is the
		// start of a day.
		var err error
		if left.Type == catalog.TypeText || left.Type == catalog.TypeDate && right.Type.IsTimestamp() {
			left, err = coerceValueMVCC(left, right.Type)
		} else {
			right, err = coerceValueMVCC(right, left.Type)
		}
		if err != nil {
			return null, nil
		}
	}
	result, err := compareWith(left, right, op)
	return catalog.NewBool(result), err
}

// compareValues reports whether a comparison is true.
func compareValues(left, right catalog.Value, op token.TokenType) (bool, error) {
	v, err := compareAs(left, right, op)
	return !v.IsNull && v.Bool, err
}

func (e *MVCCExecutor) evalIn(ex *ast.InExpr, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (catalog.Value, error) {
	left, err := e.evalExpr(ex.Left, schema, row, tx)
	if err != nil {
		return left, err
	}
	var values []catalog.Value
	switch {
	case ex.Subquery != nil:
		answer, err := e.subquery(ex.Subquery, schema, row, tx)
		if err != nil {
			return catalog.Value{}, err
		}
		if len(answer.Columns) != 1 {
			return catalog.Value{}, sqlstate.Errorf(sqlstate.SyntaxError, "a subquery after IN must return one column, not %d", len(answer.Columns))
		}
		if len(answer.Rows) == 0 {
			return catalog.NewBool(false), nil
		}
		if left.IsNull {
			return catalog.Null(catalog.TypeBool), nil
		}
		return answer.contains(left)
	case ex.Array != nil:
		array, err := e.evalExpr(ex.Array, schema, row, tx)
		if err != nil {
			return array, err
		}
		if array.IsNull {
			return catalog.Null(catalog.TypeBool), nil
		}
		if values, err = parseArray(array.String()); err != nil {
			return catalog.Value{}, err
		}
	}
	for _, x := range ex.Values {
		v, err := e.evalExpr(x, schema, row, tx)
		if err != nil {
			return v, err
		}
		if v.IsNull {
			values = append(values, v)
			continue
		}
		if equal, err := compareValues(left, v, token.TOKEN_EQ); equal || err != nil {
			return catalog.NewBool(equal), err
		}
	}
	null := left.IsNull && len(ex.Values)+len(values) > 0
	for _, v := range values {
		if equal, err := compareValues(left, v, token.TOKEN_EQ); equal || err != nil {
			return catalog.NewBool(equal), err
		}
		null = null || v.IsNull
	}
	if null { // it might be equal
		return catalog.Null(catalog.TypeBool), nil
	}
	return catalog.NewBool(false), nil
}

// arrayOf returns the text form of an array.
func arrayOf(items []catalog.Value) catalog.Value {
	quote := strings.NewReplacer(`\`, `\\`, `"`, `\"`)
	texts := make([]string, len(items))
	for i, v := range items {
		texts[i] = v.String()
		if !v.IsNull && (texts[i] == "" || strings.EqualFold(texts[i], "NULL") || strings.ContainsAny(texts[i], "{}\",\\ \t\n\r")) {
			texts[i] = `"` + quote.Replace(texts[i]) + `"`
		}
	}
	return catalog.NewText("{" + strings.Join(texts, ",") + "}")
}

// FormatArray returns the text form of an array as clients expect it.
func FormatArray(items []catalog.Value) string {
	items = slices.Clone(items)
	for i, v := range items {
		if v.Type == catalog.TypeBool && !v.IsNull {
			items[i] = catalog.NewText(v.String()[:1])
		}
	}
	return arrayOf(items).Text
}

// ParseArray reads the text form of an array whose elements have some type.
func ParseArray(text string, elem catalog.DataType) ([]catalog.Value, error) {
	items, err := parseArray(text)
	for i := range items {
		if err != nil {
			break
		}
		items[i], err = coerceValueMVCC(items[i], elem)
	}
	return items, err
}

// parseArray reads the text form of an array: {1,2,NULL,"a, b"}.
func parseArray(text string) ([]catalog.Value, error) {
	malformed := sqlstate.Errorf(sqlstate.InvalidTextRepresentation, "malformed array: %q", text)
	s := strings.TrimSpace(text)
	if s != "" && strings.Trim(s, "0123456789 ") == "" { // a vector: 1 2 3
		var values []catalog.Value
		for _, item := range strings.Fields(s) {
			values = append(values, catalog.NewText(item))
		}
		return values, nil
	}
	if len(s) < 2 || s[0] != '{' || s[len(s)-1] != '}' {
		return nil, malformed
	}
	s = s[1 : len(s)-1]
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	var values []catalog.Value
	var item strings.Builder
	quoted, inQuotes := false, false
	end := func() {
		word := item.String()
		if !quoted {
			word = strings.TrimSpace(word)
		}
		if !quoted && strings.EqualFold(word, "NULL") {
			values = append(values, catalog.Null(catalog.TypeText))
		} else {
			values = append(values, catalog.NewText(word))
		}
		item.Reset()
		quoted = false
	}
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '\\' && i+1 < len(s):
			i++
			item.WriteByte(s[i])
		case c == '"':
			inQuotes = !inQuotes
			quoted = true
		case c == ',' && !inQuotes:
			end()
		case (c == '{' || c == '}') && !inQuotes:
			return nil, malformed // more dimensions
		default:
			item.WriteByte(c)
		}
	}
	if inQuotes {
		return nil, malformed
	}
	end()
	return values, nil
}

// statementCache holds what is computed once for a statement, not for each row.
type statementCache struct {
	answers map[*ast.SelectStmt]*subqueryAnswer // of subqueries that do not depend on the row
	names   map[*ast.SelectStmt]*catalog.Schema // the columns in scope in a subquery
	exprs   map[string]ast.Expression           // parsed from the catalog
	now     time.Time
}

func newStatementCache() *statementCache {
	return &statementCache{
		answers: make(map[*ast.SelectStmt]*subqueryAnswer),
		names:   make(map[*ast.SelectStmt]*catalog.Schema),
		exprs:   make(map[string]ast.Expression),
		now:     time.Now().UTC(),
	}
}

type subqueryAnswer struct {
	*Result
	values map[string]bool  // the first column as a set, if all have one type
	of     catalog.DataType // that type
	null   bool
}

// contains reports whether the first column has a value; NULL if it might.
func (a *subqueryAnswer) contains(v catalog.Value) (catalog.Value, error) {
	if a.values == nil {
		a.values = make(map[string]bool, len(a.Rows))
		mixed := false
		for _, row := range a.Rows {
			if row[0].IsNull {
				a.null = true
				continue
			}
			mixed = mixed || len(a.values) > 0 && row[0].Type != a.of
			a.of = row[0].Type
			a.values[rowKey(row[:1])] = true
		}
		if mixed {
			a.of = catalog.TypeTrigger // which no value has
		}
	}
	found := false
	if v.Type == a.of {
		found = a.values[rowKey([]catalog.Value{v})]
	} else {
		for _, row := range a.Rows {
			equal, err := compareValues(v, row[0], token.TOKEN_EQ)
			if err != nil {
				return catalog.Value{}, err
			}
			if equal {
				found = true
				break
			}
		}
	}
	if !found && a.null {
		return catalog.Null(catalog.TypeBool), nil
	}
	return catalog.NewBool(found), nil
}

// subquery runs a query inside an expression, for one row of the outer query.
func (e *MVCCExecutor) subquery(query *ast.SelectStmt, schema *catalog.Schema, row []catalog.Value, tx *txn.Transaction) (*subqueryAnswer, error) {
	if tx == nil {
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "a subquery cannot be used here")
	}
	if answer, ok := e.cache.answers[query]; ok {
		return answer, nil
	}
	forRow := query
	if schema != nil && row != nil {
		var err error
		if forRow, err = e.correlate(query, schema, row); err != nil {
			return nil, err
		}
	}
	result, err := e.executeSelect(forRow, tx)
	if err != nil {
		return nil, err
	}
	answer := &subqueryAnswer{Result: result}
	if forRow == query {
		e.cache.answers[query] = answer
	}
	return answer, nil
}

// correlate returns a query inside another one with the columns of the outer
// query replaced by their values. It returns the query itself if it uses none.
func (e *MVCCExecutor) correlate(query *ast.SelectStmt, outer *catalog.Schema, row []catalog.Value) (*ast.SelectStmt, error) {
	return e.correlateIn(query, outer, row, nil)
}

func (e *MVCCExecutor) correlateIn(query *ast.SelectStmt, outer *catalog.Schema, row []catalog.Value, scopes []*catalog.Schema) (*ast.SelectStmt, error) {
	names, ok := e.cache.names[query]
	if !ok {
		var err error
		t := e.newTyper(nil)
		t.outer = append([]*catalog.Schema{outer}, scopes...)
		if names, err = t.fromSchema(query); err != nil {
			return query, nil // running it reports the error
		}
		e.cache.names[query] = names
	}
	inner := append(scopes[:len(scopes):len(scopes)], names)
	value := func(name string) *ast.LiteralExpr {
		for _, scope := range inner {
			if _, i := scope.ColumnByName(name); i >= 0 {
				return nil
			}
		}
		if _, i := outer.ColumnByName(name); i >= 0 {
			return &ast.LiteralExpr{Value: row[i], Elem: elemOf(&outer.Columns[i])}
		}
		return nil
	}
	r := &rewriter{
		expr: func(x ast.Expression) (ast.Expression, error) {
			if ref, ok := x.(*ast.ColumnRef); ok {
				if v := value(ref.Name); v != nil {
					return v, nil
				}
			}
			return nil, nil
		},
		query: func(q *ast.SelectStmt) (*ast.SelectStmt, error) { return e.correlateIn(q, outer, row, inner) },
	}
	result, err := r.selectStmt(query)
	if err != nil {
		return nil, err
	}
	for i, item := range result.Columns {
		if item.Star || item.Expression != nil || item.Aggregate != nil {
			continue
		}
		if v := value(item.Name); v != nil {
			if result == query || &result.Columns[0] == &query.Columns[0] {
				changed := *result
				changed.Columns = append([]ast.SelectColumn(nil), result.Columns...)
				result = &changed
			}
			result.Columns[i] = ast.SelectColumn{Expression: v, Alias: outputName(item)}
		}
	}
	return result, nil
}

// nameCharacter returns one character of a name in a system table: they are
// arrays that count from 0.
func nameCharacter(name string, index catalog.Value) (catalog.Value, error) {
	n, err := intArgument(index)
	if err != nil || n < 0 || n >= int64(len(name)) {
		return catalog.Null(catalog.TypeText), err
	}
	return catalog.NewText(name[n : n+1]), nil
}
