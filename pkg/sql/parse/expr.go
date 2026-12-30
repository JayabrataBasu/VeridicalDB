package parse

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/decimal"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Expressions, from the operators that bind least to those that bind most:
// OR, AND, NOT, comparisons, ||, + and -, * and / and %, JSON operators, ::.

// binary parses operands joined by any of ops, from left to right.
func (p *Parser) binary(operand func() (ast.Expression, error), ops ...token.TokenType) (ast.Expression, error) {
	left, err := operand()
	for n := 0; err == nil; n++ {
		if err := p.chain(n, 1); err != nil {
			return nil, err
		}
		op := p.cur.Type
		found := false
		for _, t := range ops {
			found = found || t == op && p.cur.Literal != "CONCAT"
		}
		if !found {
			return left, nil
		}
		p.nextToken()
		if p.curTokenIs(token.TOKEN_INTERVAL) && (op == token.TOKEN_PLUS || op == token.TOKEN_MINUS) {
			if left, err = p.parseIntervalFrom(left, op == token.TOKEN_MINUS); err != nil {
				return nil, err
			}
			continue
		}
		right, err := operand()
		if err != nil {
			return nil, err
		}
		left = &ast.BinaryExpr{Left: left, Op: op, Right: right}
	}
	return nil, err
}

// Limits on how deep an expression may be, so that working on it cannot take all
// of the stack: on nesting, and on operators in a row.
const (
	maxNesting = 1000
	maxChained = 100_000
)

var errTooComplex = sqlstate.Errorf(sqlstate.StatementTooComplex, "the statement is nested too deeply")

// enter is called for something that can be nested; leave when it ends.
func (p *Parser) enter() error {
	if p.depth++; p.depth > maxNesting {
		return errTooComplex
	}
	return nil
}

func (p *Parser) leave() { p.depth-- }

// chain is called for the nth operator in a row. The first ones are free, as
// nesting limits how many of those there can be inside each other.
func (p *Parser) chain(n, weight int) error {
	if n > 100 {
		p.chained += weight
	}
	if p.chained > maxChained {
		return errTooComplex
	}
	return nil
}

func (p *Parser) parseNotExpr() (ast.Expression, error) {
	defer p.leave()
	if err := p.enter(); err != nil {
		return nil, err
	}
	if p.curTokenIs(token.TOKEN_NOT) {
		p.nextToken()
		expr, err := p.parseNotExpr()
		if err != nil {
			return nil, err
		}
		return &ast.UnaryExpr{Op: token.TOKEN_NOT, Expr: expr}, nil
	}
	return p.parseComparisonExpr()
}

func (p *Parser) parseConcatExpr() (ast.Expression, error) {
	return p.binary(p.parseAddExpr, token.TOKEN_CONCAT, token.TOKEN_BIT_AND, token.TOKEN_BIT_OR, token.TOKEN_SHIFT_LEFT, token.TOKEN_SHIFT_RIGHT)
}

func (p *Parser) parseAddExpr() (ast.Expression, error) {
	return p.binary(p.parseMulExpr, token.TOKEN_PLUS, token.TOKEN_MINUS)
}

func (p *Parser) parseMulExpr() (ast.Expression, error) {
	return p.binary(p.parseJSONExpr, token.TOKEN_STAR, token.TOKEN_SLASH, token.TOKEN_PERCENT)
}

func (p *Parser) parseComparisonExpr() (ast.Expression, error) {
	left, err := p.parseConcatExpr()
	for n := 0; err == nil; n++ {
		if err := p.chain(n, 1); err != nil {
			return nil, err
		}
		var next ast.Expression
		if next, err = p.parseComparison(left); next == nil {
			break
		}
		left = next
	}
	if err != nil {
		return nil, err
	}
	return left, nil
}

// parseComparison parses what follows the left side of a comparison. It returns
// nil if that is not a comparison.
func (p *Parser) parseComparison(left ast.Expression) (ast.Expression, error) {
	not := p.curTokenIs(token.TOKEN_NOT)
	if not {
		switch p.peek.Type {
		case token.TOKEN_IN, token.TOKEN_BETWEEN, token.TOKEN_LIKE, token.TOKEN_ILIKE:
			p.nextToken()
		default:
			return nil, nil // of a column definition: DEFAULT 1 NOT NULL
		}
	}
	if p.curTokenIs(token.TOKEN_IDENT) && !p.cur.Quoted && strings.EqualFold(p.cur.Literal, "OPERATOR") && p.peek.Type == token.TOKEN_LPAREN {
		p.nextToken() // OPERATOR(pg_catalog.=), as psql writes it
		p.nextToken()
		if p.peek.Literal == "." {
			p.nextToken()
			p.nextToken()
		}
		op := p.cur
		p.nextToken()
		if !p.curTokenIs(token.TOKEN_RPAREN) {
			return nil, fmt.Errorf("expected ')' after OPERATOR(%s", op.Literal)
		}
		p.cur = op
	}
	op := p.cur.Type
	switch op {
	case token.TOKEN_IN:
		p.nextToken()
		if err := p.expect(token.TOKEN_LPAREN); err != nil {
			return nil, err
		}
		in := &ast.InExpr{Left: left, Not: not}
		var err error
		if p.atQuery() {
			in.Subquery, err = p.parseQuery()
		} else {
			in.Values, err = p.parseExpressionList()
		}
		if err != nil {
			return nil, err
		}
		return in, p.expect(token.TOKEN_RPAREN)

	case token.TOKEN_BETWEEN:
		p.nextToken()
		low, err := p.parseConcatExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expect(token.TOKEN_AND); err != nil {
			return nil, err
		}
		high, err := p.parseConcatExpr()
		if err != nil {
			return nil, err
		}
		return &ast.BetweenExpr{Expr: left, Low: low, High: high, Not: not}, nil

	case token.TOKEN_LIKE, token.TOKEN_ILIKE:
		p.nextToken()
		pattern, err := p.parseConcatExpr()
		if err != nil {
			return nil, err
		}
		return &ast.LikeExpr{Expr: left, Pattern: pattern, CaseInsensitive: op == token.TOKEN_ILIKE, Not: not}, nil

	case token.TOKEN_IS:
		return p.parseIs(left)

	case token.TOKEN_MATCH:
		if p.cur.Literal != "@@" {
			return nil, nil
		}
		p.nextToken()
		right, err := p.parseConcatExpr()
		if err != nil {
			return nil, err
		}
		return &ast.TSMatchExpr{Left: left, Right: right}, nil

	case token.TOKEN_EQ, token.TOKEN_NE, token.TOKEN_LT, token.TOKEN_LE, token.TOKEN_GT, token.TOKEN_GE,
		token.TOKEN_REGEX, token.TOKEN_REGEX_CI, token.TOKEN_NOT_REGEX, token.TOKEN_NOT_REGEX_CI:
		p.nextToken()
		any := p.curTokenIs(token.TOKEN_IDENT) && !p.cur.Quoted && (strings.EqualFold(p.cur.Literal, "ANY") || strings.EqualFold(p.cur.Literal, "SOME"))
		if (any || p.curTokenIs(token.TOKEN_ALL)) && p.peek.Type == token.TOKEN_LPAREN {
			return p.parseQuantified(left, op, any)
		}
		right, err := p.parseConcatExpr()
		if err != nil {
			return nil, err
		}
		return &ast.BinaryExpr{Left: left, Op: op, Right: right}, nil
	}
	return nil, nil
}

// parseQuantified parses the ANY (...) of "= ANY", which is IN, or the ALL (...)
// of "<> ALL", which is NOT IN.
func (p *Parser) parseQuantified(left ast.Expression, op token.TokenType, any bool) (ast.Expression, error) {
	if any && op != token.TOKEN_EQ || !any && op != token.TOKEN_NE {
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "only = ANY and <> ALL are supported, not %s with %s", op, strings.ToUpper(p.cur.Literal))
	}
	p.nextToken()
	p.nextToken() // (
	in := &ast.InExpr{Left: left, Not: !any}
	var err error
	switch {
	case p.atQuery():
		in.Subquery, err = p.parseQuery()
	case p.curTokenIs(token.TOKEN_IDENT) && strings.EqualFold(p.cur.Literal, "ARRAY") && p.peek.Type == token.TOKEN_LBRACKET:
		if in.Values, err = p.parseArray(); err == nil && p.curTokenIs(token.TOKEN_TYPECAST) {
			p.nextToken()
			var t typeName
			if t, err = p.parseType(); err == nil {
				for i, v := range in.Values {
					in.Values[i] = &ast.CastExpr{Expr: v, TargetType: t.elem}
				}
			}
		}
	default:
		in.Array, err = p.ParseExpression()
	}
	if err != nil {
		return nil, err
	}
	return in, p.expect(token.TOKEN_RPAREN)
}

// parseIs parses IS [NOT] NULL, TRUE, FALSE, UNKNOWN or DISTINCT FROM. All but
// the first are expressed as a CASE.
func (p *Parser) parseIs(left ast.Expression) (ast.Expression, error) {
	p.nextToken() // consume IS
	not := p.curTokenIs(token.TOKEN_NOT)
	if not {
		p.nextToken()
	}
	boolean := func(b bool) ast.Expression { return &ast.LiteralExpr{Value: catalog.NewBool(b)} }
	switch {
	case p.curTokenIs(token.TOKEN_NULL), p.curTokenIs(token.TOKEN_IDENT) && strings.EqualFold(p.cur.Literal, "UNKNOWN"):
		p.nextToken()
		return &ast.IsNullExpr{Expr: left, Not: not}, nil
	case p.curTokenIs(token.TOKEN_TRUE), p.curTokenIs(token.TOKEN_FALSE):
		if p.curTokenIs(token.TOKEN_FALSE) {
			left = &ast.UnaryExpr{Op: token.TOKEN_NOT, Expr: left}
		}
		p.nextToken()
		return &ast.CaseExpr{Whens: []ast.WhenClause{{Condition: left, Result: boolean(!not)}}, Else: boolean(not)}, nil
	case p.curTokenIs(token.TOKEN_DISTINCT):
		p.nextToken()
		if err := p.expect(token.TOKEN_FROM); err != nil {
			return nil, err
		}
		right, err := p.parseConcatExpr()
		if err != nil {
			return nil, err
		}
		op := token.TOKEN_NE
		if not {
			op = token.TOKEN_EQ
		}
		return &ast.CaseExpr{Whens: []ast.WhenClause{
			{Condition: &ast.IsNullExpr{Expr: left}, Result: &ast.IsNullExpr{Expr: right, Not: !not}},
			{Condition: &ast.IsNullExpr{Expr: right}, Result: boolean(!not)},
		}, Else: &ast.BinaryExpr{Left: left, Op: op, Right: right}}, nil
	}
	return nil, fmt.Errorf("expected NULL, TRUE, FALSE or DISTINCT FROM after IS, got %q", p.cur.Literal)
}

func (p *Parser) parseExpressionList() ([]ast.Expression, error) {
	var list []ast.Expression
	for {
		expr, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		list = append(list, expr)
		if !p.curTokenIs(token.TOKEN_COMMA) {
			return list, nil
		}
		p.nextToken()
	}
}

// parseArray parses ARRAY[a, b].
func (p *Parser) parseArray() ([]ast.Expression, error) {
	p.nextToken() // consume ARRAY
	if err := p.expect(token.TOKEN_LBRACKET); err != nil {
		return nil, err
	}
	if p.curTokenIs(token.TOKEN_RBRACKET) {
		p.nextToken()
		return nil, nil
	}
	list, err := p.parseExpressionList()
	if err != nil {
		return nil, err
	}
	return list, p.expect(token.TOKEN_RBRACKET)
}

// parseJSONKeyArray parses the keys after ?| and ?&.
func (p *Parser) parseJSONKeyArray() ([]ast.Expression, error) {
	if p.curTokenIs(token.TOKEN_STRING) {
		key := &ast.LiteralExpr{Value: catalog.NewText(p.cur.Literal)}
		p.nextToken()
		return []ast.Expression{key}, nil
	}
	if p.curTokenIs(token.TOKEN_IDENT) && strings.EqualFold(p.cur.Literal, "ARRAY") {
		return p.parseArray()
	}
	return nil, fmt.Errorf("expected ARRAY[...], got %q", p.cur.Literal)
}

// parseCastExpr parses a primary expression followed by any number of ::type.
func (p *Parser) parseCastExpr() (ast.Expression, error) {
	expr, err := p.parsePrimaryExpression()
	for n := 0; err == nil; n++ {
		if err := p.chain(n, 1); err != nil {
			return nil, err
		}
		switch {
		case p.curTokenIs(token.TOKEN_TYPECAST):
			p.nextToken()
			expr, err = p.parseCastTo(expr)
		case p.curTokenIs(token.TOKEN_LBRACKET): // an item of an array
			p.nextToken()
			index, err := p.ParseExpression()
			if err != nil {
				return nil, err
			}
			if err := p.expect(token.TOKEN_RBRACKET); err != nil {
				return nil, err
			}
			expr = &ast.FunctionExpr{Name: "ARRAY_ITEM", Args: []ast.Expression{expr, index}}
		case !p.cur.Quoted && strings.EqualFold(p.cur.Literal, "AT") && strings.EqualFold(p.peek.Literal, "TIME"):
			p.nextToken()
			p.nextToken()
			if !p.word("ZONE") {
				return nil, fmt.Errorf("expected ZONE, got %q", p.cur.Literal)
			}
			zone, err := p.parsePrimaryExpression()
			if err != nil {
				return nil, err
			}
			expr = &ast.FunctionExpr{Name: "TIMEZONE", Args: []ast.Expression{zone, expr}}
		case p.word("COLLATE"):
			err = p.parseCollation()
		default:
			return expr, nil
		}
	}
	return nil, err
}

// parseCollation parses the name of a collation. Texts are compared byte by
// byte, so only those that do so are accepted.
func (p *Parser) parseCollation() error {
	if strings.EqualFold(p.cur.Literal, "pg_catalog") && p.peek.Literal == "." {
		p.nextToken()
		p.nextToken()
	}
	name := p.cur.Literal
	p.nextToken()
	switch strings.ToLower(name) {
	case "default", "c", "posix", "ucs_basic":
		return nil
	}
	return sqlstate.Errorf(sqlstate.FeatureNotSupported, "collation %q is not supported: only \"C\" is", name)
}

// isObjectName reports whether a function stands for a cast to the type of that
// name, whose values are OIDs that are shown as names.
func isObjectName(function string) bool {
	switch function {
	case "REGCLASS", "REGTYPE", "REGNAMESPACE", "REGPROC", "TO_REGCLASS", "TO_REGTYPE", "TO_REGNAMESPACE":
		return true
	}
	return false
}

func (p *Parser) parseCastTo(expr ast.Expression) (ast.Expression, error) {
	if strings.EqualFold(p.cur.Literal, "pg_catalog") && p.peek.Literal == "." {
		p.nextToken()
		p.nextToken()
	}
	if name := strings.ToUpper(p.cur.Literal); isObjectName(name) {
		p.nextToken()
		return &ast.FunctionExpr{Name: name, Args: []ast.Expression{expr}}, nil
	}
	t, err := p.parseType()
	if err != nil {
		return nil, err
	}
	if fn, ok := expr.(*ast.FunctionExpr); ok && isObjectName(fn.Name) && t.dataType == catalog.TypeText {
		return &ast.FunctionExpr{Name: fn.Name + "_NAME", Args: fn.Args}, nil
	}
	return &ast.CastExpr{Expr: expr, TargetType: t.dataType, Length: t.length, Elem: t.elem}, nil
}

func (p *Parser) parseJSONExpr() (ast.Expression, error) {
	left, err := p.parseCastExpr()
	if err != nil {
		return nil, err
	}
	for n := 0; ; n++ {
		if err := p.chain(n, 1); err != nil {
			return nil, err
		}
		op := p.cur.Type
		switch op {
		case token.TOKEN_ARROW, token.TOKEN_ARROW_TEXT, token.TOKEN_AT_GT, token.TOKEN_LT_AT, token.TOKEN_QUESTION:
			p.nextToken()
			right, err := p.parseCastExpr()
			if err != nil {
				return nil, err
			}
			switch op {
			case token.TOKEN_QUESTION:
				left = &ast.JSONExistsExpr{Object: left, Keys: []ast.Expression{right}, Mode: "any"}
			case token.TOKEN_AT_GT, token.TOKEN_LT_AT:
				left = &ast.JSONContainsExpr{Left: left, Right: right, Contains: op == token.TOKEN_AT_GT}
			default:
				left = &ast.JSONAccessExpr{Object: left, Key: right, AsText: op == token.TOKEN_ARROW_TEXT}
			}
		case token.TOKEN_HASH_ARROW, token.TOKEN_HASH_ARROW_T:
			p.nextToken()
			path, err := p.parseJSONPath()
			if err != nil {
				return nil, err
			}
			left = &ast.JSONPathExpr{Object: left, Path: path, AsText: op == token.TOKEN_HASH_ARROW_T}
		case token.TOKEN_QUESTION_OR, token.TOKEN_QUESTION_AND:
			p.nextToken()
			keys, err := p.parseJSONKeyArray()
			if err != nil {
				return nil, err
			}
			mode := "or"
			if op == token.TOKEN_QUESTION_AND {
				mode = "and"
			}
			left = &ast.JSONExistsExpr{Object: left, Keys: keys, Mode: mode}
		default:
			return left, nil
		}
	}
}

func integerLiteral(text string) (ast.Expression, error) {
	val, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		d, ok := decimal.Parse(text)
		if !ok {
			return nil, sqlstate.Errorf(sqlstate.NumericOutOfRange, "integer %.40s... is out of range", text)
		}
		return &ast.LiteralExpr{Value: catalog.NewDecimal(d)}, nil
	}
	if val == int64(int32(val)) {
		return &ast.LiteralExpr{Value: catalog.NewInt32(int32(val))}, nil
	}
	return &ast.LiteralExpr{Value: catalog.NewInt64(val)}, nil
}

func (p *Parser) parsePrimaryExpression() (ast.Expression, error) {
	defer p.leave()
	if err := p.enter(); err != nil {
		return nil, err
	}
	literal := func(v catalog.Value) (ast.Expression, error) {
		p.nextToken()
		return &ast.LiteralExpr{Value: v}, nil
	}
	switch p.cur.Type {
	case token.TOKEN_PLUS:
		p.nextToken()
		return p.parseCastExpr()

	case token.TOKEN_MINUS:
		p.nextToken()
		if p.curTokenIs(token.TOKEN_INT) {
			expr, err := integerLiteral("-" + p.cur.Literal)
			p.nextToken()
			return expr, err
		}
		expr, err := p.parseCastExpr()
		if err != nil {
			return nil, err
		}
		if lit, ok := expr.(*ast.LiteralExpr); ok && lit.Value.Type == catalog.TypeDecimal {
			return &ast.LiteralExpr{Value: catalog.NewDecimal(lit.Value.Decimal().Neg())}, nil
		}
		return &ast.BinaryExpr{Left: &ast.LiteralExpr{Value: catalog.NewInt32(0)}, Op: token.TOKEN_MINUS, Right: expr}, nil

	case token.TOKEN_INT:
		expr, err := integerLiteral(p.cur.Literal)
		p.nextToken()
		return expr, err

	case token.TOKEN_FLOAT:
		d, ok := decimal.Parse(p.cur.Literal)
		if !ok {
			return nil, sqlstate.Errorf(sqlstate.NumericOutOfRange, "invalid number %.40q", p.cur.Literal)
		}
		return literal(catalog.NewDecimal(d))

	case token.TOKEN_STRING:
		return literal(catalog.NewText(p.cur.Literal))
	case token.TOKEN_TRUE:
		return literal(catalog.NewBool(true))
	case token.TOKEN_FALSE:
		return literal(catalog.NewBool(false))
	case token.TOKEN_NULL:
		return literal(catalog.Null(catalog.TypeUnknown))

	case token.TOKEN_MAXVALUE:
		// Recognized by this name where partition bounds are evaluated.
		p.nextToken()
		return &ast.ColumnRef{Name: "MAXVALUE"}, nil

	case token.TOKEN_PLACEHOLDER:
		return p.parsePlaceholder()
	case token.TOKEN_CASE:
		return p.parseCaseExpression()

	case token.TOKEN_CAST:
		p.nextToken()
		if err := p.expect(token.TOKEN_LPAREN); err != nil {
			return nil, err
		}
		expr, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		if err := p.expect(token.TOKEN_AS); err != nil {
			return nil, err
		}
		if expr, err = p.parseCastTo(expr); err != nil {
			return nil, err
		}
		return expr, p.expect(token.TOKEN_RPAREN)

	case token.TOKEN_LPAREN:
		p.nextToken()
		var expr ast.Expression
		var err error
		if p.atQuery() {
			var query *ast.SelectStmt
			query, err = p.parseQuery()
			expr = &ast.SubqueryExpr{Query: query}
		} else {
			expr, err = p.ParseExpression()
		}
		if err != nil {
			return nil, err
		}
		return expr, p.expect(token.TOKEN_RPAREN)

	case token.TOKEN_EXISTS:
		p.nextToken()
		if err := p.expect(token.TOKEN_LPAREN); err != nil {
			return nil, err
		}
		if !p.atQuery() {
			return nil, fmt.Errorf("expected SELECT after EXISTS (, got %q", p.cur.Literal)
		}
		query, err := p.parseQuery()
		if err != nil {
			return nil, err
		}
		return &ast.ExistsExpr{Query: query}, p.expect(token.TOKEN_RPAREN)

	case token.TOKEN_NOT:
		p.nextToken()
		expr, err := p.parsePrimaryExpression()
		if err != nil {
			return nil, err
		}
		if exists, ok := expr.(*ast.ExistsExpr); ok {
			exists.Not = !exists.Not
			return exists, nil
		}
		return &ast.UnaryExpr{Op: token.TOKEN_NOT, Expr: expr}, nil

	case token.TOKEN_CURRENT_TIMESTAMP, token.TOKEN_CURRENT_DATE:
		name := p.cur.Literal
		p.nextToken()
		if p.curTokenIs(token.TOKEN_LPAREN) {
			p.nextToken()
			if p.curTokenIs(token.TOKEN_INT) { // the precision
				p.nextToken()
			}
			if err := p.expect(token.TOKEN_RPAREN); err != nil {
				return nil, err
			}
		}
		return &ast.FunctionExpr{Name: strings.ToUpper(name)}, nil

	case token.TOKEN_DATE, token.TOKEN_TIMESTAMP:
		if p.peek.Type == token.TOKEN_STRING { // DATE '2026-01-02'
			t, err := p.parseType()
			if err != nil {
				return nil, err
			}
			value := p.cur.Literal
			p.nextToken()
			return &ast.CastExpr{Expr: &ast.LiteralExpr{Value: catalog.NewText(value)}, TargetType: t.dataType}, nil
		}
	}

	if p.curTokenIs(token.TOKEN_IDENT) && !p.cur.Quoted && strings.EqualFold(p.cur.Literal, "ARRAY") {
		switch p.peek.Type {
		case token.TOKEN_LBRACKET:
			items, err := p.parseArray()
			return &ast.FunctionExpr{Name: "ARRAY", Args: items}, err
		case token.TOKEN_LPAREN:
			p.nextToken()
			p.nextToken()
			if !p.atQuery() {
				return nil, fmt.Errorf("expected a query after ARRAY(, got %q", p.cur.Literal)
			}
			query, err := p.parseQuery()
			if err != nil {
				return nil, err
			}
			return &ast.SubqueryExpr{Query: query, Array: true}, p.expect(token.TOKEN_RPAREN)
		}
	}
	if p.peek.Type == token.TOKEN_LPAREN && !p.cur.Quoted {
		p.noteName(true)
		return p.parseFunction()
	}
	if p.isName() {
		return p.parseColumnRef()
	}
	return nil, fmt.Errorf("unexpected %q at position %d", p.cur.Literal, p.cur.Pos)
}

// parseColumnRef parses a column, which may be qualified, or a qualified
// function call.
func (p *Parser) parseColumnRef() (ast.Expression, error) {
	if !p.cur.Quoted && p.peek.Literal != "." {
		switch name := strings.ToUpper(p.cur.Literal); name {
		case "CURRENT_USER", "SESSION_USER", "CURRENT_SCHEMA", "CURRENT_CATALOG", "LOCALTIMESTAMP":
			p.nextToken()
			return &ast.FunctionExpr{Name: name}, nil
		}
	}
	if schema := strings.ToLower(p.cur.Literal); (schema == "public" || schema == "pg_catalog") && p.peek.Literal == "." {
		p.nextToken()
		p.nextToken()
		if p.peek.Type == token.TOKEN_LPAREN {
			return p.parseFunction()
		}
	}
	name, err := p.parseColumnName()
	if err != nil {
		return nil, err
	}
	return &ast.ColumnRef{Name: name}, nil
}

// parseColumnName parses a column name with an optional table: a or t.a.
func (p *Parser) parseColumnName() (string, error) {
	name := p.cur.Literal
	p.nextToken()
	if p.cur.Literal == "." && p.curTokenIs(token.TOKEN_ILLEGAL) {
		p.nextToken()
		if !p.isWord() {
			return "", fmt.Errorf("expected column name after '.', got %q", p.cur.Literal)
		}
		name += "." + p.cur.Literal
		p.nextToken()
	}
	return name, nil
}

// parseFunction parses any function call: the current token is followed by "(".
func (p *Parser) parseFunction() (ast.Expression, error) {
	switch p.cur.Type {
	case token.TOKEN_TO_TSVECTOR:
		return p.parseTSVectorFunc()
	case token.TOKEN_TO_TSQUERY, token.TOKEN_PLAINTO_TSQUERY, token.TOKEN_WEBSEARCH:
		return p.parseTSQueryFunc()
	case token.TOKEN_TS_RANK:
		return p.parseTSRankFunc()
	case token.TOKEN_TS_HEADLINE:
		return p.parseTSHeadlineFunc()
	case token.TOKEN_MATCH:
		return p.parseMatchAgainst()
	case token.TOKEN_EXTRACT:
		return p.parseExtractExpression()
	case token.TOKEN_DATE_ADD, token.TOKEN_DATE_SUB: // DATE_ADD(d, INTERVAL 1 DAY)
		subtract := p.curTokenIs(token.TOKEN_DATE_SUB)
		p.nextToken()
		p.nextToken()
		date, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		if err := p.expect(token.TOKEN_COMMA); err != nil {
			return nil, err
		}
		if !p.curTokenIs(token.TOKEN_INTERVAL) {
			return nil, fmt.Errorf("expected INTERVAL, got %q", p.cur.Literal)
		}
		expr, err := p.parseIntervalFrom(date, subtract)
		if err != nil {
			return nil, err
		}
		return expr, p.expect(token.TOKEN_RPAREN)
	case token.TOKEN_LEFT, token.TOKEN_RIGHT:
	default:
		if !p.isName() {
			return nil, fmt.Errorf("unexpected %q at position %d", p.cur.Literal, p.cur.Pos)
		}
	}
	name := strings.ToUpper(p.cur.Literal)
	aggregate, window := p.isAggregateToken(), p.isWindowFunctionToken()
	switch name {
	case "STRING_AGG", "ARRAY_AGG", "BOOL_AND", "BOOL_OR", "EVERY":
		aggregate = true
	}
	p.nextToken()
	p.nextToken() // (
	call := &ast.FunctionExpr{Name: name}

	if name == "TRIM" {
		return p.parseTrim()
	}
	switch {
	case p.curTokenIs(token.TOKEN_RPAREN):
	case aggregate && p.curTokenIs(token.TOKEN_STAR):
		p.nextToken()
		call.Args = []ast.Expression{&ast.LiteralExpr{Value: catalog.NewText("*")}}
	default:
		distinct := aggregate && p.curTokenIs(token.TOKEN_DISTINCT)
		if distinct {
			p.nextToken()
		}
		args, err := p.parseExpressionList()
		if err != nil {
			return nil, err
		}
		if distinct {
			args[0] = &ast.FunctionExpr{Name: "DISTINCT", Args: []ast.Expression{args[0]}}
		}
		if aggregate && p.curTokenIs(token.TOKEN_ORDER) {
			order, err := p.parseOrderBy()
			if err != nil {
				return nil, err
			}
			for _, ob := range order {
				key := ob.Expr
				if key == nil {
					key = &ast.ColumnRef{Name: ob.Column}
				}
				name := ast.AggregateOrder
				if ob.Desc {
					name = ast.AggregateOrderDesc
				}
				args = append(args, &ast.FunctionExpr{Name: name, Args: []ast.Expression{key}})
			}
		}
		call.Args = args
		// SUBSTRING(s FROM start FOR length)
		for name == "SUBSTRING" && (p.curTokenIs(token.TOKEN_FROM) || p.curTokenIs(token.TOKEN_FOR)) {
			if p.curTokenIs(token.TOKEN_FOR) && len(call.Args) == 1 {
				call.Args = append(call.Args, &ast.LiteralExpr{Value: catalog.NewInt32(1)})
			}
			p.nextToken()
			arg, err := p.ParseExpression()
			if err != nil {
				return nil, err
			}
			call.Args = append(call.Args, arg)
		}
	}
	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, err
	}

	if aggregate && len(call.Args) > 0 && p.peek.Type == token.TOKEN_LPAREN && p.word("FILTER") {
		if name == "ARRAY_AGG" {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "ARRAY_AGG with FILTER is not supported")
		}
		p.nextToken()
		if err := p.expect(token.TOKEN_WHERE); err != nil {
			return nil, err
		}
		condition, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		if err := p.expect(token.TOKEN_RPAREN); err != nil {
			return nil, err
		}
		// The other rows count as NULL, which aggregate functions ignore.
		arg := &call.Args[0]
		if fn, ok := (*arg).(*ast.FunctionExpr); ok && fn.Name == "DISTINCT" {
			arg = &fn.Args[0]
		}
		if lit, ok := (*arg).(*ast.LiteralExpr); ok && lit.Value.Text == "*" {
			*arg = &ast.LiteralExpr{Value: catalog.NewInt32(1)}
		}
		*arg = &ast.CaseExpr{Whens: []ast.WhenClause{{Condition: condition, Result: *arg}}}
	}
	if p.curTokenIs(token.TOKEN_OVER) && (aggregate || window) {
		wf := &ast.WindowFuncExpr{Function: name, Args: call.Args}
		if aggregate && len(call.Args) == 1 {
			switch arg := call.Args[0].(type) {
			case *ast.LiteralExpr:
				if arg.Value.Text == "*" {
					wf.Args = nil
				}
			case *ast.FunctionExpr:
				if arg.Name == "DISTINCT" {
					return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "DISTINCT is not supported in window functions")
				}
			}
		}
		var err error
		wf.Over, err = p.parseOverClause()
		return wf, err
	}
	if window {
		return nil, fmt.Errorf("%s requires an OVER clause", name)
	}
	return call, nil
}

// parseIntervalFrom parses the INTERVAL '1 day 2 hours' that is added to or
// subtracted from an expression, as calls of DATE_ADD or DATE_SUB.
func (p *Parser) parseIntervalFrom(expr ast.Expression, subtract bool) (ast.Expression, error) {
	p.nextToken() // consume INTERVAL
	if !p.curTokenIs(token.TOKEN_STRING) && !p.curTokenIs(token.TOKEN_INT) {
		return nil, fmt.Errorf("expected a string or an integer after INTERVAL, got %q", p.cur.Literal)
	}
	words := strings.Fields(p.cur.Literal)
	p.nextToken()
	if len(words) == 1 && p.isWord() { // INTERVAL '1' DAY
		words = append(words, p.cur.Literal)
		p.nextToken()
	}
	name := "DATE_ADD"
	if subtract {
		name = "DATE_SUB"
	}
	for i := 0; i < len(words); i += 2 {
		n, err := strconv.ParseInt(words[i], 10, 32)
		if err != nil || i+1 == len(words) {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "interval %q is not supported: write it like '1 day 2 hours'", strings.Join(words, " "))
		}
		unit := strings.TrimSuffix(strings.ToUpper(words[i+1]), "S")
		switch unit {
		case "WEEK":
			n, unit = n*7, "DAY"
		case "MIN":
			unit = "MINUTE"
		case "SEC":
			unit = "SECOND"
		case "YEAR", "MONTH", "DAY", "HOUR", "MINUTE", "SECOND":
		default:
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "unknown interval unit %q", words[i+1])
		}
		expr = &ast.FunctionExpr{Name: name, Args: []ast.Expression{
			expr, &ast.LiteralExpr{Value: catalog.NewText(strconv.FormatInt(n, 10))}, &ast.LiteralExpr{Value: catalog.NewText(unit)},
		}}
	}
	return expr, nil
}

// typeName is a parsed data type.
type typeName struct {
	dataType catalog.DataType
	length   int              // VARCHAR(n), or 0
	serial   bool             // SERIAL and its variants
	array    bool             // t[]; dataType is then TEXT, as arrays have no type
	elem     catalog.DataType // of an array's elements
}

// parseType parses a data type.
func (p *Parser) parseType() (typeName, error) {
	var t typeName
	if strings.EqualFold(p.cur.Literal, "pg_catalog") && p.peek.Literal == "." {
		p.nextToken()
		p.nextToken()
	}
	if !p.isWord() {
		return t, fmt.Errorf("expected a data type, got %q", p.cur.Literal)
	}
	name := strings.ToUpper(p.cur.Literal)
	p.nextToken()
	// word skips one more word of the name.
	word := func(w string) bool {
		if !p.isWord() || p.cur.Quoted || !strings.EqualFold(p.cur.Literal, w) {
			return false
		}
		p.nextToken()
		return true
	}
	takesLength := false
	switch name {
	case "INT", "INTEGER", "INT4":
		t.dataType = catalog.TypeInt32
	case "SMALLINT", "INT2":
		t.dataType, t.length = catalog.TypeInt32, catalog.SmallInt
	case "BIGINT", "INT8", "OID":
		t.dataType = catalog.TypeInt64
	case "SERIAL", "SERIAL4":
		t.dataType, t.serial = catalog.TypeInt32, true
	case "SMALLSERIAL", "SERIAL2":
		t.dataType, t.length, t.serial = catalog.TypeInt32, catalog.SmallInt, true
	case "BIGSERIAL", "SERIAL8":
		t.dataType, t.serial = catalog.TypeInt64, true
	case "TEXT", "STRING", "NAME":
		t.dataType, takesLength = catalog.TypeText, true
	case "VARCHAR":
		t.dataType, takesLength = catalog.TypeText, true
	case "CHAR", "CHARACTER", "BPCHAR":
		t.dataType, takesLength = catalog.TypeText, true
		if !word("VARYING") && name != "BPCHAR" && !p.curTokenIs(token.TOKEN_LPAREN) {
			t.length = 1
		}
	case "BOOL", "BOOLEAN":
		t.dataType = catalog.TypeBool
	case "DATE":
		t.dataType = catalog.TypeDate
	case "TIMESTAMP", "TIMESTAMPTZ", "DATETIME":
		t.dataType = catalog.TypeTimestamp
		if name == "TIMESTAMPTZ" {
			t.dataType = catalog.TypeTimestampTZ
		}
		if p.curTokenIs(token.TOKEN_LPAREN) && p.peek.Type == token.TOKEN_INT { // precision
			p.nextToken()
			p.nextToken()
			if err := p.expect(token.TOKEN_RPAREN); err != nil {
				return t, err
			}
		}
		if with := strings.EqualFold(p.cur.Literal, "WITH"); strings.EqualFold(p.peek.Literal, "TIME") && (word("WITH") || word("WITHOUT")) {
			if with {
				t.dataType = catalog.TypeTimestampTZ
			}
			if !word("TIME") || !word("ZONE") {
				return t, fmt.Errorf("expected TIME ZONE")
			}
		}
	case "JSON", "JSONB":
		t.dataType = catalog.TypeJSON
	case "FLOAT", "REAL", "FLOAT4", "FLOAT8", "DOUBLE":
		t.dataType = catalog.TypeFloat64
		if name == "DOUBLE" {
			word("PRECISION")
		}
		if name == "FLOAT" && p.curTokenIs(token.TOKEN_LPAREN) { // bits of precision
			p.nextToken()
			if n, err := strconv.Atoi(p.cur.Literal); err != nil || n < 1 || n > 53 {
				return t, sqlstate.Errorf("22023", "the precision of FLOAT must be from 1 to 53, not %s", p.cur.Literal)
			}
			p.nextToken()
			if err := p.expect(token.TOKEN_RPAREN); err != nil {
				return t, err
			}
		}
	case "DECIMAL", "NUMERIC", "DEC":
		t.dataType = catalog.TypeDecimal
		if p.curTokenIs(token.TOKEN_LPAREN) {
			p.nextToken()
			precision, scale, err := p.cur.Literal, "0", error(nil)
			p.nextToken()
			if p.curTokenIs(token.TOKEN_COMMA) {
				p.nextToken()
				scale = p.cur.Literal
				p.nextToken()
			}
			digits, err1 := strconv.Atoi(precision)
			places, err2 := strconv.Atoi(scale)
			if err = p.expect(token.TOKEN_RPAREN); err != nil {
				return t, err
			}
			if err1 != nil || err2 != nil || digits < 1 || digits > 1000 || places < 0 || places > digits {
				return t, sqlstate.Errorf("22023", "NUMERIC(%s,%s) must have a precision from 1 to 1000 and a scale from 0 to that", precision, scale)
			}
			t.length = catalog.NumericLength(digits, places)
		}
	case "UUID":
		t.dataType = catalog.TypeUUID
	case "BYTEA", "BLOB":
		t.dataType = catalog.TypeBytes
	case "TIME", "INTERVAL", "INET", "XML", "MONEY":
		return t, sqlstate.Errorf(sqlstate.FeatureNotSupported, "type %s is not supported", name)
	default:
		return t, sqlstate.Errorf(sqlstate.UndefinedObject, "unknown type %q", strings.ToLower(name))
	}
	if takesLength && p.curTokenIs(token.TOKEN_LPAREN) {
		p.nextToken()
		n, err := strconv.Atoi(p.cur.Literal)
		if err != nil || !p.curTokenIs(token.TOKEN_INT) {
			return t, fmt.Errorf("invalid length %q of type %s", p.cur.Literal, name)
		}
		t.length = n // 0 means there is no limit
		p.nextToken()
		if err := p.expect(token.TOKEN_RPAREN); err != nil {
			return t, err
		}
	}
	if p.curTokenIs(token.TOKEN_LBRACKET) {
		p.nextToken()
		if err := p.expect(token.TOKEN_RBRACKET); err != nil {
			return t, err
		}
		t = typeName{dataType: catalog.TypeText, array: true, elem: t.dataType}
	}
	return t, nil
}

// parseTrim parses the rest of TRIM([BOTH | LEADING | TRAILING] [characters]
// FROM text), or of TRIM(text [, characters]).
func (p *Parser) parseTrim() (ast.Expression, error) {
	call := &ast.FunctionExpr{Name: "TRIM"}
	if p.peek.Type != token.TOKEN_RPAREN && p.peek.Type != token.TOKEN_COMMA && p.peek.Literal != "." {
		switch {
		case p.is("LEADING"):
			call.Name = "LTRIM"
			p.nextToken()
		case p.is("TRAILING"):
			call.Name = "RTRIM"
			p.nextToken()
		case p.is("BOTH"):
			p.nextToken()
		}
	}
	var err error
	if !p.curTokenIs(token.TOKEN_FROM) && !p.curTokenIs(token.TOKEN_RPAREN) {
		if call.Args, err = p.parseExpressionList(); err != nil {
			return nil, err
		}
	}
	if p.curTokenIs(token.TOKEN_FROM) && len(call.Args) < 2 {
		p.nextToken()
		text, err := p.parseExpressionList()
		if err != nil {
			return nil, err
		}
		call.Args = append(text, call.Args...)
	}
	return call, p.expect(token.TOKEN_RPAREN)
}
