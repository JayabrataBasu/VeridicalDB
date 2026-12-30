package parse

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// atQuery reports whether a query starts here.
func (p *Parser) atQuery() bool {
	return p.curTokenIs(token.TOKEN_SELECT) || p.curTokenIs(token.TOKEN_WITH) || p.curTokenIs(token.TOKEN_VALUES)
}

// parseQuery parses a query inside a statement: a SELECT, possibly with a WITH
// clause, or several joined by set operators.
func (p *Parser) parseQuery() (*ast.SelectStmt, error) {
	defer p.leave()
	if err := p.enter(); err != nil {
		return nil, err
	}
	var stmt ast.Statement
	var err error
	if p.curTokenIs(token.TOKEN_WITH) {
		stmt, err = p.parseWith()
		if err != nil {
			return nil, err
		}
		_, isSelect := stmt.(*ast.SelectStmt)
		_, isUnion := stmt.(*ast.UnionStmt)
		if !isSelect && !isUnion || slices.ContainsFunc(ast.WithOf(stmt).CTEs, func(c ast.CTE) bool { return c.Change != nil }) {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "a WITH clause that changes data must be at the top level of a statement")
		}
	} else {
		stmt, err = p.parseQueryStatement()
	}
	if err != nil {
		return nil, err
	}
	if union, ok := stmt.(*ast.UnionStmt); ok {
		return p.selectFromUnion(union), nil
	}
	return stmt.(*ast.SelectStmt), nil
}

// parseQueryStatement parses a SELECT or several joined by set operators.
func (p *Parser) parseQueryStatement() (ast.Statement, error) {
	if p.curTokenIs(token.TOKEN_LPAREN) { // (SELECT ...) UNION ..., or just (SELECT ...)
		left, err := p.parseOperand()
		if err != nil {
			return nil, err
		}
		if !p.atSetOperator() {
			if !p.curTokenIs(token.TOKEN_ORDER) && !p.curTokenIs(token.TOKEN_LIMIT) && !p.curTokenIs(token.TOKEN_OFFSET) {
				return left, nil
			}
			cte := p.derivedTable(left, nil)
			outer := &ast.SelectStmt{With: &ast.WithClause{CTEs: []ast.CTE{cte}}, Columns: []ast.SelectColumn{{Star: true}}, TableName: cte.Name}
			return outer, p.parseTrailingClauses(outer)
		}
		return p.parseSetOperation(left)
	}
	left, err := p.parseSelect()
	if err != nil || !p.atSetOperator() {
		return left, err
	}
	return p.parseSetOperation(left)
}

// parseOperand parses one side of a set operation, possibly in parentheses.
func (p *Parser) parseOperand() (*ast.SelectStmt, error) {
	switch p.cur.Type {
	case token.TOKEN_SELECT, token.TOKEN_VALUES:
		return p.parseSelectForSetOp()
	case token.TOKEN_LPAREN:
		p.nextToken()
		if !p.atQuery() && !p.curTokenIs(token.TOKEN_LPAREN) {
			break
		}
		query, err := p.parseQuery()
		if err != nil {
			return nil, err
		}
		return query, p.expect(token.TOKEN_RPAREN)
	}
	return nil, fmt.Errorf("expected SELECT, got %q", p.cur.Literal)
}

func (p *Parser) atSetOperator() bool {
	return p.curTokenIs(token.TOKEN_UNION) || p.curTokenIs(token.TOKEN_INTERSECT) || p.curTokenIs(token.TOKEN_EXCEPT)
}

// derivedTable names a subquery in a FROM clause. It is then a CTE of the
// SELECT it belongs to, by a name that no table or other CTE can have.
func (p *Parser) derivedTable(query *ast.SelectStmt, union *ast.UnionStmt) ast.CTE {
	p.derived++
	return ast.CTE{Name: fmt.Sprintf(".subquery%d", p.derived), Query: query, UnionQuery: union}
}

func (p *Parser) selectFromUnion(union *ast.UnionStmt) *ast.SelectStmt {
	cte := p.derivedTable(nil, union)
	return &ast.SelectStmt{
		With:      &ast.WithClause{CTEs: []ast.CTE{cte}},
		Columns:   []ast.SelectColumn{{Star: true}},
		TableName: cte.Name,
	}
}

// parseSetOperation parses the rest of a UNION, INTERSECT or EXCEPT. INTERSECT
// binds more than the others.
func (p *Parser) parseSetOperation(left *ast.SelectStmt) (*ast.UnionStmt, error) {
	stmt, err := p.parseSetOperators(left, false)
	if err != nil {
		return nil, err
	}
	if stmt.OrderBy, err = p.parseOrderBy(); err != nil {
		return nil, err
	}
	stmt.Limit, stmt.LimitExpr, stmt.Offset, stmt.OffsetExpr, err = p.parseLimit()
	return stmt, err
}

func (p *Parser) parseSetOperators(left *ast.SelectStmt, onlyIntersect bool) (*ast.UnionStmt, error) {
	var stmt *ast.UnionStmt
	for n := 0; p.atSetOperator() && (!onlyIntersect || p.curTokenIs(token.TOKEN_INTERSECT)); n++ {
		if err := p.chain(n, 100); err != nil {
			return nil, err
		}
		if stmt != nil {
			left = p.selectFromUnion(stmt)
		}
		stmt = &ast.UnionStmt{Left: left, Op: p.cur.Type.String()}
		p.nextToken()
		if p.curTokenIs(token.TOKEN_ALL) {
			stmt.All = true
			p.nextToken()
		} else if p.curTokenIs(token.TOKEN_DISTINCT) {
			p.nextToken()
		}
		var err error
		if stmt.Right, err = p.parseOperand(); err != nil {
			return nil, err
		}
		if stmt.Op != "INTERSECT" && p.curTokenIs(token.TOKEN_INTERSECT) {
			right, err := p.parseSetOperators(stmt.Right, true)
			if err != nil {
				return nil, err
			}
			stmt.Right = p.selectFromUnion(right)
		}
	}
	return stmt, nil
}

// parseSelectFull parses a SELECT statement. If parseTrailingClauses is false,
// it stops before ORDER BY/LIMIT/OFFSET (used for right side of set operations).
func (p *Parser) parseSelectFull(parseTrailingClauses bool) (*ast.SelectStmt, error) {
	if p.curTokenIs(token.TOKEN_VALUES) {
		stmt, err := p.parseValues()
		if err != nil || !parseTrailingClauses {
			return stmt, err
		}
		return stmt, p.parseTrailingClauses(stmt)
	}
	stmt := &ast.SelectStmt{}
	p.nextToken() // consume SELECT
	var err error

	if p.curTokenIs(token.TOKEN_ALL) {
		p.nextToken()
	} else if p.curTokenIs(token.TOKEN_DISTINCT) {
		stmt.Distinct = true
		p.nextToken()
		if p.curTokenIs(token.TOKEN_ON) {
			p.nextToken()
			if stmt.DistinctOn, err = p.parseColumnListInParens(); err != nil {
				return nil, err
			}
		}
	}

	if stmt.Columns, err = p.parseSelectColumns(); err != nil {
		return nil, err
	}
	if p.curTokenIs(token.TOKEN_FROM) {
		p.nextToken()
		if err := p.parseFrom(stmt); err != nil {
			return nil, err
		}
	}
	if stmt.Where, err = p.parseWhere(); err != nil {
		return nil, err
	}
	if p.curTokenIs(token.TOKEN_GROUP) {
		p.nextToken()
		if err := p.expect(token.TOKEN_BY); err != nil {
			return nil, err
		}
		if err := p.parseGroupBy(stmt); err != nil {
			return nil, err
		}
	}
	if p.curTokenIs(token.TOKEN_HAVING) {
		if len(stmt.GroupBy) == 0 && len(stmt.GroupingSets) == 0 {
			return nil, fmt.Errorf("HAVING requires GROUP BY clause")
		}
		p.nextToken()
		if stmt.Having, err = p.ParseExpression(); err != nil {
			return nil, err
		}
	}
	if !parseTrailingClauses {
		return stmt, nil
	}
	return stmt, p.parseTrailingClauses(stmt)
}

// parseRowLock parses: FOR {[NO KEY] UPDATE | [KEY] SHARE} [OF table [, ...]]
// [NOWAIT | SKIP LOCKED]. There is one kind of lock, so all mean the same.
func (p *Parser) parseRowLock() (*ast.RowLock, error) {
	p.nextToken() // FOR
	if p.word("NO") && !p.word("KEY") {
		return nil, fmt.Errorf("expected KEY, got %q", p.cur.Literal)
	}
	p.word("KEY")
	if p.curTokenIs(token.TOKEN_UPDATE) {
		p.nextToken()
	} else if !p.word("SHARE") {
		return nil, fmt.Errorf("expected UPDATE or SHARE, got %q", p.cur.Literal)
	}
	lock := &ast.RowLock{}
	if p.word("OF") {
		for {
			name, err := p.parseTableName()
			if err != nil {
				return nil, err
			}
			lock.Of = append(lock.Of, name)
			if !p.curTokenIs(token.TOKEN_COMMA) {
				break
			}
			p.nextToken()
		}
	}
	if p.word("SKIP") {
		if lock.SkipLocked = p.word("LOCKED"); !lock.SkipLocked {
			return nil, fmt.Errorf("expected LOCKED, got %q", p.cur.Literal)
		}
	}
	lock.NoWait = p.word("NOWAIT")
	return lock, nil
}

// parseTrailingClauses parses ORDER BY, LIMIT and OFFSET, and FOR UPDATE.
func (p *Parser) parseTrailingClauses(stmt *ast.SelectStmt) (err error) {
	if stmt.OrderBy, err = p.parseOrderBy(); err != nil {
		return err
	}
	if stmt.Limit, stmt.LimitExpr, stmt.Offset, stmt.OffsetExpr, err = p.parseLimit(); err != nil {
		return err
	}
	if p.curTokenIs(token.TOKEN_FOR) {
		switch strings.ToUpper(p.peek.Literal) {
		case "UPDATE", "SHARE", "NO", "KEY":
			if stmt.Lock, err = p.parseRowLock(); err != nil {
				return err
			}
			if p.curTokenIs(token.TOKEN_LIMIT) || p.curTokenIs(token.TOKEN_OFFSET) { // may also come last
				stmt.Limit, stmt.LimitExpr, stmt.Offset, stmt.OffsetExpr, err = p.parseLimit()
			}
			return err
		}
	}
	return nil
}

// parseValues parses VALUES (…), … as a query: a SELECT for each row, joined by
// UNION ALL.
func (p *Parser) parseValues() (*ast.SelectStmt, error) {
	p.nextToken()
	var rows []*ast.SelectStmt
	for {
		if err := p.expect(token.TOKEN_LPAREN); err != nil {
			return nil, err
		}
		row := &ast.SelectStmt{}
		for {
			x, err := p.ParseExpression()
			if err != nil {
				return nil, err
			}
			row.Columns = append(row.Columns, ast.SelectColumn{Expression: x, Alias: fmt.Sprintf("column%d", len(row.Columns)+1)})
			if !p.curTokenIs(token.TOKEN_COMMA) {
				break
			}
			p.nextToken()
		}
		if err := p.expect(token.TOKEN_RPAREN); err != nil {
			return nil, err
		}
		if len(rows) > 0 && len(row.Columns) != len(rows[0].Columns) {
			return nil, fmt.Errorf("VALUES lists must all be the same length")
		}
		rows = append(rows, row)
		if !p.curTokenIs(token.TOKEN_COMMA) {
			return p.unionAll(rows), nil
		}
		p.nextToken()
	}
}

// unionAll joins queries as a balanced tree, since there may be thousands.
func (p *Parser) unionAll(queries []*ast.SelectStmt) *ast.SelectStmt {
	if len(queries) == 1 {
		return queries[0]
	}
	half := len(queries) / 2
	return p.selectFromUnion(&ast.UnionStmt{Op: "UNION", All: true, Left: p.unionAll(queries[:half]), Right: p.unionAll(queries[half:])})
}

// fromItem is a table or subquery in a FROM clause.
type fromItem struct {
	name, alias string
	subquery    *ast.SelectStmt
	columns     []string // names for those of the subquery
	function    bool     // the subquery stands for a function
}

func (p *Parser) parseFromItem() (fromItem, error) {
	var item fromItem
	var err error
	if p.curTokenIs(token.TOKEN_LPAREN) {
		p.nextToken()
		if !p.atQuery() && !p.curTokenIs(token.TOKEN_LPAREN) {
			return item, fmt.Errorf("expected SELECT after '(' in FROM, got %q", p.cur.Literal)
		}
		if item.subquery, err = p.parseQuery(); err != nil {
			return item, err
		}
		err = p.expect(token.TOKEN_RPAREN)
	} else {
		if p.is("ONLY") && p.peek.Type != token.TOKEN_COMMA && p.peek.Type != token.TOKEN_EOF {
			p.nextToken() // no table has others that inherit from it
		}
		p.noteName(p.peek.Type == token.TOKEN_LPAREN)
		item.name, err = p.parseTableName()
	}
	if err != nil {
		return item, err
	}
	if item.name != "" && p.curTokenIs(token.TOKEN_LPAREN) {
		return p.parseTableFunction(item.name)
	}
	if item.alias, err = p.parseTableAlias(); err != nil {
		return item, err
	}
	if item.subquery != nil && item.alias == "" {
		return item, fmt.Errorf("a subquery in FROM requires an alias")
	}
	if item.subquery != nil && p.curTokenIs(token.TOKEN_LPAREN) {
		p.nextToken()
		for {
			column, err := p.parseIdentifier()
			if err != nil {
				return item, err
			}
			item.columns = append(item.columns, column)
			if !p.curTokenIs(token.TOKEN_COMMA) {
				return item, p.expect(token.TOKEN_RPAREN)
			}
			p.nextToken()
		}
	}
	return item, nil
}

// parseTableFunction parses the rest of name(…) [AS] alias [(columns)].
func (p *Parser) parseTableFunction(name string) (fromItem, error) {
	item := fromItem{function: true, alias: strings.TrimPrefix(strings.ToLower(name), "pg_catalog.")}
	fn := &ast.TableFunction{Name: strings.ToUpper(item.alias)}
	p.nextToken()
	var err error
	if !p.curTokenIs(token.TOKEN_RPAREN) {
		if fn.Args, err = p.parseExpressionList(); err != nil {
			return item, err
		}
	}
	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return item, err
	}
	if p.curTokenIs(token.TOKEN_WITH) && strings.EqualFold(p.peek.Literal, "ORDINALITY") {
		p.nextToken()
		p.nextToken()
		fn.Ordinality = true
	}
	alias, err := p.parseTableAlias()
	if err != nil {
		return item, err
	}
	if alias != "" {
		item.alias = alias
	}
	fn.Columns = []string{item.alias}
	if p.curTokenIs(token.TOKEN_LPAREN) {
		if fn.Columns, err = p.parseColumnListInParens(); err != nil {
			return item, err
		}
	}
	if !ast.ReturnsSet(fn.Name) { // one value is one row
		columns := []ast.SelectColumn{{Expression: &ast.FunctionExpr{Name: fn.Name, Args: fn.Args}}}
		if fn.Ordinality {
			columns = append(columns, ast.SelectColumn{Expression: &ast.LiteralExpr{Value: catalog.NewInt64(1)}, Alias: "ordinality"})
		}
		if len(fn.Columns) > len(columns) {
			return item, sqlstate.Errorf(sqlstate.FeatureNotSupported, "function %s in FROM has only %d column(s)", name, len(columns))
		}
		for i, column := range fn.Columns {
			columns[i].Alias = column
		}
		item.subquery = &ast.SelectStmt{Columns: columns}
		return item, nil
	}
	item.subquery = &ast.SelectStmt{Columns: []ast.SelectColumn{{Star: true}}, Function: fn}
	return item, nil
}

// parseTableAlias parses an optional alias: AS alias, or just alias.
func (p *Parser) parseTableAlias() (string, error) {
	if p.curTokenIs(token.TOKEN_AS) {
		p.nextToken()
		return p.parseIdentifier()
	}
	if !p.cur.Quoted && strings.EqualFold(p.cur.Literal, "NATURAL") {
		switch p.peek.Type {
		case token.TOKEN_JOIN, token.TOKEN_INNER, token.TOKEN_LEFT, token.TOKEN_RIGHT, token.TOKEN_FULL:
			return "", nil
		}
	}
	fetch := p.curTokenIs(token.TOKEN_IDENT) && !p.cur.Quoted && strings.EqualFold(p.cur.Literal, "FETCH") // FIRST
	if p.isIdentifierOrContextualKeyword() && !fetch && !p.curTokenIs(token.TOKEN_MATCHED) && !p.curTokenIs(token.TOKEN_DEFAULT) {
		return p.parseIdentifier()
	}
	return "", nil
}

// parseTableName parses the name of a table. There is one schema, public, whose
// name is left out; the system schemas are part of the name.
func (p *Parser) parseTableName() (string, error) {
	name, err := p.parseIdentifier()
	if err != nil {
		return "", fmt.Errorf("expected table name, got %q", p.cur.Literal)
	}
	if p.cur.Literal != "." || !p.curTokenIs(token.TOKEN_ILLEGAL) {
		return name, nil
	}
	p.nextToken()
	if !p.isWord() {
		return "", fmt.Errorf("expected name after '.', got %q", p.cur.Literal)
	}
	table := p.cur.Literal
	p.nextToken()
	switch schema := strings.ToLower(name); schema {
	case "public":
		return table, nil
	case "information_schema", "pg_catalog":
		return schema + "." + strings.ToLower(table), nil
	}
	return "", sqlstate.Errorf(sqlstate.UndefinedTable, "schema %q does not exist: the only one is public", name)
}

// maxLookahead limits the work for queries that are nested deeply.
const maxLookahead = 1_000_000

// joinParens skips the parentheses around joins that begin here, as opposed to
// those around a query, and returns their number.
func (p *Parser) joinParens() int {
	if !p.curTokenIs(token.TOKEN_LPAREN) {
		return 0
	}
	ahead, lexer := *p, *p.lexer // to look, without moving on
	ahead.lexer = &lexer
	n := 0
	for ; ahead.curTokenIs(token.TOKEN_LPAREN); n++ {
		ahead.nextToken()
	}
	p.looked += n
	if ahead.atQuery() {
		if n == 1 {
			return 0 // (query)
		}
		for depth := 1; depth > 0 && !ahead.curTokenIs(token.TOKEN_EOF); ahead.nextToken() {
			if p.looked++; p.looked > maxLookahead {
				return 0
			}
			switch ahead.cur.Type {
			case token.TOKEN_LPAREN:
				depth++
			case token.TOKEN_RPAREN:
				depth--
			}
		}
		if !ahead.curTokenIs(token.TOKEN_AS) && !ahead.isName() {
			return 0 // ((query)) or ((query) UNION (query))
		}
		n--
	}
	for range n {
		p.nextToken()
	}
	return n
}

func (p *Parser) parseFrom(stmt *ast.SelectStmt) error {
	var derived []ast.CTE
	var parens []bool // that are open; true if they begin on the right of a join
	for range p.joinParens() {
		parens = append(parens, false)
	}
	first, err := p.parseFromItem()
	if err != nil {
		return err
	}
	if first.subquery != nil {
		cte := p.derivedTable(first.subquery, nil)
		cte.Columns = first.columns
		derived = append(derived, cte)
		first.name = cte.Name
	}
	stmt.TableName, stmt.TableAlias = first.name, first.alias

	for {
		if n := len(parens); n > 0 && p.curTokenIs(token.TOKEN_RPAREN) {
			parens = parens[:n-1]
			p.nextToken()
			if p.curTokenIs(token.TOKEN_AS) || p.isName() && !strings.EqualFold(p.cur.Literal, "NATURAL") {
				return notSupported("a name for a join in parentheses is")
			}
			continue
		}
		join := ast.JoinClause{JoinType: "INNER"}
		comma := p.curTokenIs(token.TOKEN_COMMA)
		join.Natural = !comma && p.word("NATURAL")
		if comma {
			join.JoinType = "CROSS"
			p.nextToken()
		} else {
			switch p.cur.Type {
			case token.TOKEN_JOIN, token.TOKEN_LATERAL:
			case token.TOKEN_INNER:
				p.nextToken()
			case token.TOKEN_CROSS:
				join.JoinType = "CROSS"
				p.nextToken()
			case token.TOKEN_LEFT, token.TOKEN_RIGHT, token.TOKEN_FULL:
				join.JoinType = p.cur.Type.String()
				p.nextToken()
				if p.curTokenIs(token.TOKEN_OUTER) {
					p.nextToken()
				}
			default:
				if len(parens) > 0 {
					return p.expect(token.TOKEN_RPAREN)
				}
				if len(derived) > 0 {
					stmt.With = &ast.WithClause{CTEs: derived}
				}
				return nil
			}
			if p.curTokenIs(token.TOKEN_LATERAL) { // LEFT LATERAL JOIN
				join.Lateral = true
				p.nextToken()
			}
			if err := p.expect(token.TOKEN_JOIN); err != nil {
				return err
			}
		}
		if p.curTokenIs(token.TOKEN_LATERAL) {
			join.Lateral = true
			p.nextToken()
		}
		if (join.JoinType == "RIGHT" || join.JoinType == "FULL") && slices.Contains(parens, true) {
			return notSupported("a RIGHT or FULL JOIN in parentheses on the right of another join is")
		}
		if inner := p.joinParens(); inner > 0 {
			// a, (b JOIN c ON ...) means the same without parentheses.
			if join.JoinType != "CROSS" {
				return notSupported("a join in parentheses on the right of another join is")
			}
			for range inner {
				parens = append(parens, true)
			}
		}
		item, err := p.parseFromItem()
		if err != nil {
			return err
		}
		join.TableName, join.TableAlias, join.Subquery = item.name, item.alias, item.subquery
		join.Lateral = join.Lateral || item.function
		if join.Subquery != nil && !join.Lateral {
			cte := p.derivedTable(join.Subquery, nil)
			cte.Columns = item.columns
			derived = append(derived, cte)
			join.TableName, join.Subquery = cte.Name, nil
		} else if item.columns != nil {
			return sqlstate.Errorf(sqlstate.FeatureNotSupported, "names for the columns of a LATERAL subquery are not supported")
		}
		switch {
		case join.Natural:
		case p.curTokenIs(token.TOKEN_USING) && !join.Lateral && join.JoinType != "CROSS":
			p.nextToken()
			if join.Using, err = p.parseColumnListInParens(); err != nil {
				return err
			}
		case join.JoinType != "CROSS" && (!join.Lateral || p.curTokenIs(token.TOKEN_ON)):
			if err := p.expect(token.TOKEN_ON); err != nil {
				return err
			}
			if join.Condition, err = p.ParseExpression(); err != nil {
				return err
			}
		}
		stmt.Joins = append(stmt.Joins, join)
	}
}

func (p *Parser) parseWhere() (ast.Expression, error) {
	if !p.curTokenIs(token.TOKEN_WHERE) {
		return nil, nil
	}
	p.nextToken()
	return p.ParseExpression()
}

func (p *Parser) parseSelectColumns() ([]ast.SelectColumn, error) {
	var cols []ast.SelectColumn
	if err := p.parseInto(); err != nil {
		return nil, err
	}
	for {
		col, err := p.parseSelectColumn()
		if err != nil {
			return nil, err
		}
		cols = append(cols, col)
		if !p.curTokenIs(token.TOKEN_COMMA) {
			return cols, p.parseInto()
		}
		p.nextToken()
	}
}

func (p *Parser) parseSelectColumn() (ast.SelectColumn, error) {
	var col ast.SelectColumn
	if p.curTokenIs(token.TOKEN_STAR) {
		p.nextToken()
		return ast.SelectColumn{Star: true}, nil
	}
	if p.isName() && p.peek.Literal == "." { // perhaps t.*
		table := p.cur
		p.nextToken()
		dot := p.cur
		if p.peek.Type == token.TOKEN_STAR {
			p.nextToken()
			p.nextToken()
			return ast.SelectColumn{Star: true, Name: table.Literal}, nil
		}
		p.unread(table, dot)
	}
	expr, err := p.ParseExpression()
	if err != nil {
		return col, err
	}
	switch x := expr.(type) {
	case *ast.ColumnRef:
		col.Name = x.Name
	case *ast.FunctionExpr:
		col.Expression = x
		if agg := simpleAggregate(x); agg != nil {
			col.Aggregate, col.Expression = agg, nil
		}
	default:
		col.Expression = x
	}
	return col, p.parseColumnAliasInto(&col)
}

// simpleAggregate returns the aggregate function call x if it is of a single
// column, or COUNT(*).
func simpleAggregate(x *ast.FunctionExpr) *ast.AggregateFunc {
	switch x.Name {
	case "COUNT", "SUM", "AVG", "MIN", "MAX":
	default:
		return nil
	}
	if len(x.Args) != 1 {
		return nil
	}
	agg := &ast.AggregateFunc{Function: x.Name}
	arg := x.Args[0]
	if fn, ok := arg.(*ast.FunctionExpr); ok && fn.Name == "DISTINCT" && len(fn.Args) == 1 {
		agg.Distinct, arg = true, fn.Args[0]
	}
	switch arg := arg.(type) {
	case *ast.ColumnRef:
		agg.Arg = arg.Name
		return agg
	case *ast.LiteralExpr:
		if arg.Value.Text == "*" {
			agg.Arg = "*"
			return agg
		}
	}
	return nil
}

func (p *Parser) parseOrderBy() ([]ast.OrderByClause, error) {
	if !p.curTokenIs(token.TOKEN_ORDER) {
		return nil, nil
	}
	p.nextToken()
	if err := p.expect(token.TOKEN_BY); err != nil {
		return nil, err
	}
	var orderBy []ast.OrderByClause
	for {
		expr, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		var clause ast.OrderByClause
		if col, ok := expr.(*ast.ColumnRef); ok {
			clause.Column = col.Name
		} else {
			clause.Expr = expr
		}
		if p.curTokenIs(token.TOKEN_ASC) || p.curTokenIs(token.TOKEN_DESC) {
			clause.Desc = p.curTokenIs(token.TOKEN_DESC)
			p.nextToken()
		}
		clause.NullsFirst = clause.Desc
		if p.isWord() && strings.EqualFold(p.cur.Literal, "NULLS") {
			p.nextToken()
			switch strings.ToUpper(p.cur.Literal) {
			case "FIRST":
				clause.NullsFirst = true
			case "LAST":
				clause.NullsFirst = false
			default:
				return nil, fmt.Errorf("expected FIRST or LAST after NULLS, got %q", p.cur.Literal)
			}
			p.nextToken()
		}
		orderBy = append(orderBy, clause)
		if !p.curTokenIs(token.TOKEN_COMMA) {
			return orderBy, nil
		}
		p.nextToken()
	}
}

// parseLimit parses LIMIT and OFFSET, in any order, and FETCH FIRST. A plain
// number is returned as such.
func (p *Parser) parseLimit() (limit *int64, limitExpr ast.Expression, offset *int64, offsetExpr ast.Expression, err error) {
	count := func(what string) (*int64, ast.Expression, error) {
		expr, err := p.parseAddExpr()
		if err != nil {
			return nil, nil, err
		}
		lit, ok := expr.(*ast.LiteralExpr)
		if !ok {
			return nil, expr, nil
		}
		n, err := strconv.ParseInt(lit.Value.String(), 10, 64)
		if err != nil || n < 0 {
			return nil, nil, fmt.Errorf("%s must be a non-negative integer, got %s", what, lit.Value)
		}
		return &n, nil, nil
	}
	rows := func() {
		if p.isWord() && (strings.EqualFold(p.cur.Literal, "ROW") || strings.EqualFold(p.cur.Literal, "ROWS")) {
			p.nextToken()
		}
	}
	for err == nil {
		switch {
		case p.curTokenIs(token.TOKEN_LIMIT):
			p.nextToken()
			if p.curTokenIs(token.TOKEN_ALL) || p.curTokenIs(token.TOKEN_NULL) {
				p.nextToken()
				continue
			}
			limit, limitExpr, err = count("LIMIT")
		case p.curTokenIs(token.TOKEN_OFFSET):
			p.nextToken()
			offset, offsetExpr, err = count("OFFSET")
			rows()
		case p.curTokenIs(token.TOKEN_IDENT) && strings.EqualFold(p.cur.Literal, "FETCH"): // FIRST n ROWS ONLY
			p.nextToken()
			p.nextToken()
			if p.isWord() {
				one := int64(1)
				limit = &one
			} else {
				limit, limitExpr, err = count("FETCH")
			}
			rows()
			if !strings.EqualFold(p.cur.Literal, "ONLY") {
				return nil, nil, nil, nil, fmt.Errorf("expected ONLY, got %q", p.cur.Literal)
			}
			p.nextToken()
		default:
			return
		}
	}
	return
}

// parseGroupBy parses what follows GROUP BY: columns, output columns by name or
// number, expressions, ROLLUP, CUBE and GROUPING SETS.
func (p *Parser) parseGroupBy(stmt *ast.SelectStmt) error {
	for {
		switch p.cur.Type {
		case token.TOKEN_ROLLUP, token.TOKEN_CUBE:
			expand := expandRollup
			if p.curTokenIs(token.TOKEN_CUBE) {
				expand = expandCube
			}
			p.nextToken()
			cols, err := p.parseColumnListInParens()
			if err != nil {
				return err
			}
			stmt.GroupingSets = append(stmt.GroupingSets, expand(cols)...)
		case token.TOKEN_GROUPING:
			p.nextToken()
			if err := p.expect(token.TOKEN_SETS); err != nil {
				return err
			}
			if err := p.expect(token.TOKEN_LPAREN); err != nil {
				return err
			}
			for {
				set, err := p.parseGroupingSet()
				if err != nil {
					return err
				}
				stmt.GroupingSets = append(stmt.GroupingSets, set)
				if !p.curTokenIs(token.TOKEN_COMMA) {
					break
				}
				p.nextToken()
			}
			if err := p.expect(token.TOKEN_RPAREN); err != nil {
				return err
			}
		default:
			expr, err := p.ParseExpression()
			if err != nil {
				return err
			}
			if col, ok := expr.(*ast.ColumnRef); ok {
				stmt.GroupBy = append(stmt.GroupBy, col.Name)
			} else {
				stmt.GroupBy = append(stmt.GroupBy, "")
				stmt.GroupExprs = append(stmt.GroupExprs, expr)
			}
		}
		if !p.curTokenIs(token.TOKEN_COMMA) {
			return nil
		}
		p.nextToken()
	}
}
