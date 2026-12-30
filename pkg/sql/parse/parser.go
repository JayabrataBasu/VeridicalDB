package parse

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/lex"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Parser parses SQL statements.
type Parser struct {
	into *ast.PLSQL // the statement of a function whose INTO is still to come

	lexer *lex.Lexer
	cur   token.Token
	peek  token.Token

	unreadTok []token.Token // come before the lexer's
	derived   int           // subqueries in FROM clauses so far
	depth     int           // of what is being parsed
	names     []Name        // see Names
	ctes      []string      // of the WITH clauses around the current token
	chained   int           // operators in long chains so far
	looked    int           // tokens that joinParens has looked ahead
}

// NewParser creates a new parser for the input SQL.
func NewParser(input string) *Parser {
	p := &Parser{lexer: lex.NewLexer(input)}
	// Read two tokens to initialize cur and peek
	p.nextToken()
	p.nextToken()
	return p
}

func (p *Parser) nextToken() {
	p.cur = p.peek
	if n := len(p.unreadTok); n > 0 {
		p.peek, p.unreadTok = p.unreadTok[n-1], p.unreadTok[:n-1]
		return
	}
	p.peek = p.lexer.NextToken()
}

// unread makes a the current token again and b, which is current, the next.
func (p *Parser) unread(a, b token.Token) {
	p.unreadTok = append(p.unreadTok, p.peek)
	p.cur, p.peek = a, b
}

func (p *Parser) curTokenIs(t token.TokenType) bool {
	return p.cur.Type == t
}

func (p *Parser) expect(t token.TokenType) error {
	if p.curTokenIs(t) {
		p.nextToken()
		return nil
	}
	return fmt.Errorf("expected %v, got %v (%q) at position %d", t, p.cur.Type, p.cur.Literal, p.cur.Pos)
}

// Parse parses a single SQL statement.
func (p *Parser) Parse() (ast.Statement, error) {
	stmt, err := p.parseStatement()
	if err != nil {
		return nil, err
	}
	for p.curTokenIs(token.TOKEN_SEMICOLON) {
		p.nextToken()
	}
	if !p.curTokenIs(token.TOKEN_EOF) {
		// Never ignore it: it may be the misspelt WHERE of a DELETE.
		return nil, fmt.Errorf("unexpected %q at position %d, after the end of the statement", p.cur.Literal, p.cur.Pos)
	}
	if query, ok := stmt.(*ast.SelectStmt); ok {
		for _, item := range query.Columns { // these are shown by name
			if fn, ok := item.Expression.(*ast.FunctionExpr); ok && isObjectName(fn.Name) {
				fn.Name += "_NAME"
			}
		}
	}
	return stmt, nil
}

// Split separates statements joined by semicolons. If one of them has a syntax
// error, the last element is that statement and everything after it.
func Split(sql string) []string {
	var statements []string
	for {
		p := NewParser(sql)
		for p.curTokenIs(token.TOKEN_SEMICOLON) {
			p.nextToken()
		}
		if p.curTokenIs(token.TOKEN_EOF) {
			return statements
		}
		_, err := p.parseStatement()
		if err != nil || !p.curTokenIs(token.TOKEN_SEMICOLON) {
			return append(statements, sql)
		}
		statements = append(statements, sql[:p.cur.Pos])
		sql = sql[p.cur.Pos+1:]
	}
}

// parseStatement parses a statement that may be followed by something else.
func (p *Parser) parseStatement() (ast.Statement, error) {
	defer p.leave()
	if err := p.enter(); err != nil {
		return nil, err
	}
	switch p.cur.Type {
	case token.TOKEN_WITH:
		return p.parseWith()
	case token.TOKEN_SELECT, token.TOKEN_VALUES, token.TOKEN_LPAREN:
		return p.parseQueryStatement()
	case token.TOKEN_INSERT:
		return p.parseInsert()
	case token.TOKEN_UPDATE:
		return p.parseUpdate()
	case token.TOKEN_DELETE:
		return p.parseDelete()
	case token.TOKEN_CREATE:
		return p.parseCreate()
	case token.TOKEN_DROP:
		return p.parseDrop()
	case token.TOKEN_BEGIN:
		return p.parseBegin()
	case token.TOKEN_DECLARE:
		return p.parseDeclareCursor()
	case token.TOKEN_IDENT:
		switch strings.ToUpper(p.cur.Literal) {
		case "FETCH":
			return p.parseFetch()
		case "CLOSE":
			return p.parseClose()
		case "LOCK":
			return p.parseLock()
		case "START":
			if strings.EqualFold(p.peek.Literal, "TRANSACTION") {
				return p.parseBegin()
			}
		case "COPY":
			return p.parseCopy()
		case "ABORT":
			return p.parseRollback()
		case "SAVEPOINT":
			return p.parseSavepoint("SAVEPOINT")
		case "RELEASE":
			return p.parseSavepoint("RELEASE")
		case "RESET", "DISCARD":
			return p.parseReset()
		}
		return nil, fmt.Errorf("unexpected token %v (%q) at position %d", p.cur.Type, p.cur.Literal, p.cur.Pos)
	case token.TOKEN_SET:
		return p.parseSet()
	case token.TOKEN_COMMIT, token.TOKEN_END:
		return p.parseCommit()
	case token.TOKEN_ROLLBACK:
		return p.parseRollback()
	case token.TOKEN_ALTER:
		return p.parseAlter()
	case token.TOKEN_TRUNCATE:
		return p.parseTruncate()
	case token.TOKEN_SHOW:
		return p.parseShow()
	case token.TOKEN_EXPLAIN:
		return p.parseExplain()
	case token.TOKEN_ANALYZE:
		return p.parseAnalyze()
	case token.TOKEN_VACUUM:
		return p.parseVacuum()
	case token.TOKEN_MERGE:
		return p.parseMerge()
	case token.TOKEN_PREPARE:
		return p.parsePrepare()
	case token.TOKEN_EXECUTE:
		return p.parseExecute()
	case token.TOKEN_DEALLOCATE:
		return p.parseDeallocate()
	case token.TOKEN_GRANT:
		return p.parseGrant()
	case token.TOKEN_REVOKE:
		return p.parseRevoke()
	case token.TOKEN_USE:
		return p.parseUseDatabase()
	case token.TOKEN_CALL:
		return p.parseCall()
	default:
		return nil, fmt.Errorf("unexpected token %v (%q) at position %d", p.cur.Type, p.cur.Literal, p.cur.Pos)
	}
}

// parseChange parses a statement that changes data, if there is one.
func (p *Parser) parseChange() (stmt ast.Statement, ok bool, err error) {
	switch p.cur.Type {
	case token.TOKEN_INSERT:
		stmt, err = p.parseInsert()
	case token.TOKEN_UPDATE:
		stmt, err = p.parseUpdate()
	case token.TOKEN_DELETE:
		stmt, err = p.parseDelete()
	case token.TOKEN_MERGE:
		stmt, err = p.parseMerge()
	default:
		return nil, false, nil
	}
	return stmt, true, err
}

// parseWith parses WITH clause (Common Table Expressions).
// WITH [RECURSIVE] cte_name [(col1, col2)] AS (SELECT ...) [, cte_name2 AS (...)] SELECT ...
func (p *Parser) parseWith() (ast.Statement, error) {
	p.nextToken() // consume WITH

	withClause := &ast.WithClause{}
	outer := len(p.ctes)
	defer func() { p.ctes = p.ctes[:outer] }()

	// Check for RECURSIVE
	if p.curTokenIs(token.TOKEN_RECURSIVE) {
		withClause.Recursive = true
		p.nextToken() // consume RECURSIVE
	}

	// Parse CTE definitions (at least one required)
	for {
		cte := ast.CTE{}

		// CTE name
		if !p.isName() {
			return nil, fmt.Errorf("expected CTE name, got %v", p.cur.Type)
		}
		name, err := p.parseIdentifier()
		if err != nil {
			return nil, err
		}
		cte.Name = name
		cte.Recursive = withClause.Recursive
		if withClause.Recursive {
			p.ctes = append(p.ctes, name)
		}

		// Optional column list: (col1, col2, ...)
		if p.curTokenIs(token.TOKEN_LPAREN) {
			p.nextToken() // consume '('
			for {
				if !p.isName() {
					return nil, fmt.Errorf("expected column name in CTE column list, got %v", p.cur.Type)
				}
				col, err := p.parseIdentifier()
				if err != nil {
					return nil, err
				}
				cte.Columns = append(cte.Columns, col)

				if p.curTokenIs(token.TOKEN_COMMA) {
					p.nextToken() // consume comma
				} else {
					break
				}
			}
			if err := p.expect(token.TOKEN_RPAREN); err != nil {
				return nil, fmt.Errorf("expected ')' after CTE column list: %w", err)
			}
		}

		// AS
		if err := p.expect(token.TOKEN_AS); err != nil {
			return nil, fmt.Errorf("expected AS after CTE name: %w", err)
		}

		// (SELECT ...)
		if err := p.expect(token.TOKEN_LPAREN); err != nil {
			return nil, fmt.Errorf("expected '(' after AS: %w", err)
		}

		var changed bool
		if cte.Change, changed, err = p.parseChange(); err != nil {
			return nil, err
		}
		if !changed && !p.atQuery() {
			return nil, fmt.Errorf("expected SELECT in CTE definition, got %q", p.cur.Literal)
		}
		if changed {
			cte.Recursive = false
		} else if p.curTokenIs(token.TOKEN_WITH) {
			if cte.Query, err = p.parseQuery(); err != nil {
				return nil, err
			}
		} else {
			query, err := p.parseQueryStatement()
			if err != nil {
				return nil, fmt.Errorf("failed to parse CTE query: %w", err)
			}
			switch query := query.(type) {
			case *ast.UnionStmt:
				cte.UnionQuery = query
			case *ast.SelectStmt:
				cte.Query = query
			}
		}

		if err := p.expect(token.TOKEN_RPAREN); err != nil {
			return nil, fmt.Errorf("expected ')' after CTE query: %w", err)
		}

		withClause.CTEs = append(withClause.CTEs, cte)
		if !withClause.Recursive {
			p.ctes = append(p.ctes, name)
		}

		// Check for more CTEs
		if p.curTokenIs(token.TOKEN_COMMA) {
			p.nextToken() // consume comma
			continue
		}
		break
	}

	// Now parse the main statement
	change, changed, err := p.parseChange()
	if err != nil {
		return nil, err
	}
	switch change := change.(type) {
	case *ast.InsertStmt:
		change.With = withClause
	case *ast.UpdateStmt:
		change.With = withClause
	case *ast.DeleteStmt:
		change.With = withClause
	case *ast.MergeStmt:
		change.With = withClause
	}
	if changed {
		return change, nil
	}
	if !p.curTokenIs(token.TOKEN_SELECT) && !p.curTokenIs(token.TOKEN_VALUES) && !p.curTokenIs(token.TOKEN_LPAREN) {
		return nil, fmt.Errorf("expected SELECT after WITH clause, got %v", p.cur.Type)
	}

	query, err := p.parseQueryStatement()
	if err != nil {
		return nil, err
	}
	switch query := query.(type) {
	case *ast.UnionStmt:
		query.With = withClause
	case *ast.SelectStmt:
		if query.With != nil { // subqueries in FROM, which may use the others
			withClause.CTEs = append(withClause.CTEs, query.With.CTEs...)
		}
		query.With = withClause
	}
	return query, nil
}

// parseSelect parses: SELECT [DISTINCT [ON (cols)]] columns FROM table [WHERE expr] [ORDER BY cols] [LIMIT n] [OFFSET n]
func (p *Parser) parseSelect() (*ast.SelectStmt, error) {
	return p.parseSelectFull(true)
}

// parseSelectForSetOp parses SELECT without ORDER BY/LIMIT/OFFSET (for UNION/INTERSECT/EXCEPT right side)
func (p *Parser) parseSelectForSetOp() (*ast.SelectStmt, error) {
	return p.parseSelectFull(false)
}

// parseColumnListInParens parses (col1, col2, ...) and returns the column names.
func (p *Parser) parseColumnListInParens() ([]string, error) {
	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, err
	}

	var cols []string
	for !p.curTokenIs(token.TOKEN_RPAREN) {
		if !p.isName() {
			return nil, fmt.Errorf("expected column name, got %v", p.cur.Type)
		}
		colName, err := p.parseIdentifier()
		if err != nil {
			return nil, err
		}
		cols = append(cols, colName)

		if !p.curTokenIs(token.TOKEN_COMMA) {
			break
		}
		p.nextToken() // consume comma
	}

	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, err
	}

	return cols, nil
}

// parseGroupingSet parses a single grouping set: (col1, col2) or () for grand total
func (p *Parser) parseGroupingSet() (ast.GroupingSet, error) {
	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return ast.GroupingSet{}, fmt.Errorf("expected '(' for grouping set: %w", err)
	}

	var cols []string
	for !p.curTokenIs(token.TOKEN_RPAREN) {
		if !p.isName() {
			return ast.GroupingSet{}, fmt.Errorf("expected column name in grouping set, got %v", p.cur.Type)
		}
		colName, err := p.parseIdentifier()
		if err != nil {
			return ast.GroupingSet{}, err
		}
		cols = append(cols, colName)

		if !p.curTokenIs(token.TOKEN_COMMA) {
			break
		}
		p.nextToken() // consume comma
	}

	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return ast.GroupingSet{}, fmt.Errorf("expected ')' after grouping set: %w", err)
	}

	return ast.GroupingSet{Columns: cols}, nil
}

// expandRollup generates grouping sets for ROLLUP(col1, col2, col3).
// ROLLUP(a, b, c) = (a, b, c), (a, b), (a), ()
func expandRollup(cols []string) []ast.GroupingSet {
	var sets []ast.GroupingSet
	for i := len(cols); i >= 0; i-- {
		sets = append(sets, ast.GroupingSet{Columns: cols[:i]})
	}
	return sets
}

// expandCube generates grouping sets for CUBE(col1, col2, col3).
// CUBE(a, b) = (), (a), (b), (a, b)
func expandCube(cols []string) []ast.GroupingSet {
	n := len(cols)
	count := 1 << n // 2^n combinations
	sets := make([]ast.GroupingSet, 0, count)

	for mask := 0; mask < count; mask++ {
		var setCols []string
		for i := 0; i < n; i++ {
			if mask&(1<<i) != 0 {
				setCols = append(setCols, cols[i])
			}
		}
		sets = append(sets, ast.GroupingSet{Columns: setCols})
	}
	return sets
}

// isAggregateToken returns true if the token is an aggregate function keyword.
func (p *Parser) isAggregateToken() bool {
	switch p.cur.Type {
	case token.TOKEN_COUNT, token.TOKEN_SUM, token.TOKEN_AVG, token.TOKEN_MIN, token.TOKEN_MAX:
		return true
	}
	return false
}

// isWindowFunctionToken returns true if the token is a window-specific function.
func (p *Parser) isWindowFunctionToken() bool {
	switch p.cur.Type {
	case token.TOKEN_ROW_NUMBER, token.TOKEN_RANK, token.TOKEN_DENSE_RANK, token.TOKEN_NTILE,
		token.TOKEN_LAG, token.TOKEN_LEAD, token.TOKEN_FIRST_VALUE, token.TOKEN_LAST_VALUE, token.TOKEN_NTH_VALUE:
		return true
	}
	return false
}

// windowFunctionName returns the name of the current window function token.
func (p *Parser) windowFunctionName() string {
	switch p.cur.Type {
	case token.TOKEN_ROW_NUMBER:
		return "ROW_NUMBER"
	case token.TOKEN_RANK:
		return "RANK"
	case token.TOKEN_DENSE_RANK:
		return "DENSE_RANK"
	case token.TOKEN_NTILE:
		return "NTILE"
	case token.TOKEN_LAG:
		return "LAG"
	case token.TOKEN_LEAD:
		return "LEAD"
	case token.TOKEN_FIRST_VALUE:
		return "FIRST_VALUE"
	case token.TOKEN_LAST_VALUE:
		return "LAST_VALUE"
	case token.TOKEN_NTH_VALUE:
		return "NTH_VALUE"
	}
	return ""
}

// isIdentifierOrContextualKeyword returns true if the current token is an identifier
// or a contextual keyword that can be used as an identifier in certain positions.
// This allows table/column names like "target", "source", "matched" etc.
func (p *Parser) isIdentifierOrContextualKeyword() bool {
	if p.curTokenIs(token.TOKEN_IDENT) {
		return true
	}
	// Contextual keywords that can be used as identifiers
	switch p.cur.Type {
	case token.TOKEN_TARGET, token.TOKEN_SOURCE, token.TOKEN_MATCHED, token.TOKEN_NOTHING,
		token.TOKEN_YEAR, token.TOKEN_MONTH, token.TOKEN_DAY, token.TOKEN_HOUR, token.TOKEN_MINUTE, token.TOKEN_SECOND,
		token.TOKEN_DATE,    // Allow "date" as column/table name
		token.TOKEN_DEFAULT: // Allow "default" as database name
		return true
	}
	return false
}

// isWord reports whether the current token is a name or any keyword.
func (p *Parser) isWord() bool {
	return p.cur.Quoted || !p.curTokenIs(token.TOKEN_STRING) && isNamePart(p.cur.Literal)
}

// isName reports whether the current token can be the name of a table, column
// and so on: an identifier, or a keyword that is not reserved.
func (p *Parser) isName() bool {
	return p.curTokenIs(token.TOKEN_IDENT) || p.cur.Type.IsKeyword() && p.isWord() && !p.cur.Type.IsReserved()
}

// parseColumnAliasInto parses an optional column alias: "AS name", or just a
// name. After AS, any word will do, even a keyword.
func (p *Parser) parseColumnAliasInto(col *ast.SelectColumn) error {
	if p.curTokenIs(token.TOKEN_AS) {
		p.nextToken() // consume AS
		if n := len(p.cur.Literal); p.curTokenIs(token.TOKEN_ILLEGAL) && n > 2 && p.cur.Literal[0] == '"' && p.cur.Literal[n-1] == '"' && !strings.Contains(p.cur.Literal, "\x00") {
			col.Alias = p.cur.Literal[1 : n-1] // with a dot, which no other name may have
			p.nextToken()
			return nil
		}
		if !p.cur.Quoted && (!p.isWord() || p.curTokenIs(token.TOKEN_FROM)) {
			return fmt.Errorf("expected alias name after AS")
		}
	} else if !p.isName() {
		return nil
	}
	col.Alias = p.cur.Literal
	p.nextToken()
	return nil
}

// parseIdentifier parses an identifier, which can be either a regular identifier
// or a contextual keyword being used as an identifier.
func (p *Parser) parseIdentifier() (string, error) {
	if p.isName() {
		name := p.cur.Literal
		p.nextToken()
		return name, nil
	}
	return "", fmt.Errorf("expected identifier, got %v (%q)", p.cur.Type, p.cur.Literal)
}

// isNamePart reports whether s is shaped like an identifier ([A-Za-z_][A-Za-z0-9_]*).
// Used for the part after a dot in a schema-qualified name, which may lex as a
// keyword token but still carries its text in Literal.
func isNamePart(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		switch {
		case r == '_':
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z':
		case i > 0 && r >= '0' && r <= '9':
		default:
			return false
		}
	}
	return true
}

// aggregateName returns the name of the current aggregate function token.
func (p *Parser) aggregateName() string {
	switch p.cur.Type {
	case token.TOKEN_COUNT:
		return "COUNT"
	case token.TOKEN_SUM:
		return "SUM"
	case token.TOKEN_AVG:
		return "AVG"
	case token.TOKEN_MIN:
		return "MIN"
	case token.TOKEN_MAX:
		return "MAX"
	}
	return ""
}

// parseMerge parses: MERGE INTO target USING source ON condition
//
//	WHEN MATCHED [AND condition] THEN UPDATE SET ... / DELETE / DO NOTHING
//	WHEN NOT MATCHED [AND condition] THEN INSERT (...) VALUES (...) / DO NOTHING
func (p *Parser) parseMerge() (*ast.MergeStmt, error) {
	stmt := &ast.MergeStmt{}

	p.nextToken() // consume MERGE

	// INTO keyword
	if err := p.expect(token.TOKEN_INTO); err != nil {
		return nil, fmt.Errorf("expected INTO after MERGE: %w", err)
	}

	// Target table (can be a keyword like "target" used as identifier)
	if !p.isName() {
		return nil, fmt.Errorf("expected target table name after MERGE INTO, got %v", p.cur.Type)
	}
	tableName, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	stmt.TargetTable = tableName

	// Optional target alias
	if p.curTokenIs(token.TOKEN_AS) {
		p.nextToken() // consume AS
		if !p.isName() {
			return nil, fmt.Errorf("expected alias after AS")
		}
		alias, err := p.parseIdentifier()
		if err != nil {
			return nil, err
		}
		stmt.TargetAlias = alias
	} else if p.isIdentifierOrContextualKeyword() && !p.curTokenIs(token.TOKEN_USING) {
		alias, err := p.parseIdentifier()
		if err != nil {
			return nil, err
		}
		stmt.TargetAlias = alias
	}

	// USING keyword
	if err := p.expect(token.TOKEN_USING); err != nil {
		return nil, fmt.Errorf("expected USING after target table: %w", err)
	}

	// Source: can be a table name or subquery
	if p.curTokenIs(token.TOKEN_LPAREN) {
		// Subquery source
		p.nextToken() // consume '('
		if !p.curTokenIs(token.TOKEN_SELECT) {
			return nil, fmt.Errorf("expected SELECT after '(' in USING, got %v", p.cur.Type)
		}
		query, err := p.parseQuery()
		if err != nil {
			return nil, fmt.Errorf("failed to parse source subquery: %w", err)
		}
		stmt.SourceQuery = query

		if err := p.expect(token.TOKEN_RPAREN); err != nil {
			return nil, fmt.Errorf("expected ')' after source subquery: %w", err)
		}
	} else if p.isIdentifierOrContextualKeyword() {
		// Table name source
		tableName, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		stmt.SourceTable = tableName
	} else {
		return nil, fmt.Errorf("expected table name or subquery after USING, got %v", p.cur.Type)
	}

	// Optional source alias
	if p.curTokenIs(token.TOKEN_AS) {
		p.nextToken() // consume AS
		if !p.isName() {
			return nil, fmt.Errorf("expected alias after AS")
		}
		alias, err := p.parseIdentifier()
		if err != nil {
			return nil, err
		}
		stmt.SourceAlias = alias
	} else if p.isIdentifierOrContextualKeyword() && !p.curTokenIs(token.TOKEN_ON) {
		alias, err := p.parseIdentifier()
		if err != nil {
			return nil, err
		}
		stmt.SourceAlias = alias
	}

	// ON keyword
	if err := p.expect(token.TOKEN_ON); err != nil {
		return nil, fmt.Errorf("expected ON after source: %w", err)
	}

	// Match condition
	condition, err := p.ParseExpression()
	if err != nil {
		return nil, fmt.Errorf("expected match condition: %w", err)
	}
	stmt.Condition = condition

	// Parse WHEN clauses
	for p.curTokenIs(token.TOKEN_WHEN) {
		whenClause, err := p.parseMergeWhenClause()
		if err != nil {
			return nil, err
		}
		stmt.WhenClauses = append(stmt.WhenClauses, whenClause)
	}

	if len(stmt.WhenClauses) == 0 {
		return nil, fmt.Errorf("MERGE statement requires at least one WHEN clause")
	}

	return stmt, nil
}

// parseMergeWhenClause parses: WHEN [NOT] MATCHED [AND condition] THEN action
func (p *Parser) parseMergeWhenClause() (ast.MergeWhenClause, error) {
	clause := ast.MergeWhenClause{}

	p.nextToken() // consume WHEN

	// Check for NOT MATCHED
	if p.curTokenIs(token.TOKEN_NOT) {
		clause.Matched = false
		p.nextToken() // consume NOT
		if err := p.expect(token.TOKEN_MATCHED); err != nil {
			return clause, fmt.Errorf("expected MATCHED after NOT: %w", err)
		}
	} else if p.curTokenIs(token.TOKEN_MATCHED) {
		clause.Matched = true
		p.nextToken() // consume MATCHED
	} else {
		return clause, fmt.Errorf("expected MATCHED or NOT MATCHED after WHEN, got %v", p.cur.Type)
	}

	// Optional AND condition
	if p.curTokenIs(token.TOKEN_AND) {
		p.nextToken() // consume AND
		cond, err := p.ParseExpression()
		if err != nil {
			return clause, fmt.Errorf("expected condition after AND: %w", err)
		}
		clause.Condition = cond
	}

	// THEN keyword
	if err := p.expect(token.TOKEN_THEN); err != nil {
		return clause, fmt.Errorf("expected THEN: %w", err)
	}

	// Parse action
	action, err := p.parseMergeAction(clause.Matched)
	if err != nil {
		return clause, err
	}
	clause.Action = action

	return clause, nil
}

// parseMergeAction parses: UPDATE SET ... / DELETE / INSERT (...) VALUES (...) / DO NOTHING
func (p *Parser) parseMergeAction(matched bool) (ast.MergeAction, error) {
	action := ast.MergeAction{}

	if p.curTokenIs(token.TOKEN_UPDATE) {
		if !matched {
			return action, fmt.Errorf("UPDATE action is only valid for WHEN MATCHED clause")
		}
		action.ActionType = "UPDATE"
		p.nextToken() // consume UPDATE

		// Parse assignments
		assignments, err := p.parseAssignments()
		if err != nil {
			return action, err
		}
		action.Assignments = assignments

	} else if p.curTokenIs(token.TOKEN_DELETE) {
		if !matched {
			return action, fmt.Errorf("DELETE action is only valid for WHEN MATCHED clause")
		}
		action.ActionType = "DELETE"
		p.nextToken() // consume DELETE

	} else if p.curTokenIs(token.TOKEN_INSERT) {
		if matched {
			return action, fmt.Errorf("INSERT action is only valid for WHEN NOT MATCHED clause")
		}
		action.ActionType = "INSERT"
		p.nextToken() // consume INSERT

		// Optional column list
		if p.curTokenIs(token.TOKEN_LPAREN) {
			p.nextToken() // consume '('
			for {
				if !p.isName() {
					return action, fmt.Errorf("expected column name in INSERT, got %v", p.cur.Type)
				}
				colName, err := p.parseIdentifier()
				if err != nil {
					return action, err
				}
				action.Columns = append(action.Columns, colName)

				if p.curTokenIs(token.TOKEN_RPAREN) {
					p.nextToken() // consume ')'
					break
				}
				if err := p.expect(token.TOKEN_COMMA); err != nil {
					return action, fmt.Errorf("expected ',' or ')' in column list: %w", err)
				}
			}
		}

		// VALUES keyword
		if err := p.expect(token.TOKEN_VALUES); err != nil {
			return action, fmt.Errorf("expected VALUES after INSERT: %w", err)
		}

		// Value list
		if err := p.expect(token.TOKEN_LPAREN); err != nil {
			return action, fmt.Errorf("expected '(' after VALUES: %w", err)
		}

		for {
			expr, err := p.ParseExpression()
			if err != nil {
				return action, fmt.Errorf("expected value expression: %w", err)
			}
			action.Values = append(action.Values, expr)

			if p.curTokenIs(token.TOKEN_RPAREN) {
				p.nextToken() // consume ')'
				break
			}
			if err := p.expect(token.TOKEN_COMMA); err != nil {
				return action, fmt.Errorf("expected ',' or ')' in VALUES list: %w", err)
			}
		}

	} else if p.curTokenIs(token.TOKEN_DO) {
		p.nextToken() // consume DO
		if err := p.expect(token.TOKEN_NOTHING); err != nil {
			return action, fmt.Errorf("expected NOTHING after DO: %w", err)
		}
		action.ActionType = "DO NOTHING"

	} else {
		return action, fmt.Errorf("expected UPDATE, DELETE, INSERT, or DO NOTHING after THEN, got %v", p.cur.Type)
	}

	return action, nil
}

// parseCreate parses: CREATE TABLE name (columns) or CREATE [UNIQUE] INDEX name ON table (columns)
func (p *Parser) parseCreate() (ast.Statement, error) {
	p.nextToken() // consume CREATE

	// Check for OR REPLACE (for CREATE OR REPLACE VIEW)
	orReplace := false
	if p.curTokenIs(token.TOKEN_OR) {
		p.nextToken() // consume OR
		if !p.curTokenIs(token.TOKEN_REPLACE) {
			return nil, fmt.Errorf("expected REPLACE after OR, got %v", p.cur.Literal)
		}
		p.nextToken() // consume REPLACE
		orReplace = true
	}

	if !orReplace && p.word("SEQUENCE") {
		return p.parseCreateSequence()
	}
	if p.word("EXTENSION") { // [IF NOT EXISTS] name [WITH SCHEMA public]
		if p.curTokenIs(token.TOKEN_IF) {
			p.nextToken()
			if err := p.expect(token.TOKEN_NOT); err != nil {
				return nil, err
			}
			if err := p.expect(token.TOKEN_EXISTS); err != nil {
				return nil, err
			}
		}
		name, err := p.parseIdentifier()
		if err != nil {
			return nil, err
		}
		if p.curTokenIs(token.TOKEN_WITH) {
			p.nextToken()
		}
		if p.word("SCHEMA") {
			if _, err := p.parseIdentifier(); err != nil {
				return nil, err
			}
		}
		return &ast.CreateExtensionStmt{Name: name}, nil
	}

	// Check for UNIQUE (for CREATE UNIQUE INDEX)
	isUnique := false
	if p.curTokenIs(token.TOKEN_UNIQUE) {
		isUnique = true
		p.nextToken()
	}

	// CREATE FULLTEXT INDEX
	if p.curTokenIs(token.TOKEN_FULLTEXT) {
		if isUnique {
			return nil, fmt.Errorf("UNIQUE not valid for FULLTEXT INDEX")
		}
		p.nextToken() // consume FULLTEXT
		if !p.curTokenIs(token.TOKEN_INDEX) {
			return nil, fmt.Errorf("expected INDEX after FULLTEXT")
		}
		return p.parseCreateFTSIndex()
	}

	if p.curTokenIs(token.TOKEN_INDEX) {
		return p.parseCreateIndex(isUnique)
	}

	if p.curTokenIs(token.TOKEN_VIEW) {
		return p.parseCreateView(orReplace)
	}

	// CREATE USER
	if p.curTokenIs(token.TOKEN_USER) || strings.EqualFold(p.cur.Literal, "ROLE") {
		if isUnique || orReplace {
			return nil, fmt.Errorf("UNIQUE/OR REPLACE not valid for CREATE USER")
		}
		return p.parseCreateUser()
	}

	// CREATE DATABASE
	if p.curTokenIs(token.TOKEN_DATABASE) {
		if isUnique || orReplace {
			return nil, fmt.Errorf("UNIQUE/OR REPLACE not valid for CREATE DATABASE")
		}
		return p.parseCreateDatabase()
	}

	// CREATE TRIGGER
	if p.curTokenIs(token.TOKEN_TRIGGER) {
		if isUnique || orReplace {
			return nil, fmt.Errorf("UNIQUE/OR REPLACE not valid for CREATE TRIGGER")
		}
		return p.parseCreateTrigger()
	}

	// CREATE PROCEDURE
	if p.curTokenIs(token.TOKEN_PROCEDURE) {
		if isUnique {
			return nil, fmt.Errorf("UNIQUE not valid for CREATE PROCEDURE")
		}
		return p.parseCreateProcedure(orReplace)
	}

	// CREATE FUNCTION
	if p.curTokenIs(token.TOKEN_FUNCTION) {
		if isUnique {
			return nil, fmt.Errorf("UNIQUE not valid for CREATE FUNCTION")
		}
		return p.parseCreateFunction(orReplace)
	}

	if isUnique {
		return nil, fmt.Errorf("UNIQUE keyword only valid for CREATE INDEX")
	}
	if orReplace {
		return nil, fmt.Errorf("OR REPLACE is only valid for views, functions and procedures")
	}

	return p.parseCreateTable()
}

// parseCreateView parses: CREATE [OR REPLACE] VIEW name [(columns)] AS SELECT ...
func (p *Parser) parseCreateView(orReplace bool) (*ast.CreateViewStmt, error) {
	p.nextToken() // consume VIEW

	stmt := &ast.CreateViewStmt{OrReplace: orReplace}

	// View name
	var err error
	if stmt.ViewName, err = p.parseTableName(); err != nil {
		return nil, err
	}

	// Optional column list
	if p.curTokenIs(token.TOKEN_LPAREN) {
		p.nextToken() // consume (
		for {
			if !p.isName() {
				return nil, fmt.Errorf("expected column name in view definition, got %v", p.cur.Type)
			}
			stmt.Columns = append(stmt.Columns, p.cur.Literal)
			p.nextToken()
			if !p.curTokenIs(token.TOKEN_COMMA) {
				break
			}
			p.nextToken() // consume comma
		}
		if err := p.expect(token.TOKEN_RPAREN); err != nil {
			return nil, err
		}
	}

	// AS keyword
	if err := p.expect(token.TOKEN_AS); err != nil {
		return nil, fmt.Errorf("expected AS after view name")
	}

	if !p.atQuery() {
		return nil, fmt.Errorf("expected SELECT after AS in CREATE VIEW")
	}
	start := p.cur.Pos
	selectStmt, err := p.parseQuery()
	if err != nil {
		return nil, fmt.Errorf("error parsing view query: %w", err)
	}
	stmt.Query = selectStmt
	stmt.Text = strings.TrimSpace(p.lexer.Text(start, p.cur.Pos))

	return stmt, nil
}

// parseDrop parses: DROP TABLE name or DROP INDEX name or DROP VIEW name or DROP USER name
func (p *Parser) parseDrop() (ast.Statement, error) {
	p.nextToken() // consume DROP

	if p.word("SEQUENCE") {
		return p.parseDropSequence()
	}
	if p.curTokenIs(token.TOKEN_INDEX) {
		return p.parseDropIndex()
	}

	if p.curTokenIs(token.TOKEN_VIEW) {
		return p.parseDropView()
	}

	if p.curTokenIs(token.TOKEN_USER) || strings.EqualFold(p.cur.Literal, "ROLE") {
		return p.parseDropUser()
	}

	if p.curTokenIs(token.TOKEN_DATABASE) {
		return p.parseDropDatabase()
	}

	if p.curTokenIs(token.TOKEN_TRIGGER) {
		return p.parseDropTrigger()
	}

	if p.curTokenIs(token.TOKEN_PROCEDURE) {
		return p.parseDropRoutine()
	}

	if p.curTokenIs(token.TOKEN_FUNCTION) {
		return p.parseDropRoutine()
	}

	return p.parseDropTable()
}

// parseDropView parses: DROP VIEW [IF EXISTS] name
func (p *Parser) parseDropView() (*ast.DropViewStmt, error) {
	p.nextToken() // consume VIEW

	stmt := &ast.DropViewStmt{}

	// Optional IF EXISTS
	if p.curTokenIs(token.TOKEN_IF) {
		p.nextToken() // consume IF
		if err := p.expect(token.TOKEN_EXISTS); err != nil {
			return nil, fmt.Errorf("expected EXISTS after IF")
		}
		stmt.IfExists = true
	}

	var err error
	if stmt.ViewName, err = p.parseTableName(); err != nil {
		return nil, err
	}

	return stmt, nil
}

// Expression parsing with precedence

func (p *Parser) ParseExpression() (ast.Expression, error) {
	return p.parseOrExpr()
}

func (p *Parser) parseOrExpr() (ast.Expression, error) {
	return p.binary(p.parseAndExpr, token.TOKEN_OR)
}

func (p *Parser) parseAndExpr() (ast.Expression, error) {
	return p.binary(p.parseNotExpr, token.TOKEN_AND)
}

// parseJSONPath parses a JSON path like '{a,b,c}'
func (p *Parser) parseJSONPath() ([]ast.Expression, error) {
	// Expect a string literal like '{a,b,c}'
	if p.curTokenIs(token.TOKEN_STRING) {
		pathStr := p.cur.Literal
		p.nextToken()
		// Parse the path string: {a,b,c} -> ["a", "b", "c"]
		pathStr = strings.TrimPrefix(pathStr, "{")
		pathStr = strings.TrimSuffix(pathStr, "}")
		parts := strings.Split(pathStr, ",")
		var path []ast.Expression
		for _, part := range parts {
			path = append(path, &ast.LiteralExpr{Value: catalog.NewText(strings.TrimSpace(part))})
		}
		return path, nil
	}
	return nil, fmt.Errorf("expected path string like '{a,b,c}'")
}

// parseExtractExpression parses EXTRACT(part FROM date)
func (p *Parser) parseExtractExpression() (ast.Expression, error) {
	p.nextToken() // consume EXTRACT

	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, fmt.Errorf("expected ( after EXTRACT")
	}

	// Parse the part (YEAR, MONTH, DAY, HOUR, MINUTE, SECOND)
	var part string
	switch p.cur.Type {
	case token.TOKEN_YEAR:
		part = "YEAR"
	case token.TOKEN_MONTH:
		part = "MONTH"
	case token.TOKEN_DAY:
		part = "DAY"
	case token.TOKEN_HOUR:
		part = "HOUR"
	case token.TOKEN_MINUTE:
		part = "MINUTE"
	case token.TOKEN_SECOND:
		part = "SECOND"
	default:
		return nil, fmt.Errorf("expected YEAR, MONTH, DAY, HOUR, MINUTE, or SECOND in EXTRACT, got %v", p.cur.Literal)
	}
	p.nextToken()

	// Expect FROM keyword
	if err := p.expect(token.TOKEN_FROM); err != nil {
		return nil, fmt.Errorf("expected FROM in EXTRACT expression")
	}

	// Parse the date expression
	dateExpr, err := p.ParseExpression()
	if err != nil {
		return nil, fmt.Errorf("error parsing EXTRACT date: %w", err)
	}

	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, err
	}

	// Return as a function call with the part name and date
	return &ast.FunctionExpr{
		Name: "EXTRACT",
		Args: []ast.Expression{
			&ast.LiteralExpr{Value: catalog.NewText(part)},
			dateExpr,
		},
	}, nil
}

// parseAlter parses: ALTER TABLE table_name action or ALTER USER username ...
// Actions: ADD [COLUMN] col_def, DROP COLUMN col_name, RENAME TO new_name, RENAME COLUMN old TO new, ADD CONSTRAINT ... UNIQUE
func (p *Parser) parseAlter() (ast.Statement, error) {
	p.nextToken() // consume ALTER

	// Check for ALTER USER
	if p.curTokenIs(token.TOKEN_USER) || strings.EqualFold(p.cur.Literal, "ROLE") {
		return p.parseAlterUser()
	}

	if p.word("SEQUENCE") {
		return p.parseAlterSequence()
	}

	for kind, is := range map[string]bool{"VIEW": p.curTokenIs(token.TOKEN_VIEW), "FUNCTION": p.curTokenIs(token.TOKEN_FUNCTION),
		"PROCEDURE": p.curTokenIs(token.TOKEN_PROCEDURE), "DATABASE": p.curTokenIs(token.TOKEN_DATABASE)} {
		if is {
			p.nextToken()
			return p.parseAlterOwner(kind)
		}
	}

	// Expect TABLE
	if err := p.expect(token.TOKEN_TABLE); err != nil {
		return nil, err
	}

	// Table name
	exists, err := p.parseIfExists(false)
	if err != nil {
		return nil, err
	}
	p.word("ONLY")
	tableName, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	if p.is("OWNER") {
		stmt := &ast.AlterOwnerStmt{Kind: "TABLE", Name: tableName, IfExists: exists}
		return stmt, p.parseOwnerTo(stmt)
	}
	first, err := p.parseAlterAction(tableName)
	if first != nil {
		first.TableExists = exists
	}
	for last := first; err == nil && p.curTokenIs(token.TOKEN_COMMA); last = last.Then {
		p.nextToken()
		last.Then, err = p.parseAlterAction(tableName)
	}
	if err != nil {
		return nil, err
	}
	return first, nil
}

func (p *Parser) parseAlterAction(tableName string) (*ast.AlterTableStmt, error) {
	var err error
	stmt := &ast.AlterTableStmt{TableName: tableName}

	// Parse action
	switch {
	case p.curTokenIs(token.TOKEN_ADD):
		p.nextToken() // consume ADD

		constraint := &ast.CreateTableStmt{TableName: tableName}
		if p.curTokenIs(token.TOKEN_CONSTRAINT) {
			stmt.ConstraintName = p.peek.Literal
		}
		if ok, err := p.parseTableConstraint(constraint); err != nil {
			return nil, err
		} else if ok {
			stmt.Action = "ADD CONSTRAINT"
			stmt.Constraint = constraint
			for _, def := range constraint.Uniques {
				if !def.Primary {
					stmt.ConstraintType = "UNIQUE"
					stmt.ConstraintCols = def.Columns
				}
			}
			break
		}
		// ADD [COLUMN] [IF NOT EXISTS] definition
		if p.curTokenIs(token.TOKEN_COLUMN) {
			p.nextToken()
		}
		if stmt.IfNotExists, err = p.parseIfExists(true); err != nil {
			return nil, err
		}
		colDef, err := p.parseColumnDef()
		if err != nil {
			return nil, err
		}
		stmt.Action = "ADD COLUMN"
		stmt.ColumnDef = &colDef

	case p.curTokenIs(token.TOKEN_DROP):
		p.nextToken() // consume DROP
		if p.curTokenIs(token.TOKEN_CONSTRAINT) {
			p.nextToken()
			stmt.Action = "DROP CONSTRAINT"
			if stmt.IfExists, err = p.parseIfExists(false); err != nil {
				return nil, err
			}
			if stmt.ConstraintName, err = p.parseIdentifier(); err != nil {
				return nil, err
			}
			if !p.word("CASCADE") {
				p.word("RESTRICT")
			}
			break
		}
		if p.curTokenIs(token.TOKEN_COLUMN) {
			p.nextToken()
		}
		stmt.Action = "DROP COLUMN"
		if stmt.IfExists, err = p.parseIfExists(false); err != nil {
			return nil, err
		}
		if stmt.ColumnName, err = p.parseIdentifier(); err != nil {
			return nil, fmt.Errorf("expected column name after DROP COLUMN")
		}
		if stmt.Cascade = p.word("CASCADE"); !stmt.Cascade {
			p.word("RESTRICT")
		}

	case p.curTokenIs(token.TOKEN_ALTER):
		p.nextToken()
		if p.curTokenIs(token.TOKEN_COLUMN) {
			p.nextToken()
		}
		if stmt.ColumnName, err = p.parseIdentifier(); err != nil {
			return nil, err
		}
		if p.curTokenIs(token.TOKEN_ADD) { // GENERATED ... AS IDENTITY [(options)]
			p.nextToken()
			if !p.word("GENERATED") {
				return nil, fmt.Errorf("expected GENERATED, got %q", p.cur.Literal)
			}
			stmt.Action = "ADD IDENTITY"
			return stmt, p.parseIdentity()
		}
		set := p.curTokenIs(token.TOKEN_SET)
		if set && strings.EqualFold(p.peek.Literal, "DATA") {
			p.nextToken()
			p.nextToken()
		}
		if p.word("TYPE") {
			t, err := p.parseType()
			if err != nil {
				return nil, err
			}
			if p.word("COLLATE") {
				if err := p.parseCollation(); err != nil {
					return nil, err
				}
			}
			stmt.Action = "SET TYPE"
			stmt.NewType = ast.ColumnDef{Type: t.dataType, Length: t.length}
			if p.curTokenIs(token.TOKEN_USING) {
				p.nextToken()
				if stmt.Using, err = p.ParseExpression(); err != nil {
					return nil, err
				}
			}
			break
		}
		if !set && !p.curTokenIs(token.TOKEN_DROP) {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "ALTER COLUMN can change the type, NOT NULL and DEFAULT, but not this")
		}
		p.nextToken()
		verb := "DROP "
		if set {
			verb = "SET "
		}
		switch {
		case p.curTokenIs(token.TOKEN_NOT):
			p.nextToken()
			if err := p.expect(token.TOKEN_NULL); err != nil {
				return nil, err
			}
			stmt.Action = verb + "NOT NULL"
		case p.curTokenIs(token.TOKEN_DEFAULT):
			p.nextToken()
			stmt.Action = verb + "DEFAULT"
			if set {
				if stmt.Default, err = p.parseConcatExpr(); err != nil {
					return nil, err
				}
			}
		default:
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "only SET or DROP of NOT NULL and DEFAULT is supported in ALTER COLUMN")
		}

	case p.curTokenIs(token.TOKEN_RENAME):
		p.nextToken() // consume RENAME
		if p.curTokenIs(token.TOKEN_TO) {
			// RENAME TO new_table_name
			p.nextToken() // consume TO
			if !p.isName() {
				return nil, fmt.Errorf("expected new table name after RENAME TO")
			}
			stmt.Action = "RENAME TO"
			stmt.NewName = p.cur.Literal
			p.nextToken()
		} else {
			// RENAME [COLUMN] old_name TO new_name
			if p.curTokenIs(token.TOKEN_COLUMN) {
				p.nextToken()
			}
			if !p.isName() {
				return nil, fmt.Errorf("expected column name after RENAME COLUMN")
			}
			stmt.ColumnName = p.cur.Literal
			p.nextToken()
			if err := p.expect(token.TOKEN_TO); err != nil {
				return nil, fmt.Errorf("expected TO after column name in RENAME COLUMN")
			}
			if !p.isName() {
				return nil, fmt.Errorf("expected new column name after TO")
			}
			stmt.Action = "RENAME COLUMN"
			stmt.NewName = p.cur.Literal
			p.nextToken()
		}

	default:
		return nil, fmt.Errorf("expected ADD, DROP, or RENAME in ALTER TABLE, got %v", p.cur.Type)
	}

	return stmt, nil
}

// parseShow parses: SHOW TABLES or SHOW CREATE TABLE table_name
func (p *Parser) parseShow() (ast.Statement, error) {
	p.nextToken() // consume SHOW

	if p.curTokenIs(token.TOKEN_TABLES) {
		p.nextToken() // consume TABLES
		return &ast.ShowStmt{ShowType: "TABLES"}, nil
	}

	if p.curTokenIs(token.TOKEN_DATABASE) {
		p.nextToken() // consume DATABASE (or DATABASES)
		return &ast.ShowStmt{ShowType: "DATABASES"}, nil
	}

	// Also accept plural DATABASES as identifier
	if p.curTokenIs(token.TOKEN_IDENT) && strings.ToUpper(p.cur.Literal) == "DATABASES" {
		p.nextToken()
		return &ast.ShowStmt{ShowType: "DATABASES"}, nil
	}

	// SHOW TRIGGERS [ON table]
	if p.curTokenIs(token.TOKEN_TRIGGER) || (p.curTokenIs(token.TOKEN_IDENT) && strings.ToUpper(p.cur.Literal) == "TRIGGERS") {
		p.nextToken() // consume TRIGGER(S)
		tableName := ""
		if p.curTokenIs(token.TOKEN_ON) {
			p.nextToken() // consume ON
			if !p.isName() {
				return nil, fmt.Errorf("expected table name after ON")
			}
			var err error
			tableName, err = p.parseIdentifier()
			if err != nil {
				return nil, err
			}
		}
		return &ast.ShowStmt{ShowType: "TRIGGERS", TableName: tableName}, nil
	}

	// SHOW PROCEDURES
	if p.curTokenIs(token.TOKEN_PROCEDURES) || p.curTokenIs(token.TOKEN_PROCEDURE) ||
		(p.curTokenIs(token.TOKEN_IDENT) && strings.ToUpper(p.cur.Literal) == "PROCEDURES") {
		p.nextToken()
		return &ast.ShowProceduresStmt{}, nil
	}

	// SHOW FUNCTIONS
	if p.curTokenIs(token.TOKEN_FUNCTION) ||
		(p.curTokenIs(token.TOKEN_IDENT) && strings.ToUpper(p.cur.Literal) == "FUNCTIONS") {
		p.nextToken()
		return &ast.ShowFunctionsStmt{}, nil
	}

	if p.curTokenIs(token.TOKEN_CREATE) {
		p.nextToken() // consume CREATE
		if err := p.expect(token.TOKEN_TABLE); err != nil {
			return nil, fmt.Errorf("expected TABLE after SHOW CREATE")
		}
		if !p.isName() {
			return nil, fmt.Errorf("expected table name after SHOW CREATE TABLE")
		}
		tableName := p.cur.Literal
		p.nextToken()
		return &ast.ShowStmt{ShowType: "CREATE TABLE", TableName: tableName}, nil
	}

	return p.parseShowSetting()
}

// parseExplain parses EXPLAIN [ANALYZE] SELECT ...
func (p *Parser) parseExplain() (ast.Statement, error) {
	p.nextToken() // consume EXPLAIN

	analyze := false
	if p.curTokenIs(token.TOKEN_ANALYZE) {
		analyze = true
		p.nextToken() // consume ANALYZE
	}

	// Only SELECT statements can be explained
	if !p.curTokenIs(token.TOKEN_SELECT) {
		return nil, fmt.Errorf("expected SELECT after EXPLAIN, got %v", p.cur.Type)
	}

	stmt, err := p.parseSelect()
	if err != nil {
		return nil, fmt.Errorf("error parsing EXPLAIN SELECT: %w", err)
	}

	return &ast.ExplainStmt{
		Statement: stmt,
		Analyze:   analyze,
	}, nil
}

// parseAnalyze parses ANALYZE [table [(columns)]] statement.
// ANALYZE - analyzes all tables
// ANALYZE tablename - analyzes specific table
// ANALYZE tablename (col1, col2) - analyzes specific columns
func (p *Parser) parseAnalyze() (ast.Statement, error) {
	p.nextToken() // consume ANALYZE

	stmt := &ast.AnalyzeStmt{}

	// Check if a table name is provided
	if p.isIdentifierOrContextualKeyword() && !p.curTokenIs(token.TOKEN_SEMICOLON) && !p.curTokenIs(token.TOKEN_EOF) {
		tableName, err := p.parseTableName()
		if err != nil {
			return nil, fmt.Errorf("error parsing table name: %w", err)
		}
		stmt.TableName = tableName

		// Check for column list: ANALYZE table (col1, col2)
		if p.curTokenIs(token.TOKEN_LPAREN) {
			p.nextToken() // consume '('
			for {
				if !p.isName() {
					return nil, fmt.Errorf("expected column name, got %v", p.cur.Type)
				}
				col, err := p.parseIdentifier()
				if err != nil {
					return nil, err
				}
				stmt.Columns = append(stmt.Columns, col)

				if p.curTokenIs(token.TOKEN_COMMA) {
					p.nextToken() // consume comma
					continue
				}
				break
			}
			if err := p.expect(token.TOKEN_RPAREN); err != nil {
				return nil, fmt.Errorf("expected ')' after column list: %w", err)
			}
		}
	}

	return stmt, nil
}

// parseVacuum parses VACUUM [FULL] [table] statement for MVCC garbage
// collection.
// VACUUM             - vacuums all tables
// VACUUM table       - vacuums a specific table
// VACUUM FULL [table] - more aggressive compaction
func (p *Parser) parseVacuum() (ast.Statement, error) {
	p.nextToken() // consume VACUUM

	stmt := &ast.VacuumStmt{}

	if p.curTokenIs(token.TOKEN_FULL) {
		stmt.Full = true
		p.nextToken() // consume FULL
	}

	// Check if a table name is provided
	if p.isIdentifierOrContextualKeyword() && !p.curTokenIs(token.TOKEN_SEMICOLON) && !p.curTokenIs(token.TOKEN_EOF) {
		tableName, err := p.parseTableName()
		if err != nil {
			return nil, fmt.Errorf("error parsing table name: %w", err)
		}
		stmt.TableName = tableName
	}

	return stmt, nil
}

// parseCaseExpression parses CASE WHEN expressions.
// Supports both:
//   - Simple CASE: CASE expr WHEN val1 THEN res1 [WHEN val2 THEN res2...] [ELSE default] END
//   - Searched CASE: CASE WHEN cond1 THEN res1 [WHEN cond2 THEN res2...] [ELSE default] END
func (p *Parser) parseCaseExpression() (ast.Expression, error) {
	p.nextToken() // consume CASE

	caseExpr := &ast.CaseExpr{}

	// Check if this is a simple CASE (has an operand) or searched CASE (starts with WHEN)
	if !p.curTokenIs(token.TOKEN_WHEN) {
		// Simple CASE - parse the operand expression
		operand, err := p.ParseExpression()
		if err != nil {
			return nil, fmt.Errorf("error parsing CASE operand: %w", err)
		}
		caseExpr.Operand = operand
	}

	// Parse WHEN clauses
	for p.curTokenIs(token.TOKEN_WHEN) {
		p.nextToken() // consume WHEN

		// Parse the condition
		condition, err := p.ParseExpression()
		if err != nil {
			return nil, fmt.Errorf("error parsing WHEN condition: %w", err)
		}

		// Expect THEN
		if !p.curTokenIs(token.TOKEN_THEN) {
			return nil, fmt.Errorf("expected THEN after WHEN condition, got %v", p.cur.Type)
		}
		p.nextToken() // consume THEN

		// Parse the result expression
		result, err := p.ParseExpression()
		if err != nil {
			return nil, fmt.Errorf("error parsing THEN result: %w", err)
		}

		caseExpr.Whens = append(caseExpr.Whens, ast.WhenClause{
			Condition: condition,
			Result:    result,
		})
	}

	// Must have at least one WHEN clause
	if len(caseExpr.Whens) == 0 {
		return nil, fmt.Errorf("CASE requires at least one WHEN clause")
	}

	// Parse optional ELSE clause
	if p.curTokenIs(token.TOKEN_ELSE) {
		p.nextToken() // consume ELSE
		elseExpr, err := p.ParseExpression()
		if err != nil {
			return nil, fmt.Errorf("error parsing ELSE expression: %w", err)
		}
		caseExpr.Else = elseExpr
	}

	// Expect END
	if !p.curTokenIs(token.TOKEN_END) {
		return nil, fmt.Errorf("expected END to close CASE expression, got %v", p.cur.Type)
	}
	p.nextToken() // consume END

	return caseExpr, nil
}

// parseOverClause parses OVER (PARTITION BY ... ORDER BY ...) for window functions.
func (p *Parser) parseOverClause() (*ast.WindowSpec, error) {
	if !p.curTokenIs(token.TOKEN_OVER) {
		return nil, fmt.Errorf("expected OVER, got %v", p.cur.Type)
	}
	p.nextToken() // consume OVER

	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, fmt.Errorf("expected ( after OVER")
	}

	spec := &ast.WindowSpec{}

	// Parse PARTITION BY clause (optional)
	if p.curTokenIs(token.TOKEN_PARTITION) {
		p.nextToken() // consume PARTITION
		if !p.curTokenIs(token.TOKEN_BY) {
			return nil, fmt.Errorf("expected BY after PARTITION")
		}
		p.nextToken() // consume BY

		// Parse partition columns
		for {
			if !p.isName() {
				return nil, fmt.Errorf("expected column name in PARTITION BY, got %v", p.cur.Type)
			}
			spec.PartitionBy = append(spec.PartitionBy, p.cur.Literal)
			p.nextToken()

			if !p.curTokenIs(token.TOKEN_COMMA) {
				break
			}
			p.nextToken() // consume comma
		}
	}

	// Parse ORDER BY clause (optional)
	if p.curTokenIs(token.TOKEN_ORDER) {
		p.nextToken() // consume ORDER
		if !p.curTokenIs(token.TOKEN_BY) {
			return nil, fmt.Errorf("expected BY after ORDER")
		}
		p.nextToken() // consume BY

		// Parse order by columns
		for {
			if !p.isName() {
				return nil, fmt.Errorf("expected column name in ORDER BY, got %v", p.cur.Type)
			}
			orderCol := ast.OrderByClause{Column: p.cur.Literal}
			p.nextToken()

			// Check for ASC/DESC
			if p.curTokenIs(token.TOKEN_ASC) {
				orderCol.Desc = false
				p.nextToken()
			} else if p.curTokenIs(token.TOKEN_DESC) {
				orderCol.Desc = true
				p.nextToken()
			}

			spec.OrderBy = append(spec.OrderBy, orderCol)

			if !p.curTokenIs(token.TOKEN_COMMA) {
				break
			}
			p.nextToken() // consume comma
		}
	}

	// Parse frame specification (optional): ROWS/RANGE BETWEEN ... AND ...
	if p.curTokenIs(token.TOKEN_ROWS) || p.curTokenIs(token.TOKEN_RANGE) {
		if p.curTokenIs(token.TOKEN_ROWS) {
			spec.FrameType = "ROWS"
		} else {
			spec.FrameType = "RANGE"
		}
		p.nextToken() // consume ROWS/RANGE

		// Check for BETWEEN keyword (optional, for full syntax: ROWS BETWEEN ... AND ...)
		if p.curTokenIs(token.TOKEN_BETWEEN) {
			p.nextToken() // consume BETWEEN
		}

		// Parse frame start bound
		frameBound, err := p.parseFrameBound()
		if err != nil {
			return nil, err
		}
		spec.FrameStart = frameBound

		// Check for AND ... (end bound)
		if p.curTokenIs(token.TOKEN_AND) {
			p.nextToken() // consume AND
			endBound, err := p.parseFrameBound()
			if err != nil {
				return nil, err
			}
			spec.FrameEnd = endBound
		}
	}

	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, fmt.Errorf("expected ) to close OVER clause")
	}

	return spec, nil
}

// parseFrameBound parses a frame bound like UNBOUNDED PRECEDING, CURRENT ROW, 5 PRECEDING, etc.
func (p *Parser) parseFrameBound() (string, error) {
	if p.curTokenIs(token.TOKEN_UNBOUNDED) {
		p.nextToken() // consume UNBOUNDED
		if p.curTokenIs(token.TOKEN_PRECEDING) {
			p.nextToken()
			return "UNBOUNDED PRECEDING", nil
		} else if p.curTokenIs(token.TOKEN_FOLLOWING) {
			p.nextToken()
			return "UNBOUNDED FOLLOWING", nil
		}
		return "", fmt.Errorf("expected PRECEDING or FOLLOWING after UNBOUNDED")
	}

	if p.curTokenIs(token.TOKEN_CURRENT) {
		p.nextToken() // consume CURRENT
		if p.curTokenIs(token.TOKEN_ROW) {
			p.nextToken()
			return "CURRENT ROW", nil
		}
		return "", fmt.Errorf("expected ROW after CURRENT")
	}

	if p.curTokenIs(token.TOKEN_INT) {
		n := p.cur.Literal
		p.nextToken()
		if p.curTokenIs(token.TOKEN_PRECEDING) {
			p.nextToken()
			return n + " PRECEDING", nil
		} else if p.curTokenIs(token.TOKEN_FOLLOWING) {
			p.nextToken()
			return n + " FOLLOWING", nil
		}
		return "", fmt.Errorf("expected PRECEDING or FOLLOWING after number")
	}

	return "", fmt.Errorf("invalid frame bound: %v", p.cur.Type)
}

func (p *Parser) parsePrepare() (*ast.PrepareStmt, error) {
	p.nextToken() // consume PREPARE

	if !p.isName() {
		return nil, fmt.Errorf("expected identifier for prepared statement name")
	}
	name := p.cur.Literal
	p.nextToken()

	var types []catalog.DataType
	if p.curTokenIs(token.TOKEN_LPAREN) {
		for !p.curTokenIs(token.TOKEN_RPAREN) {
			p.nextToken()
			t, err := p.parseType()
			if err != nil {
				return nil, err
			}
			types = append(types, t.dataType)
			if !p.curTokenIs(token.TOKEN_COMMA) && !p.curTokenIs(token.TOKEN_RPAREN) {
				return nil, fmt.Errorf("expected , or ), got %q", p.cur.Literal)
			}
		}
		p.nextToken()
	}

	// Optional AS
	if p.curTokenIs(token.TOKEN_AS) {
		p.nextToken()
	}

	// Parse the statement
	stmt, err := p.parseStatement()
	if err != nil {
		return nil, err
	}

	return &ast.PrepareStmt{Name: name, Types: types, Statement: stmt}, nil
}

func (p *Parser) parseExecute() (*ast.ExecuteStmt, error) {
	p.nextToken() // consume EXECUTE

	if !p.isName() {
		return nil, fmt.Errorf("expected identifier for prepared statement name")
	}
	name := p.cur.Literal
	p.nextToken()

	var params []ast.Expression
	if p.curTokenIs(token.TOKEN_LPAREN) {
		p.nextToken() // consume (

		if !p.curTokenIs(token.TOKEN_RPAREN) {
			expr, err := p.ParseExpression()
			if err != nil {
				return nil, err
			}
			params = append(params, expr)

			for p.curTokenIs(token.TOKEN_COMMA) {
				p.nextToken()
				expr, err := p.ParseExpression()
				if err != nil {
					return nil, err
				}
				params = append(params, expr)
			}
		}

		if err := p.expect(token.TOKEN_RPAREN); err != nil {
			return nil, err
		}
	}

	return &ast.ExecuteStmt{Name: name, Params: params}, nil
}

func (p *Parser) parsePlaceholder() (ast.Expression, error) {
	idxStr := p.cur.Literal
	// Strip the leading $
	if len(idxStr) > 0 && idxStr[0] == '$' {
		idxStr = idxStr[1:]
	}
	idx, err := strconv.Atoi(idxStr)
	if err != nil {
		return nil, fmt.Errorf("invalid placeholder index: %s", p.cur.Literal)
	}
	if idx < 1 {
		return nil, fmt.Errorf("placeholder index must be >= 1")
	}
	p.nextToken()
	return &ast.PlaceholderExpr{Index: idx}, nil
}

// parseCreateDatabase parses: CREATE DATABASE [IF NOT EXISTS] name [WITH OWNER = 'owner']
func (p *Parser) parseCreateDatabase() (*ast.CreateDatabaseStmt, error) {
	p.nextToken() // consume DATABASE

	stmt := &ast.CreateDatabaseStmt{}

	// Optional IF NOT EXISTS
	if p.curTokenIs(token.TOKEN_IF) {
		p.nextToken() // consume IF
		if !p.curTokenIs(token.TOKEN_NOT) {
			return nil, fmt.Errorf("expected NOT after IF")
		}
		p.nextToken() // consume NOT
		if err := p.expect(token.TOKEN_EXISTS); err != nil {
			return nil, fmt.Errorf("expected EXISTS after IF NOT")
		}
		stmt.IfNotExists = true
	}

	// Database name
	if !p.isName() {
		return nil, fmt.Errorf("expected database name, got %v", p.cur.Type)
	}
	name, err := p.parseIdentifier()
	if err != nil {
		return nil, err
	}
	stmt.Name = name

	return stmt, p.parseDatabaseOptions(stmt)
}

// parseDropDatabase parses: DROP DATABASE [IF EXISTS] name
func (p *Parser) parseDropDatabase() (*ast.DropDatabaseStmt, error) {
	p.nextToken() // consume DATABASE

	stmt := &ast.DropDatabaseStmt{}

	// Optional IF EXISTS
	if p.curTokenIs(token.TOKEN_IF) {
		p.nextToken() // consume IF
		if err := p.expect(token.TOKEN_EXISTS); err != nil {
			return nil, fmt.Errorf("expected EXISTS after IF")
		}
		stmt.IfExists = true
	}

	// Database name
	if !p.isName() {
		return nil, fmt.Errorf("expected database name, got %v", p.cur.Type)
	}
	name, err := p.parseIdentifier()
	if err != nil {
		return nil, err
	}
	stmt.Name = name

	return stmt, nil
}

// parseUseDatabase parses: USE database_name
func (p *Parser) parseUseDatabase() (*ast.UseDatabaseStmt, error) {
	p.nextToken() // consume USE

	stmt := &ast.UseDatabaseStmt{}

	// Database name
	if !p.isName() {
		return nil, fmt.Errorf("expected database name, got %v", p.cur.Type)
	}
	name, err := p.parseIdentifier()
	if err != nil {
		return nil, err
	}
	stmt.Name = name

	return stmt, nil
}

// parseCreateTrigger parses: CREATE TRIGGER name {BEFORE|AFTER|INSTEAD OF} {INSERT|UPDATE|DELETE}
// ON table [FOR EACH {ROW|STATEMENT}] EXECUTE FUNCTION func_name(args)
func (p *Parser) parseCreateTrigger() (*ast.CreateTriggerStmt, error) {
	p.nextToken() // consume TRIGGER

	stmt := &ast.CreateTriggerStmt{}

	// Optional IF NOT EXISTS
	if p.curTokenIs(token.TOKEN_IF) {
		p.nextToken() // consume IF
		if !p.curTokenIs(token.TOKEN_NOT) {
			return nil, fmt.Errorf("expected NOT after IF")
		}
		p.nextToken() // consume NOT
		if err := p.expect(token.TOKEN_EXISTS); err != nil {
			return nil, fmt.Errorf("expected EXISTS after IF NOT")
		}
		stmt.IfNotExists = true
	}

	// Trigger name
	if !p.isName() {
		return nil, fmt.Errorf("expected trigger name, got %v", p.cur.Type)
	}
	name, err := p.parseIdentifier()
	if err != nil {
		return nil, err
	}
	stmt.Name = name

	// Timing: BEFORE, AFTER, or INSTEAD OF
	switch {
	case p.curTokenIs(token.TOKEN_BEFORE):
		stmt.Timing = ast.TriggerBefore
		p.nextToken()
	case p.curTokenIs(token.TOKEN_AFTER):
		stmt.Timing = ast.TriggerAfter
		p.nextToken()
	case p.curTokenIs(token.TOKEN_INSTEAD):
		p.nextToken() // consume INSTEAD
		if !p.curTokenIs(token.TOKEN_OF) {
			return nil, fmt.Errorf("expected OF after INSTEAD")
		}
		p.nextToken() // consume OF
		stmt.Timing = ast.TriggerInsteadOf
	default:
		return nil, fmt.Errorf("expected BEFORE, AFTER, or INSTEAD OF, got %v", p.cur.Type)
	}

	// Events: INSERT, UPDATE and DELETE, separated by OR
	for {
		var event ast.TriggerEvent
		switch {
		case p.curTokenIs(token.TOKEN_INSERT):
			event = ast.TriggerInsert
		case p.curTokenIs(token.TOKEN_UPDATE):
			event = ast.TriggerUpdate
		case p.curTokenIs(token.TOKEN_DELETE):
			event = ast.TriggerDelete
		default:
			return nil, fmt.Errorf("expected INSERT, UPDATE, or DELETE, got %v", p.cur.Type)
		}
		p.nextToken()
		stmt.Events = append(stmt.Events, event)
		if !p.curTokenIs(token.TOKEN_OR) {
			break
		}
		p.nextToken()
	}
	stmt.Event = stmt.Events[0]
	if p.curTokenIs(token.TOKEN_OF) {
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "UPDATE OF columns is not supported: compare OLD and NEW in WHEN")
	}

	// ON table_name
	if !p.curTokenIs(token.TOKEN_ON) {
		return nil, fmt.Errorf("expected ON after event, got %v", p.cur.Type)
	}
	p.nextToken() // consume ON

	if !p.isName() {
		return nil, fmt.Errorf("expected table name after ON")
	}
	tableName, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	stmt.TableName = tableName

	// Optional: FOR EACH {ROW|STATEMENT}
	// Default to FOR EACH STATEMENT if not specified
	stmt.ForEachRow = false
	if p.curTokenIs(token.TOKEN_FOR) {
		p.nextToken()                       // consume FOR
		if p.curTokenIs(token.TOKEN_EACH) { // which may be left out
			p.nextToken()
		}
		switch {
		case p.curTokenIs(token.TOKEN_ROW):
			stmt.ForEachRow = true
		case !p.curTokenIs(token.TOKEN_STATEMENT):
			return nil, fmt.Errorf("expected ROW or STATEMENT after FOR EACH")
		}
		p.nextToken()
	}
	if p.curTokenIs(token.TOKEN_WHEN) {
		p.nextToken()
		if err := p.expect(token.TOKEN_LPAREN); err != nil {
			return nil, err
		}
		if stmt.When, err = p.ParseExpression(); err != nil {
			return nil, err
		}
		if err := p.expect(token.TOKEN_RPAREN); err != nil {
			return nil, err
		}
	}

	// EXECUTE FUNCTION func_name(args) or EXECUTE PROCEDURE func_name(args)
	if !p.curTokenIs(token.TOKEN_EXECUTE) {
		return nil, fmt.Errorf("expected EXECUTE, got %v", p.cur.Type)
	}
	p.nextToken() // consume EXECUTE

	// Accept either FUNCTION or PROCEDURE (they're synonyms in PostgreSQL)
	// These are now keywords, not identifiers
	if p.curTokenIs(token.TOKEN_FUNCTION) || p.curTokenIs(token.TOKEN_PROCEDURE) {
		p.nextToken()
	} else {
		return nil, fmt.Errorf("expected FUNCTION or PROCEDURE after EXECUTE")
	}

	// Function name
	if !p.isName() {
		return nil, fmt.Errorf("expected function name")
	}
	funcName, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	stmt.FunctionName = funcName

	// Optional parentheses for function args ()
	if p.curTokenIs(token.TOKEN_LPAREN) {
		p.nextToken() // consume (
		if !p.curTokenIs(token.TOKEN_RPAREN) {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "arguments of trigger functions are not supported")
		}
		p.nextToken()
	}

	return stmt, nil
}

// parseDropTrigger parses: DROP TRIGGER [IF EXISTS] name ON table_name
func (p *Parser) parseDropTrigger() (*ast.DropTriggerStmt, error) {
	p.nextToken() // consume TRIGGER

	stmt := &ast.DropTriggerStmt{}

	// Optional IF EXISTS
	if p.curTokenIs(token.TOKEN_IF) {
		p.nextToken() // consume IF
		if err := p.expect(token.TOKEN_EXISTS); err != nil {
			return nil, fmt.Errorf("expected EXISTS after IF")
		}
		stmt.IfExists = true
	}

	// Trigger name
	if !p.isName() {
		return nil, fmt.Errorf("expected trigger name, got %v", p.cur.Type)
	}
	name, err := p.parseIdentifier()
	if err != nil {
		return nil, err
	}
	stmt.Name = name

	// ON table_name
	if !p.curTokenIs(token.TOKEN_ON) {
		return nil, fmt.Errorf("expected ON after trigger name")
	}
	p.nextToken() // consume ON

	if !p.isName() {
		return nil, fmt.Errorf("expected table name after ON")
	}
	tableName, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	stmt.TableName = tableName

	return stmt, nil
}

// ==================== Full-Text Search Parser Functions ====================

// parseTSVectorFunc parses to_tsvector([config,] text).
func (p *Parser) parseTSVectorFunc() (ast.Expression, error) {
	p.nextToken() // consume TO_TSVECTOR

	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, fmt.Errorf("expected '(' after to_tsvector")
	}

	// Parse first argument
	arg1, err := p.ParseExpression()
	if err != nil {
		return nil, err
	}

	result := &ast.TSVectorExpr{}

	if p.curTokenIs(token.TOKEN_COMMA) {
		// Two arguments: config and text
		p.nextToken() // consume comma
		// First arg is config (must be a string literal)
		if lit, ok := arg1.(*ast.LiteralExpr); ok && lit.Value.Type == catalog.TypeText {
			result.Config = lit.Value.Text
		} else {
			return nil, fmt.Errorf("to_tsvector config must be a string literal")
		}
		// Parse text argument
		result.Text, err = p.ParseExpression()
		if err != nil {
			return nil, err
		}
	} else {
		// One argument: just text
		result.Text = arg1
	}

	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, fmt.Errorf("expected ')' after to_tsvector arguments")
	}

	return result, nil
}

// parseTSQueryFunc parses to_tsquery, plainto_tsquery, or websearch_to_tsquery.
func (p *Parser) parseTSQueryFunc() (ast.Expression, error) {
	funcType := p.cur.Type
	p.nextToken() // consume function name

	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, fmt.Errorf("expected '(' after ts query function")
	}

	// Parse first argument
	arg1, err := p.ParseExpression()
	if err != nil {
		return nil, err
	}

	result := &ast.TSQueryExpr{
		PlainText: funcType == token.TOKEN_PLAINTO_TSQUERY,
		WebSearch: funcType == token.TOKEN_WEBSEARCH,
	}

	if p.curTokenIs(token.TOKEN_COMMA) {
		// Two arguments: config and query
		p.nextToken() // consume comma
		if lit, ok := arg1.(*ast.LiteralExpr); ok && lit.Value.Type == catalog.TypeText {
			result.Config = lit.Value.Text
		} else {
			return nil, fmt.Errorf("ts query config must be a string literal")
		}
		result.Query, err = p.ParseExpression()
		if err != nil {
			return nil, err
		}
	} else {
		// One argument: just query
		result.Query = arg1
	}

	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, fmt.Errorf("expected ')' after ts query function arguments")
	}

	return result, nil
}

// parseTSRankFunc parses ts_rank(vector, query [, normalization]).
func (p *Parser) parseTSRankFunc() (ast.Expression, error) {
	p.nextToken() // consume TS_RANK

	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, fmt.Errorf("expected '(' after ts_rank")
	}

	result := &ast.TSRankExpr{}
	var err error

	// Parse vector argument
	result.Vector, err = p.ParseExpression()
	if err != nil {
		return nil, err
	}

	if !p.curTokenIs(token.TOKEN_COMMA) {
		return nil, fmt.Errorf("expected ',' after ts_rank vector argument")
	}
	p.nextToken() // consume comma

	// Parse query argument
	result.Query, err = p.ParseExpression()
	if err != nil {
		return nil, err
	}

	// Optional normalization argument
	if p.curTokenIs(token.TOKEN_COMMA) {
		p.nextToken() // consume comma
		result.Normalization, err = p.ParseExpression()
		if err != nil {
			return nil, err
		}
	}

	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, fmt.Errorf("expected ')' after ts_rank arguments")
	}

	return result, nil
}

// parseTSHeadlineFunc parses ts_headline([config,] text, query [, options]).
func (p *Parser) parseTSHeadlineFunc() (ast.Expression, error) {
	p.nextToken() // consume TS_HEADLINE

	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, fmt.Errorf("expected '(' after ts_headline")
	}

	result := &ast.TSHeadlineExpr{}
	args := make([]ast.Expression, 0, 4)

	// Parse all arguments
	for {
		arg, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		args = append(args, arg)

		if p.curTokenIs(token.TOKEN_COMMA) {
			p.nextToken() // consume comma
		} else {
			break
		}
	}

	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, fmt.Errorf("expected ')' after ts_headline arguments")
	}

	// Determine which arguments are which based on count
	switch len(args) {
	case 2:
		// ts_headline(text, query)
		result.Text = args[0]
		result.Query = args[1]
	case 3:
		// ts_headline(config, text, query) or ts_headline(text, query, options)
		if lit, ok := args[0].(*ast.LiteralExpr); ok && lit.Value.Type == catalog.TypeText {
			// First arg looks like a config
			result.Config = lit.Value.Text
			result.Text = args[1]
			result.Query = args[2]
		} else {
			// First arg is text
			result.Text = args[0]
			result.Query = args[1]
			result.Options = args[2]
		}
	case 4:
		// ts_headline(config, text, query, options)
		if lit, ok := args[0].(*ast.LiteralExpr); ok && lit.Value.Type == catalog.TypeText {
			result.Config = lit.Value.Text
		}
		result.Text = args[1]
		result.Query = args[2]
		result.Options = args[3]
	default:
		return nil, fmt.Errorf("ts_headline requires 2-4 arguments, got %d", len(args))
	}

	return result, nil
}

// parseMatchAgainst parses MySQL-style MATCH(cols) AGAINST(query).
func (p *Parser) parseMatchAgainst() (ast.Expression, error) {
	p.nextToken() // consume MATCH

	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, fmt.Errorf("expected '(' after MATCH")
	}

	result := &ast.MatchAgainstExpr{}
	var err error

	// Parse column list
	for {
		if !p.isName() {
			return nil, fmt.Errorf("expected column name in MATCH")
		}
		col, err := p.parseIdentifier()
		if err != nil {
			return nil, err
		}
		result.Columns = append(result.Columns, col)

		if p.curTokenIs(token.TOKEN_COMMA) {
			p.nextToken() // consume comma
		} else {
			break
		}
	}

	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, fmt.Errorf("expected ')' after MATCH columns")
	}

	// Parse AGAINST
	if !p.curTokenIs(token.TOKEN_AGAINST) {
		return nil, fmt.Errorf("expected AGAINST after MATCH()")
	}
	p.nextToken() // consume AGAINST

	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, fmt.Errorf("expected '(' after AGAINST")
	}

	// Parse query
	result.Query, err = p.ParseExpression()
	if err != nil {
		return nil, err
	}

	// Check for optional modifiers: IN BOOLEAN MODE, WITH QUERY EXPANSION
	if p.curTokenIs(token.TOKEN_IN) {
		p.nextToken() // consume IN
		// Expect BOOLEAN
		if p.cur.Literal == "BOOLEAN" || strings.ToUpper(p.cur.Literal) == "BOOLEAN" {
			p.nextToken() // consume BOOLEAN
			// Expect MODE
			if p.cur.Literal == "MODE" || strings.ToUpper(p.cur.Literal) == "MODE" {
				p.nextToken() // consume MODE
				result.InBoolMode = true
			}
		} else if strings.ToUpper(p.cur.Literal) == "NATURAL" {
			p.nextToken() // consume NATURAL
			// NATURAL LANGUAGE MODE - default, just skip
			if strings.ToUpper(p.cur.Literal) == "LANGUAGE" {
				p.nextToken()
				if strings.ToUpper(p.cur.Literal) == "MODE" {
					p.nextToken()
				}
			}
		}
	}

	if p.curTokenIs(token.TOKEN_WITH) {
		p.nextToken() // consume WITH
		// Expect QUERY EXPANSION
		if strings.ToUpper(p.cur.Literal) == "QUERY" {
			p.nextToken()
			if strings.ToUpper(p.cur.Literal) == "EXPANSION" {
				p.nextToken()
				result.WithExpansion = true
			}
		}
	}

	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, fmt.Errorf("expected ')' after AGAINST query")
	}

	return result, nil
}

// parseCreateFTSIndex parses: CREATE FULLTEXT INDEX [IF NOT EXISTS] name ON table(columns)
func (p *Parser) parseCreateFTSIndex() (*ast.CreateFTSIndexStmt, error) {
	p.nextToken() // consume INDEX

	stmt := &ast.CreateFTSIndexStmt{}

	// Optional IF NOT EXISTS
	if p.curTokenIs(token.TOKEN_IF) {
		p.nextToken() // consume IF
		if !p.curTokenIs(token.TOKEN_NOT) {
			return nil, fmt.Errorf("expected NOT after IF")
		}
		p.nextToken() // consume NOT
		if err := p.expect(token.TOKEN_EXISTS); err != nil {
			return nil, fmt.Errorf("expected EXISTS after IF NOT")
		}
		stmt.IfNotExists = true
	}

	// Index name
	if !p.isName() {
		return nil, fmt.Errorf("expected index name")
	}
	name, err := p.parseIdentifier()
	if err != nil {
		return nil, err
	}
	stmt.IndexName = name

	// ON
	if !p.curTokenIs(token.TOKEN_ON) {
		return nil, fmt.Errorf("expected ON after index name")
	}
	p.nextToken() // consume ON

	// Table name
	if !p.isName() {
		return nil, fmt.Errorf("expected table name after ON")
	}
	tableName, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	stmt.TableName = tableName

	// Column list
	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, fmt.Errorf("expected '(' after table name")
	}

	for {
		if !p.isName() {
			return nil, fmt.Errorf("expected column name")
		}
		col, err := p.parseIdentifier()
		if err != nil {
			return nil, err
		}
		stmt.Columns = append(stmt.Columns, col)

		if p.curTokenIs(token.TOKEN_COMMA) {
			p.nextToken() // consume comma
		} else {
			break
		}
	}

	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, fmt.Errorf("expected ')' after column list")
	}

	return stmt, nil
}

// parsePartitionBy parses PARTITION BY clause.
// Syntax:
//
//	PARTITION BY RANGE (column) (partition_defs)
//	PARTITION BY LIST (column) (partition_defs)
//	PARTITION BY HASH (column) PARTITIONS n
func (p *Parser) parsePartitionBy() (*ast.PartitionSpec, error) {
	if err := p.expect(token.TOKEN_PARTITION); err != nil {
		return nil, err
	}
	if err := p.expect(token.TOKEN_BY); err != nil {
		return nil, fmt.Errorf("expected BY after PARTITION")
	}

	spec := &ast.PartitionSpec{}

	// Parse partition type: RANGE, LIST, or HASH
	switch {
	case p.curTokenIs(token.TOKEN_RANGE):
		spec.Type = ast.PartitionRange
		p.nextToken()
	case p.curTokenIs(token.TOKEN_LIST):
		spec.Type = ast.PartitionList
		p.nextToken()
	case p.curTokenIs(token.TOKEN_HASH):
		spec.Type = ast.PartitionHash
		p.nextToken()
	default:
		return nil, fmt.Errorf("expected RANGE, LIST, or HASH after PARTITION BY, got %v", p.cur.Literal)
	}

	// Parse partition columns
	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, fmt.Errorf("expected '(' after partition type")
	}

	for {
		if !p.isName() {
			return nil, fmt.Errorf("expected column name in partition key")
		}
		col, err := p.parseIdentifier()
		if err != nil {
			return nil, err
		}
		spec.Columns = append(spec.Columns, col)

		if p.curTokenIs(token.TOKEN_COMMA) {
			p.nextToken()
		} else {
			break
		}
	}

	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, fmt.Errorf("expected ')' after partition columns")
	}

	// For HASH partitioning, parse PARTITIONS n
	if spec.Type == ast.PartitionHash {
		if p.curTokenIs(token.TOKEN_PARTITIONS) {
			p.nextToken()
			if !p.curTokenIs(token.TOKEN_INT) {
				return nil, fmt.Errorf("expected number after PARTITIONS")
			}
			n, err := strconv.Atoi(p.cur.Literal)
			if err != nil {
				return nil, fmt.Errorf("invalid partition count: %v", p.cur.Literal)
			}
			spec.NumBuckets = n
			p.nextToken()

			// Auto-generate partition names for HASH
			for i := 0; i < n; i++ {
				spec.Partitions = append(spec.Partitions, ast.PartitionDef{
					Name: fmt.Sprintf("p%d", i),
				})
			}
		} else {
			return nil, fmt.Errorf("HASH partitioning requires PARTITIONS clause")
		}
		return spec, nil
	}

	// For RANGE and LIST, parse partition definitions
	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, fmt.Errorf("expected '(' before partition definitions")
	}

	for {
		partDef, err := p.parsePartitionDef(spec.Type)
		if err != nil {
			return nil, err
		}
		spec.Partitions = append(spec.Partitions, partDef)

		if p.curTokenIs(token.TOKEN_COMMA) {
			p.nextToken()
		} else {
			break
		}
	}

	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, fmt.Errorf("expected ')' after partition definitions")
	}

	return spec, nil
}

// parsePartitionDef parses a single partition definition.
// RANGE: PARTITION name VALUES LESS THAN (value) or PARTITION name VALUES LESS THAN MAXVALUE
// LIST:  PARTITION name VALUES IN (value1, value2, ...)
func (p *Parser) parsePartitionDef(partType ast.PartitionType) (ast.PartitionDef, error) {
	def := ast.PartitionDef{}

	if err := p.expect(token.TOKEN_PARTITION); err != nil {
		return def, fmt.Errorf("expected PARTITION keyword")
	}

	// Partition name
	if !p.isName() {
		return def, fmt.Errorf("expected partition name")
	}
	name, err := p.parseIdentifier()
	if err != nil {
		return def, err
	}
	def.Name = name

	if err := p.expect(token.TOKEN_VALUES); err != nil {
		return def, fmt.Errorf("expected VALUES after partition name")
	}

	switch partType {
	case ast.PartitionRange:
		// VALUES LESS THAN (value) or VALUES LESS THAN MAXVALUE
		if err := p.expect(token.TOKEN_LESS); err != nil {
			return def, fmt.Errorf("expected LESS after VALUES for RANGE partition")
		}
		if err := p.expect(token.TOKEN_THAN); err != nil {
			return def, fmt.Errorf("expected THAN after LESS")
		}

		if p.curTokenIs(token.TOKEN_MAXVALUE) {
			def.Bound.IsMaxValue = true
			p.nextToken()
		} else {
			if err := p.expect(token.TOKEN_LPAREN); err != nil {
				return def, fmt.Errorf("expected '(' or MAXVALUE after LESS THAN")
			}
			expr, err := p.ParseExpression()
			if err != nil {
				return def, fmt.Errorf("error parsing partition bound: %v", err)
			}
			def.Bound.LessThan = expr
			if err := p.expect(token.TOKEN_RPAREN); err != nil {
				return def, fmt.Errorf("expected ')' after partition bound value")
			}
		}

	case ast.PartitionList:
		// VALUES IN (value1, value2, ...)
		if !p.curTokenIs(token.TOKEN_IN) {
			return def, fmt.Errorf("expected IN after VALUES for LIST partition")
		}
		p.nextToken() // consume IN

		if err := p.expect(token.TOKEN_LPAREN); err != nil {
			return def, fmt.Errorf("expected '(' after IN")
		}

		for {
			expr, err := p.ParseExpression()
			if err != nil {
				return def, fmt.Errorf("error parsing list value: %v", err)
			}
			def.Bound.Values = append(def.Bound.Values, expr)

			if p.curTokenIs(token.TOKEN_COMMA) {
				p.nextToken()
			} else {
				break
			}
		}

		if err := p.expect(token.TOKEN_RPAREN); err != nil {
			return def, fmt.Errorf("expected ')' after list values")
		}

	default:
		return def, fmt.Errorf("unexpected partition type in parsePartitionDef")
	}

	return def, nil
}

// parseCall parses CALL procedure_name(args...)
func (p *Parser) parseCall() (*ast.CallStmt, error) {
	p.nextToken() // consume CALL

	stmt := &ast.CallStmt{}

	// Procedure name
	if !p.isIdentifierOrContextualKeyword() {
		return nil, fmt.Errorf("expected procedure name after CALL, got %v", p.cur.Type)
	}
	name, err := p.parseIdentifier()
	if err != nil {
		return nil, err
	}
	stmt.Name = name

	// Arguments (optional parentheses)
	if p.curTokenIs(token.TOKEN_LPAREN) {
		p.nextToken() // consume (

		if !p.curTokenIs(token.TOKEN_RPAREN) {
			for {
				arg, err := p.ParseExpression()
				if err != nil {
					return nil, fmt.Errorf("error parsing CALL argument: %v", err)
				}
				stmt.Args = append(stmt.Args, arg)

				if p.curTokenIs(token.TOKEN_COMMA) {
					p.nextToken()
				} else {
					break
				}
			}
		}

		if err := p.expect(token.TOKEN_RPAREN); err != nil {
			return nil, fmt.Errorf("expected ')' after CALL arguments")
		}
	}

	return stmt, nil
}
