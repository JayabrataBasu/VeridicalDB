package parse

import (
	"fmt"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// CREATE FUNCTION and CREATE PROCEDURE, and the language of their bodies.

func (p *Parser) parseCreateProcedure(orReplace bool) (*ast.CreateProcedureStmt, error) {
	routine, _, err := p.parseRoutine(orReplace, false)
	return &ast.CreateProcedureStmt{Routine: routine}, err
}

func (p *Parser) parseCreateFunction(orReplace bool) (*ast.CreateFunctionStmt, error) {
	routine, returns, err := p.parseRoutine(orReplace, true)
	return &ast.CreateFunctionStmt{Routine: routine, ReturnType: returns}, err
}

// parseRoutine parses {FUNCTION | PROCEDURE} name(params) [RETURNS type], then
// LANGUAGE, AS and other options in any order.
func (p *Parser) parseRoutine(orReplace, function bool) (r ast.Routine, returns catalog.DataType, err error) {
	p.nextToken() // consume FUNCTION or PROCEDURE
	r.OrReplace = orReplace
	if r.IfNotExists, err = p.parseIfExists(true); err != nil {
		return r, returns, err
	}
	if r.Name, err = p.parseTableName(); err != nil {
		return r, returns, err
	}
	if r.Params, err = p.parseProcParams(); err != nil {
		return r, returns, err
	}
	hasReturns := false
	if p.word("RETURNS") {
		if !function {
			return r, returns, fmt.Errorf("a procedure has no RETURNS: use INOUT parameters")
		}
		hasReturns = true
		if p.curTokenIs(token.TOKEN_TABLE) || strings.EqualFold(p.cur.Literal, "SETOF") {
			return r, returns, sqlstate.Errorf(sqlstate.FeatureNotSupported, "functions that return several rows are not supported")
		}
		r.Void = p.is("VOID")
		if returns, err = p.parseReturnType(); err != nil {
			return r, returns, err
		}
	}
	outs := 0
	for _, param := range r.Params {
		if param.Mode != ast.ParamModeIn {
			outs++
			if !hasReturns {
				returns = param.Type
			}
		}
	}
	if function && outs > 1 {
		return r, returns, sqlstate.Errorf(sqlstate.FeatureNotSupported, "functions with more than one OUT parameter are not supported")
	}
	if function && !hasReturns && outs == 0 {
		return r, returns, fmt.Errorf("expected RETURNS after parameters, got %q", p.cur.Literal)
	}

	hasBody := false
	for more := true; more; {
		switch {
		case p.curTokenIs(token.TOKEN_AS):
			p.nextToken()
			if !p.curTokenIs(token.TOKEN_DOLLAR_QUOTE) && !p.curTokenIs(token.TOKEN_STRING) {
				return r, returns, fmt.Errorf("expected the body as a string or $$ ... $$, got %q", p.cur.Literal)
			}
			r.BodyText, hasBody = p.cur.Literal, true
			p.nextToken()
		case p.word("LANGUAGE"):
			r.Language = strings.ToLower(p.cur.Literal)
			if r.Language != "plpgsql" && r.Language != "sql" {
				return r, returns, sqlstate.Errorf(sqlstate.FeatureNotSupported, "language %q is not supported: use plpgsql or sql", p.cur.Literal)
			}
			p.nextToken()
		case p.word("STRICT"):
			r.Strict = true
		case p.word("RETURNS"), p.word("CALLED"): // RETURNS NULL ON NULL INPUT, CALLED ON NULL INPUT
			r.Strict = p.curTokenIs(token.TOKEN_NULL)
			for !p.word("INPUT") {
				if p.curTokenIs(token.TOKEN_EOF) {
					return r, returns, fmt.Errorf("expected ON NULL INPUT")
				}
				p.nextToken()
			}
		case p.word("IMMUTABLE"), p.word("STABLE"), p.word("VOLATILE"), p.word("LEAKPROOF"):
		case p.word("PARALLEL"), p.word("COST"), p.word("ROWS"):
			p.nextToken()
		case p.word("SECURITY"):
			if !p.word("INVOKER") {
				return r, returns, sqlstate.Errorf(sqlstate.FeatureNotSupported, "SECURITY %s is not supported: functions run with the privileges of their caller", strings.ToUpper(p.cur.Literal))
			}
		default:
			more = false
		}
	}
	if !hasBody || r.Language == "" {
		return r, returns, fmt.Errorf("expected AS and LANGUAGE, got %q", p.cur.Literal)
	}
	if r.Language == "plpgsql" {
		r.Body, err = NewParser(r.BodyText).ParsePLBlock()
	} else {
		_, err = ParseBody(r.BodyText)
	}
	if err != nil {
		err = fmt.Errorf("body of %s: %w", r.Name, err)
	}
	return r, returns, err
}

// ParseBody parses the statements of a LANGUAGE sql function.
func ParseBody(text string) ([]ast.Statement, error) {
	var stmts []ast.Statement
	for _, sql := range Split(text) {
		stmt, err := NewParser(sql).Parse()
		if err != nil {
			return nil, err
		}
		stmts = append(stmts, stmt)
	}
	return stmts, nil
}

func (p *Parser) parseReturnType() (catalog.DataType, error) {
	switch {
	case p.word("TRIGGER"):
		return catalog.TypeTrigger, nil
	case p.word("VOID"):
		return catalog.TypeInt32, nil // which is NULL
	}
	t, err := p.parseType()
	return t.dataType, err
}

// parseProcParams parses ([mode] [name] type [DEFAULT expr], ...).
func (p *Parser) parseProcParams() ([]ast.ProcParam, error) {
	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, err
	}
	var params []ast.ProcParam
	for !p.curTokenIs(token.TOKEN_RPAREN) {
		if len(params) > 0 {
			if err := p.expect(token.TOKEN_COMMA); err != nil {
				return nil, err
			}
		}
		param := ast.ProcParam{Mode: ast.ParamModeIn}
		switch {
		case p.word("INOUT"):
			param.Mode = ast.ParamModeInOut
		case p.word("OUT"):
			param.Mode = ast.ParamModeOut
		case p.word("IN"):
			if p.word("OUT") {
				param.Mode = ast.ParamModeInOut
			}
		}
		// A name, unless a type is followed by the end of the parameter.
		switch p.peek.Type {
		case token.TOKEN_COMMA, token.TOKEN_RPAREN, token.TOKEN_LPAREN, token.TOKEN_DEFAULT:
		default:
			var err error
			if param.Name, err = p.parseIdentifier(); err != nil {
				return nil, err
			}
		}
		t, err := p.parseType()
		if err != nil {
			return nil, err
		}
		param.Type = t.dataType
		if p.curTokenIs(token.TOKEN_DEFAULT) || p.curTokenIs(token.TOKEN_COLON_EQ) || p.curTokenIs(token.TOKEN_EQ) {
			p.nextToken()
			if param.Default, err = p.ParseExpression(); err != nil {
				return nil, err
			}
		} else if n := len(params); n > 0 && params[n-1].Default != nil && param.Mode != ast.ParamModeOut {
			return nil, sqlstate.Errorf("42P13", "parameters after one with a default must have defaults too")
		}
		params = append(params, param)
	}
	p.nextToken()
	return params, nil
}

// parseDropRoutine parses DROP {FUNCTION | PROCEDURE} [IF EXISTS] name[(types)]
// [CASCADE | RESTRICT].
func (p *Parser) parseDropRoutine() (ast.Statement, error) {
	function := p.curTokenIs(token.TOKEN_FUNCTION)
	p.nextToken()
	ifExists, err := p.parseIfExists(false)
	if err != nil {
		return nil, err
	}
	name, err := p.parseTableName()
	if err != nil {
		return nil, err
	}
	if p.curTokenIs(token.TOKEN_LPAREN) {
		if _, err := p.parseProcParams(); err != nil {
			return nil, err
		}
	}
	if !p.word("RESTRICT") {
		p.word("CASCADE")
	}
	if function {
		return &ast.DropFunctionStmt{Name: name, IfExists: ifExists}, nil
	}
	return &ast.DropProcedureStmt{Name: name, IfExists: ifExists}, nil
}

// ParsePLBlock parses the body of a plpgsql function.
func (p *Parser) ParsePLBlock() (*ast.PLBlock, error) {
	label, err := p.parsePLLabel()
	if err != nil {
		return nil, err
	}
	block, err := p.parsePLBlock(label)
	if err != nil {
		return nil, err
	}
	if p.curTokenIs(token.TOKEN_SEMICOLON) {
		p.nextToken()
	}
	if !p.curTokenIs(token.TOKEN_EOF) {
		return nil, fmt.Errorf("unexpected %q after END", p.cur.Literal)
	}
	return block, nil
}

// parsePLLabel parses an optional <<label>>.
func (p *Parser) parsePLLabel() (string, error) {
	if !p.curTokenIs(token.TOKEN_SHIFT_LEFT) {
		return "", nil
	}
	p.nextToken()
	label, err := p.parseIdentifier()
	if err != nil {
		return "", err
	}
	return label, p.expect(token.TOKEN_SHIFT_RIGHT)
}

// parsePLBlock parses [DECLARE ...] BEGIN ... END, but not the semicolon.
func (p *Parser) parsePLBlock(label string) (*ast.PLBlock, error) {
	block := &ast.PLBlock{Label: label}
	var err error
	for p.word("DECLARE") {
		for !p.curTokenIs(token.TOKEN_BEGIN) && !strings.EqualFold(p.cur.Literal, "DECLARE") {
			decl, err := p.parsePLDeclaration()
			if err != nil {
				return nil, err
			}
			block.Declarations = append(block.Declarations, decl)
		}
	}
	if err := p.expect(token.TOKEN_BEGIN); err != nil {
		return nil, err
	}
	if block.Statements, err = p.parsePLStatements("END", "EXCEPTION"); err != nil {
		return nil, err
	}
	if p.word("EXCEPTION") {
		for p.word("WHEN") {
			var handler ast.PLExceptionHandler
			for {
				if p.word("SQLSTATE") {
					handler.Exceptions = append(handler.Exceptions, p.cur.Literal)
					if err := p.expect(token.TOKEN_STRING); err != nil {
						return nil, err
					}
				} else {
					name, err := p.parseIdentifier()
					if err != nil {
						return nil, err
					}
					handler.Exceptions = append(handler.Exceptions, strings.ToLower(name))
				}
				if !p.word("OR") {
					break
				}
			}
			if err := p.expect(token.TOKEN_THEN); err != nil {
				return nil, err
			}
			if handler.Statements, err = p.parsePLStatements("WHEN", "END"); err != nil {
				return nil, err
			}
			block.ExceptionHandlers = append(block.ExceptionHandlers, handler)
		}
	}
	if err := p.expect(token.TOKEN_END); err != nil {
		return nil, err
	}
	if label != "" {
		p.word(label)
	}
	return block, nil
}

func (p *Parser) parsePLDeclaration() (decl ast.PLVarDecl, err error) {
	if decl.Name, err = p.parseIdentifier(); err != nil {
		return decl, err
	}
	decl.Constant = p.word("CONSTANT")
	switch {
	case p.word("RECORD"):
		decl.Record = true
	case p.peek.Type == token.TOKEN_PERCENT || p.peek.Literal == ".":
		if decl.Like, err = p.parseIdentifier(); err != nil {
			return decl, err
		}
		if p.cur.Literal == "." {
			p.nextToken()
			column, err := p.parseIdentifier()
			if err != nil {
				return decl, err
			}
			decl.Like += "." + column
		}
		if err := p.expect(token.TOKEN_PERCENT); err != nil {
			return decl, err
		}
		if p.word("ROWTYPE") {
			decl.Record = true
		} else if !p.word("TYPE") {
			return decl, fmt.Errorf("expected TYPE or ROWTYPE, got %q", p.cur.Literal)
		}
	default:
		t, err := p.parseType()
		if err != nil {
			return decl, fmt.Errorf("variable %s: %w", decl.Name, err)
		}
		decl.Type, decl.Length = t.dataType, t.length
		if t.array {
			decl.Type, decl.Length = catalog.TypeText, 0
		}
	}
	if p.word("NOT") {
		if err := p.expect(token.TOKEN_NULL); err != nil {
			return decl, err
		}
		decl.NotNull = true
	}
	if p.curTokenIs(token.TOKEN_DEFAULT) || p.curTokenIs(token.TOKEN_COLON_EQ) || p.curTokenIs(token.TOKEN_EQ) {
		p.nextToken()
		if decl.Default, err = p.ParseExpression(); err != nil {
			return decl, err
		}
	}
	return decl, p.expect(token.TOKEN_SEMICOLON)
}

// parsePLStatements parses statements up to one of some words, which it leaves.
func (p *Parser) parsePLStatements(until ...string) ([]ast.PLStatement, error) {
	var stmts []ast.PLStatement
	for {
		for _, word := range until {
			if p.isWord() && !p.cur.Quoted && strings.EqualFold(p.cur.Literal, word) {
				return stmts, nil
			}
		}
		if p.curTokenIs(token.TOKEN_EOF) {
			return nil, fmt.Errorf("expected %s, got the end of the body", strings.Join(until, " or "))
		}
		stmt, err := p.parsePLStatement()
		if err != nil {
			return nil, err
		}
		if !p.curTokenIs(token.TOKEN_SEMICOLON) {
			return nil, fmt.Errorf("expected a semicolon, got %q at position %d", p.cur.Literal, p.cur.Pos)
		}
		p.nextToken()
		if stmt != nil {
			stmts = append(stmts, stmt)
		}
	}
}

// parsePLStatement parses a statement, but not its semicolon. It returns nil
// for NULL, which does nothing.
func (p *Parser) parsePLStatement() (ast.PLStatement, error) {
	defer p.leave()
	if err := p.enter(); err != nil {
		return nil, err
	}
	label, err := p.parsePLLabel()
	if err != nil {
		return nil, err
	}
	if p.isWord() && (p.peek.Type == token.TOKEN_COLON_EQ || p.peek.Type == token.TOKEN_EQ || p.peek.Literal == ".") {
		return p.parsePLAssign()
	}
	switch p.cur.Type {
	case token.TOKEN_BEGIN, token.TOKEN_DECLARE:
		return p.parsePLBlock(label)
	case token.TOKEN_LOOP, token.TOKEN_WHILE, token.TOKEN_FOR:
		return p.parsePLLoop(label)
	case token.TOKEN_SELECT, token.TOKEN_INSERT, token.TOKEN_UPDATE, token.TOKEN_DELETE, token.TOKEN_WITH, token.TOKEN_MERGE,
		token.TOKEN_CREATE, token.TOKEN_DROP, token.TOKEN_ALTER, token.TOKEN_TRUNCATE, token.TOKEN_CALL:
		return p.parsePLSQL()
	}
	switch {
	case p.word("NULL"):
		return nil, nil
	case p.word("IF"):
		return p.parsePLIf()
	case p.word("CASE"):
		return p.parsePLCase()
	case p.word("EXIT"):
		return p.parsePLExit(false)
	case p.word("CONTINUE"):
		return p.parsePLExit(true)
	case p.word("RETURN"):
		stmt := &ast.PLReturn{}
		if p.curTokenIs(token.TOKEN_SEMICOLON) {
			return stmt, nil
		}
		if w := strings.ToUpper(p.cur.Literal); p.isWord() && (w == "QUERY" || w == "NEXT") {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "RETURN %s is not supported", w)
		}
		stmt.Value, err = p.ParseExpression()
		return stmt, err
	case p.word("RAISE"):
		return p.parsePLRaise()
	case strings.EqualFold(p.cur.Literal, "PERFORM"): // SELECT without a use for the result
		p.cur.Type, p.cur.Literal = token.TOKEN_SELECT, "SELECT"
		return p.parsePLSQL()
	case p.word("EXECUTE"):
		stmt := &ast.PLSQL{}
		if stmt.Dynamic, err = p.ParseExpression(); err != nil {
			return nil, err
		}
		p.into = stmt
		err = p.parseInto()
		p.into = nil
		if err == nil && p.word("USING") {
			for {
				x, err := p.ParseExpression()
				if err != nil {
					return nil, err
				}
				stmt.Using = append(stmt.Using, x)
				if !p.curTokenIs(token.TOKEN_COMMA) {
					break
				}
				p.nextToken()
			}
		}
		return stmt, err
	}
	return nil, fmt.Errorf("unexpected %q at position %d in the body of a function", p.cur.Literal, p.cur.Pos)
}

func (p *Parser) parsePLAssign() (ast.PLStatement, error) {
	name, err := p.parsePLTarget()
	if err != nil {
		return nil, err
	}
	if !p.curTokenIs(token.TOKEN_COLON_EQ) && !p.curTokenIs(token.TOKEN_EQ) {
		return nil, fmt.Errorf("expected := after %s, got %q", name, p.cur.Literal)
	}
	p.nextToken()
	value, err := p.ParseExpression()
	return &ast.PLAssign{Variable: name, Value: value}, err
}

// parsePLTarget parses the name of a variable or of a record's column.
func (p *Parser) parsePLTarget() (string, error) {
	name, err := p.parseIdentifier()
	if err != nil || p.cur.Literal != "." {
		return name, err
	}
	p.nextToken()
	column, err := p.parseIdentifier()
	return name + "." + column, err
}

// parseInto parses INTO [STRICT] variables of a statement in a function.
func (p *Parser) parseInto() error {
	if p.into == nil || !p.curTokenIs(token.TOKEN_INTO) {
		return nil
	}
	p.nextToken()
	stmt := p.into
	p.into = nil
	if p.peek.Type != token.TOKEN_COMMA {
		stmt.Strict = p.word("STRICT")
	}
	for {
		name, err := p.parsePLTarget()
		if err != nil {
			return err
		}
		stmt.Into = append(stmt.Into, name)
		if !p.curTokenIs(token.TOKEN_COMMA) {
			return nil
		}
		p.nextToken()
	}
}

func (p *Parser) parsePLSQL() (ast.PLStatement, error) {
	stmt := &ast.PLSQL{}
	p.into = stmt
	var err error
	stmt.Statement, err = p.parseStatement()
	if err == nil {
		err = p.parseInto() // which may also come last
	}
	p.into = nil
	return stmt, err
}

func (p *Parser) parsePLIf() (ast.PLStatement, error) {
	stmt := &ast.PLIf{}
	for {
		var branch ast.PLBranch
		var err error
		if branch.Condition, err = p.ParseExpression(); err != nil {
			return nil, err
		}
		if err := p.expect(token.TOKEN_THEN); err != nil {
			return nil, err
		}
		if branch.Then, err = p.parsePLStatements("ELSIF", "ELSEIF", "ELSE", "END"); err != nil {
			return nil, err
		}
		stmt.Branches = append(stmt.Branches, branch)
		if !p.word("ELSIF") && !p.word("ELSEIF") {
			break
		}
	}
	return stmt, p.parsePLElse(stmt, "IF")
}

// parsePLCase parses CASE [value] WHEN ... END CASE as an IF.
func (p *Parser) parsePLCase() (ast.PLStatement, error) {
	stmt := &ast.PLIf{NoElse: true}
	var value ast.Expression
	var err error
	if !p.curTokenIs(token.TOKEN_WHEN) {
		if value, err = p.ParseExpression(); err != nil {
			return nil, err
		}
	}
	for p.word("WHEN") {
		var branch ast.PLBranch
		for {
			x, err := p.ParseExpression()
			if err != nil {
				return nil, err
			}
			if value != nil {
				x = &ast.BinaryExpr{Left: value, Op: token.TOKEN_EQ, Right: x}
			}
			if branch.Condition != nil {
				x = &ast.BinaryExpr{Left: branch.Condition, Op: token.TOKEN_OR, Right: x}
			}
			branch.Condition = x
			if !p.curTokenIs(token.TOKEN_COMMA) {
				break
			}
			p.nextToken()
		}
		if err := p.expect(token.TOKEN_THEN); err != nil {
			return nil, err
		}
		if branch.Then, err = p.parsePLStatements("WHEN", "ELSE", "END"); err != nil {
			return nil, err
		}
		stmt.Branches = append(stmt.Branches, branch)
	}
	return stmt, p.parsePLElse(stmt, "CASE")
}

// parsePLElse parses [ELSE statements] END word.
func (p *Parser) parsePLElse(stmt *ast.PLIf, word string) error {
	if p.word("ELSE") {
		stmt.NoElse = false
		var err error
		if stmt.Else, err = p.parsePLStatements("END"); err != nil {
			return err
		}
	}
	if err := p.expect(token.TOKEN_END); err != nil {
		return err
	}
	if !p.word(word) {
		return fmt.Errorf("expected END %s, got %q", word, p.cur.Literal)
	}
	return nil
}

func (p *Parser) parsePLLoop(label string) (ast.PLStatement, error) {
	stmt := &ast.PLLoop{Label: label}
	var err error
	switch {
	case p.word("WHILE"):
		stmt.While, err = p.ParseExpression()
	case p.word("FOR"):
		err = p.parsePLFor(stmt)
	}
	if err != nil {
		return nil, err
	}
	if err := p.expect(token.TOKEN_LOOP); err != nil {
		return nil, err
	}
	if stmt.Body, err = p.parsePLStatements("END"); err != nil {
		return nil, err
	}
	p.nextToken() // consume END
	if err := p.expect(token.TOKEN_LOOP); err != nil {
		return nil, err
	}
	if label != "" {
		p.word(label)
	}
	return stmt, nil
}

// parsePLFor parses variable IN {[REVERSE] lower..upper [BY step] | query}.
func (p *Parser) parsePLFor(stmt *ast.PLLoop) (err error) {
	if stmt.Variable, err = p.parseIdentifier(); err != nil {
		return err
	}
	if err := p.expect(token.TOKEN_IN); err != nil {
		return err
	}
	query := p.curTokenIs(token.TOKEN_SELECT) || p.curTokenIs(token.TOKEN_WITH) || p.curTokenIs(token.TOKEN_VALUES)
	if p.curTokenIs(token.TOKEN_LPAREN) && (p.peek.Type == token.TOKEN_SELECT || p.peek.Type == token.TOKEN_WITH) {
		query = true
	}
	if query {
		stmt.Query, err = p.parseStatement()
		return err
	}
	if p.word("EXECUTE") {
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "FOR ... IN EXECUTE is not supported")
	}
	stmt.Reverse = p.word("REVERSE")
	if stmt.Lower, err = p.parseConcatExpr(); err != nil {
		return err
	}
	if p.cur.Literal != ".." {
		return fmt.Errorf("expected .. after the first bound of FOR, got %q", p.cur.Literal)
	}
	p.nextToken()
	if stmt.Upper, err = p.parseConcatExpr(); err != nil {
		return err
	}
	if p.word("BY") {
		stmt.By, err = p.parseConcatExpr()
	}
	return err
}

func (p *Parser) parsePLExit(isContinue bool) (ast.PLStatement, error) {
	stmt := &ast.PLExit{Continue: isContinue}
	var err error
	if !p.curTokenIs(token.TOKEN_WHEN) && !p.curTokenIs(token.TOKEN_SEMICOLON) {
		if stmt.Label, err = p.parseIdentifier(); err != nil {
			return nil, err
		}
	}
	if p.word("WHEN") {
		stmt.Condition, err = p.ParseExpression()
	}
	return stmt, err
}

func (p *Parser) parsePLRaise() (ast.PLStatement, error) {
	stmt := &ast.PLRaise{}
	if p.curTokenIs(token.TOKEN_SEMICOLON) {
		return stmt, nil
	}
	stmt.Level = "EXCEPTION"
	for _, level := range []string{"EXCEPTION", "DEBUG", "LOG", "INFO", "NOTICE", "WARNING"} {
		if p.word(level) {
			stmt.Level = level
			break
		}
	}
	if !p.curTokenIs(token.TOKEN_STRING) {
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "RAISE needs a message, got %q", p.cur.Literal)
	}
	stmt.Message = p.cur.Literal
	p.nextToken()
	for p.curTokenIs(token.TOKEN_COMMA) {
		p.nextToken()
		arg, err := p.ParseExpression()
		if err != nil {
			return nil, err
		}
		stmt.Args = append(stmt.Args, arg)
	}
	if n := strings.Count(strings.ReplaceAll(stmt.Message, "%%", ""), "%"); n != len(stmt.Args) {
		return nil, fmt.Errorf("RAISE has %d parameters for %d placeholders", len(stmt.Args), n)
	}
	if p.word("USING") {
		for {
			option := strings.ToUpper(p.cur.Literal)
			p.nextToken()
			if !p.curTokenIs(token.TOKEN_COLON_EQ) {
				if err := p.expect(token.TOKEN_EQ); err != nil {
					return nil, err
				}
			} else {
				p.nextToken()
			}
			value, err := p.parseConcatExpr()
			if err != nil {
				return nil, err
			}
			switch option {
			case "ERRCODE":
				stmt.Code = value
			case "HINT", "DETAIL", "COLUMN", "CONSTRAINT", "TABLE", "SCHEMA", "DATATYPE": // not sent to clients
			default:
				return nil, fmt.Errorf("unknown option of RAISE: %s", option)
			}
			if !p.curTokenIs(token.TOKEN_COMMA) {
				break
			}
			p.nextToken()
		}
	}
	return stmt, nil
}
