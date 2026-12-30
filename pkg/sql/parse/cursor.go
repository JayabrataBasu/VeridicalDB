package parse

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Statements about cursors, locks and owners, which tools such as pg_dump send.

// parseDeclareCursor parses:
// DECLARE name [[NO] SCROLL] CURSOR [{WITH | WITHOUT} HOLD] FOR query
func (p *Parser) parseDeclareCursor() (ast.Statement, error) {
	p.nextToken()
	stmt := &ast.DeclareCursorStmt{}
	var err error
	if stmt.Name, err = p.parseIdentifier(); err != nil {
		return nil, err
	}
	for !p.word("CURSOR") {
		switch {
		case p.word("NO"):
			if !p.word("SCROLL") {
				return nil, fmt.Errorf("expected SCROLL after NO, got %q", p.cur.Literal)
			}
		case p.word("INSENSITIVE"), p.word("ASENSITIVE"):
		case p.word("SCROLL"):
			return nil, notSupported("SCROLL cursors are")
		case p.word("BINARY"):
			return nil, notSupported("BINARY cursors are")
		default:
			return nil, fmt.Errorf("expected CURSOR, got %q", p.cur.Literal)
		}
	}
	if with := p.curTokenIs(token.TOKEN_WITH); with || p.is("WITHOUT") {
		p.nextToken()
		if !p.word("HOLD") {
			return nil, fmt.Errorf("expected HOLD, got %q", p.cur.Literal)
		}
		stmt.Hold = with
	}
	if !p.word("FOR") {
		return nil, fmt.Errorf("expected FOR, got %q", p.cur.Literal)
	}
	if !p.atQuery() && !p.curTokenIs(token.TOKEN_LPAREN) {
		return nil, fmt.Errorf("expected a query after FOR, got %q", p.cur.Literal)
	}
	stmt.Query, err = p.parseQuery()
	return stmt, err
}

// is reports whether the current token is an unquoted word.
func (p *Parser) is(word string) bool {
	return p.isWord() && !p.cur.Quoted && strings.EqualFold(p.cur.Literal, word)
}

// parseFetch parses: FETCH [NEXT | [FORWARD] [count | ALL]] [FROM | IN] name
func (p *Parser) parseFetch() (ast.Statement, error) {
	p.nextToken()
	stmt := &ast.FetchStmt{Count: 1}
	for _, other := range []string{"BACKWARD", "PRIOR", "FIRST", "LAST", "ABSOLUTE", "RELATIVE"} {
		if p.is(other) && p.peek.Type != token.TOKEN_EOF && p.peek.Type != token.TOKEN_SEMICOLON {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "FETCH %s is not supported: cursors only move forward", other)
		}
	}
	if !p.word("NEXT") {
		p.word("FORWARD")
		if p.curTokenIs(token.TOKEN_ALL) {
			p.nextToken()
			stmt.Count = -1
		} else if n, err := strconv.ParseInt(p.cur.Literal, 10, 64); err == nil && !p.cur.Quoted {
			if n < 1 {
				return nil, fmt.Errorf("FETCH needs a positive number, got %d", n)
			}
			p.nextToken()
			stmt.Count = n
		}
	}
	if p.curTokenIs(token.TOKEN_FROM) || p.curTokenIs(token.TOKEN_IN) {
		p.nextToken()
	}
	var err error
	stmt.Name, err = p.parseIdentifier()
	return stmt, err
}

// parseClose parses: CLOSE {name | ALL}
func (p *Parser) parseClose() (ast.Statement, error) {
	p.nextToken()
	if p.curTokenIs(token.TOKEN_ALL) {
		p.nextToken()
		return &ast.CloseCursorStmt{}, nil
	}
	name, err := p.parseIdentifier()
	return &ast.CloseCursorStmt{Name: name}, err
}

// parseLock parses: LOCK [TABLE] [ONLY] name, ... [IN mode MODE] [NOWAIT]
func (p *Parser) parseLock() (ast.Statement, error) {
	p.nextToken()
	if p.curTokenIs(token.TOKEN_TABLE) {
		p.nextToken()
	}
	stmt := &ast.LockTableStmt{Mode: "ACCESS EXCLUSIVE"}
	for {
		p.word("ONLY")
		name, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		stmt.Tables = append(stmt.Tables, name)
		if !p.curTokenIs(token.TOKEN_COMMA) {
			break
		}
		p.nextToken()
	}
	if p.curTokenIs(token.TOKEN_IN) {
		p.nextToken()
		var mode []string
		for !p.word("MODE") {
			if !p.isWord() {
				return nil, fmt.Errorf("expected MODE, got %q", p.cur.Literal)
			}
			mode = append(mode, strings.ToUpper(p.cur.Literal))
			p.nextToken()
		}
		stmt.Mode = strings.Join(mode, " ")
	}
	p.word("NOWAIT")
	return stmt, nil
}

// parseAlterOwner parses what comes after ALTER for the kinds of objects of
// which only the owner can be changed: kind name[(types)] OWNER TO user.
func (p *Parser) parseAlterOwner(kind string) (ast.Statement, error) {
	stmt := &ast.AlterOwnerStmt{Kind: kind}
	var err error
	if kind == "DATABASE" {
		stmt.Name, err = p.parseIdentifier()
	} else {
		stmt.Name, err = p.parseTableName()
	}
	if err != nil {
		return nil, err
	}
	if (kind == "FUNCTION" || kind == "PROCEDURE") && p.curTokenIs(token.TOKEN_LPAREN) {
		if _, err := p.parseProcParams(); err != nil {
			return nil, err
		}
	}
	if !p.is("OWNER") {
		return nil, notSupported("ALTER %s can only change the owner, and anything else is", kind)
	}
	return stmt, p.parseOwnerTo(stmt)
}

func (p *Parser) parseOwnerTo(stmt *ast.AlterOwnerStmt) (err error) {
	p.nextToken() // consume OWNER
	if err := p.expect(token.TOKEN_TO); err != nil {
		return err
	}
	if p.is("CURRENT_USER") || p.is("SESSION_USER") || p.is("CURRENT_ROLE") {
		p.nextToken()
		return nil // no name: the current user
	}
	stmt.Owner, err = p.parseIdentifier()
	return err
}

// parseDatabaseOptions parses the options of CREATE DATABASE. Only the owner has
// an effect; the others must be what every database has.
func (p *Parser) parseDatabaseOptions(stmt *ast.CreateDatabaseStmt) error {
	if p.curTokenIs(token.TOKEN_WITH) {
		p.nextToken()
	}
	for p.isWord() {
		option := strings.ToUpper(p.cur.Literal)
		p.nextToken()
		if option == "CONNECTION" {
			if !p.curTokenIs(token.TOKEN_LIMIT) {
				return fmt.Errorf("expected LIMIT, got %q", p.cur.Literal)
			}
			p.nextToken()
		}
		if p.curTokenIs(token.TOKEN_EQ) {
			p.nextToken()
		}
		value := p.cur.Literal
		if value == "-" {
			p.nextToken()
			value += p.cur.Literal
		}
		if value == "" || p.curTokenIs(token.TOKEN_EOF) {
			return fmt.Errorf("expected a value for %s", option)
		}
		p.nextToken()
		lower, allowed := strings.ToLower(value), []string(nil)
		switch option {
		case "OWNER":
			stmt.Owner = value
		case "TEMPLATE":
			allowed = []string{"template0", "template1", "default"}
		case "ENCODING":
			allowed = []string{"UTF8", "utf-8", "unicode", "default"}
		case "LOCALE", "LC_COLLATE", "LC_CTYPE":
			allowed = []string{"C", "posix", "c.utf-8", "c.utf8", "default"}
		case "LOCALE_PROVIDER":
			allowed = []string{"libc", "builtin"}
		case "BUILTIN_LOCALE":
			allowed = []string{"C", "c.utf-8"}
		case "TABLESPACE":
			allowed = []string{"pg_default", "default"}
		case "CONNECTION":
			allowed = []string{"-1"}
		case "ALLOW_CONNECTIONS":
			allowed = []string{"true"}
		case "IS_TEMPLATE":
			allowed = []string{"false"}
		case "STRATEGY", "COLLATION_VERSION":
		default:
			return fmt.Errorf("unknown option of CREATE DATABASE: %s", option)
		}
		ok := allowed == nil
		for _, a := range allowed {
			ok = ok || strings.EqualFold(a, lower)
		}
		if !ok {
			return sqlstate.Errorf(sqlstate.FeatureNotSupported, "%s %q is not supported: it is always %s", option, value, allowed[0])
		}
	}
	return nil
}

// Name is where the name of a table or function stands in a query, without a
// schema.
type Name struct {
	Pos, End int
	Function bool
}

// Names finds the names of tables and functions in a query or, if there is no
// SELECT, an expression. Those that a WITH clause defines are left out.
func Names(sql string) ([]Name, error) {
	p := NewParser(sql)
	var err error
	if p.atQuery() || p.curTokenIs(token.TOKEN_LPAREN) && p.peek.Type == token.TOKEN_SELECT {
		_, err = p.parseQuery()
	} else {
		_, err = p.ParseExpression()
	}
	return p.names, err
}

// noteName remembers the current token as a name, unless a schema precedes it.
func (p *Parser) noteName(function bool) {
	if p.peek.Literal == "." && p.peek.Type == token.TOKEN_ILLEGAL {
		return
	}
	if !function {
		for _, cte := range p.ctes {
			if strings.EqualFold(cte, p.cur.Literal) {
				return
			}
		}
	}
	end := p.cur.Pos + len(p.cur.Literal)
	if p.cur.Quoted {
		end += 2 + strings.Count(p.cur.Literal, `"`)
	}
	p.names = append(p.names, Name{p.cur.Pos, end, function})
}
