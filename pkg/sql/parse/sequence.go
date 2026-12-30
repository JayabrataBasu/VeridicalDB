package parse

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
)

func (p *Parser) parseSignedInt() (*int64, error) {
	text := p.cur.Literal
	if text == "-" || text == "+" {
		p.nextToken()
		text += p.cur.Literal
	}
	n, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("expected an integer, got %q", text)
	}
	p.nextToken()
	return &n, nil
}

// parseSequenceOptions parses the options of CREATE and ALTER SEQUENCE, and of
// identity columns.
func (p *Parser) parseSequenceOptions() (o ast.SequenceOptions, err error) {
	for err == nil && !p.curTokenIs(token.TOKEN_EOF) && !p.curTokenIs(token.TOKEN_SEMICOLON) && !p.curTokenIs(token.TOKEN_RPAREN) {
		option := strings.ToUpper(p.cur.Literal)
		p.nextToken()
		switch option {
		case "SEQUENCE": // NAME name, of an identity column: always the usual one
			if !p.word("NAME") {
				return o, fmt.Errorf("expected NAME, got %q", p.cur.Literal)
			}
			_, err = p.parseTableName()
		case "AS":
			t, typeErr := p.parseType()
			o.Type, o.Small, err = t.dataType, t.length == catalog.SmallInt, typeErr
		case "START":
			if p.curTokenIs(token.TOKEN_WITH) {
				p.nextToken()
			}
			o.Start, err = p.parseSignedInt()
		case "RESTART":
			o.Restart = true
			if p.curTokenIs(token.TOKEN_WITH) {
				p.nextToken()
			} else if _, notNumber := strconv.Atoi(p.cur.Literal); notNumber != nil {
				break
			}
			o.RestartWith, err = p.parseSignedInt()
		case "INCREMENT":
			if p.curTokenIs(token.TOKEN_BY) {
				p.nextToken()
			}
			o.Increment, err = p.parseSignedInt()
		case "MINVALUE":
			o.Min, err = p.parseSignedInt()
		case "MAXVALUE":
			o.Max, err = p.parseSignedInt()
		case "CACHE": // which only makes PostgreSQL faster
			_, err = p.parseSignedInt()
		case "CYCLE":
			cycle := true
			o.Cycle = &cycle
		case "NO":
			switch {
			case p.word("CYCLE"):
				cycle := false
				o.Cycle = &cycle
			case p.word("MINVALUE"):
				o.NoMin = true
			case p.word("MAXVALUE"):
				o.NoMax = true
			default:
				return o, fmt.Errorf("expected MINVALUE, MAXVALUE or CYCLE after NO, got %q", p.cur.Literal)
			}
		case "OWNED":
			if err = p.expect(token.TOKEN_BY); err != nil {
				return o, err
			}
			o.Owned = true
			var parts []string
			for {
				part, err := p.parseIdentifier()
				if err != nil {
					return o, err
				}
				parts = append(parts, part)
				if p.cur.Literal != "." {
					break
				}
				p.nextToken()
			}
			if len(parts) == 1 && strings.EqualFold(parts[0], "NONE") {
				break
			}
			if len(parts) == 3 && strings.EqualFold(parts[0], "public") {
				parts = parts[1:]
			}
			if len(parts) != 2 {
				return o, fmt.Errorf("expected OWNED BY table.column or NONE")
			}
			o.OwnerTable, o.OwnerColumn = parts[0], parts[1]
		default:
			return o, notSupported("the sequence option %s is", option)
		}
	}
	return o, err
}

// parseCreateSequence parses: CREATE SEQUENCE [IF NOT EXISTS] name [option ...]
func (p *Parser) parseCreateSequence() (ast.Statement, error) {
	stmt := &ast.CreateSequenceStmt{}
	var err error
	if stmt.IfNotExists, err = p.parseIfExists(true); err != nil {
		return nil, err
	}
	if stmt.Name, err = p.parseTableName(); err != nil {
		return nil, err
	}
	stmt.Options, err = p.parseSequenceOptions()
	return stmt, err
}

// parseAlterSequence parses: ALTER SEQUENCE [IF EXISTS] name option ...
func (p *Parser) parseAlterSequence() (ast.Statement, error) {
	stmt := &ast.AlterSequenceStmt{}
	var err error
	if stmt.IfExists, err = p.parseIfExists(false); err != nil {
		return nil, err
	}
	if stmt.Name, err = p.parseTableName(); err != nil {
		return nil, err
	}
	if p.is("OWNER") {
		owner := &ast.AlterOwnerStmt{Kind: "SEQUENCE", Name: stmt.Name}
		return owner, p.parseOwnerTo(owner)
	}
	stmt.Options, err = p.parseSequenceOptions()
	return stmt, err
}

// parseDropSequence parses: DROP SEQUENCE [IF EXISTS] name, ... [RESTRICT]
func (p *Parser) parseDropSequence() (ast.Statement, error) {
	stmt := &ast.DropSequenceStmt{}
	var err error
	if stmt.IfExists, err = p.parseIfExists(false); err != nil {
		return nil, err
	}
	for {
		name, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		stmt.Names = append(stmt.Names, name)
		if !p.curTokenIs(token.TOKEN_COMMA) {
			break
		}
		p.nextToken()
	}
	if p.word("CASCADE") {
		return nil, notSupported("DROP SEQUENCE ... CASCADE is")
	}
	p.word("RESTRICT")
	return stmt, nil
}
