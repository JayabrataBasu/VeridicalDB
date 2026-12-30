package parse

import (
	"fmt"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
)

// parseInsert parses: INSERT INTO table [AS alias] [(columns)] {VALUES (...), ... |
// DEFAULT VALUES | query} [ON CONFLICT ...] [RETURNING ...]
func (p *Parser) parseInsert() (*ast.InsertStmt, error) {
	stmt := &ast.InsertStmt{}
	p.nextToken() // consume INSERT
	if err := p.expect(token.TOKEN_INTO); err != nil {
		return nil, err
	}
	var err error
	if stmt.TableName, err = p.parseTableName(); err != nil {
		return nil, err
	}
	if p.curTokenIs(token.TOKEN_AS) {
		if stmt.TableAlias, err = p.parseTableAlias(); err != nil {
			return nil, err
		}
	}
	if p.curTokenIs(token.TOKEN_LPAREN) {
		if stmt.Columns, err = p.parseColumnListInParens(); err != nil {
			return nil, err
		}
	}

	switch {
	case p.curTokenIs(token.TOKEN_DEFAULT):
		p.nextToken()
		if err := p.expect(token.TOKEN_VALUES); err != nil {
			return nil, err
		}
		stmt.ValuesList = [][]ast.Expression{nil}
	case p.curTokenIs(token.TOKEN_VALUES):
		p.nextToken()
		for {
			if err := p.expect(token.TOKEN_LPAREN); err != nil {
				return nil, err
			}
			var row []ast.Expression
			for {
				value, err := p.parseStoredValue()
				if err != nil {
					return nil, err
				}
				row = append(row, value)
				if !p.curTokenIs(token.TOKEN_COMMA) {
					break
				}
				p.nextToken()
			}
			if err := p.expect(token.TOKEN_RPAREN); err != nil {
				return nil, err
			}
			stmt.ValuesList = append(stmt.ValuesList, row)
			if !p.curTokenIs(token.TOKEN_COMMA) {
				break
			}
			p.nextToken()
		}
	case p.atQuery():
		if stmt.Select, err = p.parseQuery(); err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("expected VALUES or SELECT, got %q", p.cur.Literal)
	}

	if p.curTokenIs(token.TOKEN_ON) {
		if stmt.OnConflict, err = p.parseOnConflict(); err != nil {
			return nil, err
		}
	}
	stmt.Returning, err = p.parseReturning()
	return stmt, err
}

// parseStoredValue parses a value to be stored in a column: an expression or
// DEFAULT.
func (p *Parser) parseStoredValue() (ast.Expression, error) {
	if p.curTokenIs(token.TOKEN_DEFAULT) {
		p.nextToken()
		return &ast.DefaultExpr{}, nil
	}
	return p.ParseExpression()
}

func (p *Parser) parseAssignments() ([]ast.Assignment, error) {
	if err := p.expect(token.TOKEN_SET); err != nil {
		return nil, err
	}
	var list []ast.Assignment
	for {
		column, err := p.parseIdentifier()
		if err != nil {
			return nil, err
		}
		if err := p.expect(token.TOKEN_EQ); err != nil {
			return nil, err
		}
		value, err := p.parseStoredValue()
		if err != nil {
			return nil, err
		}
		list = append(list, ast.Assignment{Column: column, Value: value})
		if !p.curTokenIs(token.TOKEN_COMMA) {
			return list, nil
		}
		p.nextToken()
	}
}

func (p *Parser) parseOnConflict() (*ast.OnConflictClause, error) {
	p.nextToken() // consume ON
	if err := p.expect(token.TOKEN_CONFLICT); err != nil {
		return nil, err
	}
	clause := &ast.OnConflictClause{}
	var err error
	if p.curTokenIs(token.TOKEN_LPAREN) {
		if clause.ConflictColumns, err = p.parseColumnListInParens(); err != nil {
			return nil, err
		}
	} else if p.curTokenIs(token.TOKEN_ON) {
		p.nextToken()
		if err := p.expect(token.TOKEN_CONSTRAINT); err != nil {
			return nil, err
		}
		if clause.Constraint, err = p.parseIdentifier(); err != nil {
			return nil, err
		}
	}
	if err := p.expect(token.TOKEN_DO); err != nil {
		return nil, err
	}
	switch p.cur.Type {
	case token.TOKEN_NOTHING:
		p.nextToken()
		clause.DoNothing = true
		return clause, nil
	case token.TOKEN_UPDATE:
		p.nextToken()
		if clause.UpdateSet, err = p.parseAssignments(); err != nil {
			return nil, err
		}
		clause.Where, err = p.parseWhere()
		return clause, err
	}
	return nil, fmt.Errorf("expected NOTHING or UPDATE after DO, got %q", p.cur.Literal)
}

func (p *Parser) parseReturning() ([]ast.SelectColumn, error) {
	if !p.curTokenIs(token.TOKEN_RETURNING) {
		return nil, nil
	}
	p.nextToken()
	return p.parseSelectColumns()
}

// parseUpdate parses: UPDATE table [alias] SET assignments [FROM tables]
// [WHERE expr] [RETURNING ...]
func (p *Parser) parseUpdate() (*ast.UpdateStmt, error) {
	stmt := &ast.UpdateStmt{}
	p.nextToken() // consume UPDATE
	var err error
	if stmt.TableName, err = p.parseTableName(); err != nil {
		return nil, err
	}
	if stmt.TableAlias, err = p.parseTableAlias(); err != nil {
		return nil, err
	}
	if stmt.Assignments, err = p.parseAssignments(); err != nil {
		return nil, err
	}
	if p.curTokenIs(token.TOKEN_FROM) {
		p.nextToken()
		stmt.From = &ast.SelectStmt{}
		if err = p.parseFrom(stmt.From); err != nil {
			return nil, err
		}
	}
	if stmt.Where, err = p.parseWhere(); err != nil {
		return nil, err
	}
	stmt.Returning, err = p.parseReturning()
	return stmt, err
}

// parseDelete parses: DELETE FROM table [alias] [USING tables] [WHERE expr]
// [RETURNING ...]
func (p *Parser) parseDelete() (*ast.DeleteStmt, error) {
	stmt := &ast.DeleteStmt{}
	p.nextToken() // consume DELETE
	if err := p.expect(token.TOKEN_FROM); err != nil {
		return nil, err
	}
	var err error
	if stmt.TableName, err = p.parseTableName(); err != nil {
		return nil, err
	}
	if stmt.TableAlias, err = p.parseTableAlias(); err != nil {
		return nil, err
	}
	if p.curTokenIs(token.TOKEN_USING) {
		p.nextToken()
		stmt.From = &ast.SelectStmt{}
		if err = p.parseFrom(stmt.From); err != nil {
			return nil, err
		}
	}
	if stmt.Where, err = p.parseWhere(); err != nil {
		return nil, err
	}
	stmt.Returning, err = p.parseReturning()
	return stmt, err
}
