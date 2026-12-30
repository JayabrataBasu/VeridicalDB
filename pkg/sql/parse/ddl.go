package parse

import (
	"fmt"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// word skips a word that is not a keyword, if it is next.
func (p *Parser) word(w string) bool {
	if !p.isWord() || p.cur.Quoted || !strings.EqualFold(p.cur.Literal, w) {
		return false
	}
	p.nextToken()
	return true
}

// parseIfExists parses an optional IF EXISTS, or IF NOT EXISTS.
func (p *Parser) parseIfExists(not bool) (bool, error) {
	if !p.curTokenIs(token.TOKEN_IF) || p.peek.Type != token.TOKEN_EXISTS && p.peek.Type != token.TOKEN_NOT {
		return false, nil
	}
	p.nextToken()
	if not {
		if err := p.expect(token.TOKEN_NOT); err != nil {
			return false, err
		}
	}
	return true, p.expect(token.TOKEN_EXISTS)
}

// parseCreateTable parses: TABLE [IF NOT EXISTS] name (columns and constraints)
// [USING {ROW | COLUMN}] [PARTITION BY ...]
func (p *Parser) parseCreateTable() (*ast.CreateTableStmt, error) {
	if err := p.expect(token.TOKEN_TABLE); err != nil {
		return nil, err
	}
	stmt := &ast.CreateTableStmt{StorageType: "ROW"}
	var err error
	if stmt.IfNotExists, err = p.parseIfExists(true); err != nil {
		return nil, err
	}
	if stmt.TableName, err = p.parseTableName(); err != nil {
		return nil, err
	}
	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, err
	}
	for {
		constraint, err := p.parseTableConstraint(stmt)
		if err != nil {
			return nil, err
		}
		if !constraint {
			col, err := p.parseColumnDef()
			if err != nil {
				return nil, err
			}
			stmt.Columns = append(stmt.Columns, col)
		}
		if !p.curTokenIs(token.TOKEN_COMMA) {
			break
		}
		p.nextToken()
	}
	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, err
	}

	if p.curTokenIs(token.TOKEN_USING) {
		p.nextToken()
		switch {
		case p.word("COLUMN"):
			stmt.StorageType = "COLUMN"
		case p.word("ROW"):
		default:
			return nil, fmt.Errorf("expected ROW or COLUMN after USING, got %q", p.cur.Literal)
		}
	}
	if p.curTokenIs(token.TOKEN_PARTITION) {
		if stmt.PartitionSpec, err = p.parsePartitionBy(); err != nil {
			return nil, err
		}
	}
	return stmt, nil
}

// parseTableConstraint parses a constraint of a table. It returns false if
// something else follows.
func (p *Parser) parseTableConstraint(stmt *ast.CreateTableStmt) (bool, error) {
	name := ""
	var err error
	if p.curTokenIs(token.TOKEN_CONSTRAINT) {
		p.nextToken()
		if name, err = p.parseIdentifier(); err != nil {
			return false, err
		}
	}
	switch p.cur.Type {
	case token.TOKEN_FOREIGN:
		fk, err := p.parseForeignKeyDef()
		fk.ConstraintName = name
		stmt.ForeignKeys = append(stmt.ForeignKeys, fk)
		return true, err
	case token.TOKEN_PRIMARY, token.TOKEN_UNIQUE:
		def := ast.UniqueDef{Name: name, Primary: p.curTokenIs(token.TOKEN_PRIMARY)}
		p.nextToken()
		if def.Primary {
			if err := p.expect(token.TOKEN_KEY); err != nil {
				return false, err
			}
		}
		def.Columns, err = p.parseColumnListInParens()
		stmt.Uniques = append(stmt.Uniques, def)
		return true, err
	case token.TOKEN_CHECK:
		check, err := p.parseCheck()
		stmt.Checks = append(stmt.Checks, ast.CheckDef{Name: name, Expr: check})
		return true, err
	}
	if name != "" {
		return false, fmt.Errorf("expected PRIMARY KEY, UNIQUE, CHECK or FOREIGN KEY, got %q", p.cur.Literal)
	}
	return false, nil
}

func (p *Parser) parseCheck() (ast.Expression, error) {
	p.nextToken() // consume CHECK
	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, err
	}
	expr, err := p.ParseExpression()
	if err != nil {
		return nil, err
	}
	return expr, p.expect(token.TOKEN_RPAREN)
}

func (p *Parser) parseForeignKeyDef() (ast.ForeignKeyDef, error) {
	fk := ast.ForeignKeyDef{}
	p.nextToken() // consume FOREIGN
	if err := p.expect(token.TOKEN_KEY); err != nil {
		return fk, err
	}
	var err error
	if fk.Columns, err = p.parseColumnListInParens(); err != nil {
		return fk, err
	}
	fk.RefTable, fk.RefColumns, fk.OnDelete, fk.OnUpdate, err = p.parseReferences()
	return fk, err
}

// parseReferences parses: REFERENCES table [(columns)] [ON DELETE action]
// [ON UPDATE action]
func (p *Parser) parseReferences() (table string, columns []string, onDelete, onUpdate string, err error) {
	if err = p.expect(token.TOKEN_REFERENCES); err != nil {
		return
	}
	if table, err = p.parseTableName(); err != nil {
		return
	}
	if p.curTokenIs(token.TOKEN_LPAREN) {
		if columns, err = p.parseColumnListInParens(); err != nil {
			return
		}
	}
	for {
		switch {
		case p.curTokenIs(token.TOKEN_ON):
			p.nextToken()
			isUpdate := p.curTokenIs(token.TOKEN_UPDATE)
			if !isUpdate && !p.curTokenIs(token.TOKEN_DELETE) {
				return "", nil, "", "", fmt.Errorf("expected DELETE or UPDATE, got %q", p.cur.Literal)
			}
			p.nextToken()
			action := strings.ToUpper(p.cur.Literal)
			p.nextToken()
			switch action {
			case "RESTRICT":
				action = ""
			case "NO":
				if !p.word("ACTION") {
					return "", nil, "", "", fmt.Errorf("expected NO ACTION")
				}
				action = ""
			case "SET":
				action += " " + strings.ToUpper(p.cur.Literal)
				p.nextToken()
			}
			if action != "" && action != "CASCADE" && action != "SET NULL" {
				return "", nil, "", "", sqlstate.Errorf(sqlstate.FeatureNotSupported, "this action of a foreign key is not supported: %s", action)
			}
			if isUpdate {
				onUpdate = action
			} else {
				onDelete = action
			}
		case p.word("DEFERRABLE"): // but always checked at the end of each statement
		case p.curTokenIs(token.TOKEN_NOT) && strings.EqualFold(p.peek.Literal, "DEFERRABLE"):
			p.nextToken()
			p.nextToken()
		case p.word("INITIALLY"):
			if !p.word("DEFERRED") && !p.word("IMMEDIATE") {
				return "", nil, "", "", fmt.Errorf("expected DEFERRED or IMMEDIATE, got %q", p.cur.Literal)
			}
		default:
			return
		}
	}
}

func (p *Parser) parseColumnDef() (ast.ColumnDef, error) {
	col := ast.ColumnDef{}
	var err error
	if col.Name, err = p.parseIdentifier(); err != nil {
		return col, fmt.Errorf("expected column name, got %q", p.cur.Literal)
	}
	t, err := p.parseType()
	if err != nil {
		return col, err
	}
	if t.array {
		return col, sqlstate.Errorf(sqlstate.FeatureNotSupported, "array columns are not supported")
	}
	col.Type, col.Length = t.dataType, t.length
	if t.serial {
		col.AutoIncrement, col.NotNull = true, true
	}

	for {
		name := "" // which is only kept for CHECK
		if p.curTokenIs(token.TOKEN_CONSTRAINT) {
			p.nextToken()
			if name, err = p.parseIdentifier(); err != nil {
				return col, err
			}
		}
		switch {
		case p.curTokenIs(token.TOKEN_NOT):
			p.nextToken()
			if err := p.expect(token.TOKEN_NULL); err != nil {
				return col, err
			}
			col.NotNull = true
		case p.curTokenIs(token.TOKEN_NULL):
			p.nextToken()
		case p.word("COLLATE"):
			if err := p.parseCollation(); err != nil {
				return col, err
			}
		case p.curTokenIs(token.TOKEN_PRIMARY):
			p.nextToken()
			if err := p.expect(token.TOKEN_KEY); err != nil {
				return col, err
			}
			col.PrimaryKey, col.NotNull = true, true
		case p.curTokenIs(token.TOKEN_UNIQUE):
			p.nextToken()
			col.Unique = true
		case p.curTokenIs(token.TOKEN_DEFAULT):
			p.nextToken()
			col.HasDefault = true
			if col.Default, err = p.parseConcatExpr(); err != nil {
				return col, err
			}
		case p.curTokenIs(token.TOKEN_AUTO_INCREMENT):
			p.nextToken()
			col.AutoIncrement, col.NotNull = true, true
		case p.word("GENERATED"): // {ALWAYS | BY DEFAULT} AS IDENTITY
			if err := p.parseIdentity(); err != nil {
				return col, err
			}
			col.AutoIncrement, col.NotNull = true, true
		case p.curTokenIs(token.TOKEN_CHECK):
			check, err := p.parseCheck()
			if err != nil {
				return col, err
			}
			col.Checks = append(col.Checks, ast.CheckDef{Name: name, Expr: check})
		case p.curTokenIs(token.TOKEN_REFERENCES):
			table, columns, onDelete, onUpdate, err := p.parseReferences()
			if err != nil {
				return col, err
			}
			if len(columns) > 1 {
				return col, fmt.Errorf("the foreign key of column %s refers to more than one column", col.Name)
			}
			col.ReferencesTable, col.OnDelete, col.OnUpdate = table, onDelete, onUpdate
			if len(columns) == 1 {
				col.ReferencesColumn = columns[0]
			}
		default:
			return col, nil
		}
	}
}

// parseCreateIndex parses: INDEX [IF NOT EXISTS] [name] ON table [USING btree]
// (columns)
func (p *Parser) parseCreateIndex(unique bool) (*ast.CreateIndexStmt, error) {
	p.nextToken() // consume INDEX
	stmt := &ast.CreateIndexStmt{Unique: unique}
	var err error
	if stmt.IfNotExists, err = p.parseIfExists(true); err != nil {
		return nil, err
	}
	if !p.curTokenIs(token.TOKEN_ON) {
		if stmt.IndexName, err = p.parseIdentifier(); err != nil {
			return nil, err
		}
	}
	if err := p.expect(token.TOKEN_ON); err != nil {
		return nil, err
	}
	if stmt.TableName, err = p.parseTableName(); err != nil {
		return nil, err
	}
	if p.curTokenIs(token.TOKEN_USING) {
		p.nextToken()
		if !p.word("btree") {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "index method %s is not supported, only btree", p.cur.Literal)
		}
	}
	if err := p.expect(token.TOKEN_LPAREN); err != nil {
		return nil, err
	}
	for {
		column, err := p.parseIdentifier()
		if err != nil {
			return nil, err
		}
		stmt.Columns = append(stmt.Columns, column)
		if p.curTokenIs(token.TOKEN_IDENT) && strings.HasSuffix(strings.ToLower(p.cur.Literal), "_ops") {
			p.nextToken() // text is always compared by its bytes, which is what these are for
		}
		if p.curTokenIs(token.TOKEN_ASC) || p.curTokenIs(token.TOKEN_DESC) {
			p.nextToken() // an index is read in either direction
		}
		if p.word("NULLS") && !p.word("FIRST") && !p.word("LAST") {
			return nil, fmt.Errorf("expected FIRST or LAST, got %q", p.cur.Literal)
		}
		if !p.curTokenIs(token.TOKEN_COMMA) {
			break
		}
		p.nextToken()
	}
	if err := p.expect(token.TOKEN_RPAREN); err != nil {
		return nil, err
	}
	if stmt.IndexName == "" {
		stmt.IndexName = stmt.TableName + "_" + strings.Join(stmt.Columns, "_") + "_idx"
	}
	return stmt, nil
}

// parseDropTable parses: TABLE [IF EXISTS] name [, ...] [CASCADE | RESTRICT]
func (p *Parser) parseDropTable() (*ast.DropTableStmt, error) {
	if err := p.expect(token.TOKEN_TABLE); err != nil {
		return nil, err
	}
	stmt := &ast.DropTableStmt{}
	var err error
	if stmt.IfExists, err = p.parseIfExists(false); err != nil {
		return nil, err
	}
	if stmt.TableName, err = p.parseTableName(); err != nil {
		return nil, err
	}
	for p.curTokenIs(token.TOKEN_COMMA) {
		p.nextToken()
		name, err := p.parseTableName()
		if err != nil {
			return nil, err
		}
		stmt.Others = append(stmt.Others, name)
	}
	if stmt.Cascade = p.word("CASCADE"); !stmt.Cascade {
		p.word("RESTRICT")
	}
	return stmt, nil
}

// parseDropIndex parses: INDEX [IF EXISTS] name
func (p *Parser) parseDropIndex() (*ast.DropIndexStmt, error) {
	p.nextToken() // consume INDEX
	stmt := &ast.DropIndexStmt{}
	var err error
	if stmt.IfExists, err = p.parseIfExists(false); err != nil {
		return nil, err
	}
	stmt.IndexName, err = p.parseTableName()
	return stmt, err
}

// parseTruncate parses: TRUNCATE [TABLE] [ONLY] name
func (p *Parser) parseTruncate() (*ast.TruncateTableStmt, error) {
	p.nextToken() // consume TRUNCATE
	if p.curTokenIs(token.TOKEN_TABLE) {
		p.nextToken()
	}
	p.word("ONLY")
	name, err := p.parseTableName()
	return &ast.TruncateTableStmt{TableName: name}, err
}

// parseIdentity parses what comes after GENERATED:
// {ALWAYS | BY DEFAULT} AS IDENTITY [(sequence options)]
func (p *Parser) parseIdentity() error {
	if p.curTokenIs(token.TOKEN_BY) {
		p.nextToken()
		if err := p.expect(token.TOKEN_DEFAULT); err != nil {
			return err
		}
	} else if !p.word("ALWAYS") {
		return fmt.Errorf("expected ALWAYS or BY DEFAULT, got %q", p.cur.Literal)
	}
	if err := p.expect(token.TOKEN_AS); err != nil {
		return err
	}
	if !p.word("IDENTITY") {
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "generated columns are not supported, except AS IDENTITY")
	}
	if !p.curTokenIs(token.TOKEN_LPAREN) {
		return nil
	}
	p.nextToken()
	o, err := p.parseSequenceOptions()
	if err != nil {
		return err
	}
	if o.Start != nil && *o.Start != 1 || o.Increment != nil && *o.Increment != 1 || o.Min != nil || o.Max != nil || o.Cycle != nil && *o.Cycle {
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "identity columns always count from 1 in steps of 1")
	}
	return p.expect(token.TOKEN_RPAREN)
}
