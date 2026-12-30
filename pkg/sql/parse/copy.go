package parse

import (
	"fmt"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// parseCopy parses:
//
//	COPY {table [(column, ...)] | (query)} {FROM STDIN | TO STDOUT} [options]
//
// where the options are [WITH] (name [value], ...) or, as before PostgreSQL 9,
// [WITH] [BINARY] [DELIMITER [AS] 'c'] [NULL [AS] 's'] [CSV [HEADER]
// [QUOTE [AS] 'c'] [ESCAPE [AS] 'c'] [FORCE QUOTE {*|column, ...}]].
func (p *Parser) parseCopy() (ast.Statement, error) {
	p.nextToken() // consume COPY
	stmt := &ast.CopyStmt{Format: "text"}
	var err error
	if p.curTokenIs(token.TOKEN_LPAREN) {
		p.nextToken()
		if stmt.Query, err = p.parseStatement(); err != nil {
			return nil, err
		}
		if err := p.expect(token.TOKEN_RPAREN); err != nil {
			return nil, err
		}
	} else {
		if stmt.TableName, err = p.parseTableName(); err != nil {
			return nil, err
		}
		if p.curTokenIs(token.TOKEN_LPAREN) {
			if stmt.Columns, err = p.parseColumnListInParens(); err != nil {
				return nil, err
			}
		}
	}

	place := "STDOUT"
	switch {
	case p.curTokenIs(token.TOKEN_FROM) && stmt.Query == nil:
		stmt.From, place = true, "STDIN"
	case !p.curTokenIs(token.TOKEN_TO):
		return nil, fmt.Errorf("expected FROM or TO, got %q", p.cur.Literal)
	}
	p.nextToken()
	if !p.word(place) {
		if p.curTokenIs(token.TOKEN_STRING) || strings.EqualFold(p.cur.Literal, "PROGRAM") {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, `COPY cannot use files of the server: use %s, or \copy in psql`, place)
		}
		return nil, fmt.Errorf("expected %s, got %q", place, p.cur.Literal)
	}

	if p.curTokenIs(token.TOKEN_WITH) {
		p.nextToken()
	}
	if p.curTokenIs(token.TOKEN_LPAREN) {
		for {
			p.nextToken()
			if err := p.parseCopyOption(stmt, false); err != nil {
				return nil, err
			}
			if !p.curTokenIs(token.TOKEN_COMMA) {
				break
			}
		}
		if err := p.expect(token.TOKEN_RPAREN); err != nil {
			return nil, err
		}
	} else {
		for !p.curTokenIs(token.TOKEN_EOF) && !p.curTokenIs(token.TOKEN_SEMICOLON) {
			if err := p.parseCopyOption(stmt, true); err != nil {
				return nil, err
			}
		}
	}
	return stmt, finishCopy(stmt)
}

// parseCopyOption parses one option. In the old syntax the value of FORMAT is
// an option itself, AS may precede other values, and booleans have none.
func (p *Parser) parseCopyOption(stmt *ast.CopyStmt, old bool) error {
	name := strings.ToUpper(p.cur.Literal)
	p.nextToken()
	if old && p.curTokenIs(token.TOKEN_AS) {
		p.nextToken()
	}
	text := func(to **string) error {
		if !p.curTokenIs(token.TOKEN_STRING) {
			return fmt.Errorf("expected a string after %s, got %q", name, p.cur.Literal)
		}
		value := p.cur.Literal
		*to = &value
		p.nextToken()
		return nil
	}
	flag := func() (bool, error) {
		if old || p.curTokenIs(token.TOKEN_COMMA) || p.curTokenIs(token.TOKEN_RPAREN) {
			return true, nil
		}
		value := strings.ToLower(p.cur.Literal)
		p.nextToken()
		switch value {
		case "true", "on", "1":
			return true, nil
		case "false", "off", "0":
			return false, nil
		}
		return false, fmt.Errorf("%s needs a boolean, got %q", name, value)
	}
	columns := func() (all bool, names []string, err error) {
		if p.curTokenIs(token.TOKEN_STAR) {
			p.nextToken()
			return true, nil, nil
		}
		if p.curTokenIs(token.TOKEN_LPAREN) {
			names, err = p.parseColumnListInParens()
			return false, names, err
		}
		for {
			column, err := p.parseIdentifier()
			if err != nil {
				return false, nil, err
			}
			names = append(names, column)
			if !p.curTokenIs(token.TOKEN_COMMA) {
				return false, names, nil
			}
			p.nextToken()
		}
	}
	var err error
	switch {
	case old && (name == "CSV" || name == "BINARY"):
		stmt.Format = strings.ToLower(name)
	case !old && name == "FORMAT":
		stmt.Format = strings.ToLower(p.cur.Literal)
		p.nextToken()
	case name == "DELIMITER":
		err = text(&stmt.Delimiter)
	case name == "NULL":
		err = text(&stmt.Null)
	case name == "QUOTE":
		err = text(&stmt.Quote)
	case name == "ESCAPE":
		err = text(&stmt.Escape)
	case name == "HEADER":
		if !old && p.word("MATCH") {
			stmt.Header, stmt.MatchHeader = true, true
			break
		}
		stmt.Header, err = flag()
	case name == "ENCODING":
		var encoding *string
		if err = text(&encoding); err == nil {
			switch strings.ToUpper(strings.NewReplacer("-", "", "_", "").Replace(*encoding)) {
			case "UTF8", "UNICODE", "SQLASCII":
			default:
				err = sqlstate.Errorf(sqlstate.FeatureNotSupported, "encoding %q is not supported: the only one is UTF8", *encoding)
			}
		}
	case name == "FREEZE":
		_, err = flag() // which would only save work later
	case name == "FORCE_QUOTE", old && name == "FORCE" && p.word("QUOTE"):
		stmt.QuoteAll, stmt.QuoteColumns, err = columns()
	default:
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "COPY option %s is not supported", name)
	}
	return err
}

// finishCopy fills in the defaults and checks that the options fit together.
func finishCopy(stmt *ast.CopyStmt) error {
	invalid := func(format string, args ...any) error {
		return sqlstate.Errorf("22023", format, args...)
	}
	csv := stmt.Format == "csv"
	switch stmt.Format {
	case "text", "csv":
	case "binary":
		if stmt.Delimiter != nil || stmt.Null != nil || stmt.Header {
			return invalid("COPY BINARY has no DELIMITER, NULL or HEADER")
		}
	default:
		return invalid("COPY format %q not recognized", stmt.Format)
	}
	if !csv && (stmt.Quote != nil || stmt.Escape != nil || stmt.QuoteAll || stmt.QuoteColumns != nil) {
		return invalid("COPY QUOTE, ESCAPE and FORCE QUOTE need the format CSV")
	}
	set := func(option **string, value string) {
		if *option == nil {
			*option = &value
		}
	}
	if csv {
		set(&stmt.Delimiter, ",")
		set(&stmt.Null, "")
	} else {
		set(&stmt.Delimiter, "\t")
		set(&stmt.Null, `\N`)
	}
	set(&stmt.Quote, `"`)
	set(&stmt.Escape, *stmt.Quote)
	for name, value := range map[string]string{"DELIMITER": *stmt.Delimiter, "QUOTE": *stmt.Quote, "ESCAPE": *stmt.Escape} {
		if len(value) != 1 || strings.ContainsAny(value, "\r\n") {
			return invalid("COPY %s must be a single one-byte character", name)
		}
	}
	if csv && *stmt.Delimiter == *stmt.Quote {
		return invalid("COPY DELIMITER and QUOTE must be different")
	}
	if !csv && strings.Contains(`\.abcdefghijklmnopqrstuvwxyz0123456789`, *stmt.Delimiter) {
		return invalid("COPY DELIMITER cannot be %q", *stmt.Delimiter)
	}
	if strings.ContainsAny(*stmt.Null, "\r\n") || strings.Contains(*stmt.Null, *stmt.Delimiter) {
		return invalid("COPY NULL cannot contain a line end or the delimiter")
	}
	return nil
}
