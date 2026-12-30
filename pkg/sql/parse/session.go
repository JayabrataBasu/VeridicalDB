package parse

import (
	"fmt"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Statements about the session and its transaction.

// skipTransactionWord skips the optional word in BEGIN TRANSACTION.
func (p *Parser) skipTransactionWord() {
	if !p.word("TRANSACTION") {
		p.word("WORK")
	}
}

// parseTransactionModes parses: [mode [,] ...]. readOnly is nil and isolation is
// empty if they are not given.
func (p *Parser) parseTransactionModes() (readOnly *bool, isolation string, err error) {
	for p.isWord() {
		switch {
		case p.word("ISOLATION"):
			if !p.word("LEVEL") {
				return nil, "", fmt.Errorf("expected LEVEL after ISOLATION, got %q", p.cur.Literal)
			}
			first := strings.ToUpper(p.cur.Literal)
			p.nextToken()
			switch {
			case first == "SERIALIZABLE":
				return nil, "", sqlstate.Errorf(sqlstate.FeatureNotSupported, "isolation level SERIALIZABLE is not supported: the strictest is REPEATABLE READ")
			case first == "REPEATABLE" && p.word("READ"):
				isolation = "repeatable read"
			case first == "READ" && (p.word("COMMITTED") || p.word("UNCOMMITTED")):
				isolation = "read committed"
			default:
				return nil, "", fmt.Errorf("unknown isolation level %s %s", first, p.cur.Literal)
			}
		case p.word("READ"):
			only := p.word("ONLY")
			readOnly = &only
			if !only && !p.word("WRITE") {
				return nil, "", fmt.Errorf("expected ONLY or WRITE after READ, got %q", p.cur.Literal)
			}
		case p.curTokenIs(token.TOKEN_NOT) && strings.EqualFold(p.peek.Literal, "DEFERRABLE"):
			p.nextToken()
			p.nextToken()
		default:
			return nil, "", fmt.Errorf("unknown transaction mode %q", p.cur.Literal)
		}
		if p.curTokenIs(token.TOKEN_COMMA) {
			p.nextToken()
		}
	}
	return readOnly, isolation, nil
}

// parseBegin parses: BEGIN [TRANSACTION | WORK] [mode [, ...]]
func (p *Parser) parseBegin() (*ast.BeginStmt, error) {
	p.nextToken() // consume BEGIN or START
	p.skipTransactionWord()
	readOnly, isolation, err := p.parseTransactionModes()
	return &ast.BeginStmt{ReadOnly: readOnly, Isolation: isolation}, err
}

// parseCommit parses: {COMMIT | END} [TRANSACTION | WORK]
func (p *Parser) parseCommit() (*ast.CommitStmt, error) {
	p.nextToken()
	p.skipTransactionWord()
	return &ast.CommitStmt{}, nil
}

// parseRollback parses: {ROLLBACK | ABORT} [TRANSACTION | WORK] [TO [SAVEPOINT] name]
func (p *Parser) parseRollback() (ast.Statement, error) {
	p.nextToken()
	p.skipTransactionWord()
	if p.curTokenIs(token.TOKEN_TO) {
		return p.parseSavepoint("ROLLBACK TO")
	}
	return &ast.RollbackStmt{}, nil
}

// parseSavepoint parses the name in SAVEPOINT name, RELEASE [SAVEPOINT] name and
// ROLLBACK TO [SAVEPOINT] name.
func (p *Parser) parseSavepoint(action string) (ast.Statement, error) {
	p.nextToken()
	if action != "SAVEPOINT" && strings.EqualFold(p.cur.Literal, "SAVEPOINT") && p.peek.Type != token.TOKEN_EOF && p.peek.Type != token.TOKEN_SEMICOLON {
		p.nextToken()
	}
	name, err := p.parseIdentifier()
	return &ast.SavepointStmt{Action: action, Name: strings.ToLower(name)}, err
}

// parseSet parses: SET [SESSION | LOCAL] name {= | TO} value [, ...],
// SET TIME ZONE value, SET NAMES value and SET TRANSACTION modes.
func (p *Parser) parseSet() (ast.Statement, error) {
	p.nextToken() // consume SET
	if !p.word("SESSION") {
		p.word("LOCAL")
	}
	transaction := p.word("TRANSACTION")
	prefix := "transaction_"
	if !transaction && p.word("CHARACTERISTICS") {
		p.nextToken() // AS
		prefix = "default_transaction_"
		transaction = p.word("TRANSACTION")
	}
	if transaction && p.word("SNAPSHOT") {
		id := p.cur.Literal
		return &ast.SetStmt{Name: "transaction_snapshot", Value: id}, p.expect(token.TOKEN_STRING)
	}
	if transaction {
		readOnly, isolation, err := p.parseTransactionModes()
		if err != nil {
			return nil, err
		}
		if readOnly == nil && isolation == "" {
			return nil, fmt.Errorf("expected ISOLATION LEVEL, READ ONLY or READ WRITE")
		}
		var stmt *ast.SetStmt
		if readOnly != nil {
			stmt = &ast.SetStmt{Name: prefix + "read_only", Value: "off"}
			if *readOnly {
				stmt.Value = "on"
			}
		}
		if isolation != "" {
			stmt = &ast.SetStmt{Name: prefix + "isolation", Value: isolation, Also: stmt}
		}
		return stmt, nil
	}
	if p.word("CONSTRAINTS") { // which are always checked immediately
		for !p.curTokenIs(token.TOKEN_EOF) && !p.curTokenIs(token.TOKEN_SEMICOLON) {
			if p.word("DEFERRED") || p.word("IMMEDIATE") {
				return &ast.SetStmt{Name: "constraints"}, nil
			}
			p.nextToken()
		}
		return nil, fmt.Errorf("expected DEFERRED or IMMEDIATE")
	}
	stmt := &ast.SetStmt{}
	switch {
	case p.word("TIME"):
		if !p.word("ZONE") {
			return nil, fmt.Errorf("expected TIME ZONE")
		}
		stmt.Name = "timezone"
		if p.word("INTERVAL") { // '+00:00' HOUR TO MINUTE
			stmt.Value = p.cur.Literal
			for !p.curTokenIs(token.TOKEN_EOF) && !p.curTokenIs(token.TOKEN_SEMICOLON) {
				p.nextToken()
			}
			return stmt, nil
		}
	case p.word("NAMES"):
		stmt.Name = "client_encoding"
	default:
		name, err := p.parseSettingName()
		if err != nil {
			return nil, err
		}
		stmt.Name = name
		if !p.curTokenIs(token.TOKEN_EQ) && !p.curTokenIs(token.TOKEN_TO) {
			return nil, fmt.Errorf("expected = or TO, got %q", p.cur.Literal)
		}
		p.nextToken()
	}
	var values []string
	for !p.curTokenIs(token.TOKEN_EOF) && !p.curTokenIs(token.TOKEN_SEMICOLON) {
		if p.curTokenIs(token.TOKEN_ILLEGAL) {
			return nil, fmt.Errorf("unexpected %q", p.cur.Literal)
		}
		sign := ""
		if p.curTokenIs(token.TOKEN_MINUS) {
			sign = "-"
			p.nextToken()
		}
		values = append(values, sign+p.cur.Literal)
		p.nextToken()
		if p.curTokenIs(token.TOKEN_COMMA) {
			p.nextToken()
		}
	}
	if len(values) == 0 {
		return nil, fmt.Errorf("expected a value for %s", stmt.Name)
	}
	stmt.Value = strings.Join(values, ", ")
	if strings.EqualFold(stmt.Value, "DEFAULT") {
		stmt.Value, stmt.Reset = "", true
	}
	return stmt, nil
}

func (p *Parser) parseSettingName() (string, error) {
	if !p.isWord() {
		return "", fmt.Errorf("expected the name of a setting, got %q", p.cur.Literal)
	}
	name, err := p.parseColumnName()
	return strings.ToLower(name), err
}

// parseReset parses: RESET {name | ALL} and DISCARD ALL
func (p *Parser) parseReset() (ast.Statement, error) {
	p.nextToken()
	name, err := p.parseSettingName()
	return &ast.SetStmt{Name: name, Reset: true}, err
}

// parseShowSetting parses the name of a setting after SHOW.
func (p *Parser) parseShowSetting() (ast.Statement, error) {
	var name string
	switch {
	case p.word("TRANSACTION"):
		if !p.word("ISOLATION") || !p.word("LEVEL") {
			return nil, fmt.Errorf("expected ISOLATION LEVEL")
		}
		name = "transaction_isolation"
	case p.word("TIME"):
		if !p.word("ZONE") {
			return nil, fmt.Errorf("expected TIME ZONE")
		}
		name = "timezone"
	default:
		var err error
		if name, err = p.parseSettingName(); err != nil {
			return nil, err
		}
	}
	return &ast.ShowStmt{ShowType: "SETTING", TableName: name}, nil
}

// parseDeallocate parses: DEALLOCATE [PREPARE] {name | ALL}
func (p *Parser) parseDeallocate() (*ast.DeallocateStmt, error) {
	p.nextToken()
	if p.curTokenIs(token.TOKEN_PREPARE) {
		p.nextToken()
	}
	if p.curTokenIs(token.TOKEN_ALL) {
		p.nextToken()
		return &ast.DeallocateStmt{}, nil
	}
	name, err := p.parseIdentifier()
	return &ast.DeallocateStmt{Name: name}, err
}
