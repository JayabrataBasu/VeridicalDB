package parse

import (
	"fmt"
	"slices"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/token"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Statements about users and their privileges.

func notSupported(format string, args ...any) error {
	return sqlstate.Errorf(sqlstate.FeatureNotSupported, format+" not supported", args...)
}

func (p *Parser) parseUserName() (string, error) {
	if !p.isName() {
		return "", fmt.Errorf("expected username, got %q", p.cur.Literal)
	}
	return p.parseIdentifier()
}

// userOptions are what CREATE USER and ALTER USER set.
type userOptions struct {
	password  *string
	superuser *bool
}

// parseUserOptions parses: [WITH] option ...
func (p *Parser) parseUserOptions() (o userOptions, err error) {
	if p.curTokenIs(token.TOKEN_WITH) {
		p.nextToken()
	}
	for !p.curTokenIs(token.TOKEN_EOF) && !p.curTokenIs(token.TOKEN_SEMICOLON) {
		option := strings.ToUpper(p.cur.Literal)
		p.nextToken()
		switch option {
		case "ENCRYPTED": // passwords always are
		case "PASSWORD":
			if !p.curTokenIs(token.TOKEN_STRING) {
				return o, fmt.Errorf("expected password string, got %q", p.cur.Literal)
			}
			password := p.cur.Literal
			if password == "" {
				return o, sqlstate.Errorf("22023", "the password must not be empty")
			}
			o.password = &password
			p.nextToken()
		case "SUPERUSER", "NOSUPERUSER":
			superuser := option == "SUPERUSER"
			o.superuser = &superuser
		case "LOGIN", "INHERIT", "NOCREATEDB", "NOCREATEROLE", "NOREPLICATION", "NOBYPASSRLS": // always so
		case "NOLOGIN", "NOINHERIT", "CREATEDB", "CREATEROLE", "REPLICATION", "BYPASSRLS", "CONNECTION", "VALID", "IN", "ROLE", "ADMIN":
			return o, notSupported("the option %s is", option)
		default:
			return o, fmt.Errorf("unexpected %q: expected PASSWORD, SUPERUSER or NOSUPERUSER", option)
		}
	}
	return o, nil
}

// parseCreateUser parses: CREATE {USER | ROLE} name [WITH] PASSWORD 'password' [SUPERUSER]
func (p *Parser) parseCreateUser() (*ast.CreateUserStmt, error) {
	p.nextToken() // consume USER
	name, err := p.parseUserName()
	if err != nil {
		return nil, err
	}
	options, err := p.parseUserOptions()
	if err != nil {
		return nil, err
	}
	if options.password == nil {
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "a user needs a password: CREATE USER %s WITH PASSWORD '...'", name)
	}
	return &ast.CreateUserStmt{
		Username: name, Password: *options.password, Superuser: options.superuser != nil && *options.superuser,
	}, nil
}

// parseDropUser parses: DROP {USER | ROLE} [IF EXISTS] name
func (p *Parser) parseDropUser() (*ast.DropUserStmt, error) {
	p.nextToken() // consume USER
	ifExists, err := p.parseIfExists(false)
	if err != nil {
		return nil, err
	}
	name, err := p.parseUserName()
	return &ast.DropUserStmt{Username: name, IfExists: ifExists}, err
}

// parseAlterUser parses: ALTER {USER | ROLE} name [WITH] {PASSWORD 'password' | [NO]SUPERUSER} ...
func (p *Parser) parseAlterUser() (*ast.AlterUserStmt, error) {
	p.nextToken() // consume USER
	name, err := p.parseUserName()
	if err != nil {
		return nil, err
	}
	options, err := p.parseUserOptions()
	if err != nil {
		return nil, err
	}
	if options == (userOptions{}) {
		return nil, fmt.Errorf("expected PASSWORD, SUPERUSER or NOSUPERUSER after the username")
	}
	stmt := &ast.AlterUserStmt{Username: name}
	if options.password != nil {
		stmt.NewPassword = *options.password
	}
	if options.superuser != nil {
		stmt.SetSuperuser, stmt.UnsetSuperuser = *options.superuser, !*options.superuser
	}
	return stmt, nil
}

// parsePrivileges parses what GRANT and REVOKE have in common:
//
//	{privilege, ... | ALL [PRIVILEGES]} ON
//	{[TABLE] name, ... | ALL TABLES IN SCHEMA public | other object} {TO | FROM} user, ...
func (p *Parser) parsePrivileges(before token.TokenType) (g ast.Privileges, err error) {
	p.nextToken() // consume GRANT or REVOKE
	if strings.EqualFold(p.cur.Literal, "GRANT") {
		return g, notSupported("GRANT OPTION is")
	}
	for {
		g.Names = append(g.Names, strings.ToUpper(p.cur.Literal))
		p.nextToken()
		if g.Names[0] == "ALL" {
			p.word("PRIVILEGES")
			break
		}
		if p.curTokenIs(token.TOKEN_LPAREN) {
			return g, notSupported("privileges on columns are")
		}
		if !p.curTokenIs(token.TOKEN_COMMA) {
			break
		}
		p.nextToken()
	}
	if !p.curTokenIs(token.TOKEN_ON) {
		if p.curTokenIs(before) {
			return g, notSupported("membership in roles is")
		}
		return g, fmt.Errorf("expected ON after the privileges, got %q", p.cur.Literal)
	}
	p.nextToken()

	allowed := []string{"ALL", "SELECT", "INSERT", "UPDATE", "DELETE"}
	object := strings.ToUpper(p.cur.Literal)
	switch next := strings.ToUpper(p.peek.Literal); {
	case p.curTokenIs(token.TOKEN_ALL) && (next == "TABLES" || next == "SEQUENCES"):
		p.nextToken()
		p.nextToken()
		if !p.curTokenIs(token.TOKEN_IN) {
			return g, fmt.Errorf("expected IN SCHEMA, got %q", p.cur.Literal)
		}
		p.nextToken()
		if !p.word("SCHEMA") {
			return g, fmt.Errorf("expected SCHEMA, got %q", p.cur.Literal)
		}
		if !p.word("public") {
			return g, sqlstate.Errorf("3F000", "schema %q does not exist: the only one is public", p.cur.Literal)
		}
		g.AllTables = next == "TABLES"
		if !g.AllTables {
			g.Other, allowed = "SEQUENCE", []string{"ALL", "USAGE", "SELECT"}
		}
	case !p.peekIsOneOf(token.TOKEN_COMMA, before, token.TOKEN_EOF) && (object == "SCHEMA" || object == "DATABASE" || object == "SEQUENCE"):
		g.Other = object
		allowed = map[string][]string{
			"SCHEMA":   {"ALL", "USAGE", "CREATE"},
			"DATABASE": {"ALL", "CONNECT", "CREATE", "TEMPORARY", "TEMP"},
			"SEQUENCE": {"ALL", "USAGE", "SELECT"},
		}[object]
		p.nextToken()
		for !p.curTokenIs(before) && !p.curTokenIs(token.TOKEN_EOF) {
			p.nextToken()
		}
	default:
		if object == "TABLE" && !p.peekIsOneOf(token.TOKEN_COMMA, before) {
			p.nextToken()
		}
		for {
			name, err := p.parseTableName()
			if err != nil {
				return g, err
			}
			g.Tables = append(g.Tables, name)
			if !p.curTokenIs(token.TOKEN_COMMA) {
				break
			}
			p.nextToken()
		}
	}
	for _, name := range g.Names {
		if slices.Contains(allowed, name) {
			continue
		}
		if slices.Contains([]string{"TRUNCATE", "REFERENCES", "TRIGGER", "MAINTAIN"}, name) {
			return g, notSupported("the privilege %s is", name)
		}
		return g, fmt.Errorf("unexpected privilege %s: expected one of %s", name, strings.Join(allowed, ", "))
	}

	if err := p.expect(before); err != nil {
		return g, err
	}
	for {
		if strings.EqualFold(p.cur.Literal, "PUBLIC") && !p.cur.Quoted {
			return g, notSupported("privileges for PUBLIC are")
		}
		name, err := p.parseUserName()
		if err != nil {
			return g, err
		}
		g.Users = append(g.Users, name)
		if !p.curTokenIs(token.TOKEN_COMMA) {
			break
		}
		p.nextToken()
	}
	if p.curTokenIs(token.TOKEN_WITH) {
		return g, notSupported("WITH GRANT OPTION is")
	}
	return g, nil
}

func (p *Parser) peekIsOneOf(types ...token.TokenType) bool {
	return slices.Contains(types, p.peek.Type)
}

func (p *Parser) parseGrant() (*ast.GrantStmt, error) {
	g, err := p.parsePrivileges(token.TOKEN_TO)
	return &ast.GrantStmt{Privileges: g}, err
}

func (p *Parser) parseRevoke() (*ast.RevokeStmt, error) {
	g, err := p.parsePrivileges(token.TOKEN_FROM)
	if err == nil && g.Other != "" {
		err = notSupported("every user has these rights, and taking them away is")
	}
	if err == nil && !p.word("CASCADE") {
		p.word("RESTRICT")
	}
	return &ast.RevokeStmt{Privileges: g}, err
}
