package exec

import (
	"errors"
	"fmt"
	"reflect"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
)

// authorize checks that the authenticated user may run stmt: that they may read
// every table it mentions, wherever that is, and have the right to what it does
// to its target. Sessions without a user catalog or an authenticated user (local
// access) are trusted.
//
// Statements that only superusers may run and that manage users or databases
// have their own checks.
func (s *Session) authorize(stmt ast.Statement) error {
	if s.userCat == nil || s.currentUser == "" {
		return nil
	}
	user, err := s.userCat.GetUser(s.currentUser)
	if err != nil {
		return fmt.Errorf("%w: cannot verify current user: %w", auth.ErrAccessDenied, err)
	}
	if user.Superuser {
		return nil
	}
	superuserOnly := func(what string) error {
		return fmt.Errorf("%w: only superusers can %s", auth.ErrAccessDenied, what)
	}

	switch stmt := stmt.(type) {
	case *ast.PrepareStmt:
		return nil // checked when executed
	case *ast.ExplainStmt:
		return s.authorize(stmt.Statement)

	case *ast.InsertStmt:
		err = s.checkPrivilege(stmt.TableName, auth.PrivInsert)
		if c := stmt.OnConflict; err == nil && c != nil && !c.DoNothing {
			err = s.checkPrivilege(stmt.TableName, auth.PrivUpdate)
		}
	case *ast.UpdateStmt:
		err = s.checkPrivilege(stmt.TableName, auth.PrivUpdate)
	case *ast.DeleteStmt:
		err = s.checkPrivilege(stmt.TableName, auth.PrivDelete)
	case *ast.TruncateTableStmt:
		err = s.checkPrivilege(stmt.TableName, auth.PrivDelete)
	case *ast.MergeStmt:
		err = s.checkMergePrivileges(stmt)

	case *ast.CreateTableStmt:
		for _, col := range stmt.Columns {
			if col.ReferencesTable != "" {
				err = errors.Join(err, s.checkPrivilege(col.ReferencesTable, auth.PrivSelect))
			}
		}
		for _, fk := range stmt.ForeignKeys {
			err = errors.Join(err, s.checkPrivilege(fk.RefTable, auth.PrivSelect))
		}
	case *ast.DropTableStmt:
		err = s.checkOwner(stmt.TableName)
	case *ast.AlterTableStmt:
		err = s.checkOwner(stmt.TableName)
	case *ast.CreateIndexStmt:
		err = s.checkOwner(stmt.TableName)
	case *ast.CreateFTSIndexStmt:
		err = s.checkOwner(stmt.TableName)
	case *ast.CreateTriggerStmt:
		err = s.checkOwner(stmt.TableName)
	case *ast.DropTriggerStmt:
		err = s.checkOwner(stmt.TableName)
	case *ast.DropIndexStmt:
		if s.idxMgr != nil {
			if idx, findErr := s.findIndex(stmt.IndexName); findErr == nil {
				err = s.checkQualifiedOwner(idx.TableName)
			}
		}
	case *ast.DropFTSIndexStmt:
		if s.executor.ftsMgr != nil {
			for _, idx := range s.executor.ftsMgr.ListIndexes() {
				if idx.Name == s.executor.ftsIndexName(stmt.IndexName) {
					err = s.checkQualifiedOwner(idx.TableName)
				}
			}
		}
	case *ast.VacuumStmt:
		if stmt.TableName == "" {
			return superuserOnly("vacuum all tables")
		}
		err = s.checkOwner(stmt.TableName)
	case *ast.AnalyzeStmt:
		if stmt.TableName == "" {
			return superuserOnly("analyze all tables")
		}
		err = s.checkOwner(stmt.TableName)

	case *ast.CreateProcedureStmt, *ast.DropProcedureStmt:
		return superuserOnly("create or drop procedures")
	case *ast.CreateFunctionStmt, *ast.DropFunctionStmt:
		return superuserOnly("create or drop functions")
	}
	if err != nil {
		return err
	}
	return s.checkReads(stmt, make(map[string]bool))
}

// checkReads checks that the user may read every table that part of a statement
// mentions as a source of rows. Views stand for the tables behind them; seen
// holds the views already followed.
func (s *Session) checkReads(node any, seen map[string]bool) error {
	tables, ctes := make(map[string]bool), make(map[string]bool)
	collectReads(reflect.ValueOf(node), tables, ctes)
	for name := range tables {
		if strings.HasPrefix(strings.ToLower(name), "information_schema.") {
			continue
		}
		s.executor.viewsMu.RLock()
		view := s.executor.views[name]
		s.executor.viewsMu.RUnlock()
		if view != nil {
			if !seen[name] {
				seen[name] = true
				if err := s.checkReads(view.Query, seen); err != nil {
					return err
				}
			}
			continue
		}
		// A name in the WITH clause need not mean that everywhere in the
		// statement. If there is a table of that name, it must be readable too.
		if ctes[name] {
			if _, err := s.mtm.Catalog().GetTable(name); err != nil {
				continue
			}
		}
		if err := s.checkPrivilege(name, auth.PrivSelect); err != nil {
			return err
		}
	}
	return nil
}

var astPackage = reflect.TypeOf(ast.SelectStmt{}).PkgPath()

// collectReads finds the tables that rows are read from anywhere below v, and
// the names defined by WITH clauses. It visits every field, so an expression
// added to the AST later cannot be overlooked.
func collectReads(v reflect.Value, tables, ctes map[string]bool) {
	add := func(name string) {
		if name != "" {
			tables[name] = true
		}
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if !v.IsNil() {
			collectReads(v.Elem(), tables, ctes)
		}
	case reflect.Slice:
		for i := range v.Len() {
			collectReads(v.Index(i), tables, ctes)
		}
	case reflect.Struct:
		if v.Type().PkgPath() != astPackage {
			return
		}
		switch n := v.Interface().(type) {
		case ast.SelectStmt:
			add(n.TableName)
		case ast.JoinClause:
			add(n.TableName)
		case ast.UpdateStmt:
			add(n.FromTable)
		case ast.DeleteStmt:
			add(n.UsingTable)
		case ast.MergeStmt:
			add(n.SourceTable)
		case ast.CTE:
			ctes[n.Name] = true
		}
		for i := range v.NumField() {
			if v.Type().Field(i).IsExported() {
				collectReads(v.Field(i), tables, ctes)
			}
		}
	}
}

// checkPrivilege verifies that the authenticated user may perform priv on a
// table: that they own it or were granted the privilege.
func (s *Session) checkPrivilege(tableName string, priv auth.Priv) error {
	if meta, err := s.mtm.Catalog().GetTable(tableName); err == nil && meta.Owner == s.currentUser {
		return nil
	}
	return s.userCat.CheckAccess(s.currentUser, s.executor.qualify(tableName), priv)
}

// checkOwner verifies that the authenticated user owns a table. If there is no
// such table, the statement itself reports that.
func (s *Session) checkOwner(tableName string) error {
	meta, err := s.mtm.Catalog().GetTable(tableName)
	if err != nil {
		return nil
	}
	return s.requireOwner(meta)
}

func (s *Session) checkQualifiedOwner(name string) error {
	for _, meta := range s.mtm.Catalog().AllTables() {
		if meta.QualifiedName() == name {
			return s.requireOwner(meta)
		}
	}
	return nil
}

func (s *Session) requireOwner(meta *catalog.TableMeta) error {
	if meta.Owner == s.currentUser {
		return nil
	}
	return fmt.Errorf("%w: user %q does not own %s", auth.ErrAccessDenied, s.currentUser, meta.QualifiedName())
}

// checkMergePrivileges checks the privilege(s) MERGE actually needs on its
// target table, based on which WHEN clause action types are present
// (UPDATE/DELETE/INSERT), rather than a single fixed privilege. See
// AUDIT_2026-10.md finding Q11.
func (s *Session) checkMergePrivileges(stmt *ast.MergeStmt) error {
	for _, when := range stmt.WhenClauses {
		var priv auth.Priv
		switch when.Action.ActionType {
		case "UPDATE":
			priv = auth.PrivUpdate
		case "DELETE":
			priv = auth.PrivDelete
		case "INSERT":
			priv = auth.PrivInsert
		default:
			continue
		}
		if err := s.checkPrivilege(stmt.TargetTable, priv); err != nil {
			return err
		}
	}
	return nil
}

// disown clears a user's ownership of tables, so that a later user of the same
// name does not acquire it.
func (s *Session) disown(username string) error {
	for _, meta := range s.mtm.Catalog().AllTables() {
		if meta.Owner != username {
			continue
		}
		tm := s.mtm.TableManager().ForDatabase(meta.Database)
		if _, err := tm.AlterTable(meta.Name, func(m *catalog.TableMeta) error {
			m.Owner = ""
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}
