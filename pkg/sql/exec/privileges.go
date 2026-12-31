package exec

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Authorize returns an error if the user may not run stmt.
func (s *Session) Authorize(stmt ast.Statement) error { return s.authorize(stmt) }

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

	if with := ast.WithOf(stmt); with != nil {
		for _, cte := range with.CTEs {
			if cte.Change != nil {
				if err := s.authorize(cte.Change); err != nil {
					return err
				}
			}
		}
	}
	switch stmt := stmt.(type) {
	case *ast.PrepareStmt:
		return nil // checked when executed
	case *ast.AlterOwnerStmt:
		return nil // it has its own checks
	case *ast.LockTableStmt:
		for _, name := range stmt.Tables {
			if s.executor.view(name) == nil {
				err = errors.Join(err, s.checkPrivilege(name, auth.PrivSelect))
			}
		}
		return err
	case *ast.ExplainStmt:
		return s.authorize(stmt.Statement)

	case *ast.InsertStmt:
		err = s.checkPrivilege(stmt.TableName, auth.PrivInsert)
		if err == nil && len(stmt.Returning) > 0 {
			err = s.checkPrivilege(stmt.TableName, auth.PrivSelect)
		}
		if c := stmt.OnConflict; err == nil && c != nil && !c.DoNothing {
			err = s.checkPrivilege(stmt.TableName, auth.PrivUpdate)
			if err == nil && s.readsTarget(c, stmt.TableName, "") {
				err = s.checkPrivilege(stmt.TableName, auth.PrivSelect)
			}
		}
	case *ast.UpdateStmt:
		err = s.checkPrivilege(stmt.TableName, auth.PrivUpdate)
		if err == nil && (len(stmt.Returning) > 0 || s.readsTarget(stmt, stmt.TableName, stmt.TableAlias)) {
			err = s.checkPrivilege(stmt.TableName, auth.PrivSelect)
		}
	case *ast.DeleteStmt:
		err = s.checkPrivilege(stmt.TableName, auth.PrivDelete)
		if err == nil && (len(stmt.Returning) > 0 || s.readsTarget(stmt, stmt.TableName, stmt.TableAlias)) {
			err = s.checkPrivilege(stmt.TableName, auth.PrivSelect)
		}
	case *ast.TruncateTableStmt:
		err = s.checkPrivilege(stmt.TableName, auth.PrivDelete)
	case *ast.MergeStmt:
		err = s.checkMergePrivileges(stmt)

	case *ast.CreateTableStmt:
		for _, col := range stmt.Columns {
			if col.ReferencesTable != "" && !strings.EqualFold(col.ReferencesTable, stmt.TableName) {
				err = errors.Join(err, s.checkPrivilege(col.ReferencesTable, auth.PrivSelect))
			}
		}
		for _, fk := range stmt.ForeignKeys {
			if !strings.EqualFold(fk.RefTable, stmt.TableName) {
				err = errors.Join(err, s.checkPrivilege(fk.RefTable, auth.PrivSelect))
			}
		}
	case *ast.DropTableStmt:
		for _, name := range append([]string{stmt.TableName}, stmt.Others...) {
			err = errors.Join(err, s.checkOwner(name))
		}
	case *ast.AlterTableStmt:
		if stmt.Then != nil {
			if err := s.authorize(stmt.Then); err != nil {
				return err
			}
		}
		err = s.checkOwner(stmt.TableName)
		if stmt.Constraint != nil {
			for _, fk := range stmt.Constraint.ForeignKeys {
				err = errors.Join(err, s.checkPrivilege(fk.RefTable, auth.PrivSelect))
			}
		}
	case *ast.AlterSequenceStmt:
		if o := stmt.Options; o.OwnerTable != "" {
			err = s.checkOwner(o.OwnerTable)
		}
		if seq := s.mtm.Catalog().GetSequence(stmt.Name); err == nil && seq != nil {
			err = s.mayChangeSequence(seq, nil)
		}
	case *ast.CreateSequenceStmt:
		if o := stmt.Options; o.OwnerTable != "" {
			err = s.checkOwner(o.OwnerTable)
		}
	case *ast.DropSequenceStmt:
		for _, name := range stmt.Names {
			if seq := s.mtm.Catalog().GetSequence(name); err == nil && seq != nil {
				err = s.mayChangeSequence(seq, nil)
			}
		}
	case *ast.CreateViewStmt:
		if stmt.OrReplace {
			err = s.checkViewOwner(stmt.ViewName)
		}
	case *ast.DropViewStmt:
		err = s.checkViewOwner(stmt.ViewName)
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
			if idx := s.executor.findIndex(stmt.IndexName); idx != nil {
				err = s.checkQualifiedOwner(idx.TableName)
			} else if text := s.executor.findTextIndex(stmt.IndexName); text != nil {
				err = s.checkQualifiedOwner(text.TableName)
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
	for name, locked := range tables {
		if _, ok := virtualTable(name); ok {
			continue
		}
		if view := s.executor.view(name); view != nil {
			if !seen[name] {
				seen[name] = true
				if err := s.checkReads(view.Query, seen); err != nil {
					return err
				}
			}
			continue
		}
		if _, err := s.mtm.Catalog().GetTable(name); err != nil && !ctes[name] && s.executor.sequenceExists(name) == nil {
			continue // everyone can take values from it, too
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
		if locked {
			if err := s.checkPrivilege(name, auth.PrivUpdate); err != nil {
				return err
			}
		}
	}
	return nil
}

// collectReads finds the tables that rows are read from anywhere below v, and
// the names defined by WITH clauses. In tables, true means that rows are locked. It visits every field, so an expression
// added to the AST later cannot be overlooked.
func collectReads(v reflect.Value, tables, ctes map[string]bool) {
	add := func(name string) {
		if _, known := tables[name]; !known && name != "" {
			tables[name] = false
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
			if n.Lock != nil {
				tables[n.TableName] = true
				for _, join := range n.Joins {
					tables[join.TableName] = true
				}
			}
		case ast.JoinClause:
			add(n.TableName)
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

// readsTarget reports whether part of a statement uses the columns that the table
// it changes has already. That needs the right to read them: otherwise whether
// a row was changed, or an error, would tell what is in them.
func (s *Session) readsTarget(node any, table, alias string) bool {
	meta, err := s.mtm.Catalog().GetTable(table)
	if err != nil {
		return false // the statement will fail
	}
	columns := make(map[string]bool)
	for _, col := range meta.Columns {
		columns[strings.ToLower(col.Name)] = true
	}
	if alias == "" {
		alias = table
	}
	return s.usesColumns(reflect.ValueOf(node), strings.ToLower(alias), columns)
}

// usesColumns looks for a column of a table below v, visiting every field as
// collectReads does. columns has those that can be meant without the table's name.
func (s *Session) usesColumns(v reflect.Value, table string, columns map[string]bool) bool {
	uses := func(names ...string) bool {
		return slices.ContainsFunc(names, func(name string) bool {
			name = strings.ToLower(name)
			return columns[name] || name == table || strings.HasPrefix(name, table+".")
		})
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		return !v.IsNil() && s.usesColumns(v.Elem(), table, columns)
	case reflect.Slice:
		for i := range v.Len() {
			if s.usesColumns(v.Index(i), table, columns) {
				return true
			}
		}
	case reflect.Struct:
		if v.Type().PkgPath() != astPackage {
			return false
		}
		found := false
		switch n := v.Interface().(type) {
		case ast.SelectStmt:
			// The columns of its own tables hide those outside.
			columns = maps.Clone(columns)
			names := []string{n.TableName}
			for _, join := range n.Joins {
				names = append(names, join.TableName)
			}
			for _, name := range names {
				if meta, err := s.mtm.Catalog().GetTable(name); err == nil {
					for _, col := range meta.Columns {
						delete(columns, strings.ToLower(col.Name))
					}
				}
			}
			found = uses(n.DistinctOn...) || uses(n.GroupBy...)
		case ast.ColumnRef:
			found = uses(n.Name)
		case ast.SelectColumn:
			found = uses(n.Name)
		case ast.AggregateFunc:
			found = uses(n.Arg)
		case ast.OrderByClause:
			found = uses(n.Column)
		case ast.WindowSpec:
			found = uses(n.PartitionBy...)
		case ast.GroupingSet:
			found = uses(n.Columns...)
		case ast.MatchAgainstExpr:
			found = uses(n.Columns...)
		}
		for i := 0; i < v.NumField() && !found; i++ {
			found = v.Type().Field(i).IsExported() && s.usesColumns(v.Field(i), table, columns)
		}
		return found
	}
	return false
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

func (s *Session) checkViewOwner(name string) error {
	if view := s.mtm.Catalog().GetView(name); view != nil && view.Owner != s.currentUser {
		return fmt.Errorf("%w: user %q does not own view %s", auth.ErrAccessDenied, s.currentUser, name)
	}
	return nil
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
	// Even with DO NOTHING, the condition tells what is in the target.
	if err := s.checkPrivilege(stmt.TargetTable, auth.PrivSelect); err != nil {
		return err
	}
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
	if s.procCat != nil {
		if err := s.procCat.Disown(username); err != nil {
			return err
		}
	}
	return s.mtm.Catalog().Disown(username)
}

func noSuchUser(name string) error {
	return sqlstate.Errorf(sqlstate.UndefinedObject, "role %q does not exist", name)
}

// changePrivileges does what GRANT and REVOKE have in common: it calls change
// for every user and table, once it is sure that all exist and that the current
// user may decide about them.
func (s *Session) changePrivileges(g ast.Privileges, change func(user, table string, privs ...auth.Priv) error) error {
	if s.userCat == nil {
		return errors.New("user management not enabled (no user catalog)")
	}
	for _, name := range g.Users {
		if !s.userCat.UserExists(name) {
			return noSuchUser(name)
		}
	}
	if g.Other != "" {
		return nil // everyone has these rights
	}
	if err := s.requireDatabaseSelected(); err != nil {
		return err
	}
	superuser := s.currentUser == ""
	if user, err := s.userCat.GetUser(s.currentUser); err == nil && user.Superuser {
		superuser = true
	}
	names := g.Tables
	if g.AllTables {
		names = s.mtm.ListTables()
	}
	var tables []string
	for _, name := range names {
		meta, err := s.mtm.Catalog().GetTable(name)
		if err != nil {
			if s.executor.view(name) != nil {
				return sqlstate.Errorf(sqlstate.FeatureNotSupported, "%s is a view: grant privileges on the tables that it reads instead", name)
			}
			return sqlstate.Errorf(sqlstate.UndefinedTable, "relation %q does not exist", name)
		}
		if !superuser {
			if err := s.requireOwner(meta); err != nil {
				return err
			}
		}
		tables = append(tables, meta.QualifiedName())
	}
	privs := make([]auth.Priv, len(g.Names))
	for i, name := range g.Names {
		privs[i] = auth.Priv(name)
	}
	for _, user := range g.Users {
		for _, table := range tables {
			if err := change(user, table, privs...); err != nil {
				return err
			}
		}
	}
	return nil
}
