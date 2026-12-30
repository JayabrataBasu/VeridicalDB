package exec

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// cursor is an open cursor. Its query was run when it was declared.
type cursor struct {
	result  *Result // with the rows that are left
	columns []catalog.Column
	hold    bool
	kept    bool // its transaction was committed
}

func noCursor(name string) error {
	return sqlstate.Errorf("34000", "cursor %q does not exist", name)
}

func (s *Session) handleDeclareCursor(stmt *ast.DeclareCursorStmt) (*Result, error) {
	if s.currentTx == nil && !stmt.Hold {
		return nil, sqlstate.Errorf("25P01", "DECLARE CURSOR can only be used in transaction blocks")
	}
	if s.cursors[stmt.Name] != nil {
		return nil, sqlstate.Errorf("42P03", "cursor %q already exists", stmt.Name)
	}
	result, err := s.execute(stmt.Query)
	if err != nil {
		return nil, err
	}
	columns, err := func() ([]catalog.Column, error) {
		defer s.enterStatement(false)()
		return s.executor.newTyper(nil).statement(stmt.Query)
	}()
	if err != nil {
		return nil, err
	}
	if s.cursors == nil {
		s.cursors = make(map[string]*cursor)
	}
	s.cursors[stmt.Name] = &cursor{result: result, columns: columns, hold: stmt.Hold, kept: s.currentTx == nil}
	return &Result{Message: "DECLARE CURSOR"}, nil
}

func (s *Session) handleFetch(stmt *ast.FetchStmt) (*Result, error) {
	c := s.cursors[stmt.Name]
	if c == nil {
		return nil, noCursor(stmt.Name)
	}
	n := len(c.result.Rows)
	if stmt.Count >= 0 && stmt.Count < int64(n) {
		n = int(stmt.Count)
	}
	next := *c.result
	next.Rows = slices.Clone(c.result.Rows[:n]) // so that the cursor does not keep them
	clear(c.result.Rows[:n])
	c.result.Rows = c.result.Rows[n:]
	return &next, nil
}

func (s *Session) handleCloseCursor(stmt *ast.CloseCursorStmt) (*Result, error) {
	if stmt.Name == "" {
		s.cursors = nil
	} else if s.cursors[stmt.Name] == nil {
		return nil, noCursor(stmt.Name)
	}
	delete(s.cursors, stmt.Name)
	return &Result{Message: "CLOSE CURSOR"}, nil
}

// endCursors closes the cursors that do not outlive the current transaction.
func (s *Session) endCursors(committed bool) {
	for name, c := range s.cursors {
		c.kept = c.kept || committed && c.hold
		if !c.kept {
			delete(s.cursors, name)
		}
	}
}

// handleLockTable accepts only the weakest lock, which every reader has: a
// transaction sees the same rows whatever others do.
func (s *Session) handleLockTable(stmt *ast.LockTableStmt) (*Result, error) {
	if s.currentTx == nil {
		return nil, sqlstate.Errorf("25P01", "LOCK TABLE can only be used in transaction blocks")
	}
	for _, name := range stmt.Tables {
		if _, err := s.mtm.Catalog().GetTable(name); err != nil && s.executor.view(name) == nil {
			return nil, err
		}
	}
	if stmt.Mode != "ACCESS SHARE" {
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "LOCK TABLE in %s mode is not supported: lock rows with SELECT ... FOR UPDATE", stmt.Mode)
	}
	return &Result{Message: "LOCK TABLE"}, nil
}

// handleAlterOwner makes another user the owner of something.
func (s *Session) handleAlterOwner(stmt *ast.AlterOwnerStmt) (*Result, error) {
	owner := stmt.Owner
	if owner == "" {
		owner = s.executor.userName()
	}
	super := true // whether the current user may decide about everything
	if s.userCat != nil {
		if !s.userCat.UserExists(owner) {
			return nil, noSuchUser(owner)
		}
		if s.currentUser != "" {
			user, err := s.userCat.GetUser(s.currentUser)
			super = err == nil && user.Superuser
		}
	}
	done := &Result{Message: "ALTER " + stmt.Kind}
	may := func(is string) error {
		if !super && is != s.currentUser {
			return fmt.Errorf("%w: user %q does not own %s", auth.ErrAccessDenied, s.currentUser, stmt.Name)
		}
		if !super && owner != s.currentUser {
			return fmt.Errorf("%w: only superusers can make another user the owner", auth.ErrAccessDenied)
		}
		return nil
	}

	cat := s.mtm.Catalog()
	switch stmt.Kind {
	case "DATABASE":
		if s.dbMgr == nil {
			return nil, errors.New("multi-database support not enabled")
		}
		info, err := s.dbMgr.GetDatabase(stmt.Name)
		if err != nil {
			return nil, err
		}
		if err := may(info.Owner); err != nil {
			return nil, err
		}
		return done, s.dbMgr.SetOwner(stmt.Name, owner)

	case "FUNCTION", "PROCEDURE":
		if s.procCat == nil {
			return nil, errors.New("stored function support not enabled")
		}
		find := s.procCat.GetFunction
		if stmt.Kind == "PROCEDURE" {
			find = s.procCat.GetProcedure
		}
		meta, ok := find(stmt.Name)
		if !ok {
			return nil, sqlstate.Errorf(sqlstate.UndefinedFunction, "%s %q does not exist", kindName(stmt.Kind), stmt.Name)
		}
		if err := may(meta.Owner); err != nil {
			return nil, err
		}
		return done, s.procCat.SetOwner(meta, owner)
	}

	if meta, err := cat.GetTable(stmt.Name); err == nil && stmt.Kind == "TABLE" {
		if err := may(meta.Owner); err != nil {
			return nil, err
		}
		_, err := s.mtm.AlterTable(stmt.Name, func(m *catalog.TableMeta) error {
			m.Owner = owner
			return nil
		})
		return done, err
	}
	if view := cat.GetView(stmt.Name); view != nil && stmt.Kind != "SEQUENCE" {
		if err := may(view.Owner); err != nil {
			return nil, err
		}
		changed := *view
		changed.Owner = owner
		return done, cat.CreateView(changed, true)
	}
	if stmt.Kind != "VIEW" {
		if seq := cat.GetSequence(stmt.Name); seq != nil {
			if err := may(seq.Owner); err != nil {
				return nil, err
			}
			return done, cat.AlterSequence(stmt.Name, nil, func(q *catalog.Sequence) error {
				q.Owner = owner
				return nil
			})
		}
		if table, _ := s.executor.serialColumn(stmt.Name); table != nil {
			if owner != table.Owner {
				return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "the owner of sequence %q is always that of table %q", stmt.Name, table.Name)
			}
			return done, may(table.Owner)
		}
	}
	if stmt.IfExists {
		return done, nil
	}
	return nil, sqlstate.Errorf(sqlstate.UndefinedTable, "%s %q does not exist", kindName(stmt.Kind), stmt.Name)
}

func kindName(kind string) string {
	return map[string]string{"TABLE": "relation", "VIEW": "view", "SEQUENCE": "sequence", "FUNCTION": "function", "PROCEDURE": "procedure"}[kind]
}

// exportSnapshot evaluates PG_EXPORT_SNAPSHOT: it returns the name under which
// other sessions can see the same as the current transaction.
func (s *Session) exportSnapshot() (catalog.Value, error) {
	if s == nil || s.currentTx == nil || s.autocommit {
		return catalog.Value{}, sqlstate.Errorf("25P01", "pg_export_snapshot can only be used in transaction blocks")
	}
	if s.readCommitted {
		return catalog.Value{}, sqlstate.Errorf(sqlstate.FeatureNotSupported, "pg_export_snapshot needs a REPEATABLE READ transaction")
	}
	s.txnMgr.Export(s.currentTx)
	return catalog.NewText(fmt.Sprintf("%016X-1", uint64(s.currentTx.ID))), nil
}

func (s *Session) importSnapshot(name string) (*Result, error) {
	switch {
	case s.currentTx == nil:
		return nil, sqlstate.Errorf("25P01", "SET TRANSACTION SNAPSHOT can only be used in transaction blocks")
	case s.readCommitted:
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "SET TRANSACTION SNAPSHOT needs a REPEATABLE READ transaction")
	case !s.fresh:
		return nil, sqlstate.Errorf("25001", "SET TRANSACTION SNAPSHOT must be called before any query")
	}
	digits, ok := strings.CutSuffix(name, "-1")
	id, err := strconv.ParseUint(digits, 16, 64)
	if !ok || err != nil {
		return nil, sqlstate.Errorf("22023", "invalid snapshot identifier: %q", name)
	}
	if !s.txnMgr.Import(s.currentTx, txn.TxID(id)) {
		return nil, sqlstate.Errorf(sqlstate.UndefinedObject, "snapshot %q does not exist", name)
	}
	s.fresh = false
	return &Result{Message: "SET"}, nil
}
