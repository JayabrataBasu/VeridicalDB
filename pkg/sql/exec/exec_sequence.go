package exec

import (
	"fmt"
	"math"
	"strings"

	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Sequences, and the functions that use them. An AUTO_INCREMENT column has one
// too, which only exists by its name: table_column_seq.

func isSequenceFunction(name string) bool {
	switch strings.TrimPrefix(strings.ToUpper(name), "PG_CATALOG.") {
	case "NEXTVAL", "CURRVAL", "SETVAL":
		return true
	}
	return false
}

// withoutRegclass returns the arguments of a sequence function with the name in
// place of 'name'::regclass, whose value is a number.
func withoutRegclass(args []ast.Expression) []ast.Expression {
	if len(args) > 0 {
		if cast, ok := args[0].(*ast.FunctionExpr); ok && cast.Name == "REGCLASS" && len(cast.Args) == 1 {
			return append([]ast.Expression{cast.Args[0]}, args[1:]...)
		}
	}
	return args
}

// takesValues reports whether an expression calls NEXTVAL.
func takesValues(expr ast.Expression) (sequence ast.Expression, ok bool) {
	visitExpr(expr, func(x ast.Expression) {
		if fn, is := x.(*ast.FunctionExpr); is && isSequenceFunction(fn.Name) {
			ok = true
			if args := withoutRegclass(fn.Args); len(args) > 0 {
				sequence = args[0]
			}
		}
	})
	return sequence, ok
}

// serialColumn finds the AUTO_INCREMENT column that a name of a sequence is for.
func (e *MVCCExecutor) serialColumn(name string) (*catalog.TableMeta, int) {
	for _, t := range e.tables() {
		for i, col := range t.Columns {
			if col.AutoIncrement && strings.EqualFold(serialName(t, col), name) {
				return t, i
			}
		}
	}
	return nil, 0
}

func serialName(t *catalog.TableMeta, col catalog.Column) string {
	return t.Name + "_" + col.Name + "_seq"
}

func (e *MVCCExecutor) noSequence(name string) error {
	_, err := e.mtm.Catalog().GetTable(name)
	if err == nil || e.view(name) != nil {
		return sqlstate.Errorf("42809", "%q is not a sequence", name)
	}
	return sqlstate.Errorf(sqlstate.UndefinedTable, "sequence %q does not exist", name)
}

func (e *MVCCExecutor) sequenceExists(name string) error {
	name = unqualified(name)
	if e.mtm.Catalog().GetSequence(name) == nil {
		if t, _ := e.serialColumn(name); t == nil {
			return e.noSequence(name)
		}
	}
	return nil
}

// sequenceFunction evaluates NEXTVAL, CURRVAL and SETVAL.
func (e *MVCCExecutor) sequenceFunction(function string, args []catalog.Value) (catalog.Value, error) {
	function = strings.TrimPrefix(strings.ToUpper(function), "PG_CATALOG.")
	fail := func(err error) (catalog.Value, error) { return catalog.Value{}, err }
	most := 1
	if function == "SETVAL" {
		most = 3
	}
	if len(args) == 0 || len(args) > most || function == "SETVAL" && len(args) < 2 {
		return fail(sqlstate.Errorf(sqlstate.UndefinedFunction, "wrong number of arguments for %s", function))
	}
	for _, arg := range args {
		if arg.IsNull {
			return catalog.Null(catalog.TypeInt64), nil
		}
	}
	name := unqualified(args[0].String())
	cat := e.mtm.Catalog()
	seq := cat.GetSequence(name)
	var table *catalog.TableMeta
	var column int
	if seq == nil {
		if table, column = e.serialColumn(name); table == nil {
			return fail(e.noSequence(name))
		}
		name = serialName(table, table.Columns[column])
	} else {
		name = seq.Name
	}
	key := catalog.Qualify(cat.Database(), name)
	s := e.session

	if function == "CURRVAL" {
		if s != nil {
			if v, ok := s.sequenceValues[key]; ok {
				return catalog.NewInt64(v), nil
			}
		}
		return fail(sqlstate.Errorf("55000", "currval of sequence %q is not yet defined in this session", name))
	}
	if s != nil && s.isReadOnly() {
		return fail(sqlstate.Errorf("25006", "cannot execute %s in a read-only transaction", strings.ToLower(function)))
	}

	var value int64
	var err error
	if function == "NEXTVAL" {
		if table != nil {
			value, err = e.mtm.NextID(table, column)
		} else {
			value, err = e.mtm.NextValue(name)
		}
	} else {
		var v catalog.Value
		if v, err = coerceValueMVCC(args[1], catalog.TypeInt64); err != nil {
			return fail(err)
		}
		value = v.Int64
		called := len(args) < 3 || args[2].Bool
		if s != nil {
			if err := s.mayChangeSequence(seq, table); err != nil {
				return fail(err)
			}
		}
		if table != nil {
			err = e.setSerial(table, column, value, called)
		} else {
			err = cat.SetValue(name, value, called)
		}
		if !called {
			return catalog.NewInt64(value), err
		}
	}
	if err != nil {
		return fail(err)
	}
	if s != nil {
		if s.sequenceValues == nil {
			s.sequenceValues = make(map[string]int64)
		}
		s.sequenceValues[key] = value
		if function == "NEXTVAL" {
			s.lastSequence = key
		}
	}
	return catalog.NewInt64(value), nil
}

// setSerial is SETVAL for an AUTO_INCREMENT column, which never gets a value
// again that it had.
func (e *MVCCExecutor) setSerial(table *catalog.TableMeta, column int, value int64, called bool) error {
	last := value
	if !called {
		last--
	}
	is, err := e.mtm.LastID(table, column)
	if err != nil {
		return err
	}
	if last < is {
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "setval: column %q of table %q already had the value %d, and can only go on from there",
			table.Columns[column].Name, table.Name, is)
	}
	return e.mtm.RaiseID(table, column, catalog.NewInt64(last))
}

// lastValue evaluates LASTVAL.
func (s *Session) lastValue() (catalog.Value, error) {
	if s == nil || s.lastSequence == "" {
		return catalog.Value{}, sqlstate.Errorf("55000", "lastval is not yet defined in this session")
	}
	return catalog.NewInt64(s.sequenceValues[s.lastSequence]), nil
}

// tookSerial remembers the value that a row got from an AUTO_INCREMENT column,
// for CURRVAL and LASTVAL.
func (e *MVCCExecutor) tookSerial(t *catalog.TableMeta, col catalog.Column, value int64) {
	s := e.session
	if s == nil {
		return
	}
	if s.sequenceValues == nil {
		s.sequenceValues = make(map[string]int64)
	}
	s.lastSequence = catalog.Qualify(e.mtm.Catalog().Database(), serialName(t, col))
	s.sequenceValues[s.lastSequence] = value
}

// serialSequence evaluates PG_GET_SERIAL_SEQUENCE.
func (e *MVCCExecutor) serialSequence(table, column string) (catalog.Value, error) {
	meta, err := e.mtm.Catalog().GetTable(unqualified(table))
	if err != nil {
		return catalog.Value{}, err
	}
	for _, col := range meta.Columns {
		if !strings.EqualFold(col.Name, column) {
			continue
		}
		if col.AutoIncrement {
			return catalog.NewText(infoSchema + "." + serialName(meta, col)), nil
		}
		for _, s := range e.mtm.Catalog().ListSequences() {
			if s.TableID == meta.ID && s.Column == col.Name {
				return catalog.NewText(infoSchema + "." + s.Name), nil
			}
		}
		return catalog.Null(catalog.TypeText), nil
	}
	return catalog.Value{}, unknownColumn(column)
}

// applySequenceOptions changes s as the options say, and checks the result.
func (e *MVCCExecutor) applySequenceOptions(s *catalog.Sequence, o ast.SequenceOptions, create bool) error {
	invalid := func(format string, args ...any) error { return sqlstate.Errorf("22023", format, args...) }
	if o.Increment != nil {
		s.Increment = *o.Increment
	}
	if s.Increment == 0 {
		return invalid("INCREMENT must not be zero")
	}
	least, greatest := int64(math.MinInt64), int64(math.MaxInt64)
	switch o.Type {
	case catalog.TypeUnknown:
		if !create {
			least, greatest = s.Min, s.Max
			if o.NoMin || o.NoMax {
				least, greatest = typeBounds(s.Type)
			}
		}
	case catalog.TypeInt32:
		s.Type = "integer"
		if o.Small {
			s.Type = "smallint"
		}
		least, greatest = typeBounds(s.Type)
	case catalog.TypeInt64:
		s.Type = "bigint"
	default:
		return invalid("sequence type must be smallint, integer, or bigint")
	}
	if create || o.Type != catalog.TypeUnknown || o.NoMin || o.NoMax {
		// The bound that counting starts from is 1 or -1.
		if create || o.NoMin || o.Type != catalog.TypeUnknown && s.Min < least {
			if s.Min = least; s.Increment > 0 {
				s.Min = 1
			}
		}
		if create || o.NoMax || o.Type != catalog.TypeUnknown {
			if s.Max = greatest; s.Increment < 0 {
				s.Max = -1
			}
		}
	}
	if o.Min != nil {
		s.Min = *o.Min
	}
	if o.Max != nil {
		s.Max = *o.Max
	}
	if s.Min >= s.Max {
		return invalid("MINVALUE (%d) must be less than MAXVALUE (%d)", s.Min, s.Max)
	}
	if o.Cycle != nil {
		s.Cycle = *o.Cycle
	}
	switch {
	case o.Start != nil:
		s.Start = *o.Start
	case create && s.Increment > 0:
		s.Start = s.Min
	case create:
		s.Start = s.Max
	}
	if s.Start < s.Min || s.Start > s.Max {
		return invalid("START value (%d) must be between MINVALUE (%d) and MAXVALUE (%d)", s.Start, s.Min, s.Max)
	}
	if o.RestartWith != nil && (*o.RestartWith < s.Min || *o.RestartWith > s.Max) {
		return invalid("RESTART value (%d) must be between MINVALUE (%d) and MAXVALUE (%d)", *o.RestartWith, s.Min, s.Max)
	}
	if o.Owned {
		s.TableID, s.Column = 0, ""
	}
	if o.OwnerTable != "" {
		meta, err := e.mtm.Catalog().GetTable(o.OwnerTable)
		if err != nil {
			return err
		}
		for _, col := range meta.Columns {
			if strings.EqualFold(col.Name, o.OwnerColumn) {
				if !isInteger(col.Type) {
					return sqlstate.Errorf(sqlstate.FeatureNotSupported, "a sequence can only belong to an integer column")
				}
				s.TableID, s.Column = meta.ID, col.Name
			}
		}
		if s.Column == "" {
			return unknownColumn(o.OwnerColumn)
		}
	}
	return nil
}

func typeBounds(name string) (least, greatest int64) {
	switch name {
	case "smallint":
		return math.MinInt16, math.MaxInt16
	case "integer":
		return math.MinInt32, math.MaxInt32
	}
	return math.MinInt64, math.MaxInt64
}

func (e *MVCCExecutor) executeCreateSequence(stmt *ast.CreateSequenceStmt) (*Result, error) {
	if err := checkName("sequence", stmt.Name); err != nil {
		return nil, err
	}
	message := &Result{Message: "CREATE SEQUENCE"}
	if stmt.IfNotExists && e.mtm.Catalog().GetSequence(stmt.Name) != nil {
		return message, nil
	}
	if t, _ := e.serialColumn(stmt.Name); t != nil {
		return nil, sqlstate.Errorf(sqlstate.DuplicateTable, "sequence %q already exists: it belongs to table %q", stmt.Name, t.Name)
	}
	s := catalog.Sequence{Name: stmt.Name, Type: "bigint", Increment: 1}
	if e.session != nil {
		s.Owner = e.session.currentUser
	}
	if err := e.applySequenceOptions(&s, stmt.Options, true); err != nil {
		return nil, err
	}
	return message, e.mtm.Catalog().CreateSequence(s)
}

func (e *MVCCExecutor) executeAlterSequence(stmt *ast.AlterSequenceStmt) (*Result, error) {
	cat, message := e.mtm.Catalog(), &Result{Message: "ALTER SEQUENCE"}
	s := cat.GetSequence(stmt.Name)
	if s == nil {
		if stmt.IfExists {
			return message, nil
		}
		return nil, e.noSequence(stmt.Name)
	}
	next := *s
	if err := e.applySequenceOptions(&next, stmt.Options, false); err != nil {
		return nil, err
	}
	restart := stmt.Options.RestartWith
	if stmt.Options.Restart && restart == nil {
		restart = &next.Start
	}
	return message, cat.AlterSequence(s.Name, restart, func(s *catalog.Sequence) error {
		s.Type, s.Start, s.Increment, s.Min, s.Max, s.Cycle = next.Type, next.Start, next.Increment, next.Min, next.Max, next.Cycle
		s.TableID, s.Column = next.TableID, next.Column
		return nil
	})
}

func (e *MVCCExecutor) executeDropSequence(stmt *ast.DropSequenceStmt) (*Result, error) {
	cat := e.mtm.Catalog()
	drop := make(map[int]bool)
	for _, name := range stmt.Names {
		s := cat.GetSequence(name)
		if s == nil {
			if stmt.IfExists {
				continue
			}
			return nil, e.noSequence(name)
		}
		if t, col := e.sequenceUser(s.Name); t != nil {
			return nil, sqlstate.Errorf("2BP01", "cannot drop sequence %q: the default of column %q of table %q uses it", s.Name, col, t.Name)
		}
		drop[s.ID] = true
	}
	return &Result{Message: "DROP SEQUENCE"}, cat.DropSequences(func(s *catalog.Sequence) bool { return drop[s.ID] })
}

// sequenceOfDefault returns the name of the sequence that the default of a column
// takes values from, or "".
func (e *MVCCExecutor) sequenceOfDefault(col catalog.Column) string {
	if !isSequenceDefault(col) {
		return ""
	}
	expr, err := e.storedExpr(col.DefaultExpr)
	if err != nil {
		return ""
	}
	arg, _ := takesValues(expr)
	if x, ok := arg.(*ast.LiteralExpr); ok {
		return unqualified(x.Value.String())
	}
	return ""
}

// sequenceUser finds a column whose default uses a sequence.
func (e *MVCCExecutor) sequenceUser(name string) (*catalog.TableMeta, string) {
	for _, t := range e.tables() {
		for _, col := range t.Columns {
			if strings.EqualFold(e.sequenceOfDefault(col), name) {
				return t, col.Name
			}
		}
	}
	return nil, ""
}

// checkSequenceDefault checks a default that takes values from a sequence,
// without taking one.
func (e *MVCCExecutor) checkSequenceDefault(sequence ast.Expression, def ast.ColumnDef) error {
	x, ok := sequence.(*ast.LiteralExpr)
	if !ok {
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "nextval needs the name of a sequence as a string")
	}
	if err := e.sequenceExists(x.Value.String()); err != nil {
		return err
	}
	if !isInteger(def.Type) && def.Type != catalog.TypeDecimal && def.Type != catalog.TypeText {
		return fmt.Errorf("the type of the column does not fit nextval")
	}
	return nil
}

func isSequenceDefault(col catalog.Column) bool { return strings.Contains(col.DefaultExpr, "NEXTVAL(") }

// plainNames returns a copy of a default without casts to REGCLASS in calls of
// sequence functions.
func plainNames(expr ast.Expression) ast.Expression {
	plain, err := mapExpr(expr, func(x ast.Expression) (ast.Expression, error) {
		if fn, ok := x.(*ast.FunctionExpr); ok && isSequenceFunction(fn.Name) {
			c := *fn
			c.Name, c.Args = "NEXTVAL", withoutRegclass(fn.Args)
			return &c, nil
		}
		return nil, nil
	})
	if err != nil {
		return expr
	}
	return plain
}

// isReadOnly reports whether the current transaction, or the next, is.
func (s *Session) isReadOnly() bool {
	if s.currentTx == nil {
		value, _ := s.Setting("default_transaction_read_only")
		return isOn(value)
	}
	return s.readOnly
}

// mayChangeSequence checks that the current user may set the value of a
// sequence or, if it is nil, of a column of a table.
func (s *Session) mayChangeSequence(seq *catalog.Sequence, table *catalog.TableMeta) error {
	if s.userCat == nil || s.currentUser == "" {
		return nil
	}
	if user, err := s.userCat.GetUser(s.currentUser); err == nil && user.Superuser {
		return nil
	}
	if seq == nil {
		return s.requireOwner(table)
	}
	if seq.Owner != s.currentUser {
		return fmt.Errorf("%w: user %q does not own sequence %s", auth.ErrAccessDenied, s.currentUser, seq.Name)
	}
	return nil
}

// sequenceColumns are those of a sequence that is read like a table.
var sequenceColumns = []catalog.Column{{Name: "last_value", Type: catalog.TypeInt64}, {Name: "log_cnt", Type: catalog.TypeInt64}, {Name: "is_called", Type: catalog.TypeBool}}

// sequenceRow returns the only row of such a table.
func (e *MVCCExecutor) sequenceRow(name string) (row []catalog.Value, ok bool, err error) {
	last, called := int64(1), false
	if s := e.mtm.Catalog().GetSequence(name); s != nil {
		last, called = s.Last()
	} else if t, column := e.serialColumn(name); t != nil {
		id, err := e.mtm.LastID(t, column)
		if err != nil {
			return nil, true, err
		}
		if id > 0 {
			last, called = id, true
		}
	} else {
		return nil, false, nil
	}
	return []catalog.Value{catalog.NewInt64(last), catalog.NewInt64(0), catalog.NewBool(called)}, true, nil
}
