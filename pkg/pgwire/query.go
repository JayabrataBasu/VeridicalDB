package pgwire

import (
	"errors"
	"fmt"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/parse"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// Running statements, by the simple and by the extended query protocol.

// PreparedStatement holds a parsed statement.
type PreparedStatement struct {
	stmt      ast.Statement // nil if the query was empty
	paramOIDs []int32
	columns   []catalog.Column // of the result; none if it has no rows
}

// Portal holds a bound statement ready for execution.
type Portal struct {
	statement *PreparedStatement
	stmt      ast.Statement // with the parameters filled in
	formats   []int16       // of the result columns
	result    *exec.Result  // once executed
	sent      int           // how many of its rows the client has
}

func protocolError(format string, args ...any) error {
	return sqlstate.Errorf(sqlstate.ProtocolViolation, format, args...)
}

// handleQuery implements the simple query protocol. All statements of a message
// are one transaction, unless they begin or end one themselves. The first error
// ends the message.
func (c *Conn) handleQuery(payload []byte) error {
	c.skipToSync = false
	query, _ := ReadCString(payload)
	statements := parse.Split(query)
	if len(statements) == 0 {
		if err := c.writer.WriteMessage(MsgEmptyQueryResponse, nil); err != nil {
			return err
		}
	}
	for _, text := range statements {
		if err := c.simpleStatement(text, len(statements) > 1); err != nil {
			if err := c.fail(err); err != nil {
				return err
			}
			break
		}
	}
	return c.sync()
}

func (c *Conn) simpleStatement(text string, several bool) error {
	stmt, err := exec.Parse(text)
	if err != nil {
		return err
	}
	if err := c.checkFailed(stmt); err != nil {
		return err
	}
	if stmt, ok := stmt.(*ast.CopyStmt); ok {
		return c.copy(stmt)
	}
	if several && joinsTransaction(stmt) {
		c.session.BeginImplicit()
	}
	d, err := c.session.Describe(stmt, nil)
	if err != nil {
		return err
	}
	if len(d.Params) > 0 {
		return sqlstate.Errorf(sqlstate.UndefinedParameter, "there is no parameter $%d", len(d.Params))
	}
	result, err := c.execute(stmt)
	if err != nil {
		return err
	}
	if len(d.Columns) != len(result.Columns) {
		return errResultChanged
	}
	if len(d.Columns) > 0 {
		if err := c.sendRowDescription(d.Columns, nil); err != nil {
			return ioError{err}
		}
	}
	for _, row := range result.Rows {
		if err := c.sendDataRow(row, d.Columns, nil); err != nil {
			return err
		}
	}
	return c.sendCommandComplete(commandTag(stmt, result, len(result.Rows)))
}

// ioError is a failure to write to the client.
type ioError struct{ error }

func (e ioError) Unwrap() error { return e.error }

var errResultChanged = sqlstate.Errorf(sqlstate.FeatureNotSupported, "cached plan must not change result type")

// joinsTransaction reports whether a statement is undone if one that was sent
// together with it fails. The definition of tables, for one, never is.
func joinsTransaction(stmt ast.Statement) bool {
	switch stmt.(type) {
	case *ast.SelectStmt, *ast.UnionStmt, *ast.InsertStmt, *ast.UpdateStmt, *ast.DeleteStmt, *ast.MergeStmt,
		*ast.TruncateTableStmt, *ast.CallStmt, *ast.ExecuteStmt:
		return true
	}
	return false
}

// checkFailed returns an error if the transaction has failed and the statement
// does not end it.
func (c *Conn) checkFailed(stmt ast.Statement) error {
	if !c.failed {
		return nil
	}
	switch stmt := stmt.(type) {
	case *ast.CommitStmt, *ast.RollbackStmt:
		return nil
	case *ast.SavepointStmt:
		if stmt.Action == "ROLLBACK TO" {
			return nil
		}
	}
	return sqlstate.Errorf(sqlstate.FailedTransaction, "current transaction is aborted, commands ignored until end of transaction block")
}

// execute runs a statement. What PostgreSQL only warns of is no error here.
func (c *Conn) execute(stmt ast.Statement) (*exec.Result, error) {
	if _, ok := stmt.(*ast.CommitStmt); ok && c.failed {
		if _, err := c.session.Execute(&ast.RollbackStmt{}); err != nil {
			return nil, err
		}
		c.failed = false
		return &exec.Result{Message: "ROLLBACK"}, nil
	}
	result, err := c.session.Execute(stmt)
	if err == nil {
		switch stmt.(type) {
		case *ast.RollbackStmt, *ast.SavepointStmt:
			c.failed = false
		}
		return result, nil
	}
	code := sqlstate.Of(err)
	switch stmt.(type) {
	case *ast.BeginStmt:
		if code != sqlstate.ActiveTransaction {
			return nil, err
		}
	case *ast.CommitStmt, *ast.RollbackStmt:
		if code != sqlstate.NoActiveTransaction {
			return nil, err
		}
	default:
		return nil, err
	}
	if err := c.sendNotice(MsgNoticeResponse, "WARNING", code, err.Error()); err != nil {
		return nil, ioError{err}
	}
	return &exec.Result{}, nil
}

// fail tells the client about an error. It returns one only if that is not
// possible.
func (c *Conn) fail(err error) error {
	var broken ioError
	if errors.As(err, &broken) {
		return broken.error
	}
	if endErr := c.session.EndImplicit(false); endErr != nil {
		c.server.logger.Error("rollback failed", "id", c.id, "error", endErr)
	}
	c.failed = c.session.InTransaction()
	return c.sendError("ERROR", sqlstate.Of(err), err.Error())
}

// sync ends what the client has sent together.
func (c *Conn) sync() error {
	c.skipToSync = false
	if err := c.session.EndImplicit(true); err != nil {
		if err := c.sendError("ERROR", sqlstate.Of(err), err.Error()); err != nil {
			return err
		}
	}
	if err := c.sendReadyForQuery(); err != nil {
		return err
	}
	return c.bufW.Flush()
}

func commandTag(stmt ast.Statement, result *exec.Result, rows int) string {
	switch stmt := stmt.(type) {
	case *ast.SelectStmt, *ast.UnionStmt:
		return fmt.Sprintf("SELECT %d", rows)
	case *ast.InsertStmt:
		return fmt.Sprintf("INSERT 0 %d", result.RowsAffected)
	case *ast.UpdateStmt:
		return fmt.Sprintf("UPDATE %d", result.RowsAffected)
	case *ast.DeleteStmt:
		return fmt.Sprintf("DELETE %d", result.RowsAffected)
	case *ast.MergeStmt:
		return fmt.Sprintf("MERGE %d", result.RowsAffected)
	case *ast.BeginStmt:
		return "BEGIN"
	case *ast.CommitStmt:
		if result.Message == "ROLLBACK" {
			return "ROLLBACK"
		}
		return "COMMIT"
	case *ast.RollbackStmt:
		return "ROLLBACK"
	case *ast.SavepointStmt:
		if stmt.Action == "ROLLBACK TO" {
			return "ROLLBACK"
		}
		return stmt.Action
	case *ast.SetStmt:
		if stmt.Reset {
			return "RESET"
		}
		return "SET"
	case *ast.CreateTableStmt:
		return "CREATE TABLE"
	case *ast.DropTableStmt:
		return "DROP TABLE"
	case *ast.AlterTableStmt:
		return "ALTER TABLE"
	case *ast.TruncateTableStmt:
		return "TRUNCATE TABLE"
	case *ast.CreateIndexStmt, *ast.CreateFTSIndexStmt:
		return "CREATE INDEX"
	case *ast.DropIndexStmt, *ast.DropFTSIndexStmt:
		return "DROP INDEX"
	case *ast.CreateExtensionStmt:
		return "CREATE EXTENSION"
	case *ast.DeclareCursorStmt:
		return "DECLARE CURSOR"
	case *ast.FetchStmt:
		return fmt.Sprintf("FETCH %d", rows)
	case *ast.CloseCursorStmt:
		return "CLOSE CURSOR"
	case *ast.LockTableStmt:
		return "LOCK TABLE"
	case *ast.AlterOwnerStmt:
		return "ALTER " + stmt.Kind
	case *ast.CreateSequenceStmt:
		return "CREATE SEQUENCE"
	case *ast.AlterSequenceStmt:
		return "ALTER SEQUENCE"
	case *ast.DropSequenceStmt:
		return "DROP SEQUENCE"
	case *ast.CreateViewStmt:
		return "CREATE VIEW"
	case *ast.DropViewStmt:
		return "DROP VIEW"
	case *ast.CreateDatabaseStmt:
		return "CREATE DATABASE"
	case *ast.DropDatabaseStmt:
		return "DROP DATABASE"
	case *ast.UseDatabaseStmt:
		return "USE"
	case *ast.CreateUserStmt:
		return "CREATE ROLE"
	case *ast.AlterUserStmt:
		return "ALTER ROLE"
	case *ast.DropUserStmt:
		return "DROP ROLE"
	case *ast.GrantStmt:
		return "GRANT"
	case *ast.RevokeStmt:
		return "REVOKE"
	case *ast.CreateTriggerStmt:
		return "CREATE TRIGGER"
	case *ast.DropTriggerStmt:
		return "DROP TRIGGER"
	case *ast.CreateFunctionStmt:
		return "CREATE FUNCTION"
	case *ast.DropFunctionStmt:
		return "DROP FUNCTION"
	case *ast.CreateProcedureStmt:
		return "CREATE PROCEDURE"
	case *ast.DropProcedureStmt:
		return "DROP PROCEDURE"
	case *ast.CallStmt:
		return "CALL"
	case *ast.PrepareStmt:
		return "PREPARE"
	case *ast.DeallocateStmt:
		return "DEALLOCATE"
	case *ast.ShowStmt, *ast.ShowProceduresStmt, *ast.ShowFunctionsStmt:
		return "SHOW"
	case *ast.ExplainStmt:
		return "EXPLAIN"
	case *ast.VacuumStmt:
		return "VACUUM"
	case *ast.AnalyzeStmt:
		return "ANALYZE"
	case *ast.ExecuteStmt:
		if len(result.Columns) == 0 {
			return fmt.Sprintf("UPDATE %d", result.RowsAffected)
		}
	}
	if len(result.Columns) > 0 {
		return fmt.Sprintf("SELECT %d", rows)
	}
	return "OK"
}

func (c *Conn) sendRowDescription(columns []catalog.Column, formats []int16) error {
	buf := NewBuffer()
	buf.WriteInt16(int16(len(columns)))
	for i, col := range columns {
		oid, size, modifier := columnType(col)
		buf.WriteString(col.Name)
		buf.WriteInt32(0) // table OID: not given
		buf.WriteInt16(0) // column number
		buf.WriteInt32(oid)
		buf.WriteInt16(size)
		buf.WriteInt32(modifier)
		buf.WriteInt16(formatOf(formats, i))
	}
	return c.writer.WriteMessage(MsgRowDescription, buf.Bytes())
}

// formatOf returns the format of value i. Without formats all are text, and a
// single one is for all.
func formatOf(formats []int16, i int) int16 {
	switch {
	case len(formats) == 0:
		return formatText
	case len(formats) == 1:
		return formats[0]
	}
	return formats[i]
}

func (c *Conn) sendDataRow(row []catalog.Value, columns []catalog.Column, formats []int16) error {
	buf := NewBuffer()
	buf.WriteInt16(int16(len(row)))
	for i, val := range row {
		if val.IsNull {
			buf.WriteInt32(-1)
			continue
		}
		var data []byte
		var err error
		if elem := columns[i].Elem; elem != catalog.TypeUnknown {
			data, err = encodeArray(val, elem, formatOf(formats, i))
		} else {
			data, err = encodeValue(val, columns[i].Type, formatOf(formats, i))
		}
		if err != nil {
			return err
		}
		buf.WriteInt32(int32(len(data)))
		buf.WriteBytes(data)
	}
	if err := c.writer.WriteMessage(MsgDataRow, buf.Bytes()); err != nil {
		return ioError{err}
	}
	return nil
}

func (c *Conn) sendCommandComplete(tag string) error {
	if err := c.writer.WriteMessage(MsgCommandComplete, append([]byte(tag), 0)); err != nil {
		return ioError{err}
	}
	return nil
}

func (c *Conn) sendError(severity, code, message string) error {
	return c.sendNotice(MsgErrorResponse, severity, code, message)
}

func (c *Conn) sendNotice(kind byte, severity, code, message string) error {
	var data []byte
	for _, field := range []struct {
		kind byte
		text string
	}{{FieldSeverity, severity}, {FieldSeverityNonLocal, severity}, {FieldSQLStateCode, code}, {FieldMessage, message}} {
		data = append(data, field.kind)
		data = append(data, field.text...)
		data = append(data, 0)
	}
	return c.writer.WriteMessage(kind, append(data, 0))
}

// message reads the parts of a message. Once it is too short, all are zero.
type message struct {
	data  []byte
	short bool
}

func (m *message) take(n int) []byte {
	if n < 0 || n > len(m.data) {
		m.short, m.data = true, nil
		return make([]byte, max(0, min(n, 4)))
	}
	part := m.data[:n]
	m.data = m.data[n:]
	return part
}

func (m *message) int16() int16 { return ReadInt16(m.take(2)) }
func (m *message) int32() int32 { return ReadInt32(m.take(4)) }

func (m *message) string() string {
	for i, b := range m.data {
		if b == 0 {
			return string(m.take(i + 1)[:i])
		}
	}
	m.short = true
	return ""
}

// count reads how many items of at least size bytes follow. It may be any
// number up to 65535.
func (m *message) count(size int) int {
	n := int(uint16(m.int16()))
	if n*size > len(m.data) {
		m.short = true
		return 0
	}
	return n
}

func (m *message) formats() ([]int16, error) {
	formats := make([]int16, m.count(2))
	for i := range formats {
		if formats[i] = m.int16(); formats[i] != formatText && formats[i] != formatBinary {
			return nil, protocolError("unknown format code %d", formats[i])
		}
	}
	return formats, nil
}

func (m *message) end(name string) error {
	if m.short || len(m.data) > 0 {
		return protocolError("invalid %s message", name)
	}
	return nil
}

func (c *Conn) handleParse(payload []byte) error {
	m := message{data: payload}
	name, query := m.string(), m.string()
	oids := make([]int32, m.count(4))
	for i := range oids {
		oids[i] = m.int32()
	}
	if err := m.end("Parse"); err != nil {
		return err
	}
	if _, ok := c.statements[name]; ok && name != "" {
		return sqlstate.Errorf("42P05", "prepared statement %q already exists", name)
	}
	delete(c.statements, name)

	prepared := &PreparedStatement{paramOIDs: oids}
	switch texts := parse.Split(query); len(texts) {
	case 0:
	case 1:
		var err error
		if prepared.stmt, err = exec.Parse(texts[0]); err != nil {
			return err
		}
		if err := c.checkFailed(prepared.stmt); err != nil {
			return err
		}
		if _, ok := prepared.stmt.(*ast.CopyStmt); ok {
			break // no parameters, and no rows
		}
		if err := c.describe(prepared); err != nil {
			return err
		}
	default:
		return sqlstate.Errorf(sqlstate.SyntaxError, "cannot insert multiple commands into a prepared statement")
	}
	c.statements[name] = prepared
	return c.write(MsgParseComplete, nil)
}

// describe finds the types of a statement's parameters and result. Those of
// parameters that the client has given stay.
func (c *Conn) describe(p *PreparedStatement) error {
	known := make([]catalog.DataType, len(p.paramOIDs))
	for i, oid := range p.paramOIDs {
		known[i] = dataType(oid)
	}
	d, err := c.session.Describe(p.stmt, known)
	if err != nil {
		return err
	}
	for i, param := range d.Params {
		if i >= len(p.paramOIDs) {
			p.paramOIDs = append(p.paramOIDs, 0)
		}
		if p.paramOIDs[i] == 0 || p.paramOIDs[i] == oidUnknownType {
			p.paramOIDs[i] = paramOID(param)
		}
	}
	p.columns = d.Columns
	return nil
}

func (c *Conn) write(kind byte, payload []byte) error {
	if err := c.writer.WriteMessage(kind, payload); err != nil {
		return ioError{err}
	}
	return nil
}

func (c *Conn) prepared(name string) (*PreparedStatement, error) {
	p, ok := c.statements[name]
	if !ok {
		return nil, sqlstate.Errorf(sqlstate.InvalidStatementName, "prepared statement %q does not exist", name)
	}
	return p, nil
}

func (c *Conn) portal(name string) (*Portal, error) {
	p, ok := c.portals[name]
	if !ok {
		return nil, sqlstate.Errorf(sqlstate.InvalidCursorName, "portal %q does not exist", name)
	}
	return p, nil
}

func (c *Conn) handleBind(payload []byte) error {
	m := message{data: payload}
	portalName, statementName := m.string(), m.string()
	formats, err := m.formats()
	if err != nil {
		return err
	}
	values := make([][]byte, m.count(4))
	for i := range values {
		if size := m.int32(); size != -1 {
			values[i] = m.take(int(size))
		}
	}
	resultFormats, err := m.formats()
	if err != nil {
		return err
	}
	if err := m.end("Bind"); err != nil {
		return err
	}
	prepared, err := c.prepared(statementName)
	if err != nil {
		return err
	}
	if len(values) != len(prepared.paramOIDs) {
		return protocolError("the statement has %d parameters, but %d values were given", len(prepared.paramOIDs), len(values))
	}
	if len(formats) > 1 && len(formats) != len(values) {
		return protocolError("%d parameter formats were given for %d values", len(formats), len(values))
	}
	if len(resultFormats) > 1 && len(resultFormats) != len(prepared.columns) {
		return protocolError("%d result formats were given for %d columns", len(resultFormats), len(prepared.columns))
	}
	portal := &Portal{statement: prepared, formats: resultFormats}
	if prepared.stmt != nil {
		if err := c.checkFailed(prepared.stmt); err != nil {
			return err
		}
		params := make([]catalog.Value, len(values))
		for i, data := range values {
			oid := prepared.paramOIDs[i]
			if data == nil {
				params[i] = catalog.Null(dataType(oid))
			} else if params[i], err = decodeParam(data, oid, formatOf(formats, i)); err != nil {
				return fmt.Errorf("parameter $%d: %w", i+1, err)
			}
		}
		if portal.stmt, err = exec.SubstituteParams(prepared.stmt, params); err != nil {
			return err
		}
	}
	c.portals[portalName] = portal
	return c.write(MsgBindComplete, nil)
}

func (c *Conn) handleDescribe(payload []byte) error {
	m := message{data: payload}
	kind := m.take(1)[0]
	name := m.string()
	if err := m.end("Describe"); err != nil {
		return err
	}
	var columns []catalog.Column
	var formats []int16
	switch kind {
	case 'S':
		prepared, err := c.prepared(name)
		if err != nil {
			return err
		}
		buf := NewBuffer()
		buf.WriteInt16(int16(len(prepared.paramOIDs)))
		for _, oid := range prepared.paramOIDs {
			buf.WriteInt32(oid)
		}
		if err := c.write(MsgParameterDesc, buf.Bytes()); err != nil {
			return err
		}
		columns = prepared.columns
	case 'P':
		portal, err := c.portal(name)
		if err != nil {
			return err
		}
		columns, formats = portal.statement.columns, portal.formats
	default:
		return protocolError("invalid Describe message")
	}
	if len(columns) == 0 {
		return c.write(MsgNoData, nil)
	}
	if err := c.sendRowDescription(columns, formats); err != nil {
		return ioError{err}
	}
	return nil
}

func (c *Conn) handleExecute(payload []byte) error {
	m := message{data: payload}
	name, maxRows := m.string(), int(m.int32())
	if err := m.end("Execute"); err != nil {
		return err
	}
	portal, err := c.portal(name)
	if err != nil {
		return err
	}
	if portal.stmt == nil {
		return c.write(MsgEmptyQueryResponse, nil)
	}
	columns := portal.statement.columns
	if portal.result == nil {
		if err := c.checkFailed(portal.stmt); err != nil {
			return err
		}
		if stmt, ok := portal.stmt.(*ast.CopyStmt); ok {
			portal.result = &exec.Result{}
			return c.copy(stmt)
		}
		if joinsTransaction(portal.stmt) {
			c.session.BeginImplicit()
		}
		if portal.result, err = c.execute(portal.stmt); err != nil {
			return err
		}
		if len(portal.result.Columns) != len(columns) {
			return errResultChanged
		}
	} else if len(columns) == 0 {
		return sqlstate.Errorf("55000", "portal %q cannot be run again", name)
	}

	rows := portal.result.Rows[portal.sent:]
	suspended := maxRows > 0 && len(rows) > maxRows
	if suspended {
		rows = rows[:maxRows]
	}
	for _, row := range rows {
		if err := c.sendDataRow(row, columns, portal.formats); err != nil {
			return err
		}
	}
	portal.sent += len(rows)
	if suspended {
		return c.write(MsgPortalSuspended, nil)
	}
	return c.sendCommandComplete(commandTag(portal.stmt, portal.result, len(rows)))
}

func (c *Conn) handleClose(payload []byte) error {
	m := message{data: payload}
	kind := m.take(1)[0]
	name := m.string()
	if err := m.end("Close"); err != nil {
		return err
	}
	switch kind {
	case 'S':
		delete(c.statements, name)
	case 'P':
		delete(c.portals, name)
	default:
		return protocolError("invalid Close message")
	}
	return c.write(MsgCloseComplete, nil)
}
