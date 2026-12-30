package pgwire

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
)

// COPY: many rows as one stream of text, CSV or binary data.

// copyBatch is how many rows COPY FROM inserts at once.
const copyBatch = 1000

// copyHeader starts binary data. Then come flags and the size of an extension.
const copyHeader = "PGCOPY\n\xff\r\n\x00"

func badCopy(format string, args ...any) error {
	return sqlstate.Errorf("22P04", format, args...)
}

// copy runs a COPY statement, including the exchange of data.
func (c *Conn) copy(stmt *ast.CopyStmt) error {
	c.session.BeginImplicit()
	query := stmt.Query
	if query == nil {
		selected := &ast.SelectStmt{TableName: stmt.TableName}
		for _, name := range stmt.Columns {
			selected.Columns = append(selected.Columns, ast.SelectColumn{Name: name})
		}
		if len(stmt.Columns) == 0 {
			selected.Columns = []ast.SelectColumn{{Star: true}}
		}
		query = selected
	}
	d, err := c.session.Describe(query, nil)
	if err != nil {
		return err
	}
	if len(d.Params) > 0 {
		return sqlstate.Errorf(sqlstate.UndefinedParameter, "COPY cannot have parameters")
	}
	if len(d.Columns) == 0 {
		return sqlstate.Errorf(sqlstate.FeatureNotSupported, "the query of COPY must return rows")
	}
	var n int
	if stmt.From {
		n, err = c.copyIn(stmt, d.Columns)
	} else {
		n, err = c.copyOut(stmt, query, d.Columns)
	}
	if err != nil {
		return err
	}
	return c.sendCommandComplete(fmt.Sprintf("COPY %d", n))
}

func (c *Conn) sendCopyResponse(kind byte, stmt *ast.CopyStmt, columns int) error {
	format := int16(formatText)
	if stmtBinary(stmt) {
		format = formatBinary
	}
	buf := NewBuffer()
	buf.WriteBytes([]byte{byte(format)})
	buf.WriteInt16(int16(columns))
	for range columns {
		buf.WriteInt16(format)
	}
	return c.write(kind, buf.Bytes())
}

func (c *Conn) copyOut(stmt *ast.CopyStmt, query ast.Statement, columns []catalog.Column) (int, error) {
	result, err := c.session.Execute(query)
	if err != nil {
		return 0, err
	}
	if len(result.Columns) != len(columns) {
		return 0, errResultChanged
	}
	out := copyWriter{stmt: stmt, columns: columns}
	for i, col := range columns {
		quote := stmt.QuoteAll || slices.ContainsFunc(stmt.QuoteColumns, func(name string) bool { return strings.EqualFold(name, col.Name) })
		out.quote = append(out.quote, quote)
		if stmt.Header {
			if i > 0 {
				out.buf = append(out.buf, (*stmt.Delimiter)[0])
			}
			out.text(col.Name, false)
		}
	}
	if err := c.sendCopyResponse(MsgCopyOutResponse, stmt, len(columns)); err != nil {
		return 0, err
	}
	if stmt.Header {
		if err := c.write(MsgCopyData, append(out.buf, '\n')); err != nil {
			return 0, err
		}
	}
	binary := stmtBinary(stmt)
	var header []byte // goes with the first row, or else with the end
	if binary {
		header = append([]byte(copyHeader), make([]byte, 8)...)
	}
	for _, row := range result.Rows {
		data, err := out.row(row)
		if err != nil {
			return 0, err
		}
		if header != nil {
			data, header = append(header, data...), nil
		}
		if err := c.write(MsgCopyData, data); err != nil {
			return 0, err
		}
	}
	if binary {
		if err := c.write(MsgCopyData, append(header, 0xff, 0xff)); err != nil {
			return 0, err
		}
	}
	return len(result.Rows), c.write(MsgCopyDone, nil)
}

type copyWriter struct {
	stmt    *ast.CopyStmt
	columns []catalog.Column
	quote   []bool // whether to quote a column even if it is not necessary
	buf     []byte
}

func (w *copyWriter) row(row []catalog.Value) ([]byte, error) {
	w.buf = w.buf[:0]
	binary := stmtBinary(w.stmt)
	format := int16(formatText)
	if binary {
		format = formatBinary
		w.buf = append(w.buf, byte(len(row)>>8), byte(len(row)))
	}
	for i, v := range row {
		if i > 0 && !binary {
			w.buf = append(w.buf, (*w.stmt.Delimiter)[0])
		}
		if v.IsNull {
			if binary {
				w.buf = append(w.buf, 0xff, 0xff, 0xff, 0xff)
			} else {
				w.buf = append(w.buf, *w.stmt.Null...)
			}
			continue
		}
		var data []byte
		var err error
		if elem := w.columns[i].Elem; elem != catalog.TypeUnknown {
			data, err = encodeArray(v, elem, format)
		} else {
			data, err = encodeValue(v, w.columns[i].Type, format)
		}
		if err != nil {
			return nil, err
		}
		if binary {
			n := len(data)
			w.buf = append(w.buf, byte(n>>24), byte(n>>16), byte(n>>8), byte(n))
			w.buf = append(w.buf, data...)
		} else {
			w.text(string(data), w.quote[i])
		}
	}
	if !binary {
		w.buf = append(w.buf, '\n')
	}
	return w.buf, nil
}

func stmtBinary(stmt *ast.CopyStmt) bool { return stmt.Format == "binary" }

// text appends a value, escaped as the format needs.
func (w *copyWriter) text(s string, quote bool) {
	delimiter := (*w.stmt.Delimiter)[0]
	if w.stmt.Format == "csv" {
		q, escape := (*w.stmt.Quote)[0], (*w.stmt.Escape)[0]
		// A NULL is never quoted, so a text that looks like one must be.
		if !quote && s != *w.stmt.Null && s != `\.` && !strings.ContainsAny(s, string([]byte{delimiter, q, '\r', '\n'})) {
			w.buf = append(w.buf, s...)
			return
		}
		w.buf = append(w.buf, q)
		for i := range len(s) {
			if s[i] == q || s[i] == escape {
				w.buf = append(w.buf, escape)
			}
			w.buf = append(w.buf, s[i])
		}
		w.buf = append(w.buf, q)
		return
	}
	for i := range len(s) {
		if k := strings.IndexByte("\b\f\n\r\t\v", s[i]); k >= 0 {
			w.buf = append(w.buf, '\\', "bfnrtv"[k])
			continue
		}
		if s[i] == '\\' || s[i] == delimiter {
			w.buf = append(w.buf, '\\')
		}
		w.buf = append(w.buf, s[i])
	}
}

// copyStream reads the data that a client sends for COPY FROM.
type copyStream struct {
	c    *Conn
	data []byte
	err  error // io.EOF once the client has sent everything
}

func (s *copyStream) Read(p []byte) (int, error) {
	for len(s.data) == 0 {
		if s.err != nil {
			return 0, s.err
		}
		s.next()
	}
	n := copy(p, s.data)
	s.data = s.data[n:]
	return n, nil
}

func (s *copyStream) next() {
	if s.c.server.readTimeout > 0 {
		_ = s.c.conn.SetReadDeadline(time.Time{}) // the client may take its time between messages
	}
	kind, payload, err := s.c.reader.ReadMessage()
	switch {
	case err != nil:
		s.err = ioError{err}
	case kind == MsgCopyData:
		s.data = payload
	case kind == MsgCopyDone:
		s.err = io.EOF
	case kind == MsgCopyFail:
		reason, _ := ReadCString(payload)
		s.err = sqlstate.Errorf("57014", "COPY from stdin failed: %s", reason)
	case kind == MsgFlush, kind == MsgSync: // libpq sends one before it knows that this is a COPY
	default:
		s.err = protocolError("unexpected message type %q during COPY from stdin", kind)
	}
}

func (c *Conn) copyIn(stmt *ast.CopyStmt, columns []catalog.Column) (int, error) {
	insert := &ast.InsertStmt{TableName: stmt.TableName, Columns: stmt.Columns}
	if err := c.session.Authorize(insert); err != nil {
		return 0, err
	}
	if err := c.sendCopyResponse(MsgCopyInResponse, stmt, len(columns)); err != nil {
		return 0, err
	}
	if err := c.bufW.Flush(); err != nil {
		return 0, ioError{err}
	}

	stream := &copyStream{c: c}
	in := &copyReader{stmt: stmt, columns: columns, r: bufio.NewReaderSize(stream, 64<<10)}
	n := 0
	flush := func() error {
		if len(insert.ValuesList) == 0 {
			return nil
		}
		if _, err := c.session.Execute(insert); err != nil {
			return fmt.Errorf("COPY %s, rows %d to %d: %w", stmt.TableName, n-len(insert.ValuesList)+1, n, err)
		}
		insert.ValuesList = nil
		return nil
	}
	if err := in.start(); err != nil && err != io.EOF {
		return 0, err
	}
	for {
		row, err := in.row()
		if err == io.EOF {
			break
		}
		if err != nil {
			var broken ioError
			if errors.As(err, &broken) || sqlstate.Of(err) == "57014" {
				return 0, err
			}
			return 0, fmt.Errorf("COPY %s, row %d: %w", stmt.TableName, n+1, err)
		}
		insert.ValuesList = append(insert.ValuesList, row)
		if n++; len(insert.ValuesList) == copyBatch {
			if err := flush(); err != nil {
				return 0, err
			}
		}
	}
	// Whatever comes after the end marker does not count.
	for stream.err == nil {
		stream.next()
	}
	if stream.err != io.EOF {
		return 0, stream.err
	}
	return n, flush()
}

// copyReader reads rows in one of the formats.
type copyReader struct {
	stmt    *ast.CopyStmt
	columns []catalog.Column
	r       *bufio.Reader
	oids    []int32 // binary only
}

// start reads what comes before the first row.
func (in *copyReader) start() error {
	if stmtBinary(in.stmt) {
		header := make([]byte, len(copyHeader)+8)
		if _, err := io.ReadFull(in.r, header); err != nil {
			return in.cut(err)
		}
		if string(header[:len(copyHeader)]) != copyHeader {
			return badCopy("COPY file signature not recognized")
		}
		if _, err := in.r.Discard(int(uint32(ReadInt32(header[len(header)-4:])))); err != nil {
			return in.cut(err)
		}
		for _, col := range in.columns {
			oid, _, _ := columnType(col)
			in.oids = append(in.oids, oid)
		}
		return nil
	}
	if !in.stmt.Header {
		return nil
	}
	fields, err := in.fields()
	if err != nil || !in.stmt.MatchHeader {
		return err
	}
	if len(fields) != len(in.columns) {
		return badCopy("wrong number of fields in header line: got %d, expected %d", len(fields), len(in.columns))
	}
	for i, field := range fields {
		if field == nil || *field != in.columns[i].Name {
			return badCopy("column name mismatch in header line field %d: expected %q", i+1, in.columns[i].Name)
		}
	}
	return nil
}

// cut turns the end of the data into an error where more is needed.
func (in *copyReader) cut(err error) error {
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return badCopy("unexpected end of COPY data")
	}
	return err
}

// row returns the values of the next row, or io.EOF.
func (in *copyReader) row() ([]ast.Expression, error) {
	if stmtBinary(in.stmt) {
		return in.binaryRow()
	}
	fields, err := in.fields()
	if err != nil {
		return nil, err
	}
	switch {
	case len(fields) < len(in.columns):
		return nil, badCopy("missing data for column %q", in.columns[len(fields)].Name)
	case len(fields) > len(in.columns):
		return nil, badCopy("extra data after last expected column")
	}
	row := make([]ast.Expression, len(fields))
	for i, field := range fields {
		if field == nil {
			row[i] = &ast.LiteralExpr{Value: catalog.Null(in.columns[i].Type)}
			continue
		}
		if !utf8.ValidString(*field) || strings.IndexByte(*field, 0) >= 0 {
			return nil, sqlstate.Errorf("22021", "column %q: invalid byte sequence for encoding \"UTF8\"", in.columns[i].Name)
		}
		v, err := exec.ParseText(*field, in.columns[i].Type)
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", in.columns[i].Name, err)
		}
		row[i] = &ast.LiteralExpr{Value: v}
	}
	return row, nil
}

func (in *copyReader) binaryRow() ([]ast.Expression, error) {
	var size [4]byte
	if _, err := io.ReadFull(in.r, size[:2]); err != nil {
		return nil, in.cut(err)
	}
	n := ReadInt16(size[:2])
	if n == -1 {
		return nil, io.EOF
	}
	if int(n) != len(in.columns) {
		return nil, badCopy("row field count is %d, expected %d", n, len(in.columns))
	}
	row := make([]ast.Expression, n)
	for i := range row {
		if _, err := io.ReadFull(in.r, size[:]); err != nil {
			return nil, in.cut(err)
		}
		length := ReadInt32(size[:])
		if length == -1 {
			row[i] = &ast.LiteralExpr{Value: catalog.Null(in.columns[i].Type)}
			continue
		}
		if length < 0 || length > messageLimit {
			return nil, badCopy("invalid field size")
		}
		// Memory is only taken as the data arrives, not as announced.
		var data bytes.Buffer
		if _, err := io.CopyN(&data, in.r, int64(length)); err != nil {
			return nil, in.cut(err)
		}
		v, err := decodeParam(data.Bytes(), in.oids[i], formatBinary)
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", in.columns[i].Name, err)
		}
		row[i] = &ast.LiteralExpr{Value: v}
	}
	return row, nil
}

// fields returns the fields of the next line, with nil for NULL, or io.EOF.
func (in *copyReader) fields() ([]*string, error) {
	if in.stmt.Format == "csv" {
		return in.csvFields()
	}
	var line []byte
	for {
		part, err := in.r.ReadSlice('\n')
		line = append(line, part...)
		if err == bufio.ErrBufferFull && len(line) < messageLimit {
			continue
		}
		if err != nil && (err != io.EOF || len(line) == 0) {
			return nil, err
		}
		// A line end that is escaped belongs to the value.
		if n := len(line) - 1; err == nil && (n-len(bytes.TrimRight(line[:n], `\`)))%2 == 1 {
			continue
		}
		break
	}
	line = bytes.TrimSuffix(line, []byte("\n"))
	line = bytes.TrimSuffix(line, []byte("\r"))
	if string(line) == `\.` {
		return nil, io.EOF
	}
	var fields []*string
	delimiter := (*in.stmt.Delimiter)[0]
	for start, i := 0, 0; ; i++ {
		if i < len(line) && line[i] == '\\' {
			i++ // the next character does not end the field
			continue
		}
		if i < len(line) && line[i] != delimiter {
			continue
		}
		raw := line[start:min(i, len(line))]
		if string(raw) == *in.stmt.Null {
			fields = append(fields, nil)
		} else {
			value := unescapeCopy(raw)
			fields = append(fields, &value)
		}
		if i >= len(line) {
			return fields, nil
		}
		start = i + 1
	}
}

func unescapeCopy(raw []byte) string {
	if bytes.IndexByte(raw, '\\') < 0 {
		return string(raw)
	}
	digits := func(s []byte, limit int, base byte) (value byte, n int) {
		for n < len(s) && n < limit {
			d := s[n] | 0x20
			switch {
			case s[n] >= '0' && s[n] <= '9':
				d = s[n] - '0'
			case d >= 'a' && d <= 'f':
				d -= 'a' - 10
			default:
				return value, n
			}
			if d >= base {
				return value, n
			}
			value = value*base + d
			n++
		}
		return value, n
	}
	out := make([]byte, 0, len(raw))
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' || i+1 == len(raw) {
			out = append(out, raw[i])
			continue
		}
		i++
		if k := strings.IndexByte("bfnrtv", raw[i]); k >= 0 {
			out = append(out, "\b\f\n\r\t\v"[k])
		} else if value, n := digits(raw[i:], 3, 8); n > 0 {
			out = append(out, value)
			i += n - 1
		} else if value, n := digits(raw[i+1:], 2, 16); raw[i] == 'x' && n > 0 {
			out = append(out, value)
			i += n
		} else {
			out = append(out, raw[i])
		}
	}
	return string(out)
}

func (in *copyReader) csvFields() ([]*string, error) {
	delimiter, quote, escape := (*in.stmt.Delimiter)[0], (*in.stmt.Quote)[0], (*in.stmt.Escape)[0]
	var fields []*string
	var field []byte
	inQuotes, quoted, some := false, false, false
	add := func() {
		if value := string(field); quoted || value != *in.stmt.Null {
			fields = append(fields, &value)
		} else {
			fields = append(fields, nil)
		}
		field, quoted = field[:0], false
	}
	for {
		ch, err := in.r.ReadByte()
		if err == io.EOF {
			switch {
			case inQuotes:
				return nil, badCopy("unterminated CSV quoted field")
			case !some:
				return nil, io.EOF
			}
			ch = '\n' // the last line may lack it
		} else if err != nil {
			return nil, err
		}
		some = true
		if len(field) > messageLimit {
			return nil, badCopy("field is too long")
		}
		if inQuotes {
			if ch == escape {
				if next, _ := in.r.Peek(1); len(next) == 1 && (next[0] == quote || next[0] == escape) {
					field = append(field, next[0])
					_, _ = in.r.Discard(1)
					continue
				}
			}
			if ch == quote {
				inQuotes = false
			} else {
				field = append(field, ch)
			}
			continue
		}
		switch ch {
		case quote:
			inQuotes, quoted = true, true
		case delimiter:
			add()
		case '\r':
			if next, _ := in.r.Peek(1); len(next) == 0 || next[0] == '\n' {
				continue // part of the line end
			}
			field = append(field, ch)
		case '\n':
			if len(fields) == 0 && !quoted && string(field) == `\.` {
				return nil, io.EOF
			}
			add()
			return fields, nil
		default:
			field = append(field, ch)
		}
	}
}
