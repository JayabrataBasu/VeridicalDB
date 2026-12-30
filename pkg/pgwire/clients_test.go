package pgwire

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"net"
	"strings"
	"testing"
	"time"
)

// What standard drivers rely on.

type wire struct {
	t    *testing.T
	conn net.Conn
}

// dialClient logs in to a new server with a database d.
func dialClient(t *testing.T) *wire {
	t.Helper()
	s, _ := startLimitServer(t, nil)
	w := &wire{t, login(t, s)}
	_ = w.conn.SetDeadline(time.Now().Add(20 * time.Second))
	w.query(`CREATE DATABASE d; USE d`)
	return w
}

func (w *wire) send(kind byte, payload []byte) {
	w.t.Helper()
	if err := sendFrontendMessage(w.conn, kind, payload); err != nil {
		w.t.Fatal(err)
	}
}

// receive reads until ReadyForQuery and describes what came, such as
// "T(id:23) D(1) C(SELECT 1) Z(I)".
func (w *wire) receive() string {
	w.t.Helper()
	msgs, err := readMessagesUntilReady(w.conn)
	if err != nil {
		w.t.Fatal(err)
	}
	var out []string
	for _, m := range msgs {
		out = append(out, describeMessage(m))
	}
	return strings.Join(out, " ")
}

func describeMessage(m backendMessage) string {
	p := m.payload
	var parts []string
	switch m.msgType {
	case MsgRowDescription:
		n := int(ReadInt16(p))
		p = p[2:]
		for range n {
			name, k := ReadCString(p)
			format := ""
			if ReadInt16(p[k+16:]) == 1 {
				format = ":b"
			}
			parts = append(parts, fmt.Sprintf("%s:%d%s", name, ReadInt32(p[k+6:]), format))
			p = p[k+18:]
		}
	case MsgParameterDesc:
		for i := range int(ReadInt16(p)) {
			parts = append(parts, fmt.Sprint(ReadInt32(p[2+4*i:])))
		}
	case MsgDataRow:
		n := int(ReadInt16(p))
		p = p[2:]
		for range n {
			size := int(ReadInt32(p))
			p = p[4:]
			if size < 0 {
				parts = append(parts, "NULL")
				continue
			}
			cell := string(p[:size])
			if strings.ContainsFunc(cell, func(r rune) bool { return r < ' ' || r > '~' }) {
				cell = hex.EncodeToString(p[:size])
			}
			parts = append(parts, cell)
			p = p[size:]
		}
	case MsgCommandComplete:
		tag, _ := ReadCString(p)
		parts = append(parts, tag)
	case MsgErrorResponse, MsgNoticeResponse:
		parts = append(parts, readErrorField(p, FieldSQLStateCode))
	case MsgReadyForQuery:
		parts = append(parts, string(p))
	case MsgCopyData:
		parts = append(parts, fmt.Sprintf("%q", p))
	default:
		return string(m.msgType)
	}
	return string(m.msgType) + "(" + strings.Join(parts, ",") + ")"
}

func (w *wire) query(q string) string {
	w.t.Helper()
	w.send(MsgQuery, append([]byte(q), 0))
	return w.receive()
}

func (w *wire) want(q, want string) {
	w.t.Helper()
	if got := w.query(q); got != want {
		w.t.Errorf("%s:\n got %s\nwant %s", q, got, want)
	}
}

func (w *wire) wantNext(what, want string) {
	w.t.Helper()
	if got := w.receive(); got != want {
		w.t.Errorf("%s:\n got %s\nwant %s", what, got, want)
	}
}

func TestResultsHaveTypesAndTags(t *testing.T) {
	w := dialClient(t)
	w.want(`CREATE TABLE t (id SERIAL PRIMARY KEY, n BIGINT, f FLOAT, b BOOL, s VARCHAR(5), d DATE, ts TIMESTAMP, j JSON)`, "C(CREATE TABLE) Z(I)")
	w.want(`INSERT INTO t (n, f, b, s, d, ts, j) VALUES (5, 1.5, TRUE, 'x', '2026-01-02', '2026-01-02 03:04:05.5', '{"a":1}'), (6, NULL, FALSE, '', NULL, NULL, NULL)`, "C(INSERT 0 2) Z(I)")
	w.want(`SELECT * FROM t ORDER BY id`, `T(id:23,n:20,f:701,b:16,s:1043,d:1082,ts:1114,j:3802) D(1,5,1.5,t,x,2026-01-02,2026-01-02 03:04:05.5,{"a":1}) D(2,6,NULL,f,,NULL,NULL,NULL) C(SELECT 2) Z(I)`)
	w.want(`SELECT COUNT(*), id + 1, 'x' AS x FROM t WHERE id = 1 GROUP BY id`, `T(count:20,?column?:20,x:25) D(1,2,x) C(SELECT 1) Z(I)`)
	w.want(`SELECT id FROM t WHERE id = 99`, `T(id:23) C(SELECT 0) Z(I)`)
	w.want(`INSERT INTO t (n) VALUES (1) RETURNING id`, `T(id:23) D(3) C(INSERT 0 1) Z(I)`)
	w.want(`UPDATE t SET n = 1`, `C(UPDATE 3) Z(I)`)
	w.want(`DELETE FROM t WHERE id = 3`, `C(DELETE 1) Z(I)`)
	w.want(`SHOW server_version`, `T(server_version:25) D(15.0) C(SHOW) Z(I)`)
	w.want(`SET application_name = 'x'`, `C(SET) Z(I)`)
	w.want(`CREATE INDEX tn ON t (n); DROP INDEX tn; CREATE VIEW v AS SELECT 1 AS one; DROP VIEW v; DROP TABLE t`, `C(CREATE INDEX) C(DROP INDEX) C(CREATE VIEW) C(DROP VIEW) C(DROP TABLE) Z(I)`)
	w.want(` ; `, `I Z(I)`)
	w.want(`SELECT nope`, `E(42703) Z(I)`)
	w.want(`SELEC`, `E(42601) Z(I)`)
}

func TestTransactionStatusOnTheWire(t *testing.T) {
	w := dialClient(t)
	w.query(`CREATE TABLE t (id INT PRIMARY KEY)`)
	w.want(`BEGIN`, `C(BEGIN) Z(T)`)
	w.want(`BEGIN`, `N(25001) C(BEGIN) Z(T)`)
	w.want(`INSERT INTO t VALUES (1)`, `C(INSERT 0 1) Z(T)`)
	w.want(`SAVEPOINT a`, `C(SAVEPOINT) Z(T)`)
	w.want(`INSERT INTO t VALUES (1)`, `E(23505) Z(E)`)
	w.want(`SELECT 1`, `E(25P02) Z(E)`)
	w.want(`ROLLBACK TO SAVEPOINT a`, `C(ROLLBACK) Z(T)`)
	w.want(`RELEASE SAVEPOINT a`, `C(RELEASE) Z(T)`)
	w.want(`COMMIT`, `C(COMMIT) Z(I)`)
	w.want(`COMMIT`, `N(25P01) C(COMMIT) Z(I)`)
	w.want(`BEGIN; INSERT INTO t VALUES (2); SELECT 1/0`, `C(BEGIN) C(INSERT 0 1) E(22012) Z(E)`)
	w.want(`COMMIT`, `C(ROLLBACK) Z(I)`)
	w.want(`INSERT INTO t VALUES (3); INSERT INTO t VALUES (3)`, `C(INSERT 0 1) E(23505) Z(I)`)
	w.want(`INSERT INTO t VALUES (4); COMMIT; INSERT INTO t VALUES (4)`, `C(INSERT 0 1) C(COMMIT) E(23505) Z(I)`)
	w.want(`SELECT id FROM t ORDER BY id`, `T(id:23) D(1) D(4) C(SELECT 2) Z(I)`)
}

func (w *wire) parse(name, q string, oids ...int32) {
	w.send(MsgParse, buildParsePayload(name, q, oids))
}
func (w *wire) execute(portal string, max int32) {
	w.send(MsgExecute, buildExecutePayload(portal, max))
}

func TestExtendedQueryTypes(t *testing.T) {
	w := dialClient(t)
	w.query(`CREATE TABLE t (id INT PRIMARY KEY, n BIGINT, s TEXT, b BOOL, f FLOAT, d DATE, ts TIMESTAMP)`)
	w.parse("ins", `INSERT INTO t VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING *`)
	w.send(MsgDescribe, buildDescribePayload('S', "ins"))
	w.send(MsgSync, nil)
	w.wantNext("describe", `1 t(23,20,25,16,701,1082,1114) T(id:23,n:20,s:25,b:16,f:701,d:1082,ts:1114) Z(I)`)

	w.parse("json", `SELECT CASE WHEN true THEN (SELECT json_build_object('a', $1::int)) END AS j`)
	w.send(MsgDescribe, buildDescribePayload('S', "json"))
	w.send(MsgSync, nil)
	w.wantNext("a JSON function", `1 t(23) T(j:3802) Z(I)`)

	be := binary.BigEndian
	args := [][]byte{be.AppendUint32(nil, 7), be.AppendUint64(nil, 8), []byte("x"), {1}, be.AppendUint64(nil, math.Float64bits(1.5)),
		be.AppendUint32(nil, 1), be.AppendUint64(nil, 1_500_000)}
	w.send(MsgBind, buildBindPayload("", "ins", []int16{1}, args, []int16{0}))
	w.execute("", 0)
	w.send(MsgSync, nil)
	w.wantNext("binary parameters", `2 D(7,8,x,t,1.5,2000-01-02,2000-01-01 00:00:01.5) C(INSERT 0 1) Z(I)`)

	w.parse("", `SELECT id, n, b, f, d, ts, s FROM t WHERE id = $1`)
	w.send(MsgBind, buildBindPayload("p", "", nil, [][]byte{[]byte("7")}, []int16{1}))
	w.send(MsgDescribe, buildDescribePayload('P', "p"))
	w.execute("p", 0)
	w.send(MsgSync, nil)
	w.wantNext("binary results", `1 2 T(id:23:b,n:20:b,b:16:b,f:701:b,d:1082:b,ts:1114:b,s:25:b) D(00000007,0000000000000008,01,3ff8000000000000,00000001,000000000016e360,x) C(SELECT 1) Z(I)`)

	// A small integer, a list and a NULL whose types the client names.
	w.parse("", `SELECT id FROM t WHERE id = $1 AND id = ANY($2) AND $3 IS NULL`, OIDInt2, 1007, 0)
	w.send(MsgBind, buildBindPayload("", "", []int16{1, 0, 0}, [][]byte{{0, 7}, []byte("{7,9}"), nil}, nil))
	w.execute("", 0)
	w.send(MsgSync, nil)
	w.wantNext("named types", `1 2 D(7) C(SELECT 1) Z(I)`)

	w.parse("", ``)
	w.send(MsgBind, buildBindPayload("", "", nil, nil, nil))
	w.send(MsgDescribe, buildDescribePayload('P', ""))
	w.execute("", 0)
	w.send(MsgSync, nil)
	w.wantNext("empty query", `1 2 n I Z(I)`)
}

func TestExtendedQueryErrorsSkipToSync(t *testing.T) {
	w := dialClient(t)
	w.query(`CREATE TABLE t (id INT PRIMARY KEY)`)
	w.parse("bad", `SELECT * FROM missing`)
	w.send(MsgBind, buildBindPayload("", "bad", nil, nil, nil))
	w.execute("", 0)
	w.send(MsgSync, nil)
	w.wantNext("unknown table", `E(42P01) Z(I)`)

	// All that comes before a Sync is one transaction.
	w.parse("i", `INSERT INTO t VALUES ($1)`)
	for _, id := range []string{"1", "2", "1", "3"} {
		w.send(MsgBind, buildBindPayload("", "i", nil, [][]byte{[]byte(id)}, nil))
		w.execute("", 0)
	}
	w.send(MsgSync, nil)
	w.wantNext("failing batch", `1 2 C(INSERT 0 1) 2 C(INSERT 0 1) 2 E(23505) Z(I)`)
	w.want(`SELECT COUNT(*) FROM t`, `T(count:20) D(0) C(SELECT 1) Z(I)`)

	w.send(MsgBind, buildBindPayload("", "i", nil, [][]byte{[]byte("x")}, nil))
	w.execute("", 0)
	w.send(MsgSync, nil)
	w.wantNext("bad parameter", `E(22P02) Z(I)`)

	w.parse("b", `BEGIN`)
	w.send(MsgBind, buildBindPayload("", "b", nil, nil, nil))
	w.execute("", 0)
	w.send(MsgSync, nil)
	w.wantNext("begin", `1 2 C(BEGIN) Z(T)`)
	w.want(`ROLLBACK`, `C(ROLLBACK) Z(I)`)
}

func TestStartupOfClients(t *testing.T) {
	s, _ := startLimitServer(t, nil)
	mustWireQuery(t, login(t, s), `CREATE DATABASE shop`)
	start := func(version int32, params ...string) (net.Conn, []backendMessage) {
		conn := dialServer(t, s)
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		gss := NewBuffer() // libpq may ask for GSS encryption first
		gss.WriteInt32(8)
		gss.WriteInt32(80877104)
		_, _ = conn.Write(gss.Bytes())
		answer := make([]byte, 1)
		if _, err := conn.Read(answer); err != nil || answer[0] != 'N' {
			t.Fatalf("GSS request: %q, %v", answer, err)
		}
		body := NewBuffer()
		body.WriteInt32(version)
		for _, p := range params {
			body.WriteString(p)
		}
		_ = body.WriteByte(0)
		msg := NewBuffer()
		msg.WriteInt32(int32(4 + len(body.Bytes())))
		msg.WriteBytes(body.Bytes())
		_, _ = conn.Write(msg.Bytes())
		_ = sendFrontendMessage(conn, MsgPassword, []byte(featureMatrixAdminPassword+"\x00"))
		msgs, _ := readMessagesUntilReady(conn)
		return conn, msgs
	}
	conn, msgs := start(ProtocolVersionNumber+2, "user", "admin", "database", "shop", "application_name", "app", "options", "-c extra_float_digits=3")
	if !containsMsgType(msgs, 'v') || !containsMsgType(msgs, MsgReadyForQuery) {
		t.Fatalf("a client of a newer minor version cannot log in: %v", msgs)
	}
	w := &wire{t, conn}
	w.want(`SELECT current_database()`, `T(current_database:25) D(shop) C(SELECT 1) Z(I)`)
	w.want(`SHOW application_name`, `T(application_name:25) D(app) C(SHOW) Z(I)`)
	w.want(`SHOW extra_float_digits`, `T(extra_float_digits:25) D(3) C(SHOW) Z(I)`)

	refused := dialServer(t, s)
	if err := sendStartup(refused, "admin", "typo"); err != nil {
		t.Fatal(err)
	}
	_ = sendFrontendMessage(refused, MsgPassword, []byte(featureMatrixAdminPassword+"\x00"))
	if answer := wantClosed(t, refused); !strings.Contains(string(answer), "C3D000") {
		t.Errorf("unknown database: %q", answer)
	}
	// Tools connect to "postgres", and to the user's name if none is given.
	for _, params := range [][]string{{"user", "admin"}, {"user", "admin", "database", "postgres"}} {
		if _, msgs := start(ProtocolVersionNumber, params...); !containsMsgType(msgs, MsgReadyForQuery) {
			t.Errorf("%v: cannot log in", params)
		}
	}
}

func TestLargeMessages(t *testing.T) {
	w := dialClient(t)
	w.query(`CREATE TABLE t (id INT, s TEXT)`)
	var b strings.Builder
	b.WriteString(`INSERT INTO t VALUES (0, 'x')`)
	for i := range 3000 {
		fmt.Fprintf(&b, ", (%d, '%s')", i, strings.Repeat("y", 1000))
	}
	w.want(b.String(), `C(INSERT 0 3001) Z(I)`)
}
