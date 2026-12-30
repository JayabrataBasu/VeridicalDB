package pgwire

import (
	"fmt"
	"strings"
	"testing"
)

// copyIn sends a COPY FROM STDIN and its data, each part as one message.
func (w *wire) copyIn(q string, parts ...string) string {
	w.t.Helper()
	w.send(MsgQuery, append([]byte(q), 0))
	for _, part := range parts {
		w.send(MsgCopyData, []byte(part))
	}
	w.send(MsgCopyDone, nil)
	return w.receive()
}

func (w *wire) wantCopy(want, q string, parts ...string) {
	w.t.Helper()
	if got := w.copyIn(q, parts...); got != want {
		w.t.Errorf("%s:\n got %s\nwant %s", q, got, want)
	}
}

func TestCopyText(t *testing.T) {
	w := dialClient(t)
	w.want(`CREATE TABLE t (id INT PRIMARY KEY, s TEXT, n NUMERIC(6,2), b BOOL DEFAULT true)`, "C(CREATE TABLE) Z(I)")
	// Rows and even escapes may be split between messages.
	w.wantCopy("G C(COPY 3) Z(I)", `COPY t (id, s, n) FROM STDIN`, "1\ta\\", "tb\\\\\\n\t1.5\n2\t\\N\t\\N\n3", "\t\t-7\n")
	w.want(`SELECT id, s = E'a\tb\\\n', n, b FROM t ORDER BY id`, "T(id:23,?column?:16,n:1700,b:16) D(1,t,1.50,t) D(2,NULL,NULL,t) D(3,f,-7.00,t) C(SELECT 3) Z(I)")
	w.want(`COPY t TO STDOUT`, `H d("1\ta\\tb\\\\\\n\t1.50\tt\n") d("2\t\\N\t\\N\tt\n") d("3\t\t-7.00\tt\n") c C(COPY 3) Z(I)`)
	w.want(`COPY (SELECT s, id FROM t WHERE id > 1 ORDER BY id DESC) TO STDOUT WITH (DELIMITER '|', NULL 'nil')`, `H d("|3\n") d("nil|2\n") c C(COPY 2) Z(I)`)
	// The last line may lack its end, and \. ends the data.
	w.wantCopy("G C(COPY 1) Z(I)", `COPY public.t (id) FROM stdin;`, "4")
	w.wantCopy("G C(COPY 1) Z(I)", `COPY t (id) FROM STDIN`, "5\r\n\\.\r\n")
	w.wantCopy("G C(COPY 0) Z(I)", `COPY t FROM STDIN`)
}

func TestCopyCSV(t *testing.T) {
	w := dialClient(t)
	w.want(`CREATE TABLE t (id INT, s TEXT, x TEXT)`, "C(CREATE TABLE) Z(I)")
	w.wantCopy("G C(COPY 4) Z(I)", `COPY t FROM STDIN WITH (FORMAT csv, HEADER)`,
		"id,s,x\r\n1,\"a \"\"b\"\", c\",\"\"\r\n", "2,,\"two\nlines\"\r\n3,x\"y,z\"w,\\N\r\n4, sp ,\",\"\r\n")
	w.want(`SELECT * FROM t ORDER BY id`, `T(id:23,s:25,x:25) D(1,a "b", c,) D(2,NULL,74776f0a6c696e6573) D(3,xy,zw,\N) D(4, sp ,,) C(SELECT 4) Z(I)`)
	w.want(`COPY t TO STDOUT CSV HEADER`, `H d("id,s,x\n") d("1,\"a \"\"b\"\", c\",\"\"\n") d("2,,\"two\nlines\"\n") d("3,\"xy,zw\",\\N\n") d("4, sp ,\",\"\n") c C(COPY 4) Z(I)`)
	w.want(`COPY (SELECT 1 AS a, 'x;y' AS b) TO STDOUT (FORMAT CSV, DELIMITER ';', QUOTE '''')`, `H d("1;'x;y'\n") c C(COPY 1) Z(I)`)
	w.wantCopy("G C(COPY 1) Z(I)", `COPY t (s, id) FROM STDIN DELIMITER ';' CSV NULL 'none'`, "none;9\n")
	w.want(`SELECT id, s FROM t WHERE id = 9`, "T(id:23,s:25) D(9,NULL) C(SELECT 1) Z(I)")
	w.wantCopy("G E(22P04) Z(I)", `COPY t FROM STDIN (FORMAT csv, HEADER match)`, "id,x,s\n1,2,3\n")
}

func TestCopyBinary(t *testing.T) {
	w := dialClient(t)
	w.want(`CREATE TABLE t (id INT, s TEXT)`, "C(CREATE TABLE) Z(I)")
	const header = "PGCOPY\n\xff\r\n\x00\x00\x00\x00\x00\x00\x00\x00\x00"
	row := "\x00\x02\x00\x00\x00\x04\x00\x00\x00\x07\x00\x00\x00\x02hi"
	null := "\x00\x02\x00\x00\x00\x04\x00\x00\x00\x08\xff\xff\xff\xff"
	w.wantCopy("G C(COPY 2) Z(I)", `COPY t FROM STDIN BINARY`, header+row[:9], row[9:]+null+"\xff\xff")
	w.want(`SELECT * FROM t ORDER BY id`, "T(id:23,s:25) D(7,hi) D(8,NULL) C(SELECT 2) Z(I)")
	got := w.query(`COPY (SELECT * FROM t WHERE id = 7) TO STDOUT (FORMAT binary)`)
	// The header comes with the first row, as psycopg expects.
	if want := fmt.Sprintf(`H d(%q) d("\xff\xff") c C(COPY 1) Z(I)`, header+row); got != want {
		t.Errorf("binary output:\n got %s\nwant %s", got, want)
	}
	w.want(`COPY (SELECT * FROM t WHERE id = 0) TO STDOUT (FORMAT binary)`, fmt.Sprintf(`H d(%q) c C(COPY 0) Z(I)`, header+"\xff\xff"))
	w.wantCopy("G E(22P04) Z(I)", `COPY t FROM STDIN BINARY`, "1\thi\n")
}

// All rows are stored or none, and the connection stays usable.
func TestCopyErrors(t *testing.T) {
	w := dialClient(t)
	w.want(`CREATE TABLE t (id INT PRIMARY KEY, s TEXT NOT NULL)`, "C(CREATE TABLE) Z(I)")
	var many strings.Builder
	for i := range 5000 {
		many.WriteString(strings.Repeat("1", 1+i%5) + strings.Repeat("0", i/1000))
		many.WriteString("\tx\n") // soon a duplicate
	}
	w.wantCopy("G E(23505) Z(I)", `COPY t FROM STDIN`, many.String())
	w.wantCopy("G E(23502) Z(I)", `COPY t FROM STDIN`, "1\ta\n2\t\\N\n")
	w.wantCopy("G E(22P02) Z(I)", `COPY t FROM STDIN`, "1\ta\nx\tb\n")
	w.wantCopy("G E(22P04) Z(I)", `COPY t FROM STDIN`, "1\ta\n2\n")
	w.wantCopy("G E(22P04) Z(I)", `COPY t FROM STDIN`, "1\ta\tb\n")
	w.wantCopy("G E(22021) Z(I)", `COPY t FROM STDIN`, "1\t\xff\n")
	w.wantCopy("G E(22P04) Z(I)", `COPY t FROM STDIN CSV`, "1,\"a\n")
	w.wantCopy("E(42P01) Z(I)", `COPY nosuch FROM STDIN`, "1\n")
	w.wantCopy("E(42703) Z(I)", `COPY t (nosuch) FROM STDIN`, "1\n")
	w.want(`COPY t FROM '/etc/passwd'`, "E(0A000) Z(I)")
	w.want(`COPY t TO PROGRAM 'cat'`, "E(0A000) Z(I)")
	w.send(MsgQuery, []byte("COPY t FROM STDIN\x00"))
	w.send(MsgCopyData, []byte("1\ta\n"))
	w.send(MsgCopyFail, []byte("changed my mind\x00"))
	w.wantNext("copy fail", "G E(57014) Z(I)")
	w.want(`SELECT COUNT(*) FROM t`, "T(count:20) D(0) C(SELECT 1) Z(I)")

	// In a transaction it is a statement like others.
	w.want(`BEGIN`, "C(BEGIN) Z(T)")
	w.wantCopy("G C(COPY 1) Z(T)", `COPY t FROM STDIN`, "1\ta\n")
	w.wantCopy("G E(23505) Z(E)", `COPY t FROM STDIN`, "1\ta\n")
	w.want(`ROLLBACK`, "C(ROLLBACK) Z(I)")
	w.want(`SELECT COUNT(*) FROM t`, "T(count:20) D(0) C(SELECT 1) Z(I)")
}

// With the extended protocol libpq sends a Sync before the data.
func TestCopyExtended(t *testing.T) {
	w := dialClient(t)
	w.want(`CREATE TABLE t (id INT)`, "C(CREATE TABLE) Z(I)")
	start := func(q string) {
		w.send(MsgParse, []byte("\x00"+q+"\x00\x00\x00"))
		w.send(MsgBind, []byte("\x00\x00\x00\x00\x00\x00\x00\x00"))
		w.send(MsgDescribe, []byte("P\x00"))
		w.send(MsgExecute, []byte("\x00\x00\x00\x00\x00"))
		w.send(MsgSync, nil)
	}
	start(`COPY t FROM STDIN`)
	w.send(MsgCopyData, []byte("1\n2\n"))
	w.send(MsgCopyDone, nil)
	w.send(MsgSync, nil)
	w.wantNext("copy in", "1 2 n G C(COPY 2) Z(I)")
	start(`COPY t TO STDOUT`)
	w.wantNext("copy out", `1 2 n H d("1\n") d("2\n") c C(COPY 2) Z(I)`)
}

func TestCopyNeedsPrivileges(t *testing.T) {
	s, _ := startLimitServer(t, nil)
	admin := &wire{t, login(t, s)}
	admin.want(`CREATE TABLE t (id INT)`, "C(CREATE TABLE) Z(I)")
	admin.want(`CREATE USER bob WITH PASSWORD 'pw'`, "C(CREATE ROLE) Z(I)")
	bob := &wire{t, loginAs(t, s, "bob", "pw")}
	bob.wantCopy("E(42501) Z(I)", `COPY t FROM STDIN`, "1\n")
	bob.want(`COPY t TO STDOUT`, "E(42501) Z(I)")
	admin.want(`GRANT INSERT ON t TO bob`, "C(GRANT) Z(I)")
	bob.wantCopy("G C(COPY 1) Z(I)", `COPY t FROM STDIN`, "1\n")
	bob.want(`COPY t TO STDOUT`, "E(42501) Z(I)")
}
