package pgwire

import (
	"crypto/tls"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/engine"
	"github.com/JayabrataBasu/VeridicalDB/pkg/log"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
)

func startLimitServer(t *testing.T, change func(*ServerConfig)) (*Server, *engine.DB) {
	t.Helper()
	t.Setenv("VERIDICALDB_DEFAULT_ADMIN_PASSWORD", featureMatrixAdminPassword)
	db, err := engine.Open(engine.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	cfg := ServerConfig{Host: "127.0.0.1", Logger: log.New(io.Discard, log.LevelError, log.FormatText), NewSession: db.NewSession}
	if change != nil {
		change(&cfg)
	}
	s := NewServer(cfg)
	if err := s.Start(0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Stop() })
	return s, db
}

func dialServer(t *testing.T, s *Server) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", s.listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func login(t *testing.T, s *Server) net.Conn {
	t.Helper()
	return loginAs(t, s, "admin", featureMatrixAdminPassword)
}

func loginAs(t *testing.T, s *Server, user, password string) net.Conn {
	t.Helper()
	conn := dialServer(t, s)
	if _, err := startupAuthAndDrainReady(conn, user, password); err != nil {
		t.Fatal(err)
	}
	return conn
}

// wantClosed checks that the server closes conn, soon.
func wantClosed(t *testing.T, conn net.Conn) []byte {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	data, err := io.ReadAll(conn)
	if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("server kept the connection open")
	}
	return data
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for " + what)
		}
	}
}

func TestDroppedConnectionEndsItsTransaction(t *testing.T) {
	s, db := startLimitServer(t, nil)
	conn := login(t, s)
	mustWireQuery(t, conn, `BEGIN`)
	if db.TxnManager().ActiveCount() != 1 {
		t.Fatal("no transaction is open")
	}
	_ = conn.Close()
	eventually(t, "the transaction to end", func() bool { return db.TxnManager().ActiveCount() == 0 })
}

func TestPanicOnlyEndsItsOwnConnection(t *testing.T) {
	broken := true
	s, _ := startLimitServer(t, func(c *ServerConfig) {
		newSession := c.NewSession
		c.NewSession = func() *exec.Session {
			if broken {
				broken = false
				panic("bug")
			}
			return newSession()
		}
	})
	conn := dialServer(t, s)
	_ = sendStartup(conn, "admin", "")
	wantClosed(t, conn)
	mustWireQuery(t, login(t, s), `SELECT 1`)
}

func TestConnectionLimit(t *testing.T) {
	s, _ := startLimitServer(t, func(c *ServerConfig) { c.MaxConnections = 2 })
	first := login(t, s)
	login(t, s)
	third := dialServer(t, s)
	if err := sendStartup(third, "admin", ""); err != nil {
		t.Fatal(err)
	}
	if reply := string(wantClosed(t, third)); !strings.Contains(reply, "53300") || !strings.Contains(reply, "too many") {
		t.Errorf("reply = %q, want a too-many-connections error", reply)
	}
	_ = first.Close()
	eventually(t, "a free slot", func() bool { return s.sessions.Load() < 2 })
	mustWireQuery(t, login(t, s), `SELECT 1`)
}

func TestReadTimeout(t *testing.T) {
	s, _ := startLimitServer(t, func(c *ServerConfig) { c.ReadTimeout = 150 * time.Millisecond })
	wantClosed(t, dialServer(t, s)) // never sends a startup message

	idle := login(t, s)
	time.Sleep(400 * time.Millisecond)
	mustWireQuery(t, idle, `SELECT 1`) // being idle between queries is fine

	stalled := login(t, s)
	if _, err := stalled.Write([]byte{MsgQuery, 0, 0, 0, 50, 'S', 'E'}); err != nil {
		t.Fatal(err)
	}
	wantClosed(t, stalled)
}

func TestWriteTimeout(t *testing.T) {
	s, db := startLimitServer(t, func(c *ServerConfig) { c.WriteTimeout = 150 * time.Millisecond })
	conn := login(t, s)
	for _, q := range []string{`CREATE DATABASE big`, `USE big`, `CREATE TABLE t (v TEXT)`} {
		mustWireQuery(t, conn, q)
	}
	insert := `INSERT INTO t VALUES ('` + strings.Repeat("x", 3000) + `')` + strings.Repeat(`,('`+strings.Repeat("x", 3000)+`')`, 199)
	mustWireQuery(t, conn, insert)
	mustWireQuery(t, conn, `BEGIN`)
	// Ask for far more than the socket buffers hold, and read nothing.
	for i := 0; i < 60; i++ {
		if err := sendFrontendMessage(conn, MsgQuery, []byte("SELECT * FROM t\x00")); err != nil {
			break
		}
	}
	eventually(t, "the server to give up", func() bool { return db.TxnManager().ActiveCount() == 0 })
}

func TestStartupSelectsDatabase(t *testing.T) {
	s, _ := startLimitServer(t, nil)
	admin := login(t, s)
	for _, q := range []string{`CREATE DATABASE shop`, `USE shop`, `CREATE TABLE items (id INT)`} {
		mustWireQuery(t, admin, q)
	}
	conn := dialServer(t, s)
	if err := sendStartup(conn, "admin", "shop"); err != nil {
		t.Fatal(err)
	}
	if err := sendFrontendMessage(conn, MsgPassword, []byte(featureMatrixAdminPassword+"\x00")); err != nil {
		t.Fatal(err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := readMessagesUntilReady(conn); err != nil {
		t.Fatal(err)
	}
	mustWireQuery(t, conn, `SELECT id FROM items`)
}

func sendStartup(conn net.Conn, user, database string) error {
	buf := NewBuffer()
	buf.WriteInt32(ProtocolVersionNumber)
	buf.WriteString("user")
	buf.WriteString(user)
	if database != "" {
		buf.WriteString("database")
		buf.WriteString(database)
	}
	_ = buf.WriteByte(0)
	msg := NewBuffer()
	msg.WriteInt32(int32(4 + len(buf.Bytes())))
	msg.WriteBytes(buf.Bytes())
	_, err := conn.Write(msg.Bytes())
	return err
}

func TestSeveralStatementsInOneQuery(t *testing.T) {
	s, _ := startLimitServer(t, nil)
	conn := login(t, s)
	mustWireQuery(t, conn, `CREATE DATABASE m; USE m; CREATE TABLE t (id INT); INSERT INTO t VALUES (1);`)
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	msgs, err := sendSimpleQueryAndDrainReady(conn, `SELECT id FROM t; SELECT id FROM t; SELECT nope FROM t; INSERT INTO t VALUES (2)`)
	if err != nil {
		t.Fatal(err)
	}
	count := func(msgs []backendMessage, kind byte) (n int) {
		for _, m := range msgs {
			if m.msgType == kind {
				n++
			}
		}
		return n
	}
	if n := count(msgs, MsgDataRow); n != 2 {
		t.Errorf("got %d rows, want one from each of the first two statements", n)
	}
	if n := count(msgs, MsgErrorResponse); n != 1 {
		t.Errorf("got %d errors, want 1", n)
	}
	msgs, err = sendSimpleQueryAndDrainReady(conn, `SELECT id FROM t`)
	if err != nil {
		t.Fatal(err)
	}
	if n := count(msgs, MsgDataRow); n != 1 {
		t.Error("ran a statement after one that failed")
	}
}

// A client without TLS is refused before it can send its password.
func TestTLSRequired(t *testing.T) {
	s, _ := startLimitServer(t, func(cfg *ServerConfig) {
		cfg.TLSConfig = &tls.Config{}
		cfg.TLSRequired = true
	})
	conn := dialServer(t, s)
	buf := NewBuffer()
	buf.WriteInt32(ProtocolVersionNumber)
	buf.WriteString("user")
	buf.WriteString("admin")
	buf.WriteBytes([]byte{0})
	size := NewBuffer()
	size.WriteInt32(int32(len(buf.Bytes()) + 4))
	if _, err := conn.Write(append(size.Bytes(), buf.Bytes()...)); err != nil {
		t.Fatal(err)
	}
	got := wantClosed(t, conn)
	if len(got) == 0 || got[0] != MsgErrorResponse || !strings.Contains(string(got), "C28000\x00") || !strings.Contains(string(got), "TLS") {
		t.Errorf("a client without TLS got %q", got)
	}
}
