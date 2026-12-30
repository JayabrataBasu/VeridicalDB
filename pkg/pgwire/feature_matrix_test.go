package pgwire

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/engine"
	"github.com/JayabrataBasu/VeridicalDB/pkg/log"
)

// featureMatrixAdminPassword is a fixed admin password for this test's
// engine.Open, so the test can complete the real pgwire password handshake
// (processStartup now requires one whenever a user catalog is attached, as
// it is for every session db.NewSession produces) instead of relying on a
// randomly generated one it has no way to read back.
const featureMatrixAdminPassword = "feature-matrix-test-password"

// TestWireProtocolFeatureMatrix drives the full SQL feature surface over a real
// socket, against a server assembled the way `veridicaldb --serve` assembles
// it: an engine.DB whose NewSession wires in every optional capability.
//
// This is the acceptance test for plan phase P1 (engine.Open). Before P1 the
// "advanced" cases failed over the wire ("index manager not configured", etc.)
// because pgwire built a bare sql.NewSession; they now pass because the server
// is handed a fully-wired session factory.
//
// See: VeridicalDB Atlas, findings F1 + F2.
func TestWireProtocolFeatureMatrix(t *testing.T) {
	conn := startFeatureMatrixServer(t)

	if _, err := startupAuthAndDrainReady(conn, "admin", featureMatrixAdminPassword); err != nil {
		t.Fatalf("startup handshake failed: %v", err)
	}

	// Multi-database support is wired in, so a database must be selected first
	// — the same contract the REPL and TUI have always had.
	mustWireQuery(t, conn, `CREATE DATABASE app`)
	mustWireQuery(t, conn, `USE app`)

	t.Run("core/ddl_dml", func(t *testing.T) {
		mustWireQuery(t, conn, `CREATE TABLE t (id INT PRIMARY KEY, name TEXT, age INT)`)
		mustWireQuery(t, conn, `INSERT INTO t (id, name, age) VALUES (1, 'ada', 36), (2, 'alan', 41)`)
		mustWireQuery(t, conn, `SELECT id, name FROM t WHERE age > 38`)
		mustWireQuery(t, conn, `UPDATE t SET age = 37 WHERE id = 1`)
		mustWireQuery(t, conn, `DELETE FROM t WHERE id = 2`)
	})

	t.Run("core/aggregates", func(t *testing.T) {
		mustWireQuery(t, conn, `SELECT COUNT(*), AVG(age) FROM t`)
	})

	t.Run("core/transactions", func(t *testing.T) {
		mustWireQuery(t, conn, `BEGIN`)
		mustWireQuery(t, conn, `INSERT INTO t (id, name, age) VALUES (9, 'temp', 1)`)
		mustWireQuery(t, conn, `ROLLBACK`)
	})

	// These reach capabilities that a bare NewSession leaves nil. They are the
	// P1 acceptance criteria: each must succeed over the wire.
	t.Run("advanced/secondary_index", func(t *testing.T) {
		mustWireQuery(t, conn, `CREATE INDEX idx_t_name ON t (name)`)
		mustWireQuery(t, conn, `SELECT name FROM t WHERE age = 37`)
	})

	t.Run("advanced/full_text_search", func(t *testing.T) {
		mustWireQuery(t, conn, `CREATE FULLTEXT INDEX fts_t_name ON t (name)`)
	})

	t.Run("advanced/multi_database", func(t *testing.T) {
		mustWireQuery(t, conn, `CREATE DATABASE scratch`)
	})

	// P2.1: the wire path must enforce relational constraints, not just the REPL.
	t.Run("constraints/reject_duplicate_primary_key", func(t *testing.T) {
		mustWireQuery(t, conn, `CREATE TABLE pk_t (id INT PRIMARY KEY, v TEXT)`)
		mustWireQuery(t, conn, `INSERT INTO pk_t VALUES (1, 'a')`)
		mustWireQueryFails(t, conn, `INSERT INTO pk_t VALUES (1, 'b')`)
	})

	// Terminate cleanly.
	_, _ = conn.Write([]byte{MsgTerminate, 0, 0, 0, 4})
}

// mustWireQueryFails asserts the query returns an ErrorResponse over the wire.
func mustWireQueryFails(t *testing.T, conn net.Conn, query string) {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	msgs, err := sendSimpleQueryAndDrainReady(conn, query)
	if err != nil {
		t.Fatalf("transport error running %q: %v", query, err)
	}
	if _, ok := firstMessage(msgs, MsgErrorResponse); !ok {
		t.Fatalf("query %q: expected an ErrorResponse, got none", query)
	}
}

// mustWireQuery fails the test if the query produces an ErrorResponse.
func mustWireQuery(t *testing.T, conn net.Conn, query string) {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	msgs, err := sendSimpleQueryAndDrainReady(conn, query)
	if err != nil {
		t.Fatalf("transport error running %q: %v", query, err)
	}
	if msg, ok := firstMessage(msgs, MsgErrorResponse); ok {
		m := readErrorField(msg.payload, 'M')
		if m == "" {
			m = "<no message field>"
		}
		t.Fatalf("query %q failed: %s", query, m)
	}
}

// startupAuthAndDrainReady sends a startup message, then completes the
// cleartext-password handshake processStartup now performs whenever the
// session has a user catalog attached, and drains through ReadyForQuery.
func startupAuthAndDrainReady(conn net.Conn, username, password string) ([]backendMessage, error) {
	var startupBuf bytes.Buffer
	startupBuf.Write([]byte{0, 0, 0, 0})
	_ = binary.Write(&startupBuf, binary.BigEndian, int32(ProtocolVersionNumber))
	startupBuf.WriteString("user")
	startupBuf.WriteByte(0)
	startupBuf.WriteString(username)
	startupBuf.WriteByte(0)
	startupBuf.WriteString("database")
	startupBuf.WriteByte(0)
	startupBuf.WriteString("postgres")
	startupBuf.WriteByte(0)
	startupBuf.WriteByte(0)

	startupBytes := startupBuf.Bytes()
	binary.BigEndian.PutUint32(startupBytes[0:4], uint32(len(startupBytes)))

	if _, err := conn.Write(startupBytes); err != nil {
		return nil, err
	}

	// Expect a single AuthenticationCleartextPassword message before the
	// client may send its password.
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	hdr := make([]byte, 5)
	if _, err := io.ReadFull(conn, hdr); err != nil {
		return nil, err
	}
	authPayloadLen := int(binary.BigEndian.Uint32(hdr[1:5])) - 4
	authPayload := make([]byte, authPayloadLen)
	if authPayloadLen > 0 {
		if _, err := io.ReadFull(conn, authPayload); err != nil {
			return nil, err
		}
	}

	pwPayload := append([]byte(password), 0)
	if err := sendFrontendMessage(conn, MsgPassword, pwPayload); err != nil {
		return nil, err
	}

	return readMessagesUntilReady(conn)
}

func startFeatureMatrixServer(t *testing.T) net.Conn {
	t.Helper()
	t.Setenv("VERIDICALDB_DEFAULT_ADMIN_PASSWORD", featureMatrixAdminPassword)

	db, err := engine.Open(engine.Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	server := NewServer(ServerConfig{
		Logger:     log.New(io.Discard, log.LevelError, log.FormatText),
		NewSession: db.NewSession,
	})
	if err := server.Start(0); err != nil {
		t.Fatalf("server.Start: %v", err)
	}
	t.Cleanup(func() { _ = server.Stop() })

	addr := server.listener.Addr().(*net.TCPAddr)
	conn, err := net.DialTimeout("tcp", addr.String(), 5*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}
