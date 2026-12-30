package pgwire

import (
	"bufio"
	"context"
	cryptorand "crypto/rand"
	"crypto/tls"
	stdbinary "encoding/binary"
	"fmt"
	"io"
	"maps"
	"net"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/log"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// Server implements a PostgreSQL wire protocol server.
type Server struct {
	listener net.Listener
	logger   *log.Logger
	mtm      *catalog.MVCCTableManager
	txnMgr   *txn.Manager

	// Connection management
	connID  atomic.Uint64
	conns   map[uint64]*Conn
	connsMu sync.Mutex

	// Lifecycle
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	running atomic.Bool

	// TLS configuration
	tlsRequired bool
	tlsConfig   *tls.Config

	// newSession produces a fully-wired session per connection (see
	// ServerConfig.NewSession).
	newSession func() *exec.Session

	host         string
	maxConns     int
	readTimeout  time.Duration
	writeTimeout time.Duration
	sessions     atomic.Int64 // connections past their startup message
}

// ServerConfig holds configuration for the pgwire server.
type ServerConfig struct {
	Host   string // address to listen on; empty means all interfaces
	Port   int
	Logger *log.Logger

	// MaxConnections caps the number of sessions. 0 means no limit.
	MaxConnections int

	// ReadTimeout limits how long a client may take to log in, and to send the
	// rest of a message it has begun. Being idle in between is not limited.
	// 0 means no limit.
	ReadTimeout time.Duration

	// WriteTimeout limits how long a write to the client may block. 0 means no
	// limit.
	WriteTimeout time.Duration

	// NewSession, when set, is the source of per-connection sessions. This is
	// how callers hand the server a fully-wired session (indexes, triggers,
	// procedures, FTS, multi-database, ...). When nil the server falls back to
	// a bare exec.NewSession(MTM), which has none of those capabilities.
	NewSession func() *exec.Session

	MTM       *catalog.MVCCTableManager
	TxnMgr    *txn.Manager
	TLSConfig *tls.Config // TLS configuration (nil = TLS disabled)

	TLSRequired bool // refuse clients that do not use TLS
}

// NewServer creates a new PostgreSQL wire protocol server.
func NewServer(cfg ServerConfig) *Server {
	ctx, cancel := context.WithCancel(context.Background())

	return &Server{
		logger:       cfg.Logger,
		mtm:          cfg.MTM,
		txnMgr:       cfg.TxnMgr,
		conns:        make(map[uint64]*Conn),
		ctx:          ctx,
		cancel:       cancel,
		tlsConfig:    cfg.TLSConfig,
		tlsRequired:  cfg.TLSRequired,
		newSession:   cfg.NewSession,
		host:         cfg.Host,
		maxConns:     cfg.MaxConnections,
		readTimeout:  cfg.ReadTimeout,
		writeTimeout: cfg.WriteTimeout,
	}
}

// Start starts the server listening on the specified port.
func (s *Server) Start(port int) error {
	addr := net.JoinHostPort(s.host, strconv.Itoa(port))
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", addr, err)
	}
	s.listener = listener
	s.running.Store(true)

	tlsStatus := "disabled"
	if s.tlsConfig != nil {
		tlsStatus = "enabled"
	}
	s.logger.Info("pgwire server started", "address", addr, "tls", tlsStatus)

	s.wg.Add(1)
	go s.acceptLoop()

	return nil
}

// TLSEnabled returns whether TLS is enabled for this server.
func (s *Server) TLSEnabled() bool {
	return s.tlsConfig != nil
}

// Stop gracefully stops the server.
func (s *Server) Stop() error {
	if !s.running.Load() {
		return nil
	}
	s.running.Store(false)
	s.cancel()

	if s.listener != nil {
		_ = s.listener.Close()
	}

	s.connsMu.Lock()
	for _, conn := range s.conns {
		conn.Close()
	}
	s.connsMu.Unlock()

	s.wg.Wait()
	s.logger.Info("pgwire server stopped")
	return nil
}

func (s *Server) acceptLoop() {
	defer s.wg.Done()

	for s.running.Load() {
		conn, err := s.listener.Accept()
		if err != nil {
			if s.running.Load() {
				s.logger.Error("accept error", "error", err)
				time.Sleep(10 * time.Millisecond) // e.g. out of file descriptors
			}
			continue
		}
		if s.writeTimeout > 0 {
			conn = &writeDeadlineConn{Conn: conn, timeout: s.writeTimeout}
		}

		id := s.connID.Add(1)
		pgConn := newConn(id, conn, s)

		// Sessions are limited when they start, so that a full server can still
		// say so, and accept cancel requests. This caps the sockets before that.
		s.connsMu.Lock()
		full := s.maxConns > 0 && len(s.conns) >= s.maxConns+extraConns
		if !full {
			s.conns[id] = pgConn
		}
		s.connsMu.Unlock()
		if full {
			_ = conn.Close()
			continue
		}

		s.wg.Add(1)
		go s.handleConnection(pgConn)
	}
}

func (s *Server) cancelConnection(pid uint64, secret int32) {
	s.connsMu.Lock()
	conn, ok := s.conns[pid]
	s.connsMu.Unlock()

	if ok && conn.cancelSecret == secret {
		s.logger.Info("cancelling connection", "id", pid)
		// In a real system, we would signal the session to cancel the current query.
		// For now, we'll just close the connection to stop any ongoing work.
		conn.Close()
	}
}

// extraConns is how many connections may be starting up when the server is full.
const extraConns = 32

// writeDeadlineConn gives up on a client that does not read what it is sent.
type writeDeadlineConn struct {
	net.Conn
	timeout time.Duration
}

func (c *writeDeadlineConn) Write(p []byte) (int, error) {
	if err := c.SetWriteDeadline(time.Now().Add(c.timeout)); err != nil {
		return 0, err
	}
	return c.Conn.Write(p)
}

func (s *Server) handleConnection(c *Conn) {
	defer s.wg.Done()
	defer func() {
		if c.session != nil {
			c.session.Close() // rolls back an open transaction
		}
		if c.counted {
			s.sessions.Add(-1)
		}
		s.connsMu.Lock()
		delete(s.conns, c.id)
		s.connsMu.Unlock()
		c.Close()
	}()
	// A bug that one client runs into must not take down the others.
	defer func() {
		if r := recover(); r != nil {
			s.logger.Error("connection handler panicked", "id", c.id, "panic", r, "stack", string(debug.Stack()))
		}
	}()

	s.logger.Debug("new connection", "id", c.id, "remote", c.conn.RemoteAddr())

	if s.readTimeout > 0 {
		_ = c.conn.SetReadDeadline(time.Now().Add(s.readTimeout))
	}
	if err := c.handleStartup(); err != nil {
		s.logger.Error("startup failed", "id", c.id, "error", err)
		return
	}

	c.run()
}

// Conn represents a single client connection.
type Conn struct {
	id     uint64
	conn   net.Conn
	server *Server
	reader *MessageReader
	writer *MessageWriter
	bufW   *bufio.Writer

	// BackendKeyData fields for CancelRequest.
	cancelSecret int32

	// Session state
	session    *exec.Session
	current    atomic.Pointer[exec.Session] // the same, for Close
	parameters map[string]string

	failed     bool // the transaction; it must be rolled back
	skipToSync bool // after an error in the extended protocol

	// Prepared statements and portals (for extended query protocol)
	statements map[string]*PreparedStatement
	portals    map[string]*Portal

	// TLS state
	tlsActive bool

	counted bool // in server.sessions

	closed atomic.Bool
}

func newConn(id uint64, conn net.Conn, server *Server) *Conn {
	bufW := bufio.NewWriter(conn)
	return &Conn{
		id:           id,
		conn:         conn,
		server:       server,
		reader:       NewMessageReader(conn),
		writer:       NewMessageWriter(bufW),
		bufW:         bufW,
		cancelSecret: generateCancelSecret(id),
		parameters:   make(map[string]string),
		statements:   make(map[string]*PreparedStatement),
		portals:      make(map[string]*Portal),
	}
}

func generateCancelSecret(connID uint64) int32 {
	var b [4]byte
	if _, err := cryptorand.Read(b[:]); err == nil {
		secret := int32(stdbinary.BigEndian.Uint32(b[:]))
		if secret != 0 {
			return secret
		}
	}

	// Deterministic non-zero fallback if entropy source is unavailable.
	fallback := int32((connID*1103515245 + 12345) & 0x7fffffff)
	if fallback == 0 {
		fallback = 1
	}
	return fallback
}

// Close closes the connection.
func (c *Conn) Close() {
	if c.closed.Swap(true) {
		return
	}
	_ = c.conn.Close()
	if session := c.current.Load(); session != nil {
		session.Interrupt() // it may be waiting for another transaction
	}
}

func (c *Conn) sendReadyForQuery() error {
	status := TxnStatusIdle
	switch {
	case c.failed:
		status = TxnStatusFailed
	case c.session.InTransaction():
		status = TxnStatusInTxn
	}
	return c.writer.WriteMessage(MsgReadyForQuery, []byte{status})
}

func (c *Conn) run() {
	c.reader.limit = messageLimit
	c.reader.r = bufio.NewReaderSize(c.reader.r, 32<<10)
	for !c.closed.Load() {
		if c.server.readTimeout > 0 {
			_ = c.conn.SetReadDeadline(time.Time{}) // a client may be idle
			c.reader.onStart = func() {
				_ = c.conn.SetReadDeadline(time.Now().Add(c.server.readTimeout))
			}
		}
		msgType, payload, err := c.reader.ReadMessage()
		if err != nil {
			if err != io.EOF && !c.closed.Load() {
				c.server.logger.Error("read message error", "id", c.id, "error", err)
			}
			return
		}
		if err := c.handleMessage(msgType, payload); err != nil {
			if !c.closed.Load() {
				c.server.logger.Info("client is gone", "id", c.id, "error", err)
			}
			return
		}
	}
}

// handleMessage returns an error if the client cannot be reached.
func (c *Conn) handleMessage(msgType byte, payload []byte) error {
	var err error
	switch msgType {
	case MsgQuery:
		return c.handleQuery(payload)
	case MsgSync:
		return c.sync()
	case MsgTerminate:
		c.Close()
		return nil
	}
	if c.skipToSync {
		return nil
	}
	switch msgType {
	case MsgFlush:
		return c.bufW.Flush()
	case MsgParse:
		err = c.handleParse(payload)
	case MsgBind:
		err = c.handleBind(payload)
	case MsgDescribe:
		err = c.handleDescribe(payload)
	case MsgExecute:
		err = c.handleExecute(payload)
	case MsgClose:
		err = c.handleClose(payload)
	case MsgCopyData, MsgCopyDone, MsgCopyFail: // left over from a COPY that was refused
	case MsgFunctionCall:
		if err := c.fail(sqlstate.Errorf(sqlstate.FeatureNotSupported, "function calls are not supported")); err != nil {
			return err
		}
		return c.sync()
	default:
		err = protocolError("unknown message type %q", msgType)
	}
	if err == nil {
		return nil
	}
	c.skipToSync = true
	return c.fail(err)
}

// handleStartup processes the initial startup handshake. Before the startup
// message itself a client may ask once for each kind of encryption.
func (c *Conn) handleStartup() error {
	asked := make(map[int32]bool)
	for {
		request, err := c.startupMessage()
		if err != nil || request == 0 {
			return err
		}
		if asked[request] {
			return fmt.Errorf("the client asked twice for the same encryption")
		}
		asked[request] = true
	}
}

// startupMessage handles one message of the handshake. If that asked for
// encryption, which has been answered, it returns its code, otherwise 0.
func (c *Conn) startupMessage() (request int32, err error) {
	// Read startup message
	length, payload, err := c.reader.ReadStartup()
	if err != nil {
		return 0, fmt.Errorf("read startup: %w", err)
	}

	if length < 8 {
		return 0, fmt.Errorf("startup message too short")
	}

	// First 4 bytes of payload are the protocol version or special code
	code := ReadInt32(payload[0:4])

	switch code {
	case SSLRequestCode:
		// Client wants SSL
		return code, c.handleSSLRequest()

	case CancelRequestCode:
		// Cancel request
		if len(payload) < 12 {
			return 0, fmt.Errorf("cancel request too short")
		}
		pid := ReadInt32(payload[4:8])
		secret := ReadInt32(payload[8:12])

		c.server.cancelConnection(uint64(pid), secret)
		return 0, io.EOF // Close this connection after processing cancel

	case GSSENCRequestCode:
		if _, err := c.conn.Write([]byte{'N'}); err != nil {
			return 0, err
		}
		return code, nil

	case ProtocolVersionNumber:
		// Normal startup
		return 0, c.processStartup(payload[4:])

	default:
		if code>>16 == ProtocolVersionNumber>>16 { // a later minor version
			buf := NewBuffer()
			buf.WriteInt32(ProtocolVersionNumber)
			buf.WriteInt32(0) // options that are not known
			if err := c.writer.WriteMessage(MsgNegotiateProtocol, buf.Bytes()); err != nil {
				return 0, err
			}
			return 0, c.processStartup(payload[4:])
		}
		return 0, fmt.Errorf("unsupported protocol version: %d", code)
	}
}

// handleSSLRequest handles the PostgreSQL SSLRequest handshake.
// Per PostgreSQL protocol, server responds with 'S' if SSL is supported and will proceed
// with TLS handshake, or 'N' if SSL is not supported and client should continue without TLS.
func (c *Conn) handleSSLRequest() error {
	if c.server.tlsConfig == nil {
		// TLS not configured - send 'N' and continue without TLS
		if _, err := c.conn.Write([]byte{'N'}); err != nil {
			return fmt.Errorf("failed to send SSL rejection: %w", err)
		}
		c.server.logger.Debug("SSL not available, continuing plaintext", "id", c.id)
		return nil // the client sends another startup message
	}

	// TLS is configured - send 'S' to indicate we support SSL
	if _, err := c.conn.Write([]byte{'S'}); err != nil {
		return fmt.Errorf("failed to send SSL acceptance: %w", err)
	}

	// Perform TLS handshake
	tlsConn := tls.Server(c.conn, c.server.tlsConfig)
	if err := tlsConn.Handshake(); err != nil {
		c.server.logger.Error("TLS handshake failed", "id", c.id, "error", err)
		return fmt.Errorf("TLS handshake failed: %w", err)
	}

	// Log TLS connection details
	state := tlsConn.ConnectionState()
	c.server.logger.Debug("TLS handshake completed",
		"id", c.id,
		"version", tlsVersionString(state.Version),
		"cipher", tls.CipherSuiteName(state.CipherSuite),
		"client_cert", len(state.PeerCertificates) > 0,
	)

	// Replace the connection with the TLS connection
	c.conn = tlsConn
	c.reader = NewMessageReader(tlsConn)
	c.bufW = bufio.NewWriter(tlsConn)
	c.writer = NewMessageWriter(c.bufW)
	c.tlsActive = true

	return nil // the client sends another startup message, encrypted
}

// IsTLSActive returns whether the connection is using TLS.
func (c *Conn) IsTLSActive() bool {
	return c.tlsActive
}

// tlsVersionString returns a human-readable TLS version string.
func tlsVersionString(version uint16) string {
	switch version {
	case tls.VersionTLS10:
		return "TLS 1.0"
	case tls.VersionTLS11:
		return "TLS 1.1"
	case tls.VersionTLS12:
		return "TLS 1.2"
	case tls.VersionTLS13:
		return "TLS 1.3"
	default:
		return fmt.Sprintf("unknown (0x%04x)", version)
	}
}

func (c *Conn) processStartup(params []byte) error {
	// Parse startup parameters (key=value pairs, null-terminated)
	for len(params) > 0 {
		key, n := ReadCString(params)
		if key == "" || n >= len(params) {
			break
		}
		params = params[n:]

		value, n := ReadCString(params)
		params = params[n:]

		c.parameters[key] = value
	}

	c.counted = true
	if n := c.server.sessions.Add(1); c.server.maxConns > 0 && n > int64(c.server.maxConns) {
		if err := c.sendError("FATAL", "53300", "sorry, too many clients already"); err != nil {
			return err
		}
		_ = c.bufW.Flush()
		return fmt.Errorf("connection limit of %d reached", c.server.maxConns)
	}

	if c.server.tlsRequired && !c.tlsActive {
		if err := c.sendError("FATAL", "28000", "this server only accepts connections that use TLS (sslmode=require)"); err != nil {
			return err
		}
		_ = c.bufW.Flush()
		return fmt.Errorf("client does not use TLS")
	}

	// Create SQL session — fully wired if the caller supplied a factory.
	if c.server.newSession != nil {
		c.session = c.server.newSession()
	} else {
		c.session = exec.NewSession(c.server.mtm)
	}

	c.session.BackendID = int32(c.id)
	c.session.OnNotice = func(severity, message string) {
		_ = c.sendNotice(MsgNoticeResponse, severity, "00000", message) // a broken connection is noticed later
	}
	c.current.Store(c.session)

	if err := c.authenticate(); err != nil {
		return err
	}

	if err := c.selectDatabase(); err != nil {
		return c.refuse(err)
	}
	if err := c.applySettings(); err != nil {
		return c.refuse(err)
	}

	// Send ParameterStatus messages
	buf := NewBuffer()
	for _, name := range []string{"server_version", "server_encoding", "client_encoding", "DateStyle", "TimeZone", "integer_datetimes",
		"IntervalStyle", "standard_conforming_strings", "application_name", "is_superuser", "session_authorization"} {
		value, err := c.session.Setting(strings.ToLower(name))
		if err != nil {
			return err
		}
		buf.Reset()
		buf.WriteString(name)
		buf.WriteString(value)
		if err := c.writer.WriteMessage(MsgParameterStatus, buf.Bytes()); err != nil {
			return err
		}
	}

	// Send BackendKeyData (process ID and secret key for cancellation)
	buf.Reset()
	buf.WriteInt32(int32(c.id))    // process ID
	buf.WriteInt32(c.cancelSecret) // secret key
	if err := c.writer.WriteMessage(MsgBackendKeyData, buf.Bytes()); err != nil {
		return err
	}

	// Send ReadyForQuery
	if err := c.sendReadyForQuery(); err != nil {
		return err
	}

	return c.bufW.Flush()
}

// refuse sends an error that ends the connection.
func (c *Conn) refuse(err error) error {
	if err := c.sendError("FATAL", sqlstate.Of(err), err.Error()); err != nil {
		return err
	}
	_ = c.bufW.Flush()
	return err
}

// selectDatabase selects the database that the client names. Clients that are
// not told of one name "postgres", or the user, and get the default one.
func (c *Conn) selectDatabase() error {
	databases := c.session.GetDatabaseManager()
	if databases == nil {
		return nil
	}
	name := c.parameters["database"]
	if name != "" && databases.DatabaseExists(name) {
		return c.session.SetCurrentDatabase(name)
	}
	if name != "" && name != "postgres" && name != c.parameters["user"] {
		return sqlstate.Errorf(sqlstate.UndefinedDatabase, "database %q does not exist", name)
	}
	if databases.DatabaseExists("default") {
		return c.session.SetCurrentDatabase("default")
	}
	return nil
}

// applySettings applies the settings that came with the startup message.
func (c *Conn) applySettings() error {
	settings := maps.Clone(c.parameters)
	for _, name := range []string{"user", "database", "options", "replication"} {
		delete(settings, name)
	}
	// Such as "-c statement_timeout=5000 --search_path=public".
	words := strings.Fields(strings.ReplaceAll(c.parameters["options"], "-c", " "))
	for _, word := range words {
		if name, value, ok := strings.Cut(strings.TrimPrefix(word, "--"), "="); ok {
			settings[name] = value
		}
	}
	for name, value := range settings {
		if strings.HasPrefix(name, "_pq_.") {
			continue
		}
		err := c.session.SetSetting(name, value)
		if strings.EqualFold(name, "timezone") {
			continue // some drivers send their own; the answer says that it is UTC
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// authenticate performs the PostgreSQL cleartext-password handshake when
// the connection's session has a user catalog attached, and sends a plain
// AuthenticationOK when it doesn't (auth disabled — e.g. a bare
// exec.NewSession(mtm) fallback with no catalog configured).
func (c *Conn) authenticate() error {
	userCat := c.session.Users()
	if userCat == nil {
		return c.sendAuthOK()
	}

	username := c.parameters["user"]
	if username == "" {
		return c.sendAuthFailure("no PostgreSQL user name specified in startup packet")
	}

	buf := NewBuffer()
	buf.WriteInt32(AuthCleartextPassword)
	if err := c.writer.WriteMessage(MsgAuthentication, buf.Bytes()); err != nil {
		return err
	}
	if err := c.bufW.Flush(); err != nil {
		return err
	}

	msgType, payload, err := c.reader.ReadMessage()
	if err != nil {
		return fmt.Errorf("read password message: %w", err)
	}
	if msgType != MsgPassword {
		return c.sendAuthFailure(fmt.Sprintf("expected password message, got message type %q", string(msgType)))
	}
	password, _ := ReadCString(payload)

	if err := c.session.Authenticate(username, password); err != nil {
		return c.sendAuthFailure(fmt.Sprintf("password authentication failed for user %q", username))
	}

	c.server.logger.Info("authenticated", "id", c.id, "user", username)
	return c.sendAuthOK()
}

func (c *Conn) sendAuthOK() error {
	buf := NewBuffer()
	buf.WriteInt32(AuthOK)
	return c.writer.WriteMessage(MsgAuthentication, buf.Bytes())
}

// sendAuthFailure sends a FATAL ErrorResponse and returns an error that
// causes the caller to close the connection, matching PostgreSQL's
// behavior of terminating the connection on failed authentication.
func (c *Conn) sendAuthFailure(message string) error {
	if err := c.sendError("FATAL", "28P01", message); err != nil {
		return err
	}
	_ = c.bufW.Flush()
	return fmt.Errorf("authentication failed: %s", message)
}
