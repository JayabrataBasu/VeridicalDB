package exec

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/fts"
	"github.com/JayabrataBasu/VeridicalDB/pkg/lock"
	"github.com/JayabrataBasu/VeridicalDB/pkg/observability"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/parse"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sqlstate"
	"github.com/JayabrataBasu/VeridicalDB/pkg/stats"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// Session represents a database session with transaction state.
// Each REPL connection has its own session.
type Session struct {
	mtm                  *catalog.MVCCTableManager
	executor             *MVCCExecutor
	txnMgr               *txn.Manager
	lockMgr              *lock.Manager             // Optional, can be nil for single-threaded mode
	idxMgr               *btree.IndexManager       // Optional, can be nil if indexes not used
	shardMetricsProvider MetricsProvider           // Optional, for distributed shard observability
	statsMan             *stats.StatsManager       // Optional, table/column statistics for optimization
	queryCache           *QueryCache               // Parsed SQL cache for repeated statements
	userCat              *auth.UserCatalog         // Optional, can be nil if auth disabled
	dbMgr                *catalog.DatabaseManager  // Optional, for multi-database support
	triggerCat           *catalog.TriggerCatalog   // Optional, for trigger support
	procCat              *catalog.ProcedureCatalog // Optional, for stored procedures/functions

	// activity counts what the session does; see SetStatistics.
	activity *observability.Statistics
	counting bool // inside a statement that is counted

	// currentTx is the current transaction, or nil if in autocommit mode.
	currentTx *txn.Transaction

	// autocommit mode: if true, each statement runs in its own transaction
	autocommit bool

	// preparedStmts stores prepared statements by name
	preparedStmts map[string]ast.Statement

	// currentUser is the authenticated user for this session
	currentUser string

	// The values that the session got from sequences, by qualified name, and
	// the sequence that the last one was from.
	sequenceValues map[string]int64
	lastSequence   string

	cursors       map[string]*cursor
	preparedTypes map[string][]catalog.DataType // of the parameters of preparedStmts

	// currentDatabase is the current database namespace for this session
	currentDatabase string

	// These describe the current transaction.
	readOnly      bool // begun READ ONLY
	readCommitted bool // each statement sees what was committed before it
	fresh         bool // no statement has been run in it
	implicit      bool // see BeginImplicit

	interrupted   chan struct{} // see Interrupt
	interruptOnce sync.Once

	// savepoints are those of the current transaction, oldest first. While there
	// are any, the transaction's writes are kept so that they can be undone.
	savepoints []savepoint

	settings map[string]string // set in this session; see Setting

	// BackendID identifies the session to its client, if it has one.
	BackendID int32

	// depth counts the statements now running: more than one when a trigger or
	// function runs statements of its own.
	depth int
	calls int // of functions and triggers now running

	// OnNotice, if not nil, is called for a message to the user, such as
	// that of RAISE NOTICE.
	OnNotice func(severity, message string)
}

type MetricsProvider interface {
	PrometheusMetrics() string
}

// NewSession creates a new database session.
func NewSession(mtm *catalog.MVCCTableManager) *Session {
	statsMan := stats.NewStatsManager()
	executor := NewMVCCExecutor(mtm)
	executor.SetStatsManager(statsMan)
	s := &Session{
		mtm:           mtm,
		executor:      executor,
		txnMgr:        mtm.TxnManager(),
		statsMan:      statsMan,
		queryCache:    NewQueryCache(1000),
		autocommit:    true,
		preparedStmts: make(map[string]ast.Statement),
		interrupted:   make(chan struct{}),
	}
	executor.SetSession(s)
	return s
}

// NewSessionWithLocks creates a new database session with lock support.
func NewSessionWithLocks(mtm *catalog.MVCCTableManager, lockMgr *lock.Manager) *Session {
	s := NewSession(mtm)
	s.lockMgr = lockMgr
	return s
}

// SetLockManager sets the lock manager for concurrent access control.
func (s *Session) SetLockManager(lockMgr *lock.Manager) {
	s.lockMgr = lockMgr
}

// SetIndexManager sets the index manager for index operations.
func (s *Session) SetIndexManager(idxMgr *btree.IndexManager) {
	s.idxMgr = idxMgr
	// Also set on executor for DML index maintenance
	s.executor.SetIndexManager(idxMgr)
}

// SetShardMetricsProvider attaches an optional shard metrics provider.
func (s *Session) SetShardMetricsProvider(provider MetricsProvider) {
	s.shardMetricsProvider = provider
}

// ShardMetricsProvider returns the configured shard metrics provider, if any.
func (s *Session) ShardMetricsProvider() MetricsProvider {
	return s.shardMetricsProvider
}

// SetStatsManager sets the statistics manager for cost-based query optimization.
// It propagates to the underlying executor for EXPLAIN and query planning.
func (s *Session) SetStatsManager(mgr *stats.StatsManager) {
	s.statsMan = mgr
	if s.executor != nil {
		s.executor.SetStatsManager(mgr)
	}
}

// StatsManager returns the configured statistics manager, if any.
func (s *Session) StatsManager() *stats.StatsManager {
	return s.statsMan
}

// SetUserCatalog sets the user catalog for authentication.
func (s *Session) SetUserCatalog(userCat *auth.UserCatalog) {
	s.userCat = userCat
	s.executor.userCat = userCat
}

// SetDatabaseManager sets the database manager for multi-database support.
func (s *Session) SetDatabaseManager(dbMgr *catalog.DatabaseManager) {
	s.dbMgr = dbMgr
}

// HasDatabaseManager returns true if a DatabaseManager is configured for this session.
func (s *Session) HasDatabaseManager() bool {
	return s.dbMgr != nil
}

// GetDatabaseManager returns the database manager for this session, if configured.
func (s *Session) GetDatabaseManager() *catalog.DatabaseManager {
	return s.dbMgr
}

// requireDatabaseSelected ensures a current database is selected and exists.
func (s *Session) requireDatabaseSelected() error {
	// If DatabaseManager is not configured (single-database/embedded mode), allow DDL
	if s.dbMgr == nil {
		return nil
	}
	if s.currentDatabase == "" {
		return fmt.Errorf("no database selected; run CREATE DATABASE <name> then USE <name>")
	}
	if !s.dbMgr.DatabaseExists(s.currentDatabase) {
		return fmt.Errorf("current database %q does not exist", s.currentDatabase)
	}
	return nil
}

// SetTriggerCatalog sets the trigger catalog for trigger support.
func (s *Session) SetTriggerCatalog(triggerCat *catalog.TriggerCatalog) {
	s.triggerCat = triggerCat
	// Also set on executor for DML trigger firing
	s.executor.SetTriggerCatalog(triggerCat)
}

// SetProcedureCatalog sets the procedure catalog for stored procedure support.
func (s *Session) SetProcedureCatalog(procCat *catalog.ProcedureCatalog) {
	s.procCat = procCat
	// Also set on executor for trigger function execution
	s.executor.SetProcedureCatalog(procCat)
}

// SetFTSManager sets the full-text search manager.
func (s *Session) SetFTSManager(ftsMgr *fts.Manager) {
	s.executor.SetFTSManager(ftsMgr)
}

// Catalog returns the underlying catalog for table metadata.
func (s *Session) Catalog() *catalog.Catalog {
	return s.mtm.Catalog()
}

// Users returns the user catalog (nil if auth is disabled for this session).
// Mutations should still go through SQL (CREATE/ALTER/DROP USER, GRANT,
// REVOKE) so privilege checks and audit logging stay centralized; this is
// for callers (the TUI's Users screen) that only need to list/inspect users.
func (s *Session) Users() *auth.UserCatalog {
	return s.userCat
}

// DataDir returns the on-disk directory this session's tables live in.
func (s *Session) DataDir() string {
	return s.mtm.TableManager().DataDir()
}

// CurrentDatabase returns the current database for this session.
func (s *Session) CurrentDatabase() string {
	return s.currentDatabase
}

// SetCurrentDatabase sets the current database for this session.
func (s *Session) SetCurrentDatabase(dbName string) error {
	if s.dbMgr != nil {
		if !s.dbMgr.DatabaseExists(dbName) {
			return sqlstate.Errorf(sqlstate.UndefinedDatabase, "database %q does not exist", dbName)
		}
	}
	s.useDatabase(dbName)
	return nil
}

func (s *Session) useDatabase(name string) {
	if s.currentDatabase == name {
		return
	}
	s.currentDatabase = name
	if s.dbMgr == nil {
		return // the name is only a label
	}
	s.executor.useDatabase(name)
	s.mtm = s.executor.mtm
	s.procCat = s.executor.procCat
	s.queryCache.Clear()
	if s.statsMan != nil { // it knows tables by unqualified name
		s.SetStatsManager(stats.NewStatsManager())
	}
}

// SetCurrentUser sets the authenticated user for this session.
func (s *Session) SetCurrentUser(username string) {
	s.currentUser = username
}

// CurrentUser returns the authenticated user for this session.
func (s *Session) CurrentUser() string {
	return s.currentUser
}

// Authenticate verifies the username and password.
func (s *Session) Authenticate(username, password string) error {
	if s.userCat == nil {
		// No authentication required if user catalog not set
		s.currentUser = username
		return nil
	}
	_, err := s.userCat.Authenticate(username, password)
	if err != nil {
		return err
	}
	s.currentUser = username
	return nil
}

// ExecuteSQL parses and executes a SQL string.
func (s *Session) ExecuteSQL(input string) (*Result, error) {
	return s.counted(func() (*Result, error) { return s.executeSQL(input) })
}

// SetStatistics makes the session count its activity in stats, which other
// sessions may share.
func (s *Session) SetStatistics(stats *observability.Statistics) { s.activity = stats }

// Statistics returns what SetStatistics set, or nil.
func (s *Session) Statistics() *observability.Statistics { return s.activity }

// counted runs a statement and counts it, unless it is part of another one.
func (s *Session) counted(run func() (*Result, error)) (*Result, error) {
	if s.activity == nil || s.counting {
		return run()
	}
	s.counting = true
	start := time.Now()
	ok := false
	defer func() {
		s.counting = false
		s.activity.RecordQuery(ok, time.Since(start).Nanoseconds())
	}()
	result, err := run()
	ok = err == nil
	return result, err
}

func (s *Session) executeSQL(input string) (*Result, error) {
	cacheable := s.queryCache != nil && isQueryCacheCandidateSQL(input)
	if cacheable {
		if cached, ok := s.queryCache.Get(input); ok && cached.ParsedAST != nil {
			return s.Execute(cached.ParsedAST)
		}
	}
	stmt, err := Parse(input)
	if err != nil {
		return nil, err
	}
	if query, ok := stmt.(*ast.SelectStmt); ok && cacheable {
		if plan := s.executor.planSelectExecution(query); plan != nil {
			_ = s.queryCache.PutWithPlan(input, stmt, plan)
		} else {
			_ = s.queryCache.Put(input, stmt)
		}
	}
	return s.Execute(stmt)
}

// Parse parses one SQL statement.
func Parse(input string) (ast.Statement, error) {
	stmt, err := parse.NewParser(input).Parse()
	if err != nil {
		return nil, sqlstate.Wrap(sqlstate.SyntaxError, fmt.Errorf("syntax error: %w", err))
	}
	return stmt, nil
}

func isQueryCacheCandidateSQL(input string) bool {
	trimmed := strings.TrimSpace(input)
	if trimmed == "" {
		return false
	}
	upper := strings.ToUpper(trimmed)
	return strings.HasPrefix(upper, "SELECT") ||
		strings.HasPrefix(upper, "WITH") ||
		strings.HasPrefix(upper, "EXPLAIN")
}

// QueryCacheStats exposes parsed-SQL cache stats for tests and performance checks.
func (s *Session) QueryCacheStats() QueryCacheStats {
	if s.queryCache == nil {
		return QueryCacheStats{}
	}
	return s.queryCache.Stats()
}

// Execute executes a SQL statement and returns the result.
func (s *Session) Execute(stmt ast.Statement) (*Result, error) {
	return s.counted(func() (*Result, error) { return s.execute(stmt) })
}

func (s *Session) execute(stmt ast.Statement) (*Result, error) {
	// Handle transaction control statements specially
	switch stmt.(type) {
	case *ast.BeginStmt, *ast.CommitStmt, *ast.RollbackStmt, *ast.SavepointStmt:
		if s.depth > 0 {
			return nil, errors.New("cannot begin or end a transaction inside a function")
		}
	}
	switch stmt := stmt.(type) {
	case *ast.BeginStmt:
		return s.handleBegin(stmt)
	case *ast.CommitStmt:
		return s.handleCommit()
	case *ast.RollbackStmt:
		return s.handleRollback()
	case *ast.SavepointStmt:
		return s.handleSavepoint(stmt)
	case *ast.SetStmt:
		return s.handleSet(stmt)
	case *ast.CopyStmt:
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, `COPY needs a client that is connected to the server, such as psql with \copy`)
	}
	if s.isReadOnly() && writes(stmt) {
		return nil, sqlstate.Errorf("25006", "cannot change anything in a read-only transaction")
	}

	// Handle prepared statements
	switch typedStmt := stmt.(type) {
	case *ast.PrepareStmt:
		return s.handlePrepare(typedStmt)
	case *ast.ExecuteStmt:
		return s.handleExecute(typedStmt)
	case *ast.DeallocateStmt:
		return s.handleDeallocate(typedStmt)
	case *ast.DeclareCursorStmt:
		return s.handleDeclareCursor(typedStmt)
	case *ast.FetchStmt:
		return s.handleFetch(typedStmt)
	case *ast.CloseCursorStmt:
		return s.handleCloseCursor(typedStmt)
	}

	if changesSchema(stmt) {
		defer s.enterStatement(true)()
	}
	if err := s.authorize(stmt); err != nil {
		return nil, err
	}

	// For DDL statements (CREATE/DROP), we don't need a transaction
	switch typedStmt := stmt.(type) {
	case *ast.CreateTableStmt:
		if err := s.requireDatabaseSelected(); err != nil {
			return nil, err
		}
		result, err := s.executor.Execute(stmt, s.currentTx)
		if err == nil {
			s.invalidateQueryCacheForStatement(stmt)
		}
		return result, err
	case *ast.DropTableStmt:
		if err := s.requireDatabaseSelected(); err != nil {
			return nil, err
		}
		result, err := s.executor.Execute(stmt, s.currentTx)
		if err == nil {
			s.invalidateQueryCacheForStatement(stmt)
		}
		return result, err
	case *ast.LockTableStmt:
		return s.handleLockTable(typedStmt)
	case *ast.AlterOwnerStmt:
		return s.handleAlterOwner(typedStmt)
	case *ast.CreateIndexStmt:
		if err := s.requireDatabaseSelected(); err != nil {
			return nil, err
		}
		result, err := s.handleCreateIndex(typedStmt)
		if err == nil {
			s.invalidateQueryCacheForStatement(stmt)
		}
		return result, err
	case *ast.DropIndexStmt:
		if err := s.requireDatabaseSelected(); err != nil {
			return nil, err
		}
		result, err := s.handleDropIndex(typedStmt)
		if err == nil {
			s.invalidateQueryCacheForStatement(stmt)
		}
		return result, err
	case *ast.CreateTriggerStmt:
		if err := s.requireDatabaseSelected(); err != nil {
			return nil, err
		}
		return s.handleCreateTrigger(typedStmt)
	case *ast.DropTriggerStmt:
		if err := s.requireDatabaseSelected(); err != nil {
			return nil, err
		}
		return s.handleDropTrigger(typedStmt)
	// User management statements
	case *ast.CreateUserStmt:
		return s.handleCreateUser(typedStmt)
	case *ast.DropUserStmt:
		return s.handleDropUser(typedStmt)
	case *ast.AlterUserStmt:
		return s.handleAlterUser(typedStmt)
	case *ast.GrantStmt:
		if err := s.changePrivileges(typedStmt.Privileges, s.userCat.Grant); err != nil {
			return nil, err
		}
		return &Result{Message: "GRANT"}, nil
	case *ast.RevokeStmt:
		if err := s.changePrivileges(typedStmt.Privileges, s.userCat.Revoke); err != nil {
			return nil, err
		}
		return &Result{Message: "REVOKE"}, nil
	// Database management statements
	case *ast.CreateDatabaseStmt:
		result, err := s.handleCreateDatabase(typedStmt)
		if err == nil {
			s.invalidateQueryCacheForStatement(stmt)
		}
		return result, err
	case *ast.DropDatabaseStmt:
		result, err := s.handleDropDatabase(typedStmt)
		if err == nil {
			s.invalidateQueryCacheForStatement(stmt)
		}
		return result, err
	case *ast.UseDatabaseStmt:
		result, err := s.handleUseDatabase(typedStmt)
		if err == nil {
			s.invalidateQueryCacheForStatement(stmt)
		}
		return result, err
	// Stored procedure/function statements
	case *ast.CreateProcedureStmt:
		return s.handleCreateProcedure(typedStmt)
	case *ast.DropProcedureStmt:
		return s.handleDropProcedure(typedStmt)
	case *ast.CreateFunctionStmt:
		return s.handleCreateFunction(typedStmt)
	case *ast.DropFunctionStmt:
		return s.handleDropFunction(typedStmt)
	case *ast.CallStmt:
		return s.handleCall(typedStmt)
	case *ast.ShowProceduresStmt:
		return s.handleShowProcedures(typedStmt)
	case *ast.ShowFunctionsStmt:
		return s.handleShowFunctions(typedStmt)
	case *ast.ShowStmt:
		return s.handleShow(typedStmt)
	case *ast.CreateExtensionStmt:
		switch strings.ToLower(typedStmt.Name) {
		case "uuid-ossp", "pgcrypto", "plpgsql":
			return &Result{Message: "CREATE EXTENSION"}, nil
		}
		return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "extension %q is not available", typedStmt.Name)
	}

	// For DML statements, we need a transaction
	result, err := s.runStatement(func(tx *txn.Transaction) (*Result, error) {
		return s.executor.Execute(stmt, tx)
	})
	if err != nil {
		return nil, err
	}
	s.invalidateQueryCacheForStatement(stmt)
	return result, nil
}

// runStatement runs fn in the current transaction, or in one of its own that is
// then committed. If fn fails, none of its changes remain.
//
// If another transaction is changing the same rows, this waits until it ends and
// starts the statement again. The transaction then sees the changes, if it is
// one that sees what is committed before each statement, or has seen nothing yet.
func (s *Session) runStatement(fn func(tx *txn.Transaction) (*Result, error)) (*Result, error) {
	deadline := time.Now().Add(s.lockTimeout())
	for {
		if s.depth == 0 && s.currentTx != nil && (s.readCommitted || s.fresh) {
			s.txnMgr.Refresh(s.currentTx)
		}
		refresh := s.depth == 0 && (s.currentTx == nil || s.readCommitted || s.fresh)
		result, err := s.tryStatement(fn)
		if err == nil {
			s.fresh = false
		}
		if err == nil || s.depth > 0 || sqlstate.Of(err) != sqlstate.SerializationFailure || time.Now().After(deadline) {
			return result, err
		}
		var busy *txn.BusyError
		if errors.As(err, &busy) {
			if err := s.txnMgr.Wait(s.CurrentTxID(), busy.With, time.Until(deadline), s.interrupted); err != nil {
				return nil, err
			}
		} else if !refresh {
			return nil, err
		}
	}
}

// Interrupt makes a statement stop waiting for other transactions, now and in
// future. It may be called at any time.
func (s *Session) Interrupt() { s.interruptOnce.Do(func() { close(s.interrupted) }) }

func (s *Session) tryStatement(fn func(tx *txn.Transaction) (*Result, error)) (result *Result, err error) {
	defer s.enterStatement(false)()

	tx, shouldCommit, err := s.ensureTransaction()
	if err != nil {
		return nil, err
	}
	if !shouldCommit {
		mark := s.mtm.BeginStatement(tx)
		result, err = fn(tx)
		return result, errors.Join(err, s.mtm.EndStatement(tx, mark, err != nil))
	}

	// Statements run by triggers and functions join this one's transaction.
	s.currentTx = tx
	finished := false
	defer func() {
		s.currentTx = nil
		if !finished { // fn panicked
			_ = s.mtm.AbortTxn(tx.ID)
		}
	}()
	mark := s.mtm.BeginStatement(tx)
	result, err = fn(tx)
	finished = true
	_ = s.mtm.EndStatement(tx, mark, false) // aborting undoes everything
	if s.lockMgr != nil {
		s.lockMgr.ReleaseAll(tx.ID)
	}
	if err != nil {
		_ = s.mtm.AbortTxn(tx.ID)
		return nil, err
	}
	if err := s.mtm.CommitTxn(tx.ID); err != nil {
		return nil, fmt.Errorf("autocommit failed: %w", err)
	}
	return result, nil
}

// enterStatement marks a statement as running and keeps table definitions
// stable meanwhile, or, for one that changes them, waits for exclusive access.
// It returns the function to call at the end. Only the outermost statement
// takes the lock.
func (s *Session) enterStatement(changesSchema bool) (leave func()) {
	unlock := func() {}
	if s.depth == 0 {
		unlock = s.mtm.LockSchema(changesSchema)
	}
	s.depth++
	return func() {
		s.depth--
		unlock()
	}
}

// changesSchema reports whether a statement creates, changes or removes
// something other statements look up by name.
func changesSchema(stmt ast.Statement) bool {
	switch stmt.(type) {
	case *ast.CreateTableStmt, *ast.DropTableStmt, *ast.AlterTableStmt,
		*ast.CreateViewStmt, *ast.DropViewStmt,
		*ast.CreateSequenceStmt, *ast.AlterSequenceStmt, *ast.DropSequenceStmt,
		*ast.CreateIndexStmt, *ast.DropIndexStmt,
		*ast.CreateFTSIndexStmt, *ast.DropFTSIndexStmt,
		*ast.CreateTriggerStmt, *ast.DropTriggerStmt,
		*ast.AlterOwnerStmt, *ast.DropDatabaseStmt, *ast.DropUserStmt: // which clears its ownerships
		return true
	}
	return false
}

func (s *Session) invalidateQueryCacheForStatement(stmt ast.Statement) {
	if s.queryCache == nil || stmt == nil {
		return
	}

	switch typedStmt := stmt.(type) {
	case *ast.CreateTableStmt:
		s.queryCache.InvalidateTable(typedStmt.TableName)
	case *ast.DropTableStmt:
		s.queryCache.InvalidateTable(typedStmt.TableName)
	case *ast.AlterTableStmt:
		s.queryCache.InvalidateTable(typedStmt.TableName)
	case *ast.TruncateTableStmt:
		s.queryCache.InvalidateTable(typedStmt.TableName)
	case *ast.CreateIndexStmt:
		s.queryCache.InvalidateTable(typedStmt.TableName)
	case *ast.DropIndexStmt:
		s.queryCache.Clear()
	case *ast.CreateDatabaseStmt, *ast.DropDatabaseStmt, *ast.UseDatabaseStmt:
		s.queryCache.Clear()
	}
}

// ensureTransaction ensures there's an active transaction.
// Returns the transaction and whether it should be auto-committed.
func (s *Session) ensureTransaction() (*txn.Transaction, bool, error) {
	if s.currentTx != nil {
		// Already in a transaction
		return s.currentTx, false, nil
	}

	// Start a new transaction (autocommit mode)
	tx := s.txnMgr.Begin()
	if s.autocommit {
		return tx, true, nil
	}

	s.currentTx = tx
	return tx, false, nil
}

// handleBegin starts a new explicit transaction.
func (s *Session) handleBegin(stmt *ast.BeginStmt) (*Result, error) {
	if s.currentTx != nil && !s.implicit {
		return nil, sqlstate.Errorf(sqlstate.ActiveTransaction, "transaction already in progress")
	}
	if s.currentTx == nil {
		s.begin()
	}
	s.implicit = false // from now on it is a real one
	if stmt.ReadOnly != nil {
		s.readOnly = *stmt.ReadOnly
	}
	if stmt.Isolation != "" {
		s.readCommitted = isReadCommitted(stmt.Isolation)
	}
	return &Result{
		Message: fmt.Sprintf("BEGIN (txid=%d)", s.currentTx.ID),
	}, nil
}

func (s *Session) begin() {
	s.currentTx = s.txnMgr.Begin()
	s.autocommit = false
	s.fresh = true
	isolation, _ := s.Setting("default_transaction_isolation")
	readOnly, _ := s.Setting("default_transaction_read_only")
	s.readCommitted, s.readOnly = isReadCommitted(isolation), isOn(readOnly)
}

func isReadCommitted(level string) bool { return !strings.EqualFold(level, "repeatable read") }

// BeginImplicit starts a transaction that lasts until EndImplicit, for
// statements that a client sends together. BEGIN turns it into an explicit one,
// and COMMIT and ROLLBACK end it. It does nothing in a transaction.
func (s *Session) BeginImplicit() {
	if s.currentTx == nil {
		s.begin()
		s.implicit = true
	}
}

// EndImplicit ends the transaction that BeginImplicit started, if it still runs.
func (s *Session) EndImplicit(commit bool) error {
	if s.currentTx == nil || !s.implicit {
		return nil
	}
	if !commit {
		_, err := s.handleRollback()
		return err
	}
	_, err := s.handleCommit()
	if err != nil && s.currentTx != nil {
		_, abortErr := s.handleRollback()
		err = errors.Join(err, abortErr)
	}
	return err
}

// endTransaction ends the current transaction with finish.
func (s *Session) endTransaction(name string, finish func(txn.TxID) error) (*Result, error) {
	if s.currentTx == nil {
		return nil, sqlstate.Errorf(sqlstate.NoActiveTransaction, "no transaction in progress")
	}
	tx := s.currentTx
	if s.lockMgr != nil {
		s.lockMgr.ReleaseAll(tx.ID)
	}
	err := finish(tx.ID)
	if err != nil && s.txnMgr.GetState(tx.ID) == txn.TxInProgress {
		return nil, err
	}
	s.currentTx, s.savepoints = nil, nil
	s.autocommit, s.readOnly, s.implicit = true, false, false
	s.endCursors(err == nil && name == "COMMIT")
	if err != nil {
		return nil, err
	}
	return &Result{Message: fmt.Sprintf("%s (txid=%d)", name, tx.ID)}, nil
}

// handleCommit commits the current transaction.
func (s *Session) handleCommit() (*Result, error) {
	return s.endTransaction("COMMIT", s.mtm.CommitTxn)
}

// handleRollback aborts the current transaction.
func (s *Session) handleRollback() (*Result, error) {
	return s.endTransaction("ROLLBACK", s.mtm.AbortTxn)
}

// InTransaction returns true if there's an active explicit transaction.
func (s *Session) InTransaction() bool {
	return s.currentTx != nil && !s.implicit
}

// CurrentTxID returns the current transaction ID, or 0 if none.
func (s *Session) CurrentTxID() txn.TxID {
	if s.currentTx == nil {
		return txn.InvalidTxID
	}
	return s.currentTx.ID
}

// Close cleans up the session, aborting any open transaction.
func (s *Session) Close() {
	if s.currentTx != nil {
		txid := s.currentTx.ID
		// Release all locks
		if s.lockMgr != nil {
			s.lockMgr.ReleaseAll(txid)
		}
		_ = s.mtm.AbortTxn(txid)
		s.currentTx = nil
	}
}

// handleCreateIndex creates a new index.
func (s *Session) handleCreateIndex(stmt *ast.CreateIndexStmt) (*Result, error) {
	if s.idxMgr == nil {
		return nil, fmt.Errorf("index manager not configured")
	}

	// Get table metadata
	cat := s.mtm.Catalog()
	meta, err := cat.GetTable(stmt.TableName)
	if err != nil {
		return nil, sqlstate.Errorf(sqlstate.UndefinedTable, "table '%s' not found", stmt.TableName)
	}
	if stmt.IfNotExists && s.executor.findIndex(stmt.IndexName) != nil {
		return &Result{Message: fmt.Sprintf("Index '%s' already exists.", stmt.IndexName)}, nil
	}
	if err := checkName("index", stmt.IndexName); err != nil {
		return nil, err
	}
	if err := s.executor.createIndex(meta, stmt.IndexName, stmt.Columns, stmt.Unique, false, s.currentTx); err != nil {
		return nil, err
	}

	return &Result{
		Message: fmt.Sprintf("Index '%s' created on table '%s'.", stmt.IndexName, stmt.TableName),
	}, nil
}

// handleDropIndex removes an index.
func (s *Session) handleDropIndex(stmt *ast.DropIndexStmt) (*Result, error) {
	if s.idxMgr == nil {
		return nil, fmt.Errorf("index manager not configured")
	}

	idx := s.executor.findIndex(stmt.IndexName)
	if idx == nil && s.executor.findTextIndex(stmt.IndexName) != nil {
		return s.executor.executeDropFTSIndex(&ast.DropFTSIndexStmt{IndexName: stmt.IndexName})
	}
	switch {
	case idx == nil && stmt.IfExists:
		return &Result{Message: fmt.Sprintf("Index '%s' does not exist (IF EXISTS specified).", stmt.IndexName)}, nil
	case idx == nil:
		return nil, sqlstate.Errorf(sqlstate.UndefinedObject, "drop index: index %q not found", stmt.IndexName)
	case idx.Constraint:
		return nil, sqlstate.Errorf("2BP01", "cannot drop index %q: a constraint needs it; use ALTER TABLE ... DROP CONSTRAINT", stmt.IndexName)
	}
	if err := s.idxMgr.DropIndex(idx.Name); err != nil {
		return nil, fmt.Errorf("drop index: %w", err)
	}

	return &Result{
		Message: fmt.Sprintf("Index '%s' dropped.", stmt.IndexName),
	}, nil
}

// Prepare stores a prepared statement.
func (s *Session) Prepare(name string, stmt ast.Statement) {
	s.preparedStmts[name] = stmt
}

// GetPrepared retrieves a prepared statement.
func (s *Session) GetPrepared(name string) ast.Statement {
	return s.preparedStmts[name]
}

// Deallocate removes a prepared statement.
func (s *Session) Deallocate(name string) {
	delete(s.preparedStmts, name)
}

func (s *Session) handlePrepare(stmt *ast.PrepareStmt) (*Result, error) {
	s.preparedStmts[stmt.Name] = stmt.Statement
	if s.preparedTypes == nil {
		s.preparedTypes = make(map[string][]catalog.DataType)
	}
	s.preparedTypes[stmt.Name] = stmt.Types
	return &Result{Message: "PREPARE"}, nil
}

func (s *Session) handleDeallocate(stmt *ast.DeallocateStmt) (*Result, error) {
	if stmt.Name == "" { // ALL
		s.preparedStmts = make(map[string]ast.Statement)
	} else {
		delete(s.preparedStmts, stmt.Name)
	}
	return &Result{Message: "DEALLOCATE"}, nil
}

func (s *Session) handleExecute(stmt *ast.ExecuteStmt) (*Result, error) {
	prepared, ok := s.preparedStmts[stmt.Name]
	if !ok {
		return nil, sqlstate.Errorf(sqlstate.InvalidStatementName, "prepared statement %q does not exist", stmt.Name)
	}

	// Evaluate parameters
	types := s.preparedTypes[stmt.Name]
	if types != nil && len(types) != len(stmt.Params) {
		return nil, sqlstate.Errorf(sqlstate.SyntaxError, "wrong number of parameters for prepared statement %q: expected %d but got %d", stmt.Name, len(types), len(stmt.Params))
	}
	params := make([]catalog.Value, len(stmt.Params))
	for i, expr := range stmt.Params {
		val, err := s.executor.EvaluateExpression(expr)
		if err != nil {
			return nil, fmt.Errorf("failed to evaluate parameter %d: %w", i+1, err)
		}
		if types != nil && !val.IsNull {
			if val, err = coerceValueMVCC(val, types[i]); err != nil {
				return nil, fmt.Errorf("parameter %d: %w", i+1, err)
			}
		}
		params[i] = val
	}

	// Substitute parameters
	newStmt, err := SubstituteParams(prepared, params)
	if err != nil {
		return nil, fmt.Errorf("failed to substitute parameters: %w", err)
	}

	// Execute the substituted statement
	return s.Execute(newStmt)
}

// handleCreateUser handles CREATE USER statement.
func (s *Session) handleCreateUser(stmt *ast.CreateUserStmt) (*Result, error) {
	if s.userCat == nil {
		return nil, fmt.Errorf("user management not enabled (no user catalog)")
	}

	// Check if current user is superuser (must be authenticated to create users)
	if s.currentUser != "" {
		user, err := s.userCat.GetUser(s.currentUser)
		if err != nil {
			return nil, fmt.Errorf("cannot verify current user: %w", err)
		}
		if !user.Superuser {
			return nil, fmt.Errorf("%w: only superusers can create users", auth.ErrAccessDenied)
		}
	}

	if s.userCat.UserExists(stmt.Username) {
		return nil, sqlstate.Errorf("42710", "role %q already exists", stmt.Username)
	}
	if err := s.userCat.CreateUser(stmt.Username, stmt.Password, stmt.Superuser); err != nil {
		return nil, fmt.Errorf("create user: %w", err)
	}

	return &Result{Message: fmt.Sprintf("CREATE USER %s", stmt.Username)}, nil
}

// handleDropUser handles DROP USER statement.
func (s *Session) handleDropUser(stmt *ast.DropUserStmt) (*Result, error) {
	if s.userCat == nil {
		return nil, fmt.Errorf("user management not enabled (no user catalog)")
	}

	// Check if current user is superuser
	if s.currentUser != "" {
		user, err := s.userCat.GetUser(s.currentUser)
		if err != nil {
			return nil, fmt.Errorf("cannot verify current user: %w", err)
		}
		if !user.Superuser {
			return nil, fmt.Errorf("%w: only superusers can drop users", auth.ErrAccessDenied)
		}
	}

	if !s.userCat.UserExists(stmt.Username) {
		if stmt.IfExists {
			return &Result{Message: fmt.Sprintf("DROP USER %s", stmt.Username)}, nil
		}
		return nil, noSuchUser(stmt.Username)
	}
	if err := s.disown(stmt.Username); err != nil {
		return nil, fmt.Errorf("drop user: %w", err)
	}
	if err := s.userCat.DropUser(stmt.Username, stmt.IfExists); err != nil {
		return nil, fmt.Errorf("drop user: %w", err)
	}

	return &Result{Message: fmt.Sprintf("DROP USER %s", stmt.Username)}, nil
}

// handleAlterUser handles ALTER USER statement.
func (s *Session) handleAlterUser(stmt *ast.AlterUserStmt) (*Result, error) {
	if s.userCat == nil {
		return nil, fmt.Errorf("user management not enabled (no user catalog)")
	}

	// Check if current user is superuser (or altering themselves for password only)
	if s.currentUser != "" {
		user, err := s.userCat.GetUser(s.currentUser)
		if err != nil {
			return nil, fmt.Errorf("cannot verify current user: %w", err)
		}
		// Users can change their own password, but not superuser status
		if !user.Superuser && s.currentUser != stmt.Username {
			return nil, fmt.Errorf("%w: only superusers can alter other users", auth.ErrAccessDenied)
		}
		if !user.Superuser && (stmt.SetSuperuser || stmt.UnsetSuperuser) {
			return nil, fmt.Errorf("%w: only superusers can change superuser status", auth.ErrAccessDenied)
		}
	}

	if !s.userCat.UserExists(stmt.Username) {
		return nil, noSuchUser(stmt.Username)
	}
	if stmt.NewPassword != "" {
		if err := s.userCat.AlterPassword(stmt.Username, stmt.NewPassword); err != nil {
			return nil, fmt.Errorf("alter password: %w", err)
		}
	}

	if stmt.SetSuperuser {
		if err := s.userCat.SetSuperuser(stmt.Username, true); err != nil {
			return nil, fmt.Errorf("set superuser: %w", err)
		}
	}

	if stmt.UnsetSuperuser {
		if err := s.userCat.SetSuperuser(stmt.Username, false); err != nil {
			return nil, fmt.Errorf("unset superuser: %w", err)
		}
	}

	return &Result{Message: fmt.Sprintf("ALTER USER %s", stmt.Username)}, nil
}

// handleCreateDatabase handles CREATE DATABASE statement.
func (s *Session) handleCreateDatabase(stmt *ast.CreateDatabaseStmt) (*Result, error) {
	if s.dbMgr == nil {
		return nil, fmt.Errorf("multi-database support not enabled")
	}

	// Check if current user is superuser (if auth is enabled)
	if s.userCat != nil && s.currentUser != "" {
		user, err := s.userCat.GetUser(s.currentUser)
		if err != nil {
			return nil, fmt.Errorf("cannot verify current user: %w", err)
		}
		if !user.Superuser {
			return nil, fmt.Errorf("%w: only superusers can create databases", auth.ErrAccessDenied)
		}
	}

	owner := stmt.Owner
	if owner == "" {
		owner = s.currentUser
	}

	var err error
	if stmt.IfNotExists {
		_, err = s.dbMgr.CreateDatabaseIfNotExists(stmt.Name, owner)
	} else {
		_, err = s.dbMgr.CreateDatabase(stmt.Name, owner)
	}
	if err != nil {
		return nil, fmt.Errorf("create database: %w", err)
	}

	return &Result{Message: fmt.Sprintf("CREATE DATABASE %s", stmt.Name)}, nil
}

// handleDropDatabase handles DROP DATABASE statement.
func (s *Session) handleDropDatabase(stmt *ast.DropDatabaseStmt) (*Result, error) {
	if s.dbMgr == nil {
		return nil, fmt.Errorf("multi-database support not enabled")
	}

	// Check if current user is superuser (if auth is enabled)
	if s.userCat != nil && s.currentUser != "" {
		user, err := s.userCat.GetUser(s.currentUser)
		if err != nil {
			return nil, fmt.Errorf("cannot verify current user: %w", err)
		}
		if !user.Superuser {
			return nil, fmt.Errorf("%w: only superusers can drop databases", auth.ErrAccessDenied)
		}
	}

	// Cannot drop current database
	if stmt.Name == s.currentDatabase {
		return nil, fmt.Errorf("cannot drop the currently selected database")
	}

	if s.dbMgr.DatabaseExists(stmt.Name) {
		for _, meta := range s.mtm.Catalog().AllTables() {
			if meta.Database != stmt.Name {
				continue
			}
			if err := s.executor.dropTable(meta); err != nil {
				return nil, fmt.Errorf("drop database: %w", err)
			}
		}
		if err := s.mtm.Catalog().DropSequences(func(q *catalog.Sequence) bool { return q.Database == stmt.Name }); err != nil {
			return nil, fmt.Errorf("drop database: %w", err)
		}
		if err := s.mtm.Catalog().DropViews(stmt.Name); err != nil {
			return nil, fmt.Errorf("drop database: %w", err)
		}
		if s.procCat != nil {
			if err := s.procCat.DropDatabase(stmt.Name); err != nil {
				return nil, fmt.Errorf("drop database: %w", err)
			}
		}
	}
	if err := s.dbMgr.DropDatabase(stmt.Name, stmt.IfExists); err != nil {
		return nil, fmt.Errorf("drop database: %w", err)
	}

	return &Result{Message: fmt.Sprintf("DROP DATABASE %s", stmt.Name)}, nil
}

// handleUseDatabase handles USE database statement.
func (s *Session) handleUseDatabase(stmt *ast.UseDatabaseStmt) (*Result, error) {
	if s.dbMgr == nil {
		// Even without dbMgr, allow switching if we just track the name
		s.useDatabase(stmt.Name)
		return &Result{Message: fmt.Sprintf("Database changed to %s", stmt.Name)}, nil
	}

	if err := s.SetCurrentDatabase(stmt.Name); err != nil {
		return nil, err
	}
	return &Result{Message: fmt.Sprintf("Database changed to %s", stmt.Name)}, nil
}

// handleCreateTrigger handles CREATE TRIGGER statement.
func (s *Session) handleCreateTrigger(stmt *ast.CreateTriggerStmt) (*Result, error) {
	if s.triggerCat == nil {
		return nil, fmt.Errorf("trigger support not enabled")
	}

	// Verify the table exists
	meta, err := s.mtm.Catalog().GetTable(stmt.TableName)
	if err != nil {
		return nil, fmt.Errorf("table %q does not exist", stmt.TableName)
	}

	// Check if trigger already exists
	if s.triggerCat.TriggerExists(stmt.Name, meta.QualifiedName()) {
		if stmt.IfNotExists {
			return &Result{Message: fmt.Sprintf("trigger %q already exists (ignored)", stmt.Name)}, nil
		}
		return nil, fmt.Errorf("trigger %q already exists on table %q", stmt.Name, stmt.TableName)
	}

	if s.procCat == nil || !s.procCat.FunctionExists(stmt.FunctionName) {
		return nil, sqlstate.Errorf(sqlstate.UndefinedFunction, "function %q does not exist", stmt.FunctionName)
	}
	when := ""
	if stmt.When != nil {
		if !stmt.ForEachRow {
			return nil, sqlstate.Errorf(sqlstate.FeatureNotSupported, "WHEN needs FOR EACH ROW")
		}
		if when, err = storable(stmt.When); err != nil {
			return nil, err
		}
	}

	// Convert AST timing/event to catalog timing/event
	trigger := &catalog.TriggerMeta{
		Name:         stmt.Name,
		TableName:    meta.QualifiedName(),
		Timing:       catalog.TriggerTiming(stmt.Timing),
		Event:        catalog.TriggerEvent(stmt.Event),
		When:         when,
		ForEachRow:   stmt.ForEachRow,
		FunctionName: stmt.FunctionName,
		Enabled:      true,
	}

	for _, event := range stmt.Events {
		trigger.Events = append(trigger.Events, catalog.TriggerEvent(event))
	}
	if err := s.triggerCat.CreateTrigger(trigger); err != nil {
		return nil, fmt.Errorf("create trigger: %w", err)
	}

	return &Result{Message: fmt.Sprintf("CREATE TRIGGER %s", stmt.Name)}, nil
}

// handleDropTrigger handles DROP TRIGGER statement.
func (s *Session) handleDropTrigger(stmt *ast.DropTriggerStmt) (*Result, error) {
	if s.triggerCat == nil {
		return nil, fmt.Errorf("trigger support not enabled")
	}

	// Check if trigger exists
	table := s.executor.qualify(stmt.TableName)
	if !s.triggerCat.TriggerExists(stmt.Name, table) {
		if stmt.IfExists {
			return &Result{Message: fmt.Sprintf("trigger %q does not exist (ignored)", stmt.Name)}, nil
		}
		return nil, fmt.Errorf("trigger %q does not exist on table %q", stmt.Name, stmt.TableName)
	}

	if err := s.triggerCat.DropTrigger(stmt.Name, table); err != nil {
		return nil, fmt.Errorf("drop trigger: %w", err)
	}

	return &Result{Message: fmt.Sprintf("DROP TRIGGER %s", stmt.Name)}, nil
}

// routine returns what the catalog stores about a function or procedure.
func routine(r *ast.Routine) (*catalog.ProcedureMeta, error) {
	meta := &catalog.ProcedureMeta{Name: r.Name, Language: r.Language, Body: r.BodyText, Strict: r.Strict, Void: r.Void}
	for _, p := range r.Params {
		param := catalog.ProcParamMeta{Name: p.Name, Type: p.Type, Mode: catalog.ParamMode(p.Mode)}
		if p.Default != nil {
			var err error
			param.HasDefault = true
			if param.DefaultExpr, err = storable(p.Default); err != nil {
				return nil, fmt.Errorf("default of parameter %s: %w", p.Name, err)
			}
		}
		meta.Params = append(meta.Params, param)
	}
	return meta, nil
}

func (s *Session) handleCreateProcedure(stmt *ast.CreateProcedureStmt) (*Result, error) {
	if s.procCat == nil {
		return nil, fmt.Errorf("stored procedure support not enabled")
	}
	if s.procCat.ProcedureExists(stmt.Name) && !stmt.OrReplace {
		if stmt.IfNotExists {
			return &Result{Message: fmt.Sprintf("procedure %q already exists (ignored)", stmt.Name)}, nil
		}
		return nil, sqlstate.Errorf("42723", "procedure %q already exists", stmt.Name)
	}
	meta, err := routine(&stmt.Routine)
	if err != nil {
		return nil, err
	}
	meta.Owner = s.currentUser
	if old, ok := s.procCat.GetProcedure(stmt.Name); ok {
		meta.Owner = old.Owner
	}
	if err := s.procCat.CreateOrReplaceProcedure(meta); err != nil {
		return nil, fmt.Errorf("create procedure: %w", err)
	}
	return &Result{Message: fmt.Sprintf("CREATE PROCEDURE %s", stmt.Name)}, nil
}

func (s *Session) handleDropProcedure(stmt *ast.DropProcedureStmt) (*Result, error) {
	if s.procCat == nil {
		return nil, fmt.Errorf("stored procedure support not enabled")
	}
	if err := s.procCat.DropProcedure(stmt.Name, stmt.IfExists); err != nil {
		return nil, fmt.Errorf("drop procedure: %w", err)
	}
	return &Result{Message: fmt.Sprintf("DROP PROCEDURE %s", stmt.Name)}, nil
}

func (s *Session) handleCreateFunction(stmt *ast.CreateFunctionStmt) (*Result, error) {
	if s.procCat == nil {
		return nil, fmt.Errorf("stored function support not enabled")
	}
	if _, ok := sqlFunctions[strings.ToUpper(stmt.Name)]; ok || isAggregateName(stmt.Name) {
		return nil, sqlstate.Errorf("42723", "there is a built-in function %q", stmt.Name)
	}
	if s.procCat.FunctionExists(stmt.Name) && !stmt.OrReplace {
		if stmt.IfNotExists {
			return &Result{Message: fmt.Sprintf("function %q already exists (ignored)", stmt.Name)}, nil
		}
		return nil, sqlstate.Errorf("42723", "function %q already exists", stmt.Name)
	}
	meta, err := routine(&stmt.Routine)
	if err != nil {
		return nil, err
	}
	meta.Owner = s.currentUser
	if old, ok := s.procCat.GetFunction(stmt.Name); ok {
		meta.Owner = old.Owner
	}
	meta.ReturnType = stmt.ReturnType
	if err := s.procCat.CreateOrReplaceFunction(meta); err != nil {
		return nil, fmt.Errorf("create function: %w", err)
	}
	return &Result{Message: fmt.Sprintf("CREATE FUNCTION %s", stmt.Name)}, nil
}

func (s *Session) handleDropFunction(stmt *ast.DropFunctionStmt) (*Result, error) {
	if s.procCat == nil {
		return nil, fmt.Errorf("stored function support not enabled")
	}
	if s.triggerCat != nil {
		for _, t := range s.triggerCat.ListAllTriggers() {
			db, table := catalog.SplitQualified(t.TableName)
			if strings.EqualFold(t.FunctionName, stmt.Name) && (db == "" || db == s.mtm.Catalog().Database()) {
				return nil, sqlstate.Errorf("2BP01", "cannot drop function %q: trigger %q of table %q uses it", stmt.Name, t.Name, table)
			}
		}
	}
	if err := s.procCat.DropFunction(stmt.Name, stmt.IfExists); err != nil {
		return nil, fmt.Errorf("drop function: %w", err)
	}
	return &Result{Message: fmt.Sprintf("DROP FUNCTION %s", stmt.Name)}, nil
}

// handleCall runs CALL as one statement: if it fails, nothing is changed.
func (s *Session) handleCall(stmt *ast.CallStmt) (*Result, error) {
	if s.procCat == nil {
		return nil, fmt.Errorf("stored procedure support not enabled")
	}
	meta, ok := s.procCat.GetProcedure(stmt.Name)
	if !ok {
		return nil, sqlstate.Errorf(sqlstate.UndefinedFunction, "procedure %q does not exist", stmt.Name)
	}
	return s.runStatement(func(tx *txn.Transaction) (*Result, error) {
		args := make([]catalog.Value, len(stmt.Args))
		for i, arg := range stmt.Args {
			var err error
			if args[i], err = s.executor.evalExpr(arg, nil, nil, tx); err != nil {
				return nil, fmt.Errorf("argument %d: %w", i+1, err)
			}
		}
		return s.executor.callProcedure(meta, args)
	})
}

// handleShowProcedures handles SHOW PROCEDURES statement.
func (s *Session) handleShowProcedures(_ *ast.ShowProceduresStmt) (*Result, error) {
	if s.procCat == nil {
		return &Result{
			Columns: []string{"procedure_name", "language", "params"},
			Rows:    [][]catalog.Value{},
		}, nil
	}

	procs := s.procCat.ListProcedures()
	rows := make([][]catalog.Value, len(procs))
	for i, p := range procs {
		paramStrs := make([]string, len(p.Params))
		for j, param := range p.Params {
			paramStrs[j] = fmt.Sprintf("%s %s %s", param.Mode.String(), param.Name, param.Type.String())
		}
		rows[i] = []catalog.Value{
			catalog.NewText(p.Name),
			catalog.NewText(p.Language),
			catalog.NewText(strings.Join(paramStrs, ", ")),
		}
	}

	return &Result{
		Columns: []string{"procedure_name", "language", "params"},
		Rows:    rows,
	}, nil
}

// handleShowFunctions handles SHOW FUNCTIONS statement.
func (s *Session) handleShowFunctions(_ *ast.ShowFunctionsStmt) (*Result, error) {
	if s.procCat == nil {
		return &Result{
			Columns: []string{"function_name", "return_type", "language", "params"},
			Rows:    [][]catalog.Value{},
		}, nil
	}

	funcs := s.procCat.ListFunctions()
	rows := make([][]catalog.Value, len(funcs))
	for i, f := range funcs {
		paramStrs := make([]string, len(f.Params))
		for j, param := range f.Params {
			paramStrs[j] = fmt.Sprintf("%s %s %s", param.Mode.String(), param.Name, param.Type.String())
		}
		rows[i] = []catalog.Value{
			catalog.NewText(f.Name),
			catalog.NewText(f.ReturnType.String()),
			catalog.NewText(f.Language),
			catalog.NewText(strings.Join(paramStrs, ", ")),
		}
	}

	return &Result{
		Columns: []string{"function_name", "return_type", "language", "params"},
		Rows:    rows,
	}, nil
}

// handleShow handles SHOW statement (DATABASES, TABLES, etc.)
func (s *Session) handleShow(stmt *ast.ShowStmt) (*Result, error) {
	switch strings.ToUpper(stmt.ShowType) {
	case "SETTING":
		return s.showSetting(stmt.TableName)
	case "DATABASES":
		// Return actual database list from DatabaseManager
		if s.dbMgr == nil {
			// If no DatabaseManager, return just "default"
			return &Result{
				Columns: []string{"database_name"},
				Rows:    [][]catalog.Value{{catalog.NewText("default")}},
			}, nil
		}
		// Get all databases from DatabaseManager
		dbNames := s.dbMgr.ListDatabases()
		rows := make([][]catalog.Value, len(dbNames))
		for i, name := range dbNames {
			rows[i] = []catalog.Value{catalog.NewText(name)}
		}
		return &Result{
			Columns: []string{"database_name"},
			Rows:    rows,
		}, nil
	default:
		// For other SHOW types (TABLES, TRIGGERS, etc.), pass to executor
		return s.runStatement(func(tx *txn.Transaction) (*Result, error) {
			return s.executor.Execute(stmt, tx)
		})
	}
}
