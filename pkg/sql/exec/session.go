package exec

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/fts"
	"github.com/JayabrataBasu/VeridicalDB/pkg/lock"
	"github.com/JayabrataBasu/VeridicalDB/pkg/observability"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/ast"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/parse"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/planner"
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

	// currentDatabase is the current database namespace for this session
	currentDatabase string

	// depth counts the statements now running: more than one when a trigger or
	// function runs statements of its own.
	depth int
}

type MetricsProvider interface {
	PrometheusMetrics() string
}

// NewSession creates a new database session.
func NewSession(mtm *catalog.MVCCTableManager) *Session {
	statsMan := stats.NewStatsManager()
	executor := NewMVCCExecutor(mtm)
	executor.SetStatsManager(statsMan)
	return &Session{
		mtm:           mtm,
		executor:      executor,
		txnMgr:        mtm.TxnManager(),
		lockMgr:       nil, // No locking by default
		idxMgr:        nil, // No indexes by default
		statsMan:      statsMan,
		queryCache:    NewQueryCache(1000),
		autocommit:    true,
		preparedStmts: make(map[string]ast.Statement),
	}
}

// NewSessionWithLocks creates a new database session with lock support.
func NewSessionWithLocks(mtm *catalog.MVCCTableManager, lockMgr *lock.Manager) *Session {
	statsMan := stats.NewStatsManager()
	executor := NewMVCCExecutor(mtm)
	executor.SetStatsManager(statsMan)
	return &Session{
		mtm:           mtm,
		executor:      executor,
		txnMgr:        mtm.TxnManager(),
		lockMgr:       lockMgr,
		idxMgr:        nil, // No indexes by default
		statsMan:      statsMan,
		queryCache:    NewQueryCache(1000),
		autocommit:    true,
		preparedStmts: make(map[string]ast.Statement),
	}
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
	// Give executor a reference to this session for PL interpreter creation
	s.executor.SetSession(s)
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
			return fmt.Errorf("database %q does not exist", dbName)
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
	var stmt ast.Statement
	var cachedPlan *planner.ExecutionPlan
	useQueryCache := s.queryCache != nil && isQueryCacheCandidateSQL(input)
	if useQueryCache {
		if cached, found := s.queryCache.Get(input); found && cached.ParsedAST != nil {
			stmt = cached.ParsedAST
			if plan, ok := cached.PreparedPlan.(*planner.ExecutionPlan); ok {
				cachedPlan = plan
			}
		} else {
			parser := parse.NewParser(input)
			parsed, err := parser.Parse()
			if err != nil {
				return nil, fmt.Errorf("syntax error: %w", err)
			}
			stmt = parsed
			if _, ok := stmt.(*ast.SelectStmt); ok {
				_ = s.queryCache.Put(input, stmt)
			}
		}
	} else {
		parser := parse.NewParser(input)
		parsed, err := parser.Parse()
		if err != nil {
			return nil, fmt.Errorf("syntax error: %w", err)
		}
		stmt = parsed
	}

	if selectStmt, ok := stmt.(*ast.SelectStmt); ok && s.executor != nil {
		plan := cachedPlan
		if plan == nil {
			plan = s.executor.planSelectExecution(selectStmt)
			if plan != nil && s.queryCache != nil {
				_ = s.queryCache.PutWithPlan(input, stmt, plan)
			}
		}
		if plan != nil {
			if err := s.authorize(stmt); err != nil { // Execute is bypassed
				return nil, err
			}
			return s.runStatement(func(tx *txn.Transaction) (*Result, error) {
				return s.executor.executeSelectWithPlan(selectStmt, tx, plan)
			})
		}
	}

	return s.Execute(stmt)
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
	case *ast.BeginStmt, *ast.CommitStmt, *ast.RollbackStmt:
		if s.depth > 0 {
			return nil, errors.New("cannot begin or end a transaction inside a trigger")
		}
	}
	switch stmt.(type) {
	case *ast.BeginStmt:
		return s.handleBegin()
	case *ast.CommitStmt:
		return s.handleCommit()
	case *ast.RollbackStmt:
		return s.handleRollback()
	}

	// Handle prepared statements
	switch typedStmt := stmt.(type) {
	case *ast.PrepareStmt:
		return s.handlePrepare(typedStmt)
	case *ast.ExecuteStmt:
		return s.handleExecute(typedStmt)
	case *ast.DeallocateStmt:
		return s.handleDeallocate(typedStmt)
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
		if err == nil && s.currentUser != "" {
			_, err = s.mtm.TableManager().AlterTable(typedStmt.TableName, func(m *catalog.TableMeta) error {
				m.Owner = s.currentUser
				return nil
			})
		}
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
		return s.handleGrant(typedStmt)
	case *ast.RevokeStmt:
		return s.handleRevoke(typedStmt)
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
func (s *Session) runStatement(fn func(tx *txn.Transaction) (*Result, error)) (result *Result, err error) {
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
		*ast.CreateIndexStmt, *ast.DropIndexStmt,
		*ast.CreateFTSIndexStmt, *ast.DropFTSIndexStmt,
		*ast.CreateTriggerStmt, *ast.DropTriggerStmt,
		*ast.DropDatabaseStmt, *ast.DropUserStmt: // which clears its ownerships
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
func (s *Session) handleBegin() (*Result, error) {
	if s.currentTx != nil {
		return nil, fmt.Errorf("transaction already in progress")
	}

	s.currentTx = s.txnMgr.Begin()
	s.autocommit = false

	return &Result{
		Message: fmt.Sprintf("BEGIN (txid=%d)", s.currentTx.ID),
	}, nil
}

// handleCommit commits the current transaction.
func (s *Session) handleCommit() (*Result, error) {
	if s.currentTx == nil {
		return nil, fmt.Errorf("no transaction in progress")
	}

	txid := s.currentTx.ID

	// Release all locks held by this transaction
	if s.lockMgr != nil {
		s.lockMgr.ReleaseAll(txid)
	}

	if err := s.mtm.CommitTxn(txid); err != nil {
		return nil, err
	}

	s.currentTx = nil
	s.autocommit = true

	return &Result{
		Message: fmt.Sprintf("COMMIT (txid=%d)", txid),
	}, nil
}

// handleRollback aborts the current transaction.
func (s *Session) handleRollback() (*Result, error) {
	if s.currentTx == nil {
		return nil, fmt.Errorf("no transaction in progress")
	}

	txid := s.currentTx.ID

	// Release all locks held by this transaction
	if s.lockMgr != nil {
		s.lockMgr.ReleaseAll(txid)
	}

	if err := s.mtm.AbortTxn(txid); err != nil {
		return nil, err
	}

	s.currentTx = nil
	s.autocommit = true

	return &Result{
		Message: fmt.Sprintf("ROLLBACK (txid=%d)", txid),
	}, nil
}

// InTransaction returns true if there's an active explicit transaction.
func (s *Session) InTransaction() bool {
	return s.currentTx != nil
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
		return nil, fmt.Errorf("table '%s' not found", stmt.TableName)
	}

	if err := s.executor.createIndex(meta, stmt.IndexName, stmt.Columns, stmt.Unique, s.currentTx); err != nil {
		return nil, err
	}

	return &Result{
		Message: fmt.Sprintf("Index '%s' created on table '%s'.", stmt.IndexName, stmt.TableName),
	}, nil
}

// findIndex resolves an index name in the current database.
func (s *Session) findIndex(name string) (*btree.IndexMeta, error) {
	if idx, err := s.idxMgr.GetIndex(catalog.Qualify(s.mtm.Catalog().Database(), name)); err == nil {
		return idx, nil
	}
	return s.idxMgr.GetIndex(name)
}

// handleDropIndex removes an index.
func (s *Session) handleDropIndex(stmt *ast.DropIndexStmt) (*Result, error) {
	if s.idxMgr == nil {
		return nil, fmt.Errorf("index manager not configured")
	}

	idx, err := s.findIndex(stmt.IndexName)
	if err == nil {
		err = s.idxMgr.DropIndex(idx.Name)
	}
	if err != nil {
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
	return &Result{Message: "PREPARE"}, nil
}

func (s *Session) handleDeallocate(stmt *ast.DeallocateStmt) (*Result, error) {
	if stmt.Name == "ALL" {
		s.preparedStmts = make(map[string]ast.Statement)
	} else {
		delete(s.preparedStmts, stmt.Name)
	}
	return &Result{Message: "DEALLOCATE"}, nil
}

func (s *Session) handleExecute(stmt *ast.ExecuteStmt) (*Result, error) {
	prepared, ok := s.preparedStmts[stmt.Name]
	if !ok {
		return nil, fmt.Errorf("prepared statement %q does not exist", stmt.Name)
	}

	// Evaluate parameters
	params := make([]catalog.Value, len(stmt.Params))
	for i, expr := range stmt.Params {
		val, err := s.executor.EvaluateExpression(expr)
		if err != nil {
			return nil, fmt.Errorf("failed to evaluate parameter %d: %w", i+1, err)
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
			return nil, fmt.Errorf("permission denied: only superusers can create users")
		}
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
			return nil, fmt.Errorf("permission denied: only superusers can drop users")
		}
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
			return nil, fmt.Errorf("permission denied: only superusers can alter other users")
		}
		if !user.Superuser && (stmt.SetSuperuser || stmt.UnsetSuperuser) {
			return nil, fmt.Errorf("permission denied: only superusers can change superuser status")
		}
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

// handleGrant handles GRANT statement.
func (s *Session) handleGrant(stmt *ast.GrantStmt) (*Result, error) {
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
			return nil, fmt.Errorf("permission denied: only superusers can grant privileges")
		}
	}

	if err := s.userCat.Grant(stmt.Username, s.executor.qualify(stmt.TableName), auth.Priv(stmt.Privilege)); err != nil {
		return nil, fmt.Errorf("grant: %w", err)
	}

	return &Result{Message: fmt.Sprintf("GRANT %s ON %s TO %s", stmt.Privilege, stmt.TableName, stmt.Username)}, nil
}

// handleRevoke handles REVOKE statement.
func (s *Session) handleRevoke(stmt *ast.RevokeStmt) (*Result, error) {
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
			return nil, fmt.Errorf("permission denied: only superusers can revoke privileges")
		}
	}

	if err := s.userCat.Revoke(stmt.Username, s.executor.qualify(stmt.TableName), auth.Priv(stmt.Privilege)); err != nil {
		return nil, fmt.Errorf("revoke: %w", err)
	}

	return &Result{Message: fmt.Sprintf("REVOKE %s ON %s FROM %s", stmt.Privilege, stmt.TableName, stmt.Username)}, nil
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
			return nil, fmt.Errorf("permission denied: only superusers can create databases")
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
			return nil, fmt.Errorf("permission denied: only superusers can drop databases")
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

	// Convert AST timing/event to catalog timing/event
	trigger := &catalog.TriggerMeta{
		Name:         stmt.Name,
		TableName:    meta.QualifiedName(),
		Timing:       catalog.TriggerTiming(stmt.Timing),
		Event:        catalog.TriggerEvent(stmt.Event),
		ForEachRow:   stmt.ForEachRow,
		FunctionName: stmt.FunctionName,
		Enabled:      true,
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

// handleCreateProcedure handles CREATE PROCEDURE statement.
func (s *Session) handleCreateProcedure(stmt *ast.CreateProcedureStmt) (*Result, error) {
	if s.procCat == nil {
		return nil, fmt.Errorf("stored procedure support not enabled")
	}

	// Check if procedure already exists
	if s.procCat.ProcedureExists(stmt.Name) {
		if stmt.IfNotExists {
			return &Result{Message: fmt.Sprintf("procedure %q already exists (ignored)", stmt.Name)}, nil
		}
		return nil, fmt.Errorf("procedure %q already exists", stmt.Name)
	}

	// Convert AST params to catalog params
	params := make([]catalog.ProcParamMeta, len(stmt.Params))
	for i, p := range stmt.Params {
		params[i] = catalog.ProcParamMeta{
			Name: p.Name,
			Type: p.Type,
			Mode: catalog.ParamMode(p.Mode),
		}
	}

	meta := &catalog.ProcedureMeta{
		Name:     stmt.Name,
		Type:     catalog.ProcTypeProcedure,
		Params:   params,
		Language: stmt.Language,
		Body:     stmt.BodyText,
	}

	if err := s.procCat.CreateProcedure(meta); err != nil {
		return nil, fmt.Errorf("create procedure: %w", err)
	}

	return &Result{Message: fmt.Sprintf("CREATE PROCEDURE %s", stmt.Name)}, nil
}

// handleDropProcedure handles DROP PROCEDURE statement.
func (s *Session) handleDropProcedure(stmt *ast.DropProcedureStmt) (*Result, error) {
	if s.procCat == nil {
		return nil, fmt.Errorf("stored procedure support not enabled")
	}

	if err := s.procCat.DropProcedure(stmt.Name, stmt.IfExists); err != nil {
		return nil, fmt.Errorf("drop procedure: %w", err)
	}

	return &Result{Message: fmt.Sprintf("DROP PROCEDURE %s", stmt.Name)}, nil
}

// handleCreateFunction handles CREATE FUNCTION statement.
func (s *Session) handleCreateFunction(stmt *ast.CreateFunctionStmt) (*Result, error) {
	if s.procCat == nil {
		return nil, fmt.Errorf("stored function support not enabled")
	}

	// Check if function already exists
	if s.procCat.FunctionExists(stmt.Name) {
		if stmt.IfNotExists {
			return &Result{Message: fmt.Sprintf("function %q already exists (ignored)", stmt.Name)}, nil
		}
		return nil, fmt.Errorf("function %q already exists", stmt.Name)
	}

	// Convert AST params to catalog params
	params := make([]catalog.ProcParamMeta, len(stmt.Params))
	for i, p := range stmt.Params {
		params[i] = catalog.ProcParamMeta{
			Name: p.Name,
			Type: p.Type,
			Mode: catalog.ParamMode(p.Mode),
		}
	}

	meta := &catalog.ProcedureMeta{
		Name:       stmt.Name,
		Type:       catalog.ProcTypeFunction,
		Params:     params,
		ReturnType: stmt.ReturnType,
		Language:   stmt.Language,
		Body:       stmt.BodyText,
	}

	if err := s.procCat.CreateFunction(meta); err != nil {
		return nil, fmt.Errorf("create function: %w", err)
	}

	return &Result{Message: fmt.Sprintf("CREATE FUNCTION %s", stmt.Name)}, nil
}

// handleDropFunction handles DROP FUNCTION statement.
func (s *Session) handleDropFunction(stmt *ast.DropFunctionStmt) (*Result, error) {
	if s.procCat == nil {
		return nil, fmt.Errorf("stored function support not enabled")
	}

	if err := s.procCat.DropFunction(stmt.Name, stmt.IfExists); err != nil {
		return nil, fmt.Errorf("drop function: %w", err)
	}

	return &Result{Message: fmt.Sprintf("DROP FUNCTION %s", stmt.Name)}, nil
}

// handleCall handles CALL procedure_name(args...) statement.
func (s *Session) handleCall(stmt *ast.CallStmt) (*Result, error) {
	if s.procCat == nil {
		return nil, fmt.Errorf("stored procedure support not enabled")
	}

	// Look up procedure
	procMeta, ok := s.procCat.GetProcedure(stmt.Name)
	if !ok {
		return nil, fmt.Errorf("procedure %q not found", stmt.Name)
	}

	// Validate argument count
	if len(stmt.Args) != len(procMeta.Params) {
		return nil, fmt.Errorf("procedure %q expects %d arguments, got %d",
			stmt.Name, len(procMeta.Params), len(stmt.Args))
	}

	// Create interpreter
	pl := NewPLInterpreter(s)

	// Evaluate and bind arguments
	for i, arg := range stmt.Args {
		param := procMeta.Params[i]

		// Evaluate the argument expression
		val, err := pl.evalExpression(arg)
		if err != nil {
			return nil, fmt.Errorf("error evaluating argument %d: %v", i+1, err)
		}

		// Bind based on mode
		switch param.Mode {
		case catalog.ParamModeIn:
			pl.SetParameter(param.Name, val)
		case catalog.ParamModeOut, catalog.ParamModeInOut:
			// For OUT/INOUT, we need a variable to store the output
			outVal := val
			pl.SetOutParameter(param.Name, &outVal)
			if param.Mode == catalog.ParamModeInOut {
				pl.SetParameter(param.Name, val)
			}
		}
	}

	// Parse and execute the procedure body
	body, err := parse.NewParser(procMeta.Body).ParsePLBlock()
	if err != nil {
		return nil, fmt.Errorf("error parsing procedure body: %v", err)
	}

	if err := pl.ExecuteBlock(body); err != nil {
		return nil, fmt.Errorf("procedure execution error: %v", err)
	}

	return &Result{Message: fmt.Sprintf("CALL %s", stmt.Name)}, nil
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
