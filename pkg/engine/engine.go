// Package engine assembles a VeridicalDB database from its parts.
//
// Before this package existed, five call sites (cmd/server, cmd/veridicaldb's
// TUI path, internal/cli twice, and pkg/shard) each hand-built the
// WAL -> txn -> catalog -> session object graph and independently decided which
// of a exec.Session's optional capabilities to wire in. They drifted: the wire
// protocol got none of them. Open builds the graph once and NewSession hands out
// sessions with every available capability attached, so behavior no longer
// depends on how a client connects.
package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/auth"
	"github.com/JayabrataBasu/VeridicalDB/pkg/btree"
	"github.com/JayabrataBasu/VeridicalDB/pkg/catalog"
	"github.com/JayabrataBasu/VeridicalDB/pkg/config"
	"github.com/JayabrataBasu/VeridicalDB/pkg/fts"
	"github.com/JayabrataBasu/VeridicalDB/pkg/lock"
	"github.com/JayabrataBasu/VeridicalDB/pkg/observability"
	"github.com/JayabrataBasu/VeridicalDB/pkg/sql/exec"
	"github.com/JayabrataBasu/VeridicalDB/pkg/storage"
	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
	"github.com/JayabrataBasu/VeridicalDB/pkg/vacuum"
	"github.com/JayabrataBasu/VeridicalDB/pkg/wal"
)

const defaultPageSize = 4096

// Logger is the minimal logging surface the engine needs. Both
// *pkg/log.Logger (and any logger with Info/Warn(string, ...any)) satisfy it.
type Logger interface {
	Info(msg string, keysAndValues ...any)
	Warn(msg string, keysAndValues ...any)
}

type nopLogger struct{}

func (nopLogger) Info(string, ...any) {}
func (nopLogger) Warn(string, ...any) {}

// Config controls how Open assembles the database.
type Config struct {
	// DataDir is the on-disk root for tables, indexes, WAL, and catalog
	// metadata. Required.
	DataDir string

	// PageSize is the storage page size in bytes. Zero means 4096.
	PageSize int

	// Durable enables the write-ahead log: a WAL file, transaction-boundary
	// logging, crash recovery during Open, and a background checkpointer that
	// Close stops. When false the engine runs without a WAL and without
	// recovery — matching how the embedded REPL, the TUI, and shard nodes have
	// historically run. MVCC snapshot isolation applies either way.
	Durable bool

	// EnableLocking attaches the pessimistic lock manager to every session.
	// Off by default to preserve historical behavior.
	EnableLocking bool

	// BufferPoolSize is the memory for cached pages, in bytes. Zero means 1000
	// pages.
	BufferPoolSize int64

	// WALBufferSize is how many bytes of log records may wait in memory before
	// they are written. Commits write them in any case. Zero means 64 KB.
	WALBufferSize int

	// CheckpointInterval is the time between checkpoints. Zero means 5 minutes.
	CheckpointInterval time.Duration

	// Logger receives warnings about optional components that could not be
	// initialized. Nil is fine.
	Logger Logger
}

// ConfigFrom returns the configuration of a durable database for the storage
// section of a configuration file.
func ConfigFrom(c config.StorageConfig) Config {
	return Config{
		DataDir:            c.DataDir,
		PageSize:           c.PageSize,
		Durable:            true,
		BufferPoolSize:     int64(c.BufferPoolMB) << 20,
		WALBufferSize:      c.WalBufferKB << 10,
		CheckpointInterval: time.Duration(c.CheckpointSec) * time.Second,
	}
}

// DB is an assembled database: one object graph shared by every session it
// hands out.
type DB struct {
	cfg Config
	log Logger

	wal          *wal.WAL
	txnMgr       *txn.Manager
	txnLogger    *wal.TxnLogger
	checkpointer *wal.Checkpointer

	tm  *catalog.TableManager
	mtm *catalog.MVCCTableManager

	idxMgr     *btree.IndexManager
	lockMgr    *lock.Manager
	userCat    *auth.UserCatalog
	dbMgr      *catalog.DatabaseManager
	triggerCat *catalog.TriggerCatalog
	procCat    *catalog.ProcedureCatalog
	ftsMgr     *fts.Manager

	stats  *observability.Statistics
	lock   io.Closer
	closed bool
}

// Open assembles a database rooted at cfg.DataDir. On any fatal error it
// releases whatever it had already opened.
func Open(cfg Config) (*DB, error) {
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("engine.Open: DataDir is required")
	}
	if cfg.PageSize == 0 {
		cfg.PageSize = defaultPageSize
	}
	lg := cfg.Logger
	if lg == nil {
		lg = nopLogger{}
	}

	db := &DB{cfg: cfg, log: lg, txnMgr: txn.NewManager(), stats: observability.NewStatistics()}
	db.txnMgr.SetObserver(db.stats.RecordTransaction)

	// Two processes writing the same files would destroy them.
	if err := os.MkdirAll(cfg.DataDir, 0o700); err != nil {
		return nil, fmt.Errorf("engine.Open: %w", err)
	}
	var err error
	if db.lock, err = storage.LockDir(cfg.DataDir); err != nil {
		return nil, fmt.Errorf("engine.Open: %w", err)
	}

	var walLog *wal.WAL
	if cfg.Durable {
		w, err := wal.Open(wal.Config{DataDir: cfg.DataDir, BufferSize: cfg.WALBufferSize})
		if err != nil {
			return nil, errors.Join(fmt.Errorf("engine.Open: WAL: %w", err), db.lock.Close())
		}
		db.wal = w
		walLog = w
		db.txnLogger = wal.NewTxnLogger(w, db.txnMgr)
		db.checkpointer = wal.NewCheckpointer(w, db.txnLogger)
	}

	// TableManager performs crash recovery internally when given a non-nil
	// WAL, and (via db.txnMgr here) restores which pre-crash transactions
	// committed, so their writes stay visible after a restart. See
	// AUDIT_2026-10.md finding S1.
	tm, err := catalog.NewTableManagerWithTxnManager(cfg.DataDir, cfg.PageSize, walLog, db.txnMgr)
	if err != nil {
		if db.wal != nil {
			_ = db.wal.Close()
		}
		_ = db.lock.Close()
		return nil, fmt.Errorf("engine.Open: table manager: %w", err)
	}
	db.tm = tm
	if cfg.BufferPoolSize > 0 {
		tm.Storage().SetBufferPoolSize(cfg.BufferPoolSize)
	}
	db.mtm = catalog.NewMVCCTableManager(tm, db.txnMgr, db.txnLogger)
	db.mtm.SetScanObserver(func(rows int64) { db.stats.RecordRowOp("scan", rows) })

	// All of these are needed. Without its users the server would let everyone
	// in; without its indexes it would write rows that they do not lead to.
	fail := func(what string, err error) (*DB, error) {
		return nil, errors.Join(fmt.Errorf("engine.Open: %s: %w", what, err), db.Close())
	}
	if db.idxMgr, err = btree.NewIndexManager(cfg.DataDir, cfg.PageSize); err != nil {
		return fail("indexes", err)
	}
	db.idxMgr.SetVerified(false) // until rebuildIndexes is done
	if db.userCat, err = auth.NewUserCatalog(cfg.DataDir); err != nil {
		return fail("users", err)
	}
	if db.dbMgr, err = catalog.NewDatabaseManager(cfg.DataDir); err != nil {
		return fail("databases", err)
	}
	if db.triggerCat, err = catalog.NewTriggerCatalog(cfg.DataDir); err != nil {
		return fail("triggers", err)
	}
	if db.procCat, err = catalog.NewProcedureCatalog(cfg.DataDir); err != nil {
		return fail("functions", err)
	}
	if db.ftsMgr, err = fts.NewManager(cfg.DataDir); err != nil {
		return fail("full-text indexes", err)
	}
	if err := db.rebuildIndexes(); err != nil {
		return fail("indexes", err)
	}
	if cfg.EnableLocking {
		db.lockMgr = lock.NewManager()
	}

	if db.checkpointer != nil {
		db.checkpointer.SetPageFlusher(tm.Checkpoint)
		db.checkpointer.SetStatusSaver(tm.SaveTxnStatus)
		db.checkpointer.SetKeepFrom(func() (wal.LSN, bool) {
			lsn, ok, err := wal.ArchivedLSN(cfg.DataDir)
			if err != nil {
				lg.Warn("engine: keeping the whole WAL: cannot tell what has been archived", "error", err)
				return 0, true
			}
			return lsn, ok
		})
		db.checkpointer.SetErrorHandler(func(err error) {
			lg.Warn("engine: checkpoint failed", "error", err)
		})
		if cfg.CheckpointInterval > 0 {
			db.checkpointer.SetCheckpointInterval(cfg.CheckpointInterval)
		}
		db.checkpointer.StartBackground()
	}

	return db, nil
}

// rebuildIndexes recreates the indexes unless the last Close completed. Index
// pages are not logged, so otherwise they may not match their tables. It also
// creates those of constraints that older versions did without.
func (db *DB) rebuildIndexes() error {
	clean, err := db.idxMgr.TakeClean()
	if err != nil {
		return err
	}
	if !clean {
		err = exec.RebuildIndexes(db.mtm, db.idxMgr, func(index string, err error) {
			db.log.Warn("engine: dropped an index that could not be rebuilt", "index", index, "error", err)
		})
		if err != nil {
			return err
		}
	}
	db.idxMgr.SetVerified(true)
	exec.EnsureKeyIndexes(db.mtm, db.idxMgr, func(table string, err error) {
		db.log.Warn("engine: a key of a table has no index, so using it will be slow", "table", table, "error", err)
	})
	return nil
}

// Vacuum removes dead row versions from tables, or from every table of every
// database if none are given.
func (db *DB) Vacuum(ctx context.Context, tables []*catalog.TableMeta, full bool) ([]*vacuum.VacuumResult, *vacuum.Metrics) {
	defer db.mtm.LockSchema(false)()
	if len(tables) == 0 {
		tables = db.Catalog().AllTables()
	}
	return exec.Vacuum(ctx, db.mtm, db.idxMgr, tables, full)
}

// Stats returns the activity of all sessions since Open.
func (db *DB) Stats() *observability.Statistics { return db.stats }

// NewSession returns a session in the database "default" with every available
// capability wired in. Every entry point must obtain sessions this way.
func (db *DB) NewSession() *exec.Session {
	s := exec.NewSession(db.mtm)
	s.SetStatistics(db.stats)
	if db.idxMgr != nil {
		s.SetIndexManager(db.idxMgr)
	}
	if db.lockMgr != nil {
		s.SetLockManager(db.lockMgr)
	}
	if db.userCat != nil {
		s.SetUserCatalog(db.userCat)
	}
	if db.dbMgr != nil {
		s.SetDatabaseManager(db.dbMgr)
	}
	if db.triggerCat != nil {
		s.SetTriggerCatalog(db.triggerCat)
	}
	if db.procCat != nil {
		s.SetProcedureCatalog(db.procCat)
	}
	if db.ftsMgr != nil {
		s.SetFTSManager(db.ftsMgr)
	}
	// It always exists. Outside of any database, tables would belong to all.
	if err := s.SetCurrentDatabase("default"); err != nil {
		db.log.Warn("engine: session without a database", "error", err)
	}
	return s
}

// Close stops background work and releases resources. Safe to call more than
// once.
func (db *DB) Close() error {
	if db.closed {
		return nil
	}
	db.closed = true
	if db.checkpointer != nil {
		db.checkpointer.StopBackground()
	}
	var errs []error
	// If the tables cannot be brought up to date, the next start does so from the
	// log. The indexes may then be ahead of them, so they must be rebuilt.
	err := db.Checkpoint()
	if err != nil && db.idxMgr != nil {
		db.idxMgr.SetVerified(false)
	}
	errs = append(errs, err)
	errs = append(errs, db.tm.Catalog().SaveSequences())
	if db.idxMgr != nil {
		errs = append(errs, db.idxMgr.Close())
	}
	errs = append(errs, db.tm.Close())
	if db.wal != nil {
		errs = append(errs, db.wal.Close())
	}
	errs = append(errs, db.lock.Close())
	return errors.Join(errs...)
}

// TableManager returns the underlying row/heap table manager.
func (db *DB) TableManager() *catalog.TableManager { return db.tm }

// MVCCTableManager returns the MVCC table manager sessions are built on.
func (db *DB) MVCCTableManager() *catalog.MVCCTableManager { return db.mtm }

// TxnManager returns the shared transaction manager.
func (db *DB) TxnManager() *txn.Manager { return db.txnMgr }

// Catalog returns the schema catalog.
func (db *DB) Catalog() *catalog.Catalog { return db.tm.Catalog() }

// DatabaseManager returns the multi-database manager, or nil if unavailable.
func (db *DB) DatabaseManager() *catalog.DatabaseManager { return db.dbMgr }

// WAL returns the write-ahead log, or nil when the database was opened
// without Durable: true.
func (db *DB) WAL() *wal.WAL { return db.wal }

// Checkpoint brings the data files up to date, saves which transactions have
// committed, and removes the part of the WAL that is no longer needed.
func (db *DB) Checkpoint() error {
	if db.checkpointer != nil {
		return db.checkpointer.Checkpoint()
	}
	return errors.Join(db.tm.Checkpoint(), db.tm.SaveTxnStatus(db.txnMgr.SaveStatus()))
}
