package wal

import (
	"fmt"

	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// Recovery performs crash recovery using the WAL.
// It implements a simplified ARIES-style recovery with:
// 1. Analysis phase: Find last checkpoint and active transactions
// 2. Redo phase: Replay all changes from checkpoint forward
// 3. Undo phase: Rollback uncommitted transactions
type Recovery struct {
	wal *WAL

	// redoHandler is called for each record that needs to be redone
	redoHandler func(rec *Record) error

	// undoHandler is called for each record that needs to be undone
	undoHandler func(rec *Record) error

	// stats tracks recovery statistics
	stats RecoveryStats
}

// RecoveryStats contains statistics from the recovery process.
type RecoveryStats struct {
	// CheckpointLSN is the LSN of the checkpoint we recovered from
	CheckpointLSN LSN

	// RecordsAnalyzed is the number of records examined in analysis
	RecordsAnalyzed int

	// RecordsRedone is the number of records redone
	RecordsRedone int

	// RecordsUndone is the number of records undone
	RecordsUndone int

	// WinnersCount is the number of committed transactions found
	WinnersCount int

	// LosersCount is the number of uncommitted transactions rolled back
	LosersCount int

	// TornBytes is the size of the incomplete record removed from the end
	// of the WAL, or 0 if the log ended cleanly.
	TornBytes int64

	// Winners is the set of transactions that committed before the crash.
	// Added for AUDIT_2026-10.md finding S1: a durable engine's
	// txn.Manager is purely in-memory and starts empty on every restart,
	// so without this, committed rows from before the crash become
	// invisible to new queries. StartRecovery uses this to restore
	// txn.Manager's state after the catalog/storage redo is applied.
	Winners map[txn.TxID]bool

	// Seen holds every transaction that has a record in the WAL.
	Seen map[txn.TxID]bool

	// MaxTxID is the highest transaction ID observed during analysis
	// (winner, loser, or still-active), so the restored txn.Manager's ID
	// counter can be advanced past it and avoid reusing an old TxID for a
	// new post-restart transaction (which would make it falsely "own" an
	// old tuple via the xmin-self-ownership visibility shortcut).
	MaxTxID txn.TxID
}

// NewRecovery creates a new recovery instance.
func NewRecovery(wal *WAL) *Recovery {
	return &Recovery{
		wal: wal,
	}
}

// SetRedoHandler sets the handler for redo operations.
// The handler receives records for INSERT, UPDATE, DELETE and should apply them.
func (r *Recovery) SetRedoHandler(handler func(rec *Record) error) {
	r.redoHandler = handler
}

// SetUndoHandler sets the handler for undo operations.
// The handler receives records for INSERT, UPDATE, DELETE and should reverse them.
func (r *Recovery) SetUndoHandler(handler func(rec *Record) error) {
	r.undoHandler = handler
}

// Recover performs the full recovery process.
// Returns statistics about what was recovered.
func (r *Recovery) Recover() (*RecoveryStats, error) {
	r.stats = RecoveryStats{}

	torn, err := r.wal.RepairTail()
	if err != nil {
		return nil, fmt.Errorf("repair wal: %w", err)
	}
	r.stats.TornBytes = torn

	// Phase 1: Analysis
	startLSN, activeTxns, winners, losers, maxTxID, err := r.analysis()
	if err != nil {
		return nil, fmt.Errorf("analysis phase: %w", err)
	}

	r.stats.CheckpointLSN = startLSN
	r.stats.WinnersCount = len(winners)
	r.stats.LosersCount = len(losers)
	r.stats.Winners = winners
	r.stats.MaxTxID = maxTxID

	// Phase 2: Redo
	if err := r.redo(startLSN, activeTxns); err != nil {
		return nil, fmt.Errorf("redo phase: %w", err)
	}

	// Phase 3: Undo
	if err := r.undo(losers); err != nil {
		return nil, fmt.Errorf("undo phase: %w", err)
	}
	if err := r.logAborts(losers); err != nil {
		return nil, fmt.Errorf("log aborts: %w", err)
	}

	return &r.stats, nil
}

// logAborts records that the losers are finished. Without this, every later
// recovery would find them unfinished and undo them again, over the top of
// changes committed since.
func (r *Recovery) logAborts(losers map[txn.TxID]bool) error {
	if len(losers) == 0 {
		return nil
	}
	for txid := range losers {
		if _, err := r.wal.Append(NewAbortRecord(uint64(txid), InvalidLSN)); err != nil {
			return err
		}
	}
	return r.wal.Flush()
}

// analysis is the first phase of recovery.
// It scans the whole WAL to determine:
// - Which transactions committed (winners)
// - Which transactions were in-progress and need rollback (losers)
//
// Only redo may start at the last checkpoint. The WAL is the sole record of
// which transactions committed, and tuples written before the checkpoint still
// need that answer to be visible. Before a checkpoint truncates the WAL it saves
// the status of earlier transactions; see Checkpointer.SetStatusSaver.
func (r *Recovery) analysis() (startLSN LSN, activeTxns map[txn.TxID]LSN, winners, losers map[txn.TxID]bool, maxTxID txn.TxID, err error) {
	// Find last checkpoint
	checkpointLSN, _, err := FindLastCheckpoint(r.wal)
	if err != nil {
		return 0, nil, nil, nil, 0, err
	}

	// Redo starts from the checkpoint or beginning of WAL
	if checkpointLSN != InvalidLSN {
		startLSN = checkpointLSN
	} else {
		startLSN = 0
	}

	r.stats.Seen = make(map[txn.TxID]bool)
	activeTxns = make(map[txn.TxID]LSN)
	winners = make(map[txn.TxID]bool)
	losers = make(map[txn.TxID]bool)

	// maxTxID (named return) tracks the highest TxID seen on ANY record,
	// independent of winners/losers/activeTxns — a transaction that
	// aborted is removed from activeTxns by the RecordAbort case below
	// and never appears in winners either, so deriving the max solely
	// from those three maps would miss it. Missing it is a real bug, not
	// just an undercount: RestoreNextTxID would then advance the
	// next-TxID counter to one past the highest *surviving* ID instead of
	// the highest *ever used* one, letting a post-restart transaction be
	// assigned the exact same TxID an aborted transaction already used —
	// which, via the xmin-self-ownership visibility shortcut, would make
	// the new transaction falsely see the old, supposedly-rolled-back
	// tuple. (Caught by TestDurableRollbackDiscardedOnReopen regressing
	// when this was first derived from winners/losers/activeTxns alone.)

	err = r.wal.Iterate(0, func(rec *Record) error {
		r.stats.RecordsAnalyzed++
		txid := txn.TxID(rec.TxID)
		r.stats.Seen[txid] = true
		if txid > maxTxID {
			maxTxID = txid
		}

		switch rec.Type {
		case RecordBegin:
			activeTxns[txid] = rec.LSN
		case RecordCommit:
			winners[txid] = true
			delete(activeTxns, txid)
		case RecordAbort:
			// Already aborted, no need to undo again
			delete(activeTxns, txid)
		case RecordInsert, RecordDelete, RecordUpdate:
			// Update last LSN for this transaction
			activeTxns[txid] = rec.LSN
		case RecordCheckpointBegin, RecordCheckpointEnd:
			// Skip checkpoint records
		}
		return nil
	})

	if err != nil {
		return 0, nil, nil, nil, 0, err
	}

	// Any transaction still in activeTxns is a loser (needs undo)
	for txid := range activeTxns {
		losers[txid] = true
	}

	return startLSN, activeTxns, winners, losers, maxTxID, nil
}

// redo is the second phase of recovery.
// It replays all data modifications from startLSN forward.
// This is idempotent - applying the same change twice has no additional effect.
func (r *Recovery) redo(startLSN LSN, _ map[txn.TxID]LSN) error {
	if r.redoHandler == nil {
		// No redo handler, skip phase
		return nil
	}

	return r.wal.Iterate(startLSN, func(rec *Record) error {
		switch rec.Type {
		case RecordInsert, RecordDelete, RecordUpdate, RecordPageWrite:
			r.stats.RecordsRedone++
			if err := r.redoHandler(rec); err != nil {
				return fmt.Errorf("redo record at LSN %d: %w", rec.LSN, err)
			}
		}
		return nil
	})
}

// undo is the third phase of recovery.
// It rolls back all changes made by loser transactions.
// Uses the PrevLSN chain to walk backwards through each transaction's changes.
func (r *Recovery) undo(losers map[txn.TxID]bool) error {
	if len(losers) == 0 || r.undoHandler == nil {
		return nil
	}

	// Collect all records for loser transactions
	// We need to undo them in reverse order (newest first)
	loserRecords := make([]*Record, 0)

	err := r.wal.Iterate(0, func(rec *Record) error {
		txid := txn.TxID(rec.TxID)
		if losers[txid] {
			switch rec.Type {
			case RecordInsert, RecordDelete, RecordUpdate:
				loserRecords = append(loserRecords, rec)
			}
		}
		return nil
	})

	if err != nil {
		return err
	}

	// Undo in reverse order (LIFO)
	for i := len(loserRecords) - 1; i >= 0; i-- {
		rec := loserRecords[i]
		r.stats.RecordsUndone++
		if err := r.undoHandler(rec); err != nil {
			return fmt.Errorf("undo record at LSN %d: %w", rec.LSN, err)
		}
	}

	return nil
}

// RecoverWithHandlers is a convenience method that performs recovery
// with provided redo and undo handlers.
func RecoverWithHandlers(
	wal *WAL,
	redoHandler func(rec *Record) error,
	undoHandler func(rec *Record) error,
) (*RecoveryStats, error) {
	recovery := NewRecovery(wal)
	recovery.SetRedoHandler(redoHandler)
	recovery.SetUndoHandler(undoHandler)
	return recovery.Recover()
}

// AnalyzeOnly performs only the analysis phase without redo/undo.
// Useful for diagnostics and testing.
func (r *Recovery) AnalyzeOnly() (*AnalysisResult, error) {
	startLSN, activeTxns, winners, losers, maxTxID, err := r.analysis()
	if err != nil {
		return nil, err
	}

	return &AnalysisResult{
		StartLSN:   startLSN,
		ActiveTxns: activeTxns,
		Winners:    winners,
		Losers:     losers,
		MaxTxID:    maxTxID,
	}, nil
}

// AnalysisResult contains the output of the analysis phase.
type AnalysisResult struct {
	// StartLSN is where redo should begin
	StartLSN LSN

	// MaxTxID is the highest transaction ID observed during analysis.
	MaxTxID txn.TxID

	// ActiveTxns maps TxID to their last LSN
	ActiveTxns map[txn.TxID]LSN

	// Winners are transactions that committed
	Winners map[txn.TxID]bool

	// Losers are transactions that need rollback
	Losers map[txn.TxID]bool
}
