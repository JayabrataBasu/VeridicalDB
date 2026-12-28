package vacuum

import (
	"context"
	"encoding/binary"
	"fmt"
	"time"

	"github.com/JayabrataBasu/VeridicalDB/pkg/txn"
)

// Worker performs vacuum on a single table.
type Worker struct {
	table   string
	config  Config
	txnMgr  *txn.Manager
	storage StorageInterface
	full    bool
	metrics *Metrics

	// Cost tracking for throttling
	currentCost int
}

// Run executes the vacuum operation on the table.
func (w *Worker) Run(ctx context.Context, result *VacuumResult) error {
	pageCount, err := w.storage.GetPageCount(w.table)
	if err != nil {
		return err
	}

	// Rows deleted by a transaction every snapshot sees as finished are dead.
	// The oldest active TxID is not enough: that transaction's snapshot may
	// exclude older ones that have committed since.
	horizon := w.txnMgr.VacuumHorizon()

	// Process each page
	for pageID := uint32(0); pageID < uint32(pageCount); pageID++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// Throttle if needed
		if err := w.throttle(ctx); err != nil {
			return err
		}

		compacted, tuplesRemoved, bytesReclaimed, err := w.processPage(ctx, pageID, horizon)
		if err != nil {
			return fmt.Errorf("page %d: %w", pageID, err)
		}

		result.PagesScanned++
		if compacted {
			result.PagesCompacted++
		}
		result.TuplesRemoved += tuplesRemoved
		result.BytesReclaimed += bytesReclaimed
	}

	return nil
}

// processPage scans a single page and removes dead tuples.
func (w *Worker) processPage(ctx context.Context, pageID uint32, horizon txn.TxID) (compacted bool, tuplesRemoved int64, bytesReclaimed int64, err error) {
	// Respect cancellation early
	select {
	case <-ctx.Done():
		return false, 0, 0, ctx.Err()
	default:
	}

	// Read the page
	pageData, err := w.storage.FetchPage(w.table, pageID)
	if err != nil {
		return false, 0, 0, err
	}
	w.currentCost += w.config.PageCostRead

	// Check if page is valid
	if len(pageData) < 24 {
		return false, 0, 0, nil
	}

	// Check magic
	magic := binary.LittleEndian.Uint16(pageData[8:10])
	if magic != 0xDB01 {
		return false, 0, 0, nil // Not a valid heap page
	}

	slotCount := int(binary.LittleEndian.Uint16(pageData[10:12]))
	if slotCount == 0 {
		return false, 0, 0, nil
	}

	// Find dead tuples
	deadSlots := make([]int, 0)
	for slot := 0; slot < slotCount; slot++ {
		offset, length := w.getSlot(pageData, slot)
		if length == 0 || offset == 0 {
			continue // Already empty
		}

		// Read tuple data to check MVCC header
		tupleData := pageData[offset : offset+length]
		if len(tupleData) < txn.HeaderSize {
			continue
		}

		header, err := txn.DecodeMVCCHeader(tupleData)
		if err != nil {
			continue
		}

		// Check if tuple is dead (safe to remove)
		if w.isTupleDead(header, horizon) {
			deadSlots = append(deadSlots, slot)
			bytesReclaimed += int64(length)
		}
	}

	if len(deadSlots) == 0 {
		return false, 0, 0, nil
	}

	// Compact the page
	reclaimed, err := w.storage.CompactPage(w.table, pageID, deadSlots)
	if err != nil {
		return false, 0, 0, err
	}
	w.currentCost += w.config.PageCostWrite

	return true, int64(len(deadSlots)), reclaimed, nil
}

// isTupleDead checks if a tuple is safe to remove (no active transaction can see it).
func (w *Worker) isTupleDead(header *txn.MVCCHeader, horizon txn.TxID) bool {
	xmin := header.XMin
	xmax := header.XMax

	// Check if the inserting transaction aborted
	xminState := w.txnMgr.GetState(xmin)
	if xminState == txn.TxAborted {
		// Tuple was inserted by aborted transaction - dead
		return true
	}

	// If not deleted, not dead
	if xmax == txn.InvalidTxID {
		return false
	}

	// If xmin is still in progress, tuple might not be committed yet
	if xminState == txn.TxInProgress {
		return false
	}

	// Now check xmax (deletion)
	xmaxState := w.txnMgr.GetState(xmax)

	// If deleting transaction is still in progress, tuple might become visible again (rollback)
	if xmaxState == txn.TxInProgress {
		return false
	}

	// If deleting transaction aborted, tuple is NOT deleted (still visible)
	if xmaxState == txn.TxAborted {
		return false
	}

	// Deleting transaction committed - dead once no snapshot excludes it.
	return xmax < horizon
}

// getSlot reads slot entry from page buffer.
func (w *Worker) getSlot(buf []byte, slot int) (offset uint16, length uint16) {
	const headerSize = 24
	const slotEntrySize = 4
	off := headerSize + slot*slotEntrySize
	if off+4 > len(buf) {
		return 0, 0
	}
	return binary.LittleEndian.Uint16(buf[off : off+2]),
		binary.LittleEndian.Uint16(buf[off+2 : off+4])
}

// throttle pauses execution if cost limit is reached.
func (w *Worker) throttle(ctx context.Context) error {
	if w.currentCost >= w.config.CostLimit {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-sleepContext(ctx, w.config.CostDelay):
		}
		w.currentCost = 0
	}
	return nil
}

// sleepContext returns a channel that receives after duration or context is cancelled.
func sleepContext(ctx context.Context, d time.Duration) <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
		case <-time.After(d):
		}
		close(ch)
	}()
	return ch
}
